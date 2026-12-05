// Reads emails captured by Mailpit (the test stack's SMTP server) through its REST API.
// Codes the system only ever sends by email (delivery OTP, verification codes, invite links)
// are read from here, exactly as a real user would.
import { eventually } from './eventually';
import { MAILPIT_URL } from './env';

interface MailSummary {
    ID: string;
    Subject: string;
    To: { Address: string }[];
    Created: string;
}

export interface Mail {
    id: string;
    subject: string;
    to: string[];
    text: string;
    html: string;
}

async function api<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await fetch(`${MAILPIT_URL}/api/v1${path}`, init);
    if (!res.ok) throw new Error(`Mailpit ${init?.method ?? 'GET'} ${path} -> ${res.status}`);
    return (res.status === 200 ? res.json() : undefined) as T;
}

async function read(id: string): Promise<Mail> {
    const m = await api<any>(`/message/${id}`);
    return {
        id,
        subject: m.Subject,
        to: (m.To ?? []).map((t: any) => t.Address.toLowerCase()),
        text: m.Text ?? '',
        html: m.HTML ?? '',
    };
}

/** All captured emails sent to `address`, newest first. */
export async function mailsTo(address: string): Promise<Mail[]> {
    const query = encodeURIComponent(`to:"${address.toLowerCase()}"`);
    const res = await api<{ messages: MailSummary[] }>(`/search?query=${query}&limit=50`);
    return Promise.all((res.messages ?? []).map((m) => read(m.ID)));
}

/**
 * Waits for an email to `address` whose subject or text matches `match`, and returns it.
 * Emails go through Kafka and a BullMQ queue, so this can take a few seconds.
 */
export function waitForMail(address: string, match: RegExp, timeoutMs = 45_000): Promise<Mail> {
    return eventually(
        async () => (await mailsTo(address)).find((m) => match.test(m.subject) || match.test(m.text)),
        { timeoutMs, intervalMs: 1000, description: `an email to ${address} matching ${match}` },
    );
}

/** Extracts the first capture group of `pattern` from the email's text (falls back to the HTML). */
export function extract(mail: Mail, pattern: RegExp): string {
    const hit = pattern.exec(mail.text) ?? pattern.exec(mail.html);
    if (!hit?.[1]) throw new Error(`Pattern ${pattern} not found in email "${mail.subject}":\n${mail.text}`);
    return hit[1];
}

export async function clearMailbox(): Promise<void> {
    await api('/messages', { method: 'DELETE' });
}
