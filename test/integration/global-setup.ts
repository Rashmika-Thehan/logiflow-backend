// Runs once before the integration suite: fails fast with a clear message if the test stack
// isn't up, and empties the Mailpit inbox so old emails can't be matched by mistake.
import { GATEWAY_URL, MAILPIT_URL } from '../support/env';

export default async function globalSetup() {
    let ready: any;
    try {
        const res = await fetch(`${GATEWAY_URL}/health/ready`, { signal: AbortSignal.timeout(5000) });
        ready = await res.json();
    } catch {
        throw new Error(
            `The test stack is not reachable at ${GATEWAY_URL}. Start it first:\n\n    pnpm test:stack:up\n`,
        );
    }
    if (ready?.status !== 'ok') {
        throw new Error(`Some services behind the gateway are down: ${JSON.stringify(ready?.services)}`);
    }
    try {
        await fetch(`${MAILPIT_URL}/api/v1/messages`, { method: 'DELETE' });
    } catch {
        throw new Error(`Mailpit is not reachable at ${MAILPIT_URL}.`);
    }
}
