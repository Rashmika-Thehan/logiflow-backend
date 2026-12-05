// The system is event-driven: an HTTP call returns before Kafka consumers in other services have
// reacted. Tests therefore poll for the expected end state instead of sleeping a fixed time.

export interface EventuallyOptions {
    timeoutMs?: number;
    intervalMs?: number;
    description?: string;
}

/**
 * Calls `probe` until it returns a value that is not undefined/null/false, or `check` passes,
 * and returns that value. Throws with the last error/value when the timeout runs out.
 */
export async function eventually<T>(
    probe: () => Promise<T> | T,
    { timeoutMs = 30_000, intervalMs = 500, description = 'condition' }: EventuallyOptions = {},
): Promise<NonNullable<T>> {
    const deadline = Date.now() + timeoutMs;
    let last: unknown;
    let lastError: unknown;
    for (;;) {
        try {
            const value = await probe();
            if (value !== undefined && value !== null && value !== false) return value as NonNullable<T>;
            last = value;
            lastError = undefined;
        } catch (err) {
            lastError = err;
        }
        if (Date.now() >= deadline) {
            const detail = lastError instanceof Error ? lastError.message : JSON.stringify(last);
            throw new Error(`Timed out after ${timeoutMs}ms waiting for ${description}. Last: ${detail}`);
        }
        await sleep(intervalMs);
    }
}

/** Polls until `get()` returns an object whose `field` equals `expected`; returns that object. */
export function eventuallyEquals<T extends Record<string, any>>(
    get: () => Promise<T>,
    field: keyof T,
    expected: unknown,
    opts: EventuallyOptions = {},
): Promise<T> {
    let seen: unknown;
    return eventually(
        async () => {
            const obj = await get();
            seen = obj?.[field];
            return obj?.[field] === expected ? obj : undefined;
        },
        { ...opts, description: opts.description ?? `${String(field)} to become ${String(expected)} (was ${String(seen)})` },
    );
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
