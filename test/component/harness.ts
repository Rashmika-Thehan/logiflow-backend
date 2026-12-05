// Boots one service in-process for a component test: its real root module, real Postgres and Redis
// (from setup-env.ts), Kafka replaced by the in-memory bus (fake-kafka.ts). The HTTP setup mirrors
// the service's main.ts, which the testing module doesn't run.
import { INestApplication, ValidationPipe, ValidationPipeOptions } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { createHmac, randomUUID } from 'crypto';
import { join } from 'path';
import request from 'supertest';
import { bus } from './fake-kafka';

export { bus };

const ROOT = join(__dirname, '..', '..');

export interface ServiceOptions {
    /** The service's root module class. */
    module: any;
    /** Folder under apps/, used to load that service's own dependencies (cookie-parser). */
    service: string;
    /** The ValidationPipe options from the service's main.ts; false if it has none. */
    validation: ValidationPipeOptions | false;
    /** identity-service sets `trust proxy` (it reads the client IP from X-Forwarded-For). */
    trustProxy?: boolean;
}

export interface ServiceUnderTest {
    app: INestApplication;
    http: () => ReturnType<typeof request>;
    get<T = any>(token: any): T;
    close(): Promise<void>;
}

export async function startService(opts: ServiceOptions): Promise<ServiceUnderTest> {
    const moduleRef = await Test.createTestingModule({ imports: [opts.module] }).compile();
    const app = moduleRef.createNestApplication({ logger: ['error', 'warn'] });

    const cookieParser = require(require.resolve('cookie-parser', { paths: [join(ROOT, 'apps', opts.service)] }));
    if (opts.trustProxy) (app as any).set('trust proxy', 1);
    app.use(cookieParser());
    if (opts.validation) app.useGlobalPipes(new ValidationPipe(opts.validation));

    await app.init();
    await bus.waitUntilReady();

    return {
        app,
        http: () => request(app.getHttpServer()),
        get: (token) => app.get(token, { strict: false }),
        close: async () => {
            await app.close();
            bus.reset();
        },
    };
}

export interface TestUser {
    userId: string;
    tenantId: string | null;
    role: 'SUPER_ADMIN' | 'BUSINESS_ADMIN' | 'DISPATCHER' | 'DRIVER';
}

const b64url = (v: object | Buffer) => (Buffer.isBuffer(v) ? v : Buffer.from(JSON.stringify(v))).toString('base64url');

/** An access token exactly like identity-service issues, signed with the test JWT_SECRET. */
export function tokenFor(user: TestUser, overrides: Record<string, unknown> = {}): string {
    const now = Math.floor(Date.now() / 1000);
    const header = b64url({ alg: 'HS256', typ: 'JWT' });
    const payload = b64url({
        sub: user.userId,
        tenantId: user.tenantId,
        role: user.role,
        type: 'access',
        jti: randomUUID(),
        iat: now,
        exp: now + 900,
        ...overrides,
    });
    const signature = createHmac('sha256', process.env.JWT_SECRET!).update(`${header}.${payload}`).digest('base64url');
    return `${header}.${payload}.${signature}`;
}

export const auth = (user: TestUser) => ({ Authorization: `Bearer ${tokenFor(user)}` });

/** A fresh tenant with the usual cast of users. */
export function newTenant() {
    const tenantId = randomUUID();
    return {
        tenantId,
        admin: { userId: randomUUID(), tenantId, role: 'BUSINESS_ADMIN' } as TestUser,
        dispatcher: { userId: randomUUID(), tenantId, role: 'DISPATCHER' } as TestUser,
        driver: () => ({ userId: randomUUID(), tenantId, role: 'DRIVER' }) as TestUser,
    };
}

type FetchHandler = (url: string, init: RequestInit | undefined) => Response | undefined | Promise<Response | undefined>;

/**
 * Answers this service's HTTP calls to other services (IDENTITY_URL, SHIPMENT_URL). Requests the
 * handler doesn't answer (returns undefined) fail loudly, so an unexpected call shows up in the test.
 */
export function stubFetch(handler: FetchHandler) {
    const calls: { url: string; init?: RequestInit }[] = [];
    const spy = jest.spyOn(globalThis, 'fetch').mockImplementation(async (input: any, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
        calls.push({ url, init });
        const res = await handler(url, init);
        if (!res) throw new Error(`Unexpected outbound call in component test: ${init?.method ?? 'GET'} ${url}`);
        return res;
    });
    return { calls, restore: () => spy.mockRestore() };
}

export const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });

/** Polls `probe` until it returns something truthy (for effects that happen on a timer). */
export async function until<T>(probe: () => Promise<T> | T, description: string, timeoutMs = 15_000): Promise<NonNullable<T>> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
        const v = await probe();
        if (v) return v as NonNullable<T>;
        if (Date.now() > deadline) throw new Error(`Timed out waiting for ${description}`);
        await new Promise((r) => setTimeout(r, 100));
    }
}
