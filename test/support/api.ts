// A small HTTP client for the API gateway, acting as one user.
//
// Each client gets its own made-up client IP (sent as X-Forwarded-For; the test stack runs the
// gateway with TRUST_PROXY_HOPS=1). The gateway's and identity's per-IP rate limits and the login
// lockout therefore count each simulated user separately, as they would in production.
// No Origin header is sent: the gateway rejects writes from origins outside FRONTEND_URL.
import { randomInt } from 'crypto';
import { GATEWAY_URL } from './env';

export interface ApiResponse<T = any> {
    status: number;
    body: T;
}

export class ApiError extends Error {
    constructor(
        readonly method: string,
        readonly path: string,
        readonly status: number,
        readonly body: any,
    ) {
        super(`${method} ${path} -> ${status}: ${JSON.stringify(body)}`);
    }
}

let ipCounter = 0;
const nextIp = () => {
    ipCounter += 1;
    return `10.${randomInt(0, 255)}.${Math.floor(ipCounter / 250) % 250}.${(ipCounter % 250) + 1}`;
};

export class Api {
    readonly ip = nextIp();
    accessToken?: string;
    refreshToken?: string;

    constructor(readonly label = 'anonymous') {}

    async request<T = any>(method: string, path: string, body?: unknown): Promise<ApiResponse<T>> {
        const headers: Record<string, string> = { 'X-Forwarded-For': this.ip };
        if (this.accessToken) headers.Authorization = `Bearer ${this.accessToken}`;
        if (body !== undefined) headers['Content-Type'] = 'application/json';
        const res = await fetch(`${GATEWAY_URL}/api/v1${path}`, {
            method,
            headers,
            body: body === undefined ? undefined : JSON.stringify(body),
        });
        const text = await res.text();
        let parsed: any = text;
        try {
            parsed = text ? JSON.parse(text) : undefined;
        } catch {
            /* not JSON */
        }
        return { status: res.status, body: parsed };
    }

    /** Like request(), but throws unless the response is 2xx; returns the body. */
    async ok<T = any>(method: string, path: string, body?: unknown): Promise<T> {
        const res = await this.request<T>(method, path, body);
        if (res.status < 200 || res.status >= 300) throw new ApiError(method, path, res.status, res.body);
        return res.body;
    }

    get<T = any>(path: string) {
        return this.ok<T>('GET', path);
    }
    post<T = any>(path: string, body: unknown = {}) {
        return this.ok<T>('POST', path, body);
    }
    patch<T = any>(path: string, body: unknown = {}) {
        return this.ok<T>('PATCH', path, body);
    }
    put<T = any>(path: string, body: unknown = {}) {
        return this.ok<T>('PUT', path, body);
    }

    async login(email: string, password: string) {
        const res = await this.post('/auth/login', { email, password });
        this.accessToken = res.accessToken;
        this.refreshToken = res.refreshToken;
        return res;
    }
}
