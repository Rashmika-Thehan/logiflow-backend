// Where the test stack (docker/docker-compose.test.yml) is reachable from the host.
// Host ports are offset from the dev defaults so the stack can run next to a dev setup
// or a locally installed Postgres/Redis.

export const GATEWAY_URL = process.env.TEST_GATEWAY_URL ?? 'http://localhost:13000';
export const MAILPIT_URL = process.env.TEST_MAILPIT_URL ?? 'http://localhost:18025';

// Component tests talk to Postgres/Redis directly.
export const TEST_PG = {
    host: process.env.TEST_PG_HOST ?? 'localhost',
    port: Number(process.env.TEST_PG_PORT ?? 15432),
    user: process.env.TEST_PG_USER ?? 'logiflow_admin',
    password: process.env.TEST_PG_PASSWORD ?? 'password123',
};
export const pgUrl = (database: string) =>
    `postgresql://${TEST_PG.user}:${TEST_PG.password}@${TEST_PG.host}:${TEST_PG.port}/${database}?schema=public`;

export const TEST_REDIS = {
    host: process.env.TEST_REDIS_HOST ?? 'localhost',
    port: Number(process.env.TEST_REDIS_PORT ?? 16379),
};
