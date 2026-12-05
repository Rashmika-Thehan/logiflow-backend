// Runs once before the component suite:
//   1. generates each service's Prisma client for this machine (the committed clients only carry a
//      Windows engine and can be older than the schema);
//   2. brings every service's "_ct" database up to date with `prisma migrate deploy`.
// Nothing is wiped: every test creates its own tenants, users and emails, so data left by earlier
// runs can't affect it. `pnpm test:stack:down` throws all test data away (it lives on tmpfs).
// Needs the test stack's infrastructure: `pnpm test:stack:up --infra-only` (it creates the databases).
import { execFileSync } from 'child_process';
import { connect } from 'net';
import { join } from 'path';
import { TEST_PG, pgUrl } from '../support/env';

const ROOT = join(__dirname, '..', '..');
const PRISMA = join(ROOT, 'node_modules', '.bin', 'prisma');
const SERVICES = ['identity', 'shipment', 'dispatch', 'driver', 'notification'];

const reachable = (port: number, host: string) =>
    new Promise<boolean>((resolve) => {
        const socket = connect({ port, host }, () => {
            socket.end();
            resolve(true);
        });
        socket.on('error', () => resolve(false));
    });

export default async function globalSetup() {
    const redisPort = Number(process.env.TEST_COMPONENT_REDIS_PORT ?? 16380);
    if (!(await reachable(TEST_PG.port, TEST_PG.host)) || !(await reachable(redisPort, 'localhost'))) {
        throw new Error(
            `Postgres (${TEST_PG.host}:${TEST_PG.port}) or Redis (localhost:${redisPort}) is not reachable.\n` +
                'Start the test infrastructure first:\n\n    pnpm test:stack:up --infra-only\n',
        );
    }

    for (const s of SERVICES) {
        const schema = join(ROOT, 'apps', `${s}-service`, 'prisma', 'schema.prisma');
        const env = { ...process.env, [`${s.toUpperCase()}_DATABASE_URL`]: pgUrl(`logiflow_${s}_ct`) };
        for (const args of [
            ['generate', '--schema', schema],
            ['migrate', 'deploy', '--schema', schema],
        ]) {
            try {
                execFileSync(PRISMA, args, { cwd: ROOT, env, stdio: 'pipe' });
            } catch (err: any) {
                throw new Error(`prisma ${args[0]} for ${s}-service failed:\n${err.stdout ?? ''}${err.stderr ?? err.message}`);
            }
        }
    }
}
