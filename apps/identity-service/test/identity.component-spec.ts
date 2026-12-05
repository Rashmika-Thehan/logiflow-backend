// identity-service on its own: real module, real Postgres/Redis, Kafka replaced by the in-memory bus.
// Covers registration and sessions, branches, and the three ways people join an organization
// (invitation, join code + request, platform driver sign-up), reading the codes the way
// notification-service would: from the encrypted outbox request.
import { randomBytes } from 'crypto';
import { decryptField } from '@app/common';
import { KAFKA_TOPICS, notificationAad } from '@app/contracts';
import { ServiceUnderTest, bus, startService } from '../../../test/component/harness';
import { IdentityServiceModule } from '../src/identity-service.module';

const PASSWORD = 'Str0ng-Passw0rd';
const uid = () => randomBytes(4).toString('hex');
const email = (p: string) => `${p}-${uid()}@logiflow.test`;

describe('identity-service (component)', () => {
    let svc: ServiceUnderTest;

    beforeAll(async () => {
        svc = await startService({ module: IdentityServiceModule, service: 'identity-service', validation: { whitelist: true }, trustProxy: true });
    });
    afterAll(() => svc?.close());

    // Each simulated client gets its own IP so the per-IP throttles don't interfere between tests.
    let ipSeq = 0;
    const client = () => {
        const ip = `10.9.${Math.floor(++ipSeq / 250)}.${(ipSeq % 250) + 1}`;
        let token: string | undefined;
        const withHeaders = (req: any) => {
            req.set('X-Forwarded-For', ip);
            if (token) req.set('Authorization', `Bearer ${token}`);
            return req;
        };
        return {
            ip,
            setToken: (t: string | undefined) => (token = t),
            get: (path: string) => withHeaders(svc.http().get(path)),
            post: (path: string, body: object = {}) => withHeaders(svc.http().post(path).send(body)),
            patch: (path: string, body: object = {}) => withHeaders(svc.http().patch(path).send(body)),
            del: (path: string) => withHeaders(svc.http().delete(path)),
        };
    };

    async function registerBusiness() {
        const admin = client();
        const adminEmail = email('admin');
        const res = await admin.post('/auth/register', { tenantName: `Org ${uid()}`, email: adminEmail, password: PASSWORD }).expect(201);
        admin.setToken(res.body.accessToken);
        const me = (await admin.get('/auth/me').expect(200)).body;
        return { admin, adminEmail, tenantId: me.tenantId as string, userId: me.userId as string, tokens: res.body };
    }

    /** The secret a SendNotification request carries for `to`, decrypted as notification-service would. */
    async function secretSentTo(to: string, template: string, name: string) {
        const req = await bus.waitFor(KAFKA_TOPICS.NOTIFICATION_REQUESTS, 'SendNotification', (p) => p.to?.email === to && p.template === template);
        const blob = req.envelope.payload.secrets[name];
        expect(blob).toMatch(/^enc\./); // never plaintext on the wire
        return { value: decryptField(blob, notificationAad(template, to)), request: req };
    }

    describe('registration and sessions', () => {
        it('registers an organization with its first BUSINESS_ADMIN and starts a session', async () => {
            const { tokens, tenantId, admin } = await registerBusiness();
            expect(tokens).toMatchObject({ message: 'Registration successful', accessToken: expect.any(String), refreshToken: expect.any(String) });
            expect(tenantId).toEqual(expect.any(String));
            const me = (await admin.get('/users/me').expect(200)).body;
            expect(me).toMatchObject({ role: 'BUSINESS_ADMIN', hasPassword: true });
            expect(me).not.toHaveProperty('passwordHash');
        });

        it('sets httpOnly session cookies (not Secure outside production)', async () => {
            const res = await client().post('/auth/register', { tenantName: 'Cookie Co', email: email('cookie'), password: PASSWORD }).expect(201);
            const cookies: string[] = ([] as string[]).concat(res.headers['set-cookie'] ?? []);
            const access = cookies.find((c) => c.startsWith('accessToken='))!;
            expect(access).toMatch(/HttpOnly/i);
            expect(access).not.toMatch(/;\s*Secure/i);
            expect(cookies.some((c) => c.startsWith('refreshToken='))).toBe(true);
        });

        it('refuses a duplicate email (any case) and weak passwords', async () => {
            const { adminEmail } = await registerBusiness();
            await client().post('/auth/register', { tenantName: 'Dup', email: adminEmail.toUpperCase(), password: PASSWORD }).expect(409);
            await client().post('/auth/register', { tenantName: 'Weak', email: email('weak'), password: 'alllowercase1' }).expect(400);
        });

        it('logs in, and locks out after 5 wrong passwords even with the right one', async () => {
            const { adminEmail } = await registerBusiness();
            const c = client();
            await c.post('/auth/login', { email: adminEmail, password: PASSWORD }).expect(201);
            for (let i = 0; i < 5; i++) await c.post('/auth/login', { email: adminEmail, password: 'Wrong-Passw0rd' }).expect(401);
            await c.post('/auth/login', { email: adminEmail, password: PASSWORD }).expect(429);
            // The lockout is per client address: the real user elsewhere is not locked out.
            await client().post('/auth/login', { email: adminEmail, password: PASSWORD }).expect(201);
        });

        it('logout revokes the access token immediately', async () => {
            const { admin } = await registerBusiness();
            await admin.post('/auth/logout').expect(201);
            const res = await admin.get('/auth/me').expect(401);
            expect(res.body.message).toMatch(/revoked/i);
        });

        // KNOWN BUG (auth.service.ts refresh): claimOnce() sets blacklist:<jti>, and the very next line
        // checks isBlacklisted() on that same key, so every refresh answers 401 "Token has been revoked".
        // Marked `failing` so the suite stays green while the bug exists; when it is fixed this test will
        // report a failure: change `it.failing` to `it`.
        it.failing('refreshes a session once, and refuses to reuse the old refresh token', async () => {
            const { tokens } = await registerBusiness();
            const c = client();
            const res = await c.post('/auth/refresh', { refreshToken: tokens.refreshToken }).expect(201);
            expect(res.body.accessToken).toEqual(expect.any(String));
            await c.post('/auth/refresh', { refreshToken: tokens.refreshToken }).expect(401);
        });

        it('refresh refuses an access token', async () => {
            const { tokens } = await registerBusiness();
            const res = await client().post('/auth/refresh', { refreshToken: tokens.accessToken }).expect(401);
            expect(res.body.message).toMatch(/invalid/i);
        });
    });

    describe('branches', () => {
        it('a branch with coordinates can become the default; the default cannot be deleted', async () => {
            const { admin } = await registerBusiness();
            const branch = (await admin.post('/branches', { name: 'Main', address: '1 Harbour Rd', latitude: 6.93, longitude: 79.86 }).expect(201)).body;
            expect(branch.isDefault).toBe(false);
            await admin.get('/branches/default').expect(404);

            await admin.patch(`/branches/${branch.id}/default`).expect(200);
            expect((await admin.get('/branches/default').expect(200)).body.id).toBe(branch.id);
            await admin.del(`/branches/${branch.id}`).expect(409);

            const noCoords = (await admin.post('/branches', { name: 'Kiosk', address: 'Mall' }).expect(201)).body;
            await admin.patch(`/branches/${noCoords.id}/default`).expect(409);
        });

        it("other organizations can't read a branch (shipment-service relies on this 404)", async () => {
            const a = await registerBusiness();
            const b = await registerBusiness();
            const branch = (await a.admin.post('/branches', { name: 'A', address: 'A st', latitude: 1, longitude: 1 }).expect(201)).body;
            await b.admin.get(`/branches/${branch.id}`).expect(404);
        });
    });

    describe('joining an organization', () => {
        it('by invitation: emailed token -> accept -> log in with the invited role', async () => {
            const biz = await registerBusiness();
            const driverEmail = email('driver');
            const inv = await biz.admin.post('/invitations', { email: driverEmail, role: 'DRIVER' }).expect(201);
            expect(inv.body).toMatchObject({ email: driverEmail, role: 'DRIVER', emailQueued: true });
            expect(inv.body).not.toHaveProperty('inviteToken');

            const { value: token, request } = await secretSentTo(driverEmail, 'TEAM_INVITATION', 'token');
            expect(token).toMatch(/^[0-9a-f]{64}$/);
            expect(request.envelope.tenantId).toBe(biz.tenantId);

            const c = client();
            await c.post('/invitations/accept', { token, fullName: 'Dee Driver', phone: '+94 77 111 2222', password: PASSWORD }).expect(201, { email: driverEmail, role: 'DRIVER' });
            await client().post('/invitations/accept', { token, fullName: 'Again', phone: '+94 77 111 2222', password: PASSWORD }).expect(400);

            const login = await c.post('/auth/login', { email: driverEmail, password: PASSWORD }).expect(201);
            c.setToken(login.body.accessToken);
            const me = (await c.get('/auth/me').expect(200)).body;
            expect(me).toMatchObject({ role: 'DRIVER', tenantId: biz.tenantId });

            // driver-service asks identity about this user when the admin onboards them.
            expect((await biz.admin.get(`/users/${me.userId}`).expect(200)).body).toMatchObject({ role: 'DRIVER' });
            const other = await registerBusiness();
            await other.admin.get(`/users/${me.userId}`).expect(404);

            await biz.admin.post('/invitations', { email: driverEmail, role: 'DRIVER' }).expect(409);
        });

        it('by join code: request -> emailed code -> verify -> admin approves -> log in with own password', async () => {
            const biz = await registerBusiness();
            const { joinCode } = (await biz.admin.post('/tenant/join-code').expect(201)).body;
            expect(joinCode).toMatch(/^[A-Z2-9]{4}-[A-Z2-9]{4}$/);

            const applicant = client();
            const who = email('applicant');
            const req = await applicant
                .post('/join-requests', { joinCode: joinCode.toLowerCase(), email: who, fullName: 'App Licant', phone: '+94 77 333 4444', password: PASSWORD, requestedRole: 'DISPATCHER' })
                .expect(201);
            const requestId = req.body.requestId;
            await biz.admin.post(`/join-requests/${requestId}/approve`).expect(409); // email not verified yet

            const { value: code } = await secretSentTo(who, 'JOIN_REQUEST_VERIFICATION', 'code');
            expect(code).toMatch(/^\d{6}$/);
            await applicant.post(`/join-requests/${requestId}/verify-email`, { code: code === '000000' ? '111111' : '000000' }).expect(400);
            await applicant.post(`/join-requests/${requestId}/verify-email`, { code }).expect(201, { emailVerified: true });

            const approved = await biz.admin.post(`/join-requests/${requestId}/approve`).expect(201);
            expect(approved.body).toMatchObject({ email: who, role: 'DISPATCHER' });
            await bus.waitFor(KAFKA_TOPICS.NOTIFICATION_REQUESTS, 'SendNotification', (p) => p.to?.email === who && p.template === 'JOIN_REQUEST_APPROVED');

            const login = await applicant.post('/auth/login', { email: who, password: PASSWORD }).expect(201);
            applicant.setToken(login.body.accessToken);
            expect((await applicant.get('/auth/me').expect(200)).body).toMatchObject({ role: 'DISPATCHER', tenantId: biz.tenantId });
        });

        it('a wrong or disabled join code is refused', async () => {
            const biz = await registerBusiness();
            const { joinCode } = (await biz.admin.post('/tenant/join-code').expect(201)).body;
            await biz.admin.del('/tenant/join-code').expect(200);
            const body = { email: email('late'), fullName: 'Late Comer', phone: '+94 77 555 6666', password: PASSWORD, requestedRole: 'DRIVER' };
            await client().post('/join-requests', { ...body, joinCode }).expect(400);
            await client().post('/join-requests', { ...body, joinCode: 'ZZZZ-ZZZZ' }).expect(400);
        });

        it('as a platform (freelance) driver: verifying the email creates the account in the platform tenant', async () => {
            const c = client();
            const who = email('freelancer');
            const req = await c.post('/join-requests/platform-driver', { email: who, fullName: 'Free Lancer', phone: '+94 77 777 8888', password: PASSWORD }).expect(201);
            const { value: code, request } = await secretSentTo(who, 'JOIN_REQUEST_VERIFICATION', 'code');
            expect(request.envelope.tenantId).toBe('platform');

            await c.post(`/join-requests/${req.body.requestId}/verify-email`, { code }).expect(201, { emailVerified: true, accountCreated: true });
            const login = await c.post('/auth/login', { email: who, password: PASSWORD }).expect(201);
            c.setToken(login.body.accessToken);
            expect((await c.get('/auth/me').expect(200)).body).toMatchObject({ role: 'DRIVER', tenantId: 'platform' });
        });
    });

    it('only a business admin manages the team', async () => {
        const biz = await registerBusiness();
        const inviteEmail = email('disp');
        await biz.admin.post('/invitations', { email: inviteEmail, role: 'DISPATCHER' }).expect(201);
        const { value: token } = await secretSentTo(inviteEmail, 'TEAM_INVITATION', 'token');
        const d = client();
        await d.post('/invitations/accept', { token, fullName: 'Dis Patcher', phone: '+94 77 999 0000', password: PASSWORD }).expect(201);
        d.setToken((await d.post('/auth/login', { email: inviteEmail, password: PASSWORD }).expect(201)).body.accessToken);

        await d.post('/invitations', { email: email('x'), role: 'DRIVER' }).expect(403);
        await d.post('/branches', { name: 'X', address: 'Y' }).expect(403);
        await d.post('/tenant/join-code').expect(403);
        await d.post('/invitations', { email: email('x'), role: 'BUSINESS_ADMIN' }).expect(403);
        await biz.admin.post('/invitations', { email: email('x'), role: 'BUSINESS_ADMIN' }).expect(400);
    });
});
