// notification-service on its own: real module, real Postgres and Redis (BullMQ), Kafka replaced by
// the in-memory bus, and REAL email delivery into the test stack's Mailpit. Covers which events
// raise dispatcher alerts (exactly once), the alerts API, and the email pipeline including the
// decryption of secrets such as the delivery code.
import { randomUUID } from 'crypto';
import { encryptField } from '@app/common';
import { KAFKA_TOPICS, notificationAad } from '@app/contracts';
import { ServiceUnderTest, auth, bus, newTenant, startService, until } from '../../../test/component/harness';
import { extract, mailsTo, waitForMail } from '../../../test/support/mailpit';
import { NotificationServiceModule } from '../src/notification-service.module';
import { PrismaService } from '../src/prisma/prisma.service';

const { DISPATCH_EVENTS, DRIVER_EVENTS, NOTIFICATION_REQUESTS } = KAFKA_TOPICS;
type Tenant = ReturnType<typeof newTenant>;

describe('notification-service (component)', () => {
    let svc: ServiceUnderTest;
    let prisma: PrismaService;

    beforeAll(async () => {
        svc = await startService({ module: NotificationServiceModule, service: 'notification-service', validation: false });
        prisma = svc.get(PrismaService);
    });
    afterAll(() => svc?.close());

    const alerts = async (t: Tenant, includeAcknowledged = false) =>
        (await svc.http().get(`/alerts${includeAcknowledged ? '?includeAcknowledged=true' : ''}`).set(auth(t.dispatcher)).expect(200)).body as any[];

    describe('dispatcher alerts', () => {
        it('a failed dispatch raises one CRITICAL alert for that tenant only, even if the event is redelivered', async () => {
            const t = newTenant();
            const shipmentId = randomUUID();
            const event = await bus.deliver(DISPATCH_EVENTS, { type: 'DispatchFailed', tenantId: t.tenantId, payload: { shipmentId, reason: 'NO_ELIGIBLE_DRIVER' } });
            await bus.deliver(DISPATCH_EVENTS, event); // same eventId: at-least-once delivery

            const list = await alerts(t);
            expect(list).toHaveLength(1);
            expect(list[0]).toMatchObject({ tenantId: t.tenantId, severity: 'CRITICAL', title: 'No driver available', shipmentId });
            expect(await alerts(newTenant())).toEqual([]);
        });

        it.each([
            ['DriverUnassigned', DISPATCH_EVENTS, { reason: 'BREAKDOWN' }, 'WARNING'],
            ['DriverUnassigned', DISPATCH_EVENTS, { reason: 'TIMEOUT' }, null],
            ['DeliveryFailed', DRIVER_EVENTS, { reasonCode: 'REFUSED' }, 'WARNING'],
            ['DriverAssigned', DISPATCH_EVENTS, { pool: 'PLATFORM' }, 'INFO'],
            ['DriverAssigned', DISPATCH_EVENTS, { pool: 'OWN' }, null],
            ['AssignmentAccepted', DISPATCH_EVENTS, {}, null],
        ])('%s on %s with %j -> %s', async (type, topic, extra, severity) => {
            const t = newTenant();
            const shipmentId = randomUUID();
            await bus.deliver(topic, { type, tenantId: t.tenantId, payload: { shipmentId, driverId: randomUUID(), ...extra } });
            const list = await alerts(t);
            if (severity === null) {
                expect(list).toEqual([]);
            } else {
                expect(list).toHaveLength(1);
                expect(list[0]).toMatchObject({ severity, shipmentId });
            }
        });

        it('acknowledging: per alert or all at once, scoped to the tenant', async () => {
            const t = newTenant();
            for (let i = 0; i < 3; i++) {
                await bus.deliver(DISPATCH_EVENTS, { type: 'DispatchFailed', tenantId: t.tenantId, payload: { shipmentId: randomUUID() } });
            }
            const [first] = await alerts(t);

            const other = newTenant();
            await svc.http().post(`/alerts/${first.id}/acknowledge`).set(auth(other.admin)).expect(404);

            const res = await svc.http().post(`/alerts/${first.id}/acknowledge`).set(auth(t.dispatcher)).expect(201);
            expect(res.body).toEqual({ id: first.id, acknowledged: true });
            await svc.http().post(`/alerts/${first.id}/acknowledge`).set(auth(t.dispatcher)).expect(404);
            expect(await alerts(t)).toHaveLength(2);

            const all = await svc.http().post('/alerts/acknowledge-all').set(auth(t.admin)).expect(201);
            expect(all.body).toEqual({ acknowledged: true, count: 2 });
            expect(await alerts(t)).toEqual([]);
            const history = await alerts(t, true);
            expect(history).toHaveLength(3);
            expect(history.find((a) => a.id === first.id).acknowledgedById).toBe(t.dispatcher.userId);
        });

        it('drivers cannot read alerts', async () => {
            const t = newTenant();
            await svc.http().get('/alerts').set(auth(t.driver())).expect(403);
            await svc.http().get('/alerts').expect(401);
        });
    });

    describe('emails', () => {
        const otpRequest = (t: Tenant, email: string, otp: string, encryptedFor = email) => ({
            type: 'SendNotification',
            tenantId: t.tenantId,
            payload: {
                channel: 'EMAIL',
                template: 'DELIVERY_OTP',
                to: { email, name: 'Ada' },
                data: { shipmentId: randomUUID(), trackingCode: 'LF-00112233AABB', recipientName: 'Ada' },
                secrets: { otp: encryptField(otp, notificationAad('DELIVERY_OTP', encryptedFor)) },
            },
        });
        const log = (dedupeKey: string) => prisma.notificationLog.findUnique({ where: { dedupeKey } });

        it('decrypts the delivery code and emails it; the log records SENT with a masked address', async () => {
            const t = newTenant();
            const email = `otp-${randomUUID().slice(0, 8)}@logiflow.test`;
            const event = await bus.deliver(NOTIFICATION_REQUESTS, otpRequest(t, email, '0427'));

            const mail = await waitForMail(email, /delivery code/i);
            expect(extract(mail, /│\s+(\d{4})\s+│/)).toBe('0427');
            expect(mail.text).toContain('LF-00112233AABB');

            const row = await until(async () => {
                const r = await log(event.eventId!);
                return r?.status === 'SENT' ? r : undefined;
            }, 'the notification log to say SENT');
            expect(row).toMatchObject({ tenantId: t.tenantId, template: 'DELIVERY_OTP', channel: 'EMAIL' });
            expect(row.recipient).not.toBe(email);
        });

        it('sends one email for a redelivered request', async () => {
            const t = newTenant();
            const email = `dup-${randomUUID().slice(0, 8)}@logiflow.test`;
            const event = await bus.deliver(NOTIFICATION_REQUESTS, otpRequest(t, email, '1111'));
            await waitForMail(email, /delivery code/i);
            await bus.deliver(NOTIFICATION_REQUESTS, event);
            await new Promise((r) => setTimeout(r, 3000));
            expect(await mailsTo(email)).toHaveLength(1);
        });

        it('refuses a code encrypted for someone else: nothing is sent, the failure is logged and not retried', async () => {
            const t = newTenant();
            const email = `victim-${randomUUID().slice(0, 8)}@logiflow.test`;
            const event = await bus.deliver(NOTIFICATION_REQUESTS, otpRequest(t, email, '9999', 'someone-else@logiflow.test'));

            const row = await until(async () => {
                const r = await log(event.eventId!);
                return r?.status === 'FAILED' ? r : undefined;
            }, 'the notification log to say FAILED');
            expect(row.attempts).toBe(1);
            await new Promise((r) => setTimeout(r, 2000));
            expect(await mailsTo(email)).toEqual([]);
        });

        it('team invitations carry the accept link with the decrypted token', async () => {
            const t = newTenant();
            const email = `invitee-${randomUUID().slice(0, 8)}@logiflow.test`;
            const token = 'ab'.repeat(32);
            await bus.deliver(NOTIFICATION_REQUESTS, {
                type: 'SendNotification',
                tenantId: t.tenantId,
                payload: {
                    channel: 'EMAIL',
                    template: 'TEAM_INVITATION',
                    to: { email },
                    data: { organizationName: 'Acme Freight', inviterName: 'Boss', role: 'DRIVER', expiresAt: new Date(Date.now() + 3600_000).toISOString() },
                    secrets: { token: encryptField(token, notificationAad('TEAM_INVITATION', email)) },
                },
            });
            const mail = await waitForMail(email, /invited to join Acme Freight/);
            expect(extract(mail, /accept-invite#token=([0-9a-f]{64})/)).toBe(token);
        });

        it('skips malformed requests without blocking the topic', async () => {
            const t = newTenant();
            await bus.deliver(NOTIFICATION_REQUESTS, { type: 'SendNotification', tenantId: t.tenantId, payload: { channel: 'SMS', template: 'X', to: {} } });
            await bus.deliver(NOTIFICATION_REQUESTS, { type: 'SomethingElse', tenantId: t.tenantId, payload: {} });
        });
    });
});
