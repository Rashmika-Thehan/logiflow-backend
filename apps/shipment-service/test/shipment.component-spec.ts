// shipment-service on its own: real module, real Postgres/Redis, Kafka replaced by the in-memory bus,
// identity-service answered by a stubbed fetch. Covers the shipment state machine as driven by other
// services' events, the delivery code (OTP) and the HTTP rules around them.
import { randomUUID } from 'crypto';
import { decryptField } from '@app/common';
import { KAFKA_TOPICS, notificationAad } from '@app/contracts';
import { ServiceUnderTest, TestUser, auth, bus, json, newTenant, startService, stubFetch } from '../../../test/component/harness';
import { ShipmentServiceModule } from '../src/shipment-service.module';

const { DISPATCH_EVENTS, DRIVER_EVENTS, SHIPMENT_EVENTS, NOTIFICATION_REQUESTS } = KAFKA_TOPICS;

describe('shipment-service (component)', () => {
    let svc: ServiceUnderTest;
    let fetchStub: ReturnType<typeof stubFetch>;
    const t = newTenant();
    const driver = t.driver();
    const branch = { id: randomUUID(), tenantId: t.tenantId, name: 'Main', address: '1 Harbour Rd', latitude: 6.9271, longitude: 79.8612 };
    const branchWithoutCoords = { ...branch, id: randomUUID(), latitude: null, longitude: null };

    beforeAll(async () => {
        // identity-service's GET /branches/:id, as seen by this tenant.
        fetchStub = stubFetch((url) => {
            const id = url.match(/\/branches\/([^/?]+)$/)?.[1];
            if (!id) return undefined;
            const found = [branch, branchWithoutCoords].find((b) => b.id === id);
            return found ? json(200, found) : json(404, { message: 'Branch not found' });
        });
        svc = await startService({
            module: ShipmentServiceModule,
            service: 'shipment-service',
            validation: { whitelist: true, transform: true, transformOptions: { enableImplicitConversion: true } },
        });
    });
    afterAll(async () => {
        await svc?.close();
        fetchStub?.restore();
    });

    const create = (overrides: Record<string, unknown> = {}, user: TestUser = t.admin) =>
        svc
            .http()
            .post('/shipments')
            .set(auth(user))
            .send({
                pickupBranchId: branch.id,
                recipientName: 'Ada Recipient',
                recipientPhone: '+94 71 555 0101',
                recipientAddress: '42 Galle Road',
                recipientLat: 6.9,
                recipientLng: 79.85,
                recipientEmail: `ada-${randomUUID().slice(0, 8)}@logiflow.test`,
                weightKg: 4,
                lengthCm: 10,
                widthCm: 10,
                heightCm: 10,
                ...overrides,
            });

    const get = async (id: string) => (await svc.http().get(`/shipments/${id}`).set(auth(t.admin)).expect(200)).body;
    const fromDispatch = (type: string, payload: object) => bus.deliver(DISPATCH_EVENTS, { type, tenantId: t.tenantId, payload });
    const fromDriver = (type: string, payload: object) => bus.deliver(DRIVER_EVENTS, { type, tenantId: t.tenantId, payload });

    /** Creates a shipment and drives it to `status` through the same events the real services send. */
    async function shipmentAt(status: 'DISPATCHING' | 'ASSIGNED' | 'PICKED_UP' | 'IN_TRANSIT') {
        const s = (await create().expect(201)).body;
        await fromDispatch('DriverAssigned', { shipmentId: s.id, driverId: driver.userId, assignmentId: randomUUID() });
        if (status !== 'DISPATCHING') await fromDispatch('AssignmentAccepted', { shipmentId: s.id, driverId: driver.userId });
        if (status === 'PICKED_UP' || status === 'IN_TRANSIT') await fromDriver('PackageCollected', { shipmentId: s.id, driverId: driver.userId });
        if (status === 'IN_TRANSIT') await fromDriver('DeliveryStarted', { shipmentId: s.id, driverId: driver.userId });
        expect((await get(s.id)).status).toBe(status);
        return s;
    }

    describe('creating a shipment', () => {
        it('stores it PENDING with a tracking code and a 4-digit OTP, and publishes ShipmentCreated with the branch', async () => {
            const res = await create().expect(201);
            expect(res.body).toMatchObject({ status: 'PENDING', tenantId: t.tenantId, otpAttempts: 0, assignedDriverId: null });
            expect(res.body.trackingCode).toMatch(/^LF-[0-9A-F]{12}$/);
            expect(res.body.deliveryOtp).toMatch(/^\d{4}$/);

            const event = await bus.waitFor(SHIPMENT_EVENTS, 'ShipmentCreated', (p) => p.shipmentId === res.body.id);
            expect(event.key).toBe(t.tenantId);
            expect(event.envelope.tenantId).toBe(t.tenantId);
            expect(event.envelope.payload).toMatchObject({
                trackingCode: res.body.trackingCode,
                weightKg: 4,
                pickupBranch: { id: branch.id, latitude: branch.latitude, longitude: branch.longitude },
            });
            // Recipient contact details and the OTP never leave the service in this event.
            expect(JSON.stringify(event.envelope.payload)).not.toMatch(/Ada Recipient|555 0101|deliveryOtp/);
        });

        it('asks identity about the branch with the caller credentials', async () => {
            await create().expect(201);
            const call = fetchStub.calls.at(-1)!;
            expect(call.url).toBe(`http://identity.component.test/branches/${branch.id}`);
            expect(new Headers(call.init?.headers).get('authorization')).toMatch(/^Bearer /);
        });

        it.each([
            ['no pickup branch', { pickupBranchId: undefined }, 400, /select a pickup branch/i],
            ['a branch of another organization', { pickupBranchId: randomUUID() }, 400, /does not belong/i],
            ['a branch without coordinates', { pickupBranchId: branchWithoutCoords.id }, 400, /latitude and longitude/i],
            ['a negative weight', { weightKg: -1 }, 400, /weightKg/],
            ['a bad email', { recipientEmail: 'not-an-email' }, 400, /recipientEmail/],
        ])('rejects %s', async (_name, overrides, status, message) => {
            const res = await create(overrides).expect(status);
            expect(JSON.stringify(res.body.message)).toMatch(message);
        });

        it('only lets a business admin create shipments', async () => {
            await create({}, t.dispatcher).expect(403);
            await create({}, driver).expect(403);
            await svc.http().post('/shipments').send({}).expect(401);
        });
    });

    describe('status driven by events from dispatch and driver services', () => {
        it('goes PENDING -> DISPATCHING -> ASSIGNED -> PICKED_UP -> IN_TRANSIT, publishing each change', async () => {
            const s = await shipmentAt('IN_TRANSIT');
            const after = await get(s.id);
            expect(after.assignedDriverId).toBe(driver.userId);

            for (const [from, to] of [
                ['PENDING', 'DISPATCHING'],
                ['DISPATCHING', 'ASSIGNED'],
                ['ASSIGNED', 'PICKED_UP'],
                ['PICKED_UP', 'IN_TRANSIT'],
            ]) {
                await bus.waitFor(SHIPMENT_EVENTS, 'ShipmentStatusChanged', (p) => p.shipmentId === s.id && p.from === from && p.to === to);
            }
        });

        it('ignores replayed and out-of-order events (never moves backwards)', async () => {
            const s = await shipmentAt('PICKED_UP');
            await fromDispatch('DriverAssigned', { shipmentId: s.id, driverId: driver.userId });
            await fromDispatch('AssignmentAccepted', { shipmentId: s.id, driverId: t.driver().userId });
            await fromDriver('PackageCollected', { shipmentId: s.id, driverId: driver.userId });
            const after = await get(s.id);
            expect(after.status).toBe('PICKED_UP');
            expect(after.assignedDriverId).toBe(driver.userId);
        });

        it('ignores events stamped with another tenant', async () => {
            const s = (await create().expect(201)).body;
            await bus.deliver(DISPATCH_EVENTS, { type: 'DriverAssigned', tenantId: randomUUID(), payload: { shipmentId: s.id } });
            expect((await get(s.id)).status).toBe('PENDING');
        });

        it('goes back to DISPATCHING and forgets the driver when an accepted driver is unassigned', async () => {
            const s = await shipmentAt('ASSIGNED');
            await fromDispatch('DriverUnassigned', { shipmentId: s.id, driverId: driver.userId, reason: 'BREAKDOWN' });
            const after = await get(s.id);
            expect(after).toMatchObject({ status: 'DISPATCHING', assignedDriverId: null });
        });

        it('becomes FAILED when dispatch gives up, but not once a driver has it', async () => {
            const waiting = (await create().expect(201)).body;
            await fromDispatch('DispatchFailed', { shipmentId: waiting.id, reason: 'NO_ELIGIBLE_DRIVER' });
            expect((await get(waiting.id)).status).toBe('FAILED');
            await bus.waitFor(SHIPMENT_EVENTS, 'ShipmentStatusChanged', (p) => p.shipmentId === waiting.id && p.to === 'FAILED');

            const picked = await shipmentAt('PICKED_UP');
            await fromDispatch('DispatchFailed', { shipmentId: picked.id, reason: 'NO_ELIGIBLE_DRIVER' });
            expect((await get(picked.id)).status).toBe('PICKED_UP');
        });

        it('becomes FAILED when the driver reports a failed delivery', async () => {
            const s = await shipmentAt('IN_TRANSIT');
            await fromDriver('DeliveryFailed', { shipmentId: s.id, driverId: driver.userId, reasonCode: 'REFUSED' });
            expect((await get(s.id)).status).toBe('FAILED');
        });
    });

    describe('delivery code (OTP)', () => {
        it('emails the code once, encrypted for that recipient only, when the shipment goes IN_TRANSIT', async () => {
            const s = await shipmentAt('IN_TRANSIT');
            const req = await bus.waitFor(NOTIFICATION_REQUESTS, 'SendNotification', (p) => p.data?.shipmentId === s.id);
            const p = req.envelope.payload;
            expect(p).toMatchObject({ channel: 'EMAIL', template: 'DELIVERY_OTP', to: { email: s.recipientEmail } });
            expect(p.secrets.otp).not.toContain(s.deliveryOtp);
            expect(decryptField(p.secrets.otp, notificationAad('DELIVERY_OTP', s.recipientEmail))).toBe(s.deliveryOtp);
            expect(() => decryptField(p.secrets.otp, notificationAad('DELIVERY_OTP', 'someone-else@logiflow.test'))).toThrow();

            await fromDriver('DeliveryStarted', { shipmentId: s.id, driverId: driver.userId }); // replay
            await new Promise((r) => setTimeout(r, 2500)); // one more outbox poll
            expect(bus.published(NOTIFICATION_REQUESTS).filter((m) => m.envelope.payload.data?.shipmentId === s.id)).toHaveLength(1);
        });

        it('the assigned driver confirms with the right code: DELIVERED, plus a receipt email', async () => {
            const s = await shipmentAt('IN_TRANSIT');
            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(driver)).send({ otp: s.deliveryOtp }).expect(201, { success: true });
            expect((await get(s.id)).status).toBe('DELIVERED');
            await bus.waitFor(NOTIFICATION_REQUESTS, 'SendNotification', (p) => p.template === 'DELIVERY_RECEIPT' && p.to.email === s.recipientEmail);
        });

        it('rejects a wrong code, and locks after 5 attempts until an admin reissues the code', async () => {
            const s = await shipmentAt('IN_TRANSIT');
            const wrong = s.deliveryOtp === '0000' ? '1111' : '0000';
            for (let i = 0; i < 5; i++) {
                const res = await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(driver)).send({ otp: wrong }).expect(400);
                expect(res.body.message).toMatch(/incorrect delivery code/i);
            }
            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(driver)).send({ otp: s.deliveryOtp }).expect(429);

            const reissue = await svc.http().post(`/shipments/${s.id}/reissue-otp`).set(auth(t.dispatcher)).expect(201);
            expect(reissue.body).toEqual({ reissued: true, emailQueued: true });
            const fresh = await get(s.id);
            expect(fresh.otpAttempts).toBe(0);
            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(driver)).send({ otp: fresh.deliveryOtp }).expect(201);
        });

        it('only the assigned driver, only while IN_TRANSIT, only 4 digits', async () => {
            const s = await shipmentAt('PICKED_UP');
            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(driver)).send({ otp: s.deliveryOtp }).expect(400);
            await fromDriver('DeliveryStarted', { shipmentId: s.id, driverId: driver.userId });

            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(t.driver())).send({ otp: s.deliveryOtp }).expect(404);
            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(t.admin)).send({ otp: s.deliveryOtp }).expect(403);
            await svc.http().post(`/shipments/${s.id}/verify-delivery`).set(auth(driver)).send({ otp: '12' }).expect(400);
            expect((await get(s.id)).status).toBe('IN_TRANSIT');
        });
    });

    describe('reads', () => {
        it('the driver view hides the recipient until pickup and never shows the OTP or email', async () => {
            const s = await shipmentAt('ASSIGNED');
            const before = (await svc.http().get(`/shipments/${s.id}/driver-view`).set(auth(driver)).expect(200)).body;
            expect(before).toMatchObject({ recipientDetailsReleased: false, approxDestLat: 6.9, approxDestLng: 79.85 });
            expect(before).not.toHaveProperty('recipientPhone');

            await fromDriver('PackageCollected', { shipmentId: s.id, driverId: driver.userId });
            const after = (await svc.http().get(`/shipments/${s.id}/driver-view`).set(auth(driver)).expect(200)).body;
            expect(after).toMatchObject({ recipientDetailsReleased: true, recipientPhone: '+94 71 555 0101' });
            expect(after).not.toHaveProperty('deliveryOtp');
            expect(after).not.toHaveProperty('recipientEmail');

            await svc.http().get(`/shipments/${s.id}/driver-view`).set(auth(t.driver())).expect(404);
        });

        it('public tracking shows only the status fields', async () => {
            const s = (await create().expect(201)).body;
            const res = await svc.http().get(`/shipments/track/${s.trackingCode}`).expect(200);
            expect(Object.keys(res.body).sort()).toEqual(
                ['createdAt', 'deliveryWindowEnd', 'deliveryWindowStart', 'priority', 'status', 'trackingCode'].sort(),
            );
            await svc.http().get('/shipments/track/LF-000000000000').expect(404);
        });

        it("another tenant's admin can neither read nor change the shipment", async () => {
            const s = (await create().expect(201)).body;
            const other = newTenant();
            await svc.http().get(`/shipments/${s.id}`).set(auth(other.admin)).expect(404);
            await svc.http().post(`/shipments/${s.id}/cancel`).set(auth(other.admin)).expect(404);
            const list = (await svc.http().get('/shipments').set(auth(other.admin)).expect(200)).body;
            expect(list.total).toBe(0);
        });
    });

    describe('cancel and retry', () => {
        it('cancels before pickup and publishes it; refuses once picked up', async () => {
            const s = await shipmentAt('ASSIGNED');
            const res = await svc.http().post(`/shipments/${s.id}/cancel`).set(auth(t.dispatcher)).expect(201);
            expect(res.body.status).toBe('CANCELLED');
            await bus.waitFor(SHIPMENT_EVENTS, 'ShipmentStatusChanged', (p) => p.shipmentId === s.id && p.to === 'CANCELLED');

            const picked = await shipmentAt('PICKED_UP');
            const refused = await svc.http().post(`/shipments/${picked.id}/cancel`).set(auth(t.admin)).expect(400);
            expect(refused.body.message).toMatch(/already PICKED_UP/);
        });

        it('retries only a FAILED shipment, re-publishing it for dispatch', async () => {
            const s = (await create().expect(201)).body;
            await svc.http().post(`/shipments/${s.id}/retry`).set(auth(t.admin)).expect(400);

            await fromDispatch('DispatchFailed', { shipmentId: s.id, reason: 'NO_ELIGIBLE_DRIVER' });
            const res = await svc.http().post(`/shipments/${s.id}/retry`).set(auth(t.admin)).expect(201);
            expect(res.body).toMatchObject({ status: 'DISPATCHING', assignedDriverId: null });
            await bus.waitFor(SHIPMENT_EVENTS, 'ShipmentCreated', (p) => p.shipmentId === s.id && p.isRetry === true);
        });
    });
});
