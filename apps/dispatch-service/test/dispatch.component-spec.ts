// dispatch-service on its own: real module, real Postgres/Redis, Kafka replaced by the in-memory bus.
// The test plays driver-service (driver status, accept, drop) and shipment-service (created,
// status changes) and checks what dispatch decides and publishes. Offers expire after 3s here.
import { randomUUID } from 'crypto';
import { KAFKA_TOPICS } from '@app/contracts';
import { ServiceUnderTest, auth, bus, newTenant, startService, until } from '../../../test/component/harness';
import { DispatchServiceModule } from '../src/dispatch-service.module';

const { DISPATCH_EVENTS, DRIVER_EVENTS, SHIPMENT_EVENTS } = KAFKA_TOPICS;
const BRANCH = { id: randomUUID(), name: 'Main', address: '1 Harbour Rd', latitude: 6.9271, longitude: 79.8612 };

type Tenant = ReturnType<typeof newTenant>;

describe('dispatch-service (component)', () => {
    let svc: ServiceUnderTest;

    beforeAll(async () => {
        svc = await startService({
            module: DispatchServiceModule,
            service: 'dispatch-service',
            validation: { whitelist: true, transform: true, transformOptions: { enableImplicitConversion: true } },
        });
    });
    afterAll(() => svc?.close());

    /** driver-service reporting a driver's status, as it does on every shift / vehicle / location change. */
    async function driverStatus(t: Tenant, driverId: string, status: string, opts: { lat?: number; lng?: number; maxWeightKg?: number } = {}) {
        const { lat = BRANCH.latitude + 0.01, lng = BRANCH.longitude + 0.01, maxWeightKg = 500 } = opts;
        await bus.deliver(DRIVER_EVENTS, { type: 'DriverStatusChanged', tenantId: t.tenantId, payload: { driverId, status, lat, lng, maxWeightKg } });
    }
    async function onlineDriver(t: Tenant, opts: { lat?: number; lng?: number; maxWeightKg?: number } = {}) {
        const driverId = randomUUID();
        await driverStatus(t, driverId, 'AVAILABLE', opts);
        return driverId;
    }

    /** shipment-service announcing a new shipment. */
    async function shipmentCreated(t: Tenant, overrides: Record<string, unknown> = {}) {
        const shipmentId = randomUUID();
        await bus.deliver(SHIPMENT_EVENTS, {
            type: 'ShipmentCreated',
            tenantId: t.tenantId,
            payload: {
                shipmentId,
                trackingCode: 'LF-0123456789AB',
                priority: 'STANDARD',
                weightKg: 10,
                recipientLat: 6.9,
                recipientLng: 79.85,
                pickupBranch: BRANCH,
                deliveryWindowStart: null,
                deliveryWindowEnd: null,
                ...overrides,
            },
        });
        return shipmentId;
    }

    const history = async (t: Tenant, shipmentId: string) =>
        (await svc.http().get(`/assignments/by-shipment/${shipmentId}`).set(auth(t.admin)).expect(200)).body as any[];
    const offered = (shipmentId: string, driverId?: string) =>
        bus.waitFor(DISPATCH_EVENTS, 'DriverAssigned', (p) => p.shipmentId === shipmentId && (!driverId || p.driverId === driverId));

    async function accepted(t: Tenant, shipmentId: string) {
        const offer = (await offered(shipmentId)).envelope.payload;
        await bus.deliver(DRIVER_EVENTS, {
            type: 'AssignmentAccepted',
            tenantId: t.tenantId,
            payload: { assignmentId: offer.assignmentId, shipmentId, driverId: offer.driverId },
        });
        return offer;
    }

    describe('driver directory', () => {
        it('lists AVAILABLE drivers of the tenant that can carry the weight, nearest first', async () => {
            const t = newTenant();
            const near = await onlineDriver(t, { lat: BRANCH.latitude + 0.001, lng: BRANCH.longitude });
            const far = await onlineDriver(t, { lat: BRANCH.latitude + 0.3, lng: BRANCH.longitude });
            const small = await onlineDriver(t, { maxWeightKg: 5 });
            const off = randomUUID();
            await driverStatus(t, off, 'OFFLINE');
            const elsewhere = await onlineDriver(newTenant());

            const res = await svc
                .http()
                .get(`/assignments/candidates?weightKg=20&lat=${BRANCH.latitude}&lng=${BRANCH.longitude}`)
                .set(auth(t.dispatcher))
                .expect(200);
            const ids = res.body.map((c: any) => c.driverId);
            expect(ids).toEqual([near, far]);
            expect(ids).not.toContain(small);
            expect(ids).not.toContain(off);
            expect(ids).not.toContain(elsewhere);
            expect(res.body[0]).toMatchObject({ pool: 'OWN', breakdown: expect.any(Object) });
        });
    });

    describe('offering a new shipment', () => {
        it('offers it to the best driver with a deadline and a recipient-free preview', async () => {
            const t = newTenant();
            const near = await onlineDriver(t, { lat: BRANCH.latitude + 0.001, lng: BRANCH.longitude });
            await onlineDriver(t, { lat: BRANCH.latitude + 0.3, lng: BRANCH.longitude });
            const shipmentId = await shipmentCreated(t);

            const event = await offered(shipmentId);
            expect(event.envelope.tenantId).toBe(t.tenantId);
            const p = event.envelope.payload;
            expect(p).toMatchObject({ driverId: near, pool: 'OWN', preview: { weightKg: 10, priority: 'STANDARD', approxDestLat: 6.9, approxDestLng: 79.85 } });
            expect(new Date(p.respondBy).getTime()).toBeGreaterThan(Date.now() - 1000);

            const [a] = await history(t, shipmentId);
            expect(a).toMatchObject({ id: p.assignmentId, driverId: near, status: 'PENDING_ACCEPTANCE' });
        });

        it('handles a redelivered ShipmentCreated only once', async () => {
            const t = newTenant();
            await onlineDriver(t);
            const shipmentId = randomUUID();
            const envelope = {
                type: 'ShipmentCreated',
                tenantId: t.tenantId,
                payload: { shipmentId, weightKg: 1, pickupBranch: BRANCH, recipientLat: 6.9, recipientLng: 79.85 },
            };
            await bus.deliver(SHIPMENT_EVENTS, envelope);
            await bus.deliver(SHIPMENT_EVENTS, envelope);
            expect(await history(t, shipmentId)).toHaveLength(1);
        });

        it("never offers a shipment to another tenant's drivers", async () => {
            const t = newTenant();
            await onlineDriver(newTenant(), { lat: BRANCH.latitude, lng: BRANCH.longitude });
            const shipmentId = await shipmentCreated(t);
            const [a] = await history(t, shipmentId);
            expect(a).toMatchObject({ status: 'NO_CANDIDATES', driverId: null });
        });

        it('with no eligible driver, waits (one NO_CANDIDATES row with a deadline) and publishes nothing yet', async () => {
            const t = newTenant();
            await onlineDriver(t, { maxWeightKg: 5 });
            const shipmentId = await shipmentCreated(t, { weightKg: 50 });

            const rows = await history(t, shipmentId);
            expect(rows).toHaveLength(1);
            expect(rows[0].status).toBe('NO_CANDIDATES');
            expect(new Date(rows[0].respondBy).getTime() - Date.now()).toBeGreaterThan(590_000);

            await new Promise((r) => setTimeout(r, 2500));
            expect(bus.published(DISPATCH_EVENTS).filter((m) => m.envelope.payload.shipmentId === shipmentId)).toEqual([]);
        });
    });

    describe('driver responses', () => {
        it('an acceptance from driver-service marks the assignment ACCEPTED and tells the other services', async () => {
            const t = newTenant();
            await onlineDriver(t);
            const shipmentId = await shipmentCreated(t);
            const offer = await accepted(t, shipmentId);

            const [a] = await history(t, shipmentId);
            expect(a.status).toBe('ACCEPTED');
            const ev = await bus.waitFor(DISPATCH_EVENTS, 'AssignmentAccepted', (p) => p.shipmentId === shipmentId);
            expect(ev.envelope.payload).toEqual({ shipmentId, driverId: offer.driverId, assignmentId: offer.assignmentId });

            // A replayed acceptance changes nothing and publishes nothing new.
            await bus.deliver(DRIVER_EVENTS, { type: 'AssignmentAccepted', tenantId: t.tenantId, payload: { ...ev.envelope.payload } });
            await new Promise((r) => setTimeout(r, 2500));
            expect(bus.published(DISPATCH_EVENTS, 'AssignmentAccepted').filter((m) => m.envelope.payload.shipmentId === shipmentId)).toHaveLength(1);
            expect(bus.published(DISPATCH_EVENTS, 'DriverUnassigned').filter((m) => m.envelope.payload.shipmentId === shipmentId)).toHaveLength(0);
        });

        it('an unanswered offer times out, the driver is told, and the next driver gets it', async () => {
            const t = newTenant();
            const first = await onlineDriver(t, { lat: BRANCH.latitude + 0.001, lng: BRANCH.longitude });
            const second = await onlineDriver(t, { lat: BRANCH.latitude + 0.2, lng: BRANCH.longitude });
            const shipmentId = await shipmentCreated(t);
            const firstOffer = (await offered(shipmentId, first)).envelope.payload;

            await bus.waitFor(DISPATCH_EVENTS, 'DriverUnassigned', (p) => p.shipmentId === shipmentId && p.driverId === first && p.reason === 'TIMEOUT', 20_000);
            await offered(shipmentId, second);
            const rows = await history(t, shipmentId);
            expect(rows.find((r) => r.id === firstOffer.assignmentId).status).toBe('TIMED_OUT');
            expect(rows[0]).toMatchObject({ driverId: second, status: 'PENDING_ACCEPTANCE' });

            // The first driver accepting late is refused with a compensating unassignment.
            await bus.deliver(DRIVER_EVENTS, {
                type: 'AssignmentAccepted',
                tenantId: t.tenantId,
                payload: { assignmentId: firstOffer.assignmentId, shipmentId, driverId: first },
            });
            await bus.waitFor(DISPATCH_EVENTS, 'DriverUnassigned', (p) => p.assignmentId === firstOffer.assignmentId && p.reason === 'OVERRIDE');
            expect((await history(t, shipmentId)).find((r) => r.id === firstOffer.assignmentId).status).toBe('TIMED_OUT');
        }, 40_000);

        it('a driver dropping an accepted job: assignment CANCELLED, shipment-service told, next driver offered', async () => {
            const t = newTenant();
            const first = await onlineDriver(t, { lat: BRANCH.latitude + 0.001, lng: BRANCH.longitude });
            const second = await onlineDriver(t, { lat: BRANCH.latitude + 0.2, lng: BRANCH.longitude });
            const shipmentId = await shipmentCreated(t);
            const offer = await accepted(t, shipmentId);
            expect(offer.driverId).toBe(first);

            const drop = { type: 'DriverUnassigned', tenantId: t.tenantId, payload: { shipmentId, driverId: first, assignmentId: offer.assignmentId, reason: 'DRIVER_DROPPED' } };
            await bus.deliver(DRIVER_EVENTS, drop);
            await bus.waitFor(DISPATCH_EVENTS, 'DriverUnassigned', (p) => p.assignmentId === offer.assignmentId && p.reason === 'DRIVER_DROPPED');
            await offered(shipmentId, second);
            expect((await history(t, shipmentId)).find((r) => r.id === offer.assignmentId).status).toBe('CANCELLED');

            // A replayed drop must not cancel the new offer or dispatch again.
            await bus.deliver(DRIVER_EVENTS, drop);
            const rows = await history(t, shipmentId);
            expect(rows).toHaveLength(2);
            expect(rows[0]).toMatchObject({ driverId: second, status: 'PENDING_ACCEPTANCE' });
        });
    });

    describe('following the shipment', () => {
        it('a cancelled shipment revokes the accepted assignment and frees the driver', async () => {
            const t = newTenant();
            await onlineDriver(t);
            const shipmentId = await shipmentCreated(t);
            const offer = await accepted(t, shipmentId);

            await bus.deliver(SHIPMENT_EVENTS, { type: 'ShipmentStatusChanged', tenantId: t.tenantId, payload: { shipmentId, from: 'ASSIGNED', to: 'CANCELLED' } });
            expect((await history(t, shipmentId))[0].status).toBe('CANCELLED');
            await bus.waitFor(DISPATCH_EVENTS, 'DriverUnassigned', (p) => p.shipmentId === shipmentId && p.driverId === offer.driverId && p.reason === 'SHIPMENT_CLOSED');
        });

        it('a delivered shipment completes the assignment without revoking anything', async () => {
            const t = newTenant();
            await onlineDriver(t);
            const shipmentId = await shipmentCreated(t);
            await accepted(t, shipmentId);

            await bus.deliver(SHIPMENT_EVENTS, { type: 'ShipmentStatusChanged', tenantId: t.tenantId, payload: { shipmentId, from: 'IN_TRANSIT', to: 'DELIVERED' } });
            expect((await history(t, shipmentId))[0].status).toBe('COMPLETED');
            await new Promise((r) => setTimeout(r, 2500));
            expect(bus.published(DISPATCH_EVENTS, 'DriverUnassigned').filter((m) => m.envelope.payload.shipmentId === shipmentId)).toEqual([]);
        });

        it('a waiting shipment that gets cancelled is never offered later', async () => {
            const t = newTenant();
            const shipmentId = await shipmentCreated(t);
            expect((await history(t, shipmentId))[0].status).toBe('NO_CANDIDATES');

            await bus.deliver(SHIPMENT_EVENTS, { type: 'ShipmentStatusChanged', tenantId: t.tenantId, payload: { shipmentId, from: 'PENDING', to: 'CANCELLED' } });
            expect((await history(t, shipmentId))[0]).toMatchObject({ status: 'CANCELLED', respondBy: null });
        });
    });

    describe('settings and access', () => {
        it('defaults, validation and who may change them', async () => {
            const t = newTenant();
            const get = await svc.http().get('/dispatch/settings').set(auth(t.dispatcher)).expect(200);
            expect(get.body).toMatchObject({ allowPlatformDrivers: false, maxOwnAttempts: 3 });

            await svc.http().put('/dispatch/settings').set(auth(t.dispatcher)).send({ maxOwnAttempts: 2 }).expect(403);
            await svc.http().put('/dispatch/settings').set(auth(t.admin)).send({ maxOwnAttempts: 11 }).expect(400);
            await svc.http().put('/dispatch/settings').set(auth(t.admin)).send({ allowPlatformDrivers: true }).expect(400);
            const ok = await svc.http().put('/dispatch/settings').set(auth(t.admin)).send({ allowPlatformDrivers: true, acknowledgeDataSharing: true }).expect(200);
            expect(ok.body).toMatchObject({ tenantId: t.tenantId, allowPlatformDrivers: true, platformEnabledById: t.admin.userId });
        });

        it('drivers cannot use the dispatcher endpoints; other tenants see nothing', async () => {
            const t = newTenant();
            await onlineDriver(t);
            const shipmentId = await shipmentCreated(t);
            await svc.http().get(`/assignments/by-shipment/${shipmentId}`).set(auth(t.driver())).expect(403);
            const other = newTenant();
            expect((await svc.http().get(`/assignments/by-shipment/${shipmentId}`).set(auth(other.admin)).expect(200)).body).toEqual([]);
            const [a] = await history(t, shipmentId);
            await svc.http().get(`/assignments/${a.id}`).set(auth(other.admin)).expect(404);
        });
    });

    it('a driver going OFFLINE stops receiving offers', async () => {
        const t = newTenant();
        const driverId = await onlineDriver(t);
        await driverStatus(t, driverId, 'OFFLINE');
        const shipmentId = await shipmentCreated(t);
        await until(async () => (await history(t, shipmentId))[0]?.status === 'NO_CANDIDATES', 'the shipment to wait for a driver');
    });
});
