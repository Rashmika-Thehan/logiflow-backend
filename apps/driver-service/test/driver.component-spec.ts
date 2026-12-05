// driver-service on its own: real module, real Postgres/Redis, Kafka replaced by the in-memory bus,
// identity-service and shipment-service answered by a stubbed fetch. Covers onboarding and the
// rules for going on shift, offers from dispatch, and the delivery steps with the events they publish.
import { randomUUID } from 'crypto';
import { KAFKA_TOPICS } from '@app/contracts';
import { ServiceUnderTest, TestUser, auth, bus, json, newTenant, startService, stubFetch, until } from '../../../test/component/harness';
import { DriverServiceModule } from '../src/driver-service.module';

const { DISPATCH_EVENTS, DRIVER_EVENTS } = KAFKA_TOPICS;
const inDays = (d: number) => new Date(Date.now() + d * 86_400_000).toISOString();
const GOOD_OTP = '4321';

type Tenant = ReturnType<typeof newTenant>;

describe('driver-service (component)', () => {
    let svc: ServiceUnderTest;
    let fetchStub: ReturnType<typeof stubFetch>;
    // identity-service's view of users: id -> role
    const identityUsers = new Map<string, string>();

    beforeAll(async () => {
        fetchStub = stubFetch(async (url, init) => {
            const user = url.match(/^http:\/\/identity\.component\.test\/users\/([^/?]+)$/)?.[1];
            if (user) {
                const role = identityUsers.get(decodeURIComponent(user));
                return role ? json(200, { id: user, role }) : json(404, { message: 'User not found' });
            }
            if (/^http:\/\/shipment\.component\.test\/shipments\/[^/]+\/verify-delivery$/.test(url)) {
                const { otp } = JSON.parse(String(init?.body));
                return otp === GOOD_OTP ? json(201, { success: true }) : json(400, { message: 'Incorrect delivery code' });
            }
            return undefined;
        });
        svc = await startService({ module: DriverServiceModule, service: 'driver-service', validation: { whitelist: true, transform: true } });
    });
    afterAll(async () => {
        await svc?.close();
        fetchStub?.restore();
    });

    const http = () => svc.http();
    const me = async (driver: TestUser) => (await http().get('/drivers/me').set(auth(driver)).expect(200)).body;
    const setShift = (driver: TestUser, status: string) => http().patch('/drivers/me/shift').set(auth(driver)).send({ status });

    async function onboard(t: Tenant, driver: TestUser) {
        identityUsers.set(driver.userId, 'DRIVER');
        await http()
            .post('/drivers')
            .set(auth(t.admin))
            .send({
                userId: driver.userId,
                licenseNumber: `B${randomUUID().slice(0, 6)}`,
                licenseExpiry: inDays(365),
                emergencyContactName: 'Kin',
                emergencyContactPhone: '+94 77 000 0000',
            })
            .expect(201);
    }
    async function addVehicle(t: Tenant, driver: TestUser, overrides: Record<string, unknown> = {}) {
        const v = (
            await http()
                .post('/vehicles')
                .set(auth(t.admin))
                .send({ licensePlate: `CT-${randomUUID().slice(0, 8)}`, vehicleClass: 'VAN', maxWeightKg: 300, volumeM3: 6, insuranceExpiry: inDays(200), ...overrides })
                .expect(201)
        ).body;
        await http().patch(`/vehicles/${v.id}/assign/${driver.userId}`).set(auth(t.admin)).expect(200);
        return v;
    }
    /** A fully onboarded, AVAILABLE driver. */
    async function readyDriver(t: Tenant) {
        const driver = t.driver();
        await onboard(t, driver);
        await addVehicle(t, driver);
        await http().patch(`/drivers/${driver.userId}/verify-license`).set(auth(t.admin)).expect(200);
        await setShift(driver, 'AVAILABLE').expect(200);
        return driver;
    }
    /** dispatch-service offering a shipment to the driver. */
    async function offer(t: Tenant, driver: TestUser) {
        const shipmentId = randomUUID();
        const assignmentId = randomUUID();
        await bus.deliver(DISPATCH_EVENTS, {
            type: 'DriverAssigned',
            tenantId: t.tenantId,
            payload: {
                shipmentId,
                driverId: driver.userId,
                assignmentId,
                pool: 'OWN',
                respondBy: new Date(Date.now() + 45_000).toISOString(),
                preview: { weightKg: 3, priority: 'STANDARD', approxDestLat: 6.9, approxDestLng: 79.85 },
            },
        });
        return { shipmentId, assignmentId };
    }
    async function acceptedJob(t: Tenant, driver: TestUser) {
        const o = await offer(t, driver);
        await http().post(`/assignment-offers/${o.assignmentId}/respond`).set(auth(driver)).send({ decision: 'ACCEPT' }).expect(201);
        return o;
    }
    const step = (driver: TestUser, shipmentId: string, action: string, body: object = {}) =>
        http().post(`/deliveries/${shipmentId}/${action}`).set(auth(driver)).send(body);

    describe('onboarding and going on shift', () => {
        it('a driver can only go AVAILABLE once license, vehicle, maintenance and insurance all check out', async () => {
            const t = newTenant();
            const driver = t.driver();
            await onboard(t, driver);
            expect(await me(driver)).toMatchObject({ id: driver.userId, tenantId: t.tenantId, shiftStatus: 'OFFLINE', licenseVerifiedAt: null });

            const expectRefusal = async (message: RegExp) => {
                const res = await setShift(driver, 'AVAILABLE').expect(400);
                expect(res.body.message).toMatch(message);
            };

            await expectRefusal(/not been verified/);
            await http().patch(`/drivers/${driver.userId}/verify-license`).set(auth(t.admin)).expect(200);
            await expectRefusal(/No vehicle assigned/);

            const v = await addVehicle(t, driver);
            await http().patch(`/vehicles/${v.id}/maintenance`).set(auth(t.admin)).send({ state: 'IN_MAINTENANCE' }).expect(200);
            await expectRefusal(/in maintenance/);
            await http().patch(`/vehicles/${v.id}/maintenance`).set(auth(t.admin)).send({ state: 'OPERATIONAL' }).expect(200);
            await http().patch(`/vehicles/${v.id}/insurance`).set(auth(t.admin)).send({ insuranceExpiry: inDays(-1) }).expect(200);
            await expectRefusal(/insurance/);
            await http().patch(`/vehicles/${v.id}/insurance`).set(auth(t.admin)).send({ insuranceExpiry: inDays(30) }).expect(200);

            await setShift(driver, 'AVAILABLE').expect(200);
            expect((await me(driver)).shiftStatus).toBe('AVAILABLE');
            const ev = await bus.waitFor(DRIVER_EVENTS, 'DriverStatusChanged', (p) => p.driverId === driver.userId && p.status === 'AVAILABLE');
            expect(ev.envelope.tenantId).toBe(t.tenantId);
            expect(ev.envelope.payload.maxWeightKg).toBe(300);
        });

        it('only allows the documented manual shift changes', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            await setShift(driver, 'AVAILABLE').expect(400);
            await setShift(driver, 'BUSY').expect(400);
            await setShift(driver, 'ON_BREAK').expect(200);
            await setShift(driver, 'OFFLINE').expect(200);
        });

        it('putting the vehicle into maintenance takes an AVAILABLE driver off shift', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const { vehicle } = await me(driver);
            await http().patch(`/vehicles/${vehicle.id}/maintenance`).set(auth(t.admin)).send({ state: 'IN_MAINTENANCE' }).expect(200);
            expect((await me(driver)).shiftStatus).toBe('OFFLINE');
        });

        it('refuses to onboard users who are not drivers of this organization (identity decides)', async () => {
            const t = newTenant();
            const dispatcher = t.driver();
            identityUsers.set(dispatcher.userId, 'DISPATCHER');
            const body = { licenseNumber: 'B1', licenseExpiry: inDays(10), emergencyContactName: 'K', emergencyContactPhone: '1' };

            const notDriver = await http().post('/drivers').set(auth(t.admin)).send({ ...body, userId: dispatcher.userId }).expect(400);
            expect(notDriver.body.message).toMatch(/DRIVER role/);
            const unknown = await http().post('/drivers').set(auth(t.admin)).send({ ...body, userId: randomUUID() }).expect(400);
            expect(unknown.body.message).toMatch(/No such user/);
            // The admin's own credentials are forwarded, so identity answers for the admin's tenant only.
            expect(new Headers(fetchStub.calls.at(-1)!.init?.headers).get('authorization')).toMatch(/^Bearer /);
        });

        it("another organization's admin cannot see or manage the driver", async () => {
            const t = newTenant();
            const driver = t.driver();
            await onboard(t, driver);
            const other = newTenant();
            await http().get(`/drivers/${driver.userId}`).set(auth(other.admin)).expect(404);
            await http().patch(`/drivers/${driver.userId}/verify-license`).set(auth(other.admin)).expect(404);
            const v = (
                await http()
                    .post('/vehicles')
                    .set(auth(other.admin))
                    .send({ licensePlate: `X-${randomUUID().slice(0, 8)}`, vehicleClass: 'BIKE', maxWeightKg: 20, volumeM3: 1, insuranceExpiry: inDays(9) })
                    .expect(201)
            ).body;
            await http().patch(`/vehicles/${v.id}/assign/${driver.userId}`).set(auth(other.admin)).expect(404);
        });
    });

    describe('offers from dispatch', () => {
        it('shows a pending offer to its driver only, with the preview but no tenant ids', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const o = await offer(t, driver);

            const mine = (await http().get('/assignment-offers/mine').set(auth(driver)).expect(200)).body;
            expect(mine).toHaveLength(1);
            expect(mine[0]).toMatchObject({ id: o.assignmentId, shipmentId: o.shipmentId, status: 'PENDING_ACCEPTANCE', preview: { weightKg: 3 } });
            expect(mine[0]).not.toHaveProperty('tenantId');
            expect(mine[0]).not.toHaveProperty('shipmentTenantId');

            const otherDriver = await readyDriver(t);
            expect((await http().get('/assignment-offers/mine').set(auth(otherDriver)).expect(200)).body).toEqual([]);
            await http().post(`/assignment-offers/${o.assignmentId}/respond`).set(auth(otherDriver)).send({ decision: 'ACCEPT' }).expect(404);
        });

        it('accepting publishes AssignmentAccepted for the shipment owner and makes the driver BUSY', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const o = await acceptedJob(t, driver);

            const ev = await bus.waitFor(DRIVER_EVENTS, 'AssignmentAccepted', (p) => p.assignmentId === o.assignmentId);
            expect(ev.envelope.tenantId).toBe(t.tenantId);
            expect(ev.envelope.payload).toEqual({ assignmentId: o.assignmentId, shipmentId: o.shipmentId, driverId: driver.userId });
            expect((await me(driver)).shiftStatus).toBe('BUSY');
            await bus.waitFor(DRIVER_EVENTS, 'DriverStatusChanged', (p) => p.driverId === driver.userId && p.status === 'BUSY');

            await http().post(`/assignment-offers/${o.assignmentId}/respond`).set(auth(driver)).send({ decision: 'REJECT' }).expect(400);
            await setShift(driver, 'OFFLINE').expect(400); // can't walk away from an accepted job
        });

        it('rejecting publishes AssignmentRejected and keeps the driver AVAILABLE', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const o = await offer(t, driver);
            await http().post(`/assignment-offers/${o.assignmentId}/respond`).set(auth(driver)).send({ decision: 'MAYBE' }).expect(400);
            const res = await http().post(`/assignment-offers/${o.assignmentId}/respond`).set(auth(driver)).send({ decision: 'REJECT' }).expect(201);
            expect(res.body).toEqual({ status: 'REJECTED' });
            await bus.waitFor(DRIVER_EVENTS, 'AssignmentRejected', (p) => p.assignmentId === o.assignmentId);
            expect((await me(driver)).shiftStatus).toBe('AVAILABLE');
        });

        it('an offer withdrawn by dispatch (timeout) can no longer be accepted', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const o = await offer(t, driver);
            await bus.deliver(DISPATCH_EVENTS, {
                type: 'DriverUnassigned',
                tenantId: t.tenantId,
                payload: { shipmentId: o.shipmentId, driverId: driver.userId, assignmentId: o.assignmentId, reason: 'TIMEOUT' },
            });
            expect((await http().get('/assignment-offers/mine').set(auth(driver)).expect(200)).body).toEqual([]);
            const res = await http().post(`/assignment-offers/${o.assignmentId}/respond`).set(auth(driver)).send({ decision: 'ACCEPT' }).expect(400);
            expect(res.body.message).toMatch(/no longer pending/);
        });

        it('a cancelled shipment revokes an accepted job and frees the driver', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const o = await acceptedJob(t, driver);
            await bus.deliver(DISPATCH_EVENTS, {
                type: 'DriverUnassigned',
                tenantId: t.tenantId,
                payload: { shipmentId: o.shipmentId, driverId: driver.userId, reason: 'SHIPMENT_CLOSED' },
            });
            expect((await me(driver)).shiftStatus).toBe('AVAILABLE');
            await step(driver, o.shipmentId, 'collected').expect(403);
        });

        it('ignores offers for drivers it does not know', async () => {
            const t = newTenant();
            await offer(t, t.driver()); // must not throw or create anything
        });
    });

    describe('delivery steps', () => {
        it('collect -> start -> confirm with the code: events for each step, job completed, driver AVAILABLE', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const { shipmentId } = await acceptedJob(t, driver);

            await step(driver, shipmentId, 'arrived').expect(201, { ok: true });
            await step(driver, shipmentId, 'collected').expect(201);
            await step(driver, shipmentId, 'drop').expect(403); // parcel is on board now
            await step(driver, shipmentId, 'start').expect(201);

            const wrong = await step(driver, shipmentId, 'confirm', { otp: '0000' }).expect(400);
            expect(wrong.body.message).toMatch(/incorrect delivery code/i);
            await step(driver, shipmentId, 'confirm', { otp: 'abcd' }).expect(400);
            await step(driver, shipmentId, 'confirm', { otp: GOOD_OTP }).expect(201);

            for (const type of ['ArrivedAtPickup', 'PackageCollected', 'DeliveryStarted', 'DeliveryCompleted']) {
                const ev = await bus.waitFor(DRIVER_EVENTS, type, (p) => p.shipmentId === shipmentId);
                expect(ev.envelope.tenantId).toBe(t.tenantId);
            }
            expect(bus.published(DRIVER_EVENTS, 'DeliveryCompleted').filter((m) => m.envelope.payload.shipmentId === shipmentId)).toHaveLength(1);

            expect((await me(driver)).shiftStatus).toBe('AVAILABLE');
            expect((await http().get('/assignment-offers/active').set(auth(driver)).expect(200)).body).toEqual([]);
            await step(driver, shipmentId, 'start').expect(403);
        });

        it('a failed delivery publishes the reason and frees the driver', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const { shipmentId } = await acceptedJob(t, driver);
            await step(driver, shipmentId, 'collected').expect(201);

            await step(driver, shipmentId, 'fail', { reasonCode: 'BECAUSE' }).expect(400);
            await step(driver, shipmentId, 'fail', { reasonCode: 'WRONG_ADDRESS', photoUrl: 'http://insecure.example/p.jpg' }).expect(400);
            await step(driver, shipmentId, 'fail', { reasonCode: 'WRONG_ADDRESS' }).expect(201);

            const ev = await bus.waitFor(DRIVER_EVENTS, 'DeliveryFailed', (p) => p.shipmentId === shipmentId);
            expect(ev.envelope.payload).toMatchObject({ driverId: driver.userId, reasonCode: 'WRONG_ADDRESS' });
            expect((await me(driver)).shiftStatus).toBe('AVAILABLE');
        });

        it('dropping before pickup hands the job back to dispatch and frees the driver', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            const { shipmentId, assignmentId } = await acceptedJob(t, driver);

            await step(driver, shipmentId, 'drop', { reason: 'FLAT_TYRE' }).expect(201, { ok: true, dropped: true });
            const ev = await bus.waitFor(DRIVER_EVENTS, 'DriverUnassigned', (p) => p.shipmentId === shipmentId);
            expect(ev.envelope.payload).toEqual({ shipmentId, driverId: driver.userId, assignmentId, reason: 'FLAT_TYRE' });
            expect((await me(driver)).shiftStatus).toBe('AVAILABLE');
            await step(driver, shipmentId, 'collected').expect(403);
        });

        it('a driver cannot act on a shipment they were never assigned', async () => {
            const t = newTenant();
            const driver = await readyDriver(t);
            await step(driver, randomUUID(), 'collected').expect(403);
            await step(driver, randomUUID(), 'drop').expect(403);
        });
    });

    it('waits for the outbox: every event reaches Kafka even though the HTTP call returned first', async () => {
        const t = newTenant();
        const driver = await readyDriver(t);
        await until(
            () => bus.published(DRIVER_EVENTS, 'DriverStatusChanged').some((m) => m.envelope.payload.driverId === driver.userId),
            'the shift change to be published',
        );
    });
});
