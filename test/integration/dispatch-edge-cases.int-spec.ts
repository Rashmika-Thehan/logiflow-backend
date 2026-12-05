// What happens when the happy path doesn't: drivers who say no or don't answer, no driver at
// all, cancellations, a driver dropping a job, and a failed delivery.
//
// Every test uses its own organization, so its drivers are the only candidates dispatch can pick.
// Timings come from docker-compose.test.yml: offers expire after 15s (checked every 5s); a
// shipment with no driver waits 75s (re-checked every 60s) before it fails.
import {
    Business,
    Driver,
    acceptOffer,
    assignments,
    createShipment,
    driverProfile,
    goAvailable,
    onboardDriver,
    registerBusiness,
    waitForAlert,
    waitForOffer,
    waitForOfferToAnyOf,
    waitForShift,
    waitForShipmentStatus,
} from '../support/fixtures';
import { eventually, sleep } from '../support/eventually';

const OFFER_EXPIRY_WAIT = 45_000; // 15s timeout + 5s checker + outbox/Kafka hops, with margin
const NO_DRIVER_FAIL_WAIT = 170_000; // 75s grace + up to 60s until the next retry tick, with margin

const pendingOffers = async (d: Driver) => (await d.api.get<any[]>('/assignment-offers/mine')).map((o) => o.shipmentId);

describe('Dispatch edge cases', () => {
    it(
        'an offer the driver rejects goes to the next driver',
        async () => {
            const biz = await registerBusiness();
            const drivers = [await onboardDriver(biz), await onboardDriver(biz)];
            const shipment = await createShipment(biz);

            const first = await waitForOfferToAnyOf(drivers, shipment.id);
            const second = drivers.find((d) => d !== first.driver)!;
            const res = await first.driver.api.post(`/assignment-offers/${first.offer.id}/respond`, { decision: 'REJECT' });
            expect(res.status).toBe('REJECTED');
            expect(await pendingOffers(first.driver)).not.toContain(shipment.id);

            // NOTE: dispatch does not react to the driver's AssignmentRejected event (driver.events);
            // it re-offers only once the rejected offer's timer runs out. Hence the long wait.
            await waitForOffer(second, shipment.id, OFFER_EXPIRY_WAIT);

            const history = await assignments(biz, shipment.id);
            const firstAttempt = history.find((a) => a.driverId === first.driver.driverId);
            expect(['REJECTED', 'TIMED_OUT']).toContain(firstAttempt.status);
            expect(history[0]).toMatchObject({ driverId: second.driverId, status: 'PENDING_ACCEPTANCE' });
            expect((await driverProfile(first.driver)).shiftStatus).toBe('AVAILABLE');
        },
        150_000,
    );

    it(
        'an offer nobody answers times out, is withdrawn from the driver, and goes to the next driver',
        async () => {
            const biz = await registerBusiness();
            const drivers = [await onboardDriver(biz), await onboardDriver(biz)];
            const shipment = await createShipment(biz);

            const first = await waitForOfferToAnyOf(drivers, shipment.id);
            const second = drivers.find((d) => d !== first.driver)!;

            await waitForOffer(second, shipment.id, OFFER_EXPIRY_WAIT);
            await eventually(async () => !(await pendingOffers(first.driver)).includes(shipment.id), {
                description: 'the expired offer to disappear from the first driver',
            });

            const late = await first.driver.api.request('POST', `/assignment-offers/${first.offer.id}/respond`, { decision: 'ACCEPT' });
            expect(late.status).toBe(400);

            const history = await assignments(biz, shipment.id);
            expect(history.find((a) => a.driverId === first.driver.driverId).status).toBe('TIMED_OUT');
            expect((await biz.admin.get(`/shipments/${shipment.id}`)).status).toBe('DISPATCHING');
        },
        150_000,
    );

    it(
        'with no driver at all, the shipment waits, then FAILS with a critical alert; a retry after a driver is available dispatches it',
        async () => {
            const biz = await registerBusiness();
            const shipment = await createShipment(biz);

            const waiting = await eventually(
                async () => (await assignments(biz, shipment.id)).find((a) => a.status === 'NO_CANDIDATES'),
                { description: 'dispatch to record that no driver is available' },
            );
            expect(new Date(waiting.respondBy).getTime()).toBeGreaterThan(Date.now());
            expect((await biz.admin.get(`/shipments/${shipment.id}`)).status).toBe('PENDING');

            const failed = await waitForShipmentStatus(biz, shipment.id, 'FAILED', NO_DRIVER_FAIL_WAIT);
            expect(failed.assignedDriverId).toBeNull();
            const alert = await waitForAlert(
                biz,
                (a) => a.shipmentId === shipment.id && a.severity === 'CRITICAL',
                'a CRITICAL "no driver" alert',
            );
            expect(alert.title).toMatch(/no driver/i);

            // One waiting row was kept for the whole wait (retries reuse it), and it's closed now.
            const history = await assignments(biz, shipment.id);
            expect(history).toHaveLength(1);
            expect(history[0]).toMatchObject({ id: waiting.id, status: 'CANCELLED' });

            const driver = await onboardDriver(biz);
            await biz.admin.post(`/shipments/${shipment.id}/retry`);
            await waitForOffer(driver, shipment.id);
            await acceptOffer(biz, driver, shipment.id);

            const ack = await biz.admin.post(`/alerts/${alert.id}/acknowledge`);
            expect(ack).toMatchObject({ id: alert.id, acknowledged: true });
            const open = await biz.admin.get<any[]>('/alerts');
            expect(open.map((a) => a.id)).not.toContain(alert.id);
        },
        300_000,
    );

    it(
        'a driver who comes online while the shipment is waiting gets it, and it never fails',
        async () => {
            const biz = await registerBusiness();
            const driver = await onboardDriver(biz, { offline: true });
            const shipment = await createShipment(biz);

            await eventually(async () => (await assignments(biz, shipment.id)).some((a) => a.status === 'NO_CANDIDATES'), {
                description: 'the shipment to be waiting for a driver',
            });
            await goAvailable(biz, driver);

            // Picked up by the next 60s retry tick, before the 75s wait runs out.
            await waitForOffer(driver, shipment.id, 90_000);
            await waitForShipmentStatus(biz, shipment.id, 'DISPATCHING');
            expect((await assignments(biz, shipment.id)).some((a) => a.status === 'NO_CANDIDATES')).toBe(false);
        },
        200_000,
    );

    it('cancelling an assigned shipment withdraws it from the driver and frees them', async () => {
        const biz = await registerBusiness();
        const driver = await onboardDriver(biz);
        const shipment = await createShipment(biz);
        await acceptOffer(biz, driver, shipment.id);

        const cancelled = await biz.admin.post(`/shipments/${shipment.id}/cancel`);
        expect(cancelled.status).toBe('CANCELLED');

        await waitForShift(driver, 'AVAILABLE');
        await eventually(async () => (await driver.api.get<any[]>('/assignment-offers/active')).length === 0, {
            description: "the job to leave the driver's active list",
        });
        await eventually(async () => (await assignments(biz, shipment.id))[0].status === 'CANCELLED', {
            description: 'dispatch to cancel the assignment',
        });

        const collect = await driver.api.request('POST', `/deliveries/${shipment.id}/collected`);
        expect(collect.status).toBe(403);
        const again = await biz.admin.request('POST', `/shipments/${shipment.id}/cancel`);
        expect(again.status).toBe(400);
    });

    it(
        'a driver who drops a job before pickup is freed, and the job goes to another driver',
        async () => {
            const biz = await registerBusiness();
            const drivers = [await onboardDriver(biz), await onboardDriver(biz)];
            const shipment = await createShipment(biz);

            const first = await waitForOfferToAnyOf(drivers, shipment.id);
            const other = drivers.find((d) => d !== first.driver)!;
            await acceptOffer(biz, first.driver, shipment.id);

            const drop = await first.driver.api.post(`/deliveries/${shipment.id}/drop`, { reason: 'VEHICLE_ISSUE' });
            expect(drop).toMatchObject({ ok: true, dropped: true });

            await waitForOffer(other, shipment.id);
            await waitForShift(first.driver, 'AVAILABLE');
            const s = await biz.admin.get(`/shipments/${shipment.id}`);
            expect(s.status).toBe('DISPATCHING');
            expect(s.assignedDriverId).toBeNull();
            expect(await pendingOffers(first.driver)).not.toContain(shipment.id);
        },
        120_000,
    );

    it(
        'a failed delivery: cannot be dropped or cancelled in transit, is marked FAILED with an alert, and can be retried',
        async () => {
            const biz = await registerBusiness();
            const driver = await onboardDriver(biz);
            const shipment = await createShipment(biz);
            await acceptOffer(biz, driver, shipment.id);

            await driver.api.post(`/deliveries/${shipment.id}/collected`);
            const drop = await driver.api.request('POST', `/deliveries/${shipment.id}/drop`);
            expect(drop.status).toBe(403);

            await driver.api.post(`/deliveries/${shipment.id}/start`);
            await waitForShipmentStatus(biz, shipment.id, 'IN_TRANSIT');
            const cancel = await biz.admin.request('POST', `/shipments/${shipment.id}/cancel`);
            expect(cancel.status).toBe(400);

            const bad = await driver.api.request('POST', `/deliveries/${shipment.id}/fail`, { reasonCode: 'NOT_A_REASON' });
            expect(bad.status).toBe(400);
            await driver.api.post(`/deliveries/${shipment.id}/fail`, { reasonCode: 'RECIPIENT_UNAVAILABLE' });

            await waitForShipmentStatus(biz, shipment.id, 'FAILED');
            const alert = await waitForAlert(
                biz,
                (a) => a.shipmentId === shipment.id && a.severity === 'WARNING',
                'a WARNING "delivery failed" alert',
            );
            expect(alert.body).toContain('RECIPIENT_UNAVAILABLE');
            await waitForShift(driver, 'AVAILABLE');

            // The OTP of a failed shipment can't be used any more.
            const confirm = await driver.api.request('POST', `/deliveries/${shipment.id}/confirm`, { otp: '1234' });
            expect(confirm.status).toBe(403);

            const retried = await biz.admin.post(`/shipments/${shipment.id}/retry`);
            expect(retried.status).toBe('DISPATCHING');
            await waitForOffer(driver, shipment.id);

            // Give the alert stream a moment: one failure = one alert, even with at-least-once delivery.
            await sleep(3000);
            const alerts = await biz.admin.get<any[]>('/alerts?includeAcknowledged=true');
            expect(alerts.filter((a) => a.shipmentId === shipment.id && a.severity === 'WARNING')).toHaveLength(1);
        },
        150_000,
    );
});
