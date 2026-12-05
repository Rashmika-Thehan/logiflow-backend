// The main path through the whole system, one step per test, sharing state in order:
//
//   business registers -> branch -> driver invited, onboarded and AVAILABLE
//   -> shipment created (shipment) -> offered to the driver (dispatch -> driver)
//   -> driver accepts (driver -> dispatch -> shipment) -> arrives, collects, starts
//   -> live GPS (tracking) -> OTP emailed to the recipient (shipment -> notification -> Mailpit)
//   -> driver confirms with the OTP (driver -> shipment) -> DELIVERED, receipt emailed,
//      assignment COMPLETED (dispatch), driver AVAILABLE again (driver), trip closed (tracking).
//
// If an early step fails, the later ones fail too: read the first failure.
import { Api } from '../support/api';
import { eventually } from '../support/eventually';
import { extract, waitForMail } from '../support/mailpit';
import {
    Business,
    Driver,
    assignments,
    driverProfile,
    createShipment,
    onboardDriver,
    registerBusiness,
    waitForOffer,
    waitForShift,
    waitForShipmentStatus,
} from '../support/fixtures';

describe('Core delivery workflow', () => {
    let biz: Business;
    let driver: Driver;
    let shipment: any;
    let otpFromEmail: string;

    beforeAll(async () => {
        biz = await registerBusiness();
        driver = await onboardDriver(biz);
    });

    it('a business admin creates a shipment; it starts PENDING with a tracking code', async () => {
        shipment = await createShipment(biz);
        expect(shipment.status).toBe('PENDING');
        expect(shipment.trackingCode).toMatch(/^LF-[0-9A-F]{12}$/);
        expect(shipment.tenantId).toBe(biz.tenantId);
    });

    it('anyone can look the shipment up by tracking code, without seeing private details', async () => {
        const anonymous = new Api('public');
        const res = await anonymous.get(`/shipments/track/${shipment.trackingCode}`);
        expect(res.trackingCode).toBe(shipment.trackingCode);
        expect(res).not.toHaveProperty('recipientPhone');
        expect(res).not.toHaveProperty('recipientAddress');
        expect(res).not.toHaveProperty('deliveryOtp');
    });

    it('dispatch offers the shipment to the available driver, without the recipient details', async () => {
        const offer = await waitForOffer(driver, shipment.id);
        expect(offer.status).toBe('PENDING_ACCEPTANCE');
        expect(new Date(offer.respondBy).getTime()).toBeGreaterThan(Date.now());
        expect(offer.preview).toMatchObject({ weightKg: 5, priority: 'STANDARD' });
        expect(JSON.stringify(offer.preview)).not.toMatch(/Recipient Person|Galle Road|555 0101/);

        await waitForShipmentStatus(biz, shipment.id, 'DISPATCHING');
        const [latest] = await assignments(biz, shipment.id);
        expect(latest).toMatchObject({ driverId: driver.driverId, status: 'PENDING_ACCEPTANCE', pool: 'OWN' });
    });

    it('the driver accepts: shipment ASSIGNED to them, driver BUSY', async () => {
        const offer = await waitForOffer(driver, shipment.id);
        const res = await driver.api.post(`/assignment-offers/${offer.id}/respond`, { decision: 'ACCEPT' });
        expect(res.status).toBe('ACCEPTED');

        const assigned = await waitForShipmentStatus(biz, shipment.id, 'ASSIGNED');
        expect(assigned.assignedDriverId).toBe(driver.driverId);
        expect((await driverProfile(driver)).shiftStatus).toBe('BUSY');

        const active = await driver.api.get<any[]>('/assignment-offers/active');
        expect(active.map((a) => a.shipmentId)).toContain(shipment.id);
        await eventually(async () => (await assignments(biz, shipment.id))[0].status === 'ACCEPTED', {
            description: 'dispatch to record the assignment as ACCEPTED',
        });
    });

    it('before pickup, the driver sees only an approximate destination', async () => {
        const view = await driver.api.get(`/shipments/${shipment.id}/driver-view`);
        expect(view.recipientDetailsReleased).toBe(false);
        expect(view.recipientPhone).toBeUndefined();
        expect(view.recipientAddress).toBeUndefined();
        expect(view.deliveryOtp).toBeUndefined();
    });

    it('arriving and collecting the parcel moves the shipment to PICKED_UP and releases the recipient details', async () => {
        await driver.api.post(`/deliveries/${shipment.id}/arrived`);
        await driver.api.post(`/deliveries/${shipment.id}/collected`);
        await waitForShipmentStatus(biz, shipment.id, 'PICKED_UP');

        const view = await driver.api.get(`/shipments/${shipment.id}/driver-view`);
        expect(view.recipientDetailsReleased).toBe(true);
        expect(view.recipientAddress).toBe('42 Galle Road, Colombo 03');
        expect(view.deliveryOtp).toBeUndefined();
        expect(view.recipientEmail).toBeUndefined();
    });

    it('starting the delivery moves it IN_TRANSIT and emails the delivery code to the recipient', async () => {
        await driver.api.post(`/deliveries/${shipment.id}/start`);
        await waitForShipmentStatus(biz, shipment.id, 'IN_TRANSIT');

        const mail = await waitForMail(shipment.recipientEmail, /delivery code/i);
        otpFromEmail = extract(mail, /│\s+(\d{4})\s+│/);
        expect(mail.text).toContain(shipment.trackingCode);
    });

    it('live GPS pings from the driver are visible to the business', async () => {
        const now = Date.now();
        const res = await driver.api.post('/tracking/pings', {
            pings: [
                { lat: 6.92, lng: 79.86, ts: now - 2000, speedKmh: 30, heading: 180 },
                { lat: 6.915, lng: 79.858, ts: now - 1000, speedKmh: 32, heading: 185 },
            ],
        });
        expect(res).toMatchObject({ stored: 2, invalid: 0 });

        const pos = await eventually(() => biz.admin.get(`/tracking/drivers/${driver.driverId}/position`), {
            description: 'the driver position to be readable',
        });
        expect(pos).toMatchObject({ driverId: driver.driverId, lat: 6.915, lng: 79.858 });

        const replay = await eventually(
            async () => {
                const r = await biz.admin.get(`/tracking/trips/${shipment.id}/replay`);
                return r.points?.length >= 2 ? r : undefined;
            },
            { description: 'the trip replay to contain the pings' },
        );
        expect(replay.driverId).toBe(driver.driverId);
    });

    it('a wrong delivery code is rejected and the shipment stays IN_TRANSIT', async () => {
        const wrong = otpFromEmail === '0000' ? '1111' : '0000';
        const res = await driver.api.request('POST', `/deliveries/${shipment.id}/confirm`, { otp: wrong });
        expect(res.status).toBe(400);
        expect(res.body.message).toMatch(/incorrect delivery code/i);
        expect((await biz.admin.get(`/shipments/${shipment.id}`)).status).toBe('IN_TRANSIT');
    });

    it('the code from the email confirms the delivery: DELIVERED, receipt emailed', async () => {
        await driver.api.post(`/deliveries/${shipment.id}/confirm`, { otp: otpFromEmail });
        await waitForShipmentStatus(biz, shipment.id, 'DELIVERED');
        await waitForMail(shipment.recipientEmail, /^Delivered: package/);

        const publicView = await new Api('public').get(`/shipments/track/${shipment.trackingCode}`);
        expect(publicView.status).toBe('DELIVERED');
    });

    it('afterwards: assignment COMPLETED, driver AVAILABLE with no active work, trip closed', async () => {
        await eventually(async () => (await assignments(biz, shipment.id))[0].status === 'COMPLETED', {
            description: 'dispatch to mark the assignment COMPLETED',
        });
        await waitForShift(driver, 'AVAILABLE');
        expect(await driver.api.get('/assignment-offers/active')).toEqual([]);

        await eventually(async () => (await biz.admin.get(`/tracking/trips/${shipment.id}/replay`)).status === 'DELIVERED', {
            description: 'tracking to close the trip',
        });

        // The delivery is finished: the driver can no longer act on it.
        const late = await driver.api.request('POST', `/deliveries/${shipment.id}/start`);
        expect(late.status).toBe(403);
    });

    it('another business cannot see this shipment or its driver', async () => {
        const other = await registerBusiness();
        expect((await other.admin.request('GET', `/shipments/${shipment.id}`)).status).toBe(404);
        expect((await other.admin.request('GET', `/drivers/${driver.driverId}`)).status).toBe(404);
        expect((await other.admin.request('GET', `/tracking/drivers/${driver.driverId}/position`)).status).toBe(404);
        expect(await other.admin.get(`/assignments/by-shipment/${shipment.id}`)).toEqual([]);
    });
});
