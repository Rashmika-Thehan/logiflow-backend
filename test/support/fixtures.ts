// Builds the actors a workflow needs, using only the public API, the same way real users would.
// Every call creates fresh, uniquely named data, so test files never depend on each other.
import { randomBytes } from 'crypto';
import { Api } from './api';
import { eventually } from './eventually';
import { extract, waitForMail } from './mailpit';

export const PASSWORD = 'Test-Passw0rd!';

// Colombo: the pickup branch, and drivers placed near it.
export const BRANCH_LOCATION = { lat: 6.9271, lng: 79.8612 };

const uid = () => randomBytes(4).toString('hex');
export const testEmail = (prefix: string) => `${prefix}-${uid()}@logiflow.test`;

const inDays = (days: number) => new Date(Date.now() + days * 86_400_000).toISOString();

export interface Business {
    admin: Api;
    tenantId: string;
    adminEmail: string;
    branchId: string;
}

export interface Driver {
    api: Api;
    driverId: string;
    email: string;
    vehicleId: string;
}

/** Registers a new organization, logs its admin in and gives it a pickup branch with coordinates. */
export async function registerBusiness(name = `Test Co ${uid()}`): Promise<Business> {
    const admin = new Api('business-admin');
    const adminEmail = testEmail('admin');
    const reg = await admin.post('/auth/register', { tenantName: name, email: adminEmail, password: PASSWORD });
    admin.accessToken = reg.accessToken;
    admin.refreshToken = reg.refreshToken;
    const me = await admin.get('/auth/me');

    const branch = await admin.post('/branches', {
        name: 'Main warehouse',
        address: '1 Harbour Road, Colombo',
        latitude: BRANCH_LOCATION.lat,
        longitude: BRANCH_LOCATION.lng,
    });
    await admin.patch(`/branches/${branch.id}/default`);
    return { admin, tenantId: me.tenantId, adminEmail, branchId: branch.id };
}

/**
 * Invites a team member, reads the invite link from the email (Mailpit), accepts it and logs in.
 * Returns the logged-in client and the new user's id.
 */
export async function inviteMember(biz: Business, role: 'DRIVER' | 'DISPATCHER', label = role.toLowerCase()) {
    const email = testEmail(label);
    await biz.admin.post('/invitations', { email, role });
    const mail = await waitForMail(email, /invited to join/i);
    const token = extract(mail, /accept-invite#token=([0-9a-f]{64})/);

    const api = new Api(label);
    await api.post('/invitations/accept', { token, fullName: `Test ${label}`, phone: '+94 77 123 4567', password: PASSWORD });
    await api.login(email, PASSWORD);
    const me = await api.get('/auth/me');
    return { api, email, userId: me.userId as string };
}

export interface DriverOptions {
    maxWeightKg?: number;
    location?: { lat: number; lng: number };
    /** Leave the driver OFFLINE (fully onboarded, but not taking work yet). */
    offline?: boolean;
}

/**
 * Onboards a business driver end to end: invite + accept, driver profile, vehicle with insurance,
 * license verification, location, then AVAILABLE. Waits until dispatch sees the driver as a candidate.
 */
export async function onboardDriver(biz: Business, opts: DriverOptions = {}): Promise<Driver> {
    const { maxWeightKg = 500, location = { lat: BRANCH_LOCATION.lat + 0.01, lng: BRANCH_LOCATION.lng + 0.01 } } = opts;
    const { api, email, userId } = await inviteMember(biz, 'DRIVER', 'driver');

    await biz.admin.post('/drivers', {
        userId,
        licenseNumber: `B${uid()}`,
        licenseExpiry: inDays(730),
        emergencyContactName: 'Next Of Kin',
        emergencyContactPhone: '+94 77 765 4321',
    });
    const vehicle = await biz.admin.post('/vehicles', {
        licensePlate: `T-${uid()}`.toUpperCase(),
        vehicleClass: 'VAN',
        maxWeightKg,
        volumeM3: 8,
        insuranceExpiry: inDays(365),
    });
    await biz.admin.patch(`/vehicles/${vehicle.id}/assign/${userId}`);
    await biz.admin.patch(`/drivers/${userId}/verify-license`);
    await api.patch('/drivers/me/location', location);

    const driver = { api, driverId: userId, email, vehicleId: vehicle.id };
    if (!opts.offline) await goAvailable(biz, driver);
    return driver;
}

/** Sets the driver AVAILABLE and waits until dispatch's driver view has caught up. */
export async function goAvailable(biz: Business, driver: Driver) {
    await driver.api.patch('/drivers/me/shift', { status: 'AVAILABLE' });
    await waitForCandidate(biz, driver.driverId);
}

export function waitForCandidate(biz: Business, driverId: string) {
    const { lat, lng } = BRANCH_LOCATION;
    return eventually(
        async () => {
            const list = await biz.admin.get<any[]>(`/assignments/candidates?weightKg=1&lat=${lat}&lng=${lng}`);
            return list.find((c) => c.driverId === driverId);
        },
        { description: `dispatch to list driver ${driverId} as a candidate` },
    );
}

export async function createShipment(biz: Business, overrides: Record<string, unknown> = {}) {
    return biz.admin.post('/shipments', {
        pickupBranchId: biz.branchId,
        recipientName: 'Recipient Person',
        recipientPhone: '+94 71 555 0101',
        recipientAddress: '42 Galle Road, Colombo 03',
        recipientLat: 6.9,
        recipientLng: 79.85,
        recipientEmail: testEmail('recipient'),
        weightKg: 5,
        lengthCm: 30,
        widthCm: 20,
        heightCm: 15,
        priority: 'STANDARD',
        ...overrides,
    });
}

export const getShipment = (biz: Business, id: string) => biz.admin.get(`/shipments/${id}`);

/** Waits for the shipment to reach `status` (via the admin's view) and returns it. */
export function waitForShipmentStatus(biz: Business, id: string, status: string, timeoutMs = 45_000) {
    let seen = '?';
    return eventually(
        async () => {
            const s = await getShipment(biz, id);
            seen = s.status;
            return s.status === status ? s : undefined;
        },
        { timeoutMs, description: `shipment ${id} to become ${status} (last seen: ${seen})` },
    );
}

/** Waits until the driver has a pending offer for the shipment, and returns it. */
export function waitForOffer(driver: Driver, shipmentId: string, timeoutMs = 45_000) {
    return eventually(
        async () => (await driver.api.get<any[]>('/assignment-offers/mine')).find((o) => o.shipmentId === shipmentId),
        { timeoutMs, description: `an offer for shipment ${shipmentId} to driver ${driver.driverId}` },
    );
}

/** Polls both drivers until one of them holds an offer for the shipment. */
export async function waitForOfferToAnyOf(drivers: Driver[], shipmentId: string, timeoutMs = 45_000) {
    return eventually(
        async () => {
            for (const d of drivers) {
                const offer = (await d.api.get<any[]>('/assignment-offers/mine')).find((o) => o.shipmentId === shipmentId);
                if (offer) return { driver: d, offer };
            }
            return undefined;
        },
        { timeoutMs, description: `an offer for shipment ${shipmentId}` },
    );
}

export const driverProfile = (driver: Driver) => driver.api.get('/drivers/me');

export function waitForShift(driver: Driver, shiftStatus: string) {
    return eventually(
        async () => {
            const me = await driverProfile(driver);
            return me.shiftStatus === shiftStatus ? me : undefined;
        },
        { description: `driver ${driver.driverId} to be ${shiftStatus}` },
    );
}

export const assignments = (biz: Business, shipmentId: string) => biz.admin.get<any[]>(`/assignments/by-shipment/${shipmentId}`);

/** Accepts an offer and waits until the shipment is ASSIGNED to that driver. */
export async function acceptOffer(biz: Business, driver: Driver, shipmentId: string) {
    const offer = await waitForOffer(driver, shipmentId);
    await driver.api.post(`/assignment-offers/${offer.id}/respond`, { decision: 'ACCEPT' });
    return waitForShipmentStatus(biz, shipmentId, 'ASSIGNED');
}

export function waitForAlert(biz: Business, match: (a: any) => boolean, description: string) {
    return eventually(async () => (await biz.admin.get<any[]>('/alerts?includeAcknowledged=true')).find(match), {
        description,
    });
}
