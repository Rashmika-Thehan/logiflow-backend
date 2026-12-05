import { EVENT_TYPES } from '@app/contracts';
import { DriverCandidate } from '../drivers/driver-directory.port';
import { MatchingService } from './matching.service';

// Only the DI token is needed; the real module pulls in Prisma and the whole auth library.
jest.mock('../prisma/prisma.module', () => ({ TENANT_PRISMA: 'TENANT_PRISMA' }));

// Minimal in-memory stand-in for the tenant-scoped Prisma client: just the calls MatchingService makes.
function fakeDb() {
    const assignments: any[] = [];
    const events: any[] = [];
    let seq = 0;

    const matches = (row: any, where: any = {}) =>
        Object.entries(where).every(([k, v]: [string, any]) =>
            v && typeof v === 'object' && Array.isArray(v.in) ? v.in.includes(row[k]) : row[k] === v,
        );
    const sorted = (orderBy?: any) => {
        const desc = orderBy?.createdAt === 'desc';
        return [...assignments].sort((a, b) => (desc ? b.seq - a.seq : a.seq - b.seq));
    };

    const db: any = {
        assignments,
        events,
        $executeRaw: async () => 0,
        $transaction: async (fn: (tx: any) => any) => fn(db),
        tenantDispatchSettings: { findUnique: async () => null },
        outboxEvent: { create: async ({ data }: any) => (events.push(data), data) },
        assignment: {
            findFirst: async ({ where, orderBy }: any = {}) => sorted(orderBy).find((r) => matches(r, where)) ?? null,
            count: async ({ where }: any = {}) => assignments.filter((r) => matches(r, where)).length,
            create: async ({ data }: any) => {
                const row = { id: `a${++seq}`, seq, createdAt: new Date(), respondBy: null, ...data };
                assignments.push(row);
                return row;
            },
            updateMany: async ({ where, data }: any) => {
                const hit = assignments.filter((r) => matches(r, where));
                hit.forEach((r) => Object.assign(r, data));
                return { count: hit.length };
            },
        },
    };
    return db;
}

const shipment = { weightKg: 5, recipientLat: null, recipientLng: null };
const driver = (id: string): DriverCandidate => ({
    driverId: id, status: 'AVAILABLE', lat: null, lng: null, maxWeightKg: 100, currentActiveAssignments: 0, pool: 'OWN',
});
const failedEvents = (db: any) => db.events.filter((e: any) => e.eventType === EVENT_TYPES.DISPATCH_FAILED);
const waitingRows = (db: any) => db.assignments.filter((a: any) => a.status === 'NO_CANDIDATES');

describe('MatchingService: no driver available', () => {
    let db: any;
    let candidates: DriverCandidate[];
    let matching: MatchingService;

    beforeEach(() => {
        db = fakeDb();
        candidates = [];
        matching = new MatchingService(db, { listCandidates: async () => candidates });
    });

    it('waits instead of failing: one waiting row with a deadline, no DISPATCH_FAILED yet', async () => {
        await matching.assign('t1', 's1', shipment);

        expect(waitingRows(db)).toHaveLength(1);
        expect(waitingRows(db)[0].respondBy.getTime()).toBeGreaterThan(Date.now() + 590_000); // ~10 min default
        expect(failedEvents(db)).toHaveLength(0);
    });

    it('retrying while still nobody is available adds no rows and no events', async () => {
        await matching.assign('t1', 's1', shipment);
        const id = waitingRows(db)[0].id;
        for (let i = 0; i < 5; i++) await matching.assign('t1', 's1', shipment, [], { retryOf: id });

        expect(db.assignments).toHaveLength(1);
        expect(failedEvents(db)).toHaveLength(0);
    });

    it('after the deadline it gives up exactly once: row closed, one DISPATCH_FAILED', async () => {
        await matching.assign('t1', 's1', shipment);
        const row = waitingRows(db)[0];
        row.respondBy = new Date(Date.now() - 1000); // grace period over

        await matching.assign('t1', 's1', shipment, [], { retryOf: row.id });
        await matching.assign('t1', 's1', shipment, [], { retryOf: row.id }); // the next run finds it closed

        expect(row.status).toBe('CANCELLED');
        expect(failedEvents(db)).toHaveLength(1);
        expect(failedEvents(db)[0].payload).toEqual({ shipmentId: 's1', reason: 'NO_ELIGIBLE_DRIVER' });
    });

    it('a driver freeing up during the wait gets the offer, and the wait ends', async () => {
        await matching.assign('t1', 's1', shipment);
        const row = waitingRows(db)[0];
        candidates = [driver('d1')];

        await matching.assign('t1', 's1', shipment, [], { retryOf: row.id });

        expect(row.status).toBe('CANCELLED');
        const offer = db.assignments.find((a: any) => a.status === 'PENDING_ACCEPTANCE');
        expect(offer.driverId).toBe('d1');
        expect(failedEvents(db)).toHaveLength(0);
    });

    it('never offers a shipment whose wait was closed meanwhile (cancelled or failed)', async () => {
        await matching.assign('t1', 's1', shipment);
        const row = waitingRows(db)[0];
        row.status = 'CANCELLED'; // what AssignmentLifecycleService does when the shipment closes
        candidates = [driver('d1')];

        await matching.assign('t1', 's1', shipment, [], { retryOf: row.id });

        expect(db.assignments.some((a: any) => a.status === 'PENDING_ACCEPTANCE')).toBe(false);
        expect(db.events).toHaveLength(0);
    });

    it('when an offer later times out with nobody left, a fresh grace period starts', async () => {
        candidates = [driver('d1')];
        await matching.assign('t1', 's1', shipment); // offered to d1
        db.assignments[0].status = 'TIMED_OUT';
        candidates = [];

        await matching.redispatch('t1', 's1', shipment, ['d1']);

        expect(waitingRows(db)).toHaveLength(1);
        expect(failedEvents(db)).toHaveLength(0);
    });
});
