// In-memory stand-in for kafkajs, used by component tests (wired in through moduleNameMapper in
// test/jest.component.config.js, so the service code is unchanged).
//
// A component test boots ONE service with its real code, Postgres and Redis. Kafka is replaced by
// this bus so the test controls the service's edges exactly:
//   - bus.deliver(topic, envelope)   plays an event from another service into this one's consumers
//   - bus.waitFor(topic, type, pred) waits for an event this service published (e.g. from its outbox)
//
// Only the parts of the kafkajs API the services use are implemented.

export enum logLevel {
    NOTHING = 0,
    ERROR = 1,
    WARN = 2,
    INFO = 4,
    DEBUG = 5,
}

export const Partitioners = {
    DefaultPartitioner: () => () => 0,
    LegacyPartitioner: () => () => 0,
};

export interface SentMessage {
    topic: string;
    key: string | null;
    envelope: { eventId?: string; type: string; tenantId: string; occurredAt?: string; payload: any };
}

type EachMessage = (payload: any) => Promise<void>;

class FakeBus {
    readonly sent: SentMessage[] = [];
    private readonly consumers = new Set<FakeConsumer>();
    private offset = 0;

    register(consumer: FakeConsumer) {
        this.consumers.add(consumer);
    }
    unregister(consumer: FakeConsumer) {
        this.consumers.delete(consumer);
    }

    record(topic: string, messages: { key?: string | Buffer | null; value: string | Buffer | null }[]) {
        for (const m of messages) {
            this.sent.push({
                topic,
                key: m.key == null ? null : String(m.key),
                envelope: JSON.parse(String(m.value)),
            });
        }
    }

    /**
     * True once every consumer the service created is subscribed and running. Consumers are created
     * in constructors (during DI), so after app.init() they all exist; a service with none is ready.
     */
    get ready() {
        return [...this.consumers].every((c) => c.running);
    }

    /**
     * Delivers one event to every running consumer subscribed to `topic`, the way Kafka would,
     * and waits until all of them have handled it. Handler errors are re-thrown.
     */
    async deliver(topic: string, envelope: Partial<SentMessage['envelope']> & { type: string; tenantId: string; payload: any }) {
        const full = { eventId: `evt-${Date.now()}-${++this.offset}`, occurredAt: new Date().toISOString(), ...envelope };
        const message = {
            key: Buffer.from(full.tenantId),
            value: Buffer.from(JSON.stringify(full)),
            offset: String(this.offset),
            timestamp: String(Date.now()),
            headers: {},
        };
        const targets = [...this.consumers].filter((c) => c.running && c.topics.has(topic));
        if (targets.length === 0) throw new Error(`No running consumer is subscribed to ${topic}`);
        for (const c of targets) {
            await c.handler!({
                topic,
                partition: 0,
                message,
                heartbeat: async () => undefined,
                pause: () => () => undefined,
            });
        }
        return full;
    }

    /** Published events, optionally filtered. */
    published(topic?: string, type?: string) {
        return this.sent.filter((m) => (!topic || m.topic === topic) && (!type || m.envelope.type === type));
    }

    /** Waits for this service to publish a matching event (outboxes poll every 2s). */
    async waitFor(topic: string, type: string, match: (payload: any, m: SentMessage) => boolean = () => true, timeoutMs = 15_000) {
        const deadline = Date.now() + timeoutMs;
        for (;;) {
            const hit = this.sent.find((m) => m.topic === topic && m.envelope.type === type && match(m.envelope.payload, m));
            if (hit) return hit;
            if (Date.now() > deadline) {
                const seen = this.sent.map((m) => `${m.topic}:${m.envelope.type}`).join(', ') || 'nothing';
                throw new Error(`Timed out waiting for ${topic}:${type}. Published so far: ${seen}`);
            }
            await new Promise((r) => setTimeout(r, 100));
        }
    }

    /** Waits until every consumer the service started is running (they connect asynchronously). */
    async waitUntilReady(timeoutMs = 10_000) {
        const deadline = Date.now() + timeoutMs;
        while (!this.ready) {
            if (Date.now() > deadline) throw new Error('Kafka consumers did not start');
            await new Promise((r) => setTimeout(r, 25));
        }
    }

    reset() {
        this.sent.length = 0;
    }
}

export const bus = new FakeBus();

class FakeConsumer {
    readonly topics = new Set<string>();
    handler?: EachMessage;
    running = false;

    constructor(readonly groupId: string) {
        bus.register(this);
    }
    async connect() {}
    async subscribe(opts: { topic?: string | RegExp; topics?: (string | RegExp)[] }) {
        for (const t of opts.topics ?? [opts.topic!]) this.topics.add(String(t));
    }
    async run(opts: { eachMessage?: EachMessage }) {
        if (!opts.eachMessage) throw new Error('fake-kafka supports eachMessage only');
        this.handler = opts.eachMessage;
        this.running = true;
    }
    async disconnect() {
        this.running = false;
        bus.unregister(this);
    }
    async stop() {
        this.running = false;
    }
    on() {
        return () => undefined;
    }
    get events() {
        return {};
    }
}

class FakeProducer {
    async connect() {}
    async disconnect() {}
    async send(record: { topic: string; messages: { key?: string | null; value: string | Buffer | null }[] }) {
        bus.record(record.topic, record.messages);
        return [{ topicName: record.topic, partition: 0, errorCode: 0 }];
    }
    on() {
        return () => undefined;
    }
    get events() {
        return {};
    }
}

class FakeAdmin {
    async connect() {}
    async disconnect() {}
    async createTopics() {
        return true;
    }
    async listTopics() {
        return [];
    }
}

export class Kafka {
    constructor(readonly config: unknown) {}
    consumer(opts: { groupId: string }) {
        return new FakeConsumer(opts.groupId);
    }
    producer() {
        return new FakeProducer();
    }
    admin() {
        return new FakeAdmin();
    }
}
