// Environment for component tests. Runs in every test file BEFORE any service code is imported
// (some modules read env at import time, e.g. dispatch's DSP_* timers).
//
// Each service gets its own "_ct" database and a dedicated Redis (redis-component in the test
// stack), so component tests never touch the integration stack's data.
import { join } from 'path';
import { pgUrl } from '../support/env';

const ROOT = join(__dirname, '..', '..');

const env: Record<string, string> = {
    NODE_ENV: 'test',
    JWT_SECRET: 'component-jwt-secret',
    JWT_REFRESH_SECRET: 'component-jwt-refresh-secret',
    GOOGLE_CLIENT_ID: 'test-google-client-id', // identity's Google strategy refuses to boot without these
    GOOGLE_CLIENT_SECRET: 'test-google-client-secret',
    GOOGLE_CALLBACK_URL: 'http://localhost:3001/auth/google/callback',
    FIELD_KEY_CURRENT: 'v1',
    FIELD_KEY_V1: 'bG9naWZsb3ctdGVzdC1maWVsZC1rZXktMzJieXRlcyE=',
    REDIS_HOST: process.env.TEST_COMPONENT_REDIS_HOST ?? 'localhost',
    REDIS_PORT: process.env.TEST_COMPONENT_REDIS_PORT ?? '16380',
    KAFKA_BROKER: 'fake-kafka:9092', // never contacted: kafkajs is replaced by test/component/fake-kafka.ts

    IDENTITY_DATABASE_URL: pgUrl('logiflow_identity_ct'),
    SHIPMENT_DATABASE_URL: pgUrl('logiflow_shipment_ct'),
    DISPATCH_DATABASE_URL: pgUrl('logiflow_dispatch_ct'),
    DRIVER_DATABASE_URL: pgUrl('logiflow_driver_ct'),
    NOTIFICATION_DATABASE_URL: pgUrl('logiflow_notification_ct'),

    // Calls to other services go to these hosts; tests answer them with a stubbed fetch.
    IDENTITY_URL: 'http://identity.component.test',
    SHIPMENT_URL: 'http://shipment.component.test',

    // Real emails go to the test stack's Mailpit (SMTP on 11025).
    SMTP_HOST: process.env.TEST_SMTP_HOST ?? 'localhost',
    SMTP_PORT: process.env.TEST_SMTP_PORT ?? '11025',
    SMTP_SECURE: 'false',
    EMAIL_FROM: 'LogiFlow Component <noreply@logiflow.test>',
    EMAIL_TEMPLATES_DIR: join(ROOT, 'apps/notification-service/src/email/templates'),
    FRONTEND_URL: 'http://localhost:5173',

    // Short offer timeout so timeout paths are testable in seconds.
    DSP_ASSIGNMENT_TIMEOUT_SECONDS: '3',
    DSP_NO_DRIVER_GRACE_SECONDS: '600',
};

for (const [key, value] of Object.entries(env)) process.env[key] = value;
for (const key of ['SMTP_USER', 'SMTP_PASS', 'RESEND_API_KEY', 'BREVO_API_KEY', 'EXPOSE_INVITE_TOKEN', 'COOKIE_SECURE']) {
    delete process.env[key];
}
