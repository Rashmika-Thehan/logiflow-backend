// Component tests: one service at a time, in-process, with its real Nest module, real Postgres and
// Redis (from the test stack), and Kafka replaced by an in-memory fake (test/component/fake-kafka.ts).
// Needs only the stack's infrastructure: `pnpm test:stack:up --infra-only`.
/** @type {import('jest').Config} */
module.exports = {
    rootDir: '..',
    roots: ['<rootDir>/apps'],
    testRegex: '\\.component-spec\\.ts$',
    moduleFileExtensions: ['js', 'json', 'ts'],
    transform: {
        '^.+\\.ts$': 'ts-jest',
        // Some @nestjs v12 packages ship ESM only (no CommonJS entry); only those .js files are
        // compiled (see transformIgnorePatterns), by a small ESM -> CommonJS transformer.
        '^.+\\.js$': '<rootDir>/test/component/esm-to-cjs.js',
    },
    transformIgnorePatterns: ['^(?!.*@nestjs/(passport|jwt|schedule|mapped-types|bullmq|bull-shared)/).*node_modules/'],
    moduleNameMapper: {
        // Every `import ... from 'kafkajs'` (services and libs) gets the in-memory bus.
        '^kafkajs$': '<rootDir>/test/component/fake-kafka.ts',
        '^@app/common(|/.*)$': '<rootDir>/libs/common/src/$1',
        '^@app/contracts(|/.*)$': '<rootDir>/libs/contracts/src/$1',
    },
    testEnvironment: 'node',
    globalSetup: '<rootDir>/test/component/global-setup.ts',
    setupFiles: ['<rootDir>/test/component/setup-env.ts'],
    // Each service's tests share that service's test database: run files one at a time.
    maxWorkers: 1,
    testTimeout: 60_000,
    verbose: true,
};
