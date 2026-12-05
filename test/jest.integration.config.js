// Integration tests: black-box workflows against the full system (docker/docker-compose.test.yml),
// driven through the API gateway. Start the stack first: `pnpm test:stack:up`.
/** @type {import('jest').Config} */
module.exports = {
    rootDir: '..',
    roots: ['<rootDir>/test/integration'],
    testRegex: '\\.int-spec\\.ts$',
    moduleFileExtensions: ['js', 'json', 'ts'],
    transform: { '^.+\\.ts$': 'ts-jest' },
    testEnvironment: 'node',
    globalSetup: '<rootDir>/test/integration/global-setup.ts',
    // Workflows share one running system (and one Mailpit inbox): run files one at a time.
    maxWorkers: 1,
    testTimeout: 180_000,
    verbose: true,
};
