import { defineConfig } from 'vitest/config';

// Integration tests against a local AWS emulator (moto_server or LocalStack)
// at WORKFLOW_AWS_ENDPOINT. The global setup starts moto_server when nothing
// answers there, and creates the table, queues and bucket.
export default defineConfig({
  test: {
    include: ['test/integration/**/*.test.ts'],
    globalSetup: ['test/integration/global-setup.ts'],
    testTimeout: 60_000,
    hookTimeout: 60_000,
    fileParallelism: false,
    // Transformed rather than loaded by Node, so that a test file's vi.mock
    // reaches the modules the suite imports (world-testing-encrypted).
    server: { deps: { inline: ['@workflow/world-testing'] } },
  },
});
