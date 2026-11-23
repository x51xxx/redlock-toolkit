import { defineConfig } from 'vitest/config';

// Example systems run against real infrastructure started by harness/global-setup.ts:
// three disposable redis-server processes and a Postgres container (Docker).
//   pnpm run test:examples
export default defineConfig({
  test: {
    root: __dirname,
    environment: 'node',
    include: ['**/*.test.ts'],
    globalSetup: ['./harness/global-setup.ts'],
    testTimeout: 60_000,
    hookTimeout: 90_000,
    // Timing-sensitive scenarios (lease loss, TTL expiry) are more reliable without CPU contention.
    fileParallelism: false,
  },
});
