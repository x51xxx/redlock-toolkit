/**
 * Real Redis test utilities.
 * Provides helpers for integration tests that connect to a real Redis instance.
 */

import Redis, { type RedisOptions } from 'ioredis';
import RedlockToolkit from '../src/index';
import { createMockClients } from '../src/testing';

/** REDLOCK_TEST_CLIENT=mock: one in-memory node per db index, shared by every client of that db. */
function mockNode(db: number): Redis {
  return createMockClients(1, { basePort: 50_000 + db })[0] as unknown as Redis;
}
import type { RedlockToolkitConfig } from '../src/core/types';

/**
 * Test Redis target. Defaults to localhost:6379 (unchanged behavior), but each piece is
 * env-overridable so the FLUSHDB-heavy integration tests can be pointed at a DISPOSABLE instance
 * instead of a shared dev Redis:
 *   REDLOCK_TEST_REDIS_HOST  (default "localhost")
 *   REDLOCK_TEST_REDIS_PORT  (default 6379)
 *   REDLOCK_TEST_REDIS_DB    (default 0 — base db index; multi-client tests use db..db+count-1)
 */
const TEST_HOST = process.env.REDLOCK_TEST_REDIS_HOST ?? 'localhost';
const TEST_PORT = Number(process.env.REDLOCK_TEST_REDIS_PORT) || 6379;
const TEST_DB_BASE = Number(process.env.REDLOCK_TEST_REDIS_DB) || 0;

/**
 * Check if the (configured) Redis is reachable.
 */
export async function isRedisAvailable(): Promise<boolean> {
  if (process.env.REDLOCK_TEST_CLIENT === 'mock') return true;
  const client = new Redis({
    host: TEST_HOST,
    port: TEST_PORT,
    db: TEST_DB_BASE,
    lazyConnect: true,
    connectTimeout: 1000,
    maxRetriesPerRequest: 0,
  });
  // Suppress ioredis unhandled error event
  client.on('error', () => {});
  try {
    await client.connect();
    const pong = await client.ping();
    await client.quit();
    return pong === 'PONG';
  } catch {
    try { await client.disconnect(); } catch { /* ignore */ }
    return false;
  }
}

/**
 * Create `count` ioredis clients on the configured host/port with db indices base..base+count-1.
 * Pass a distinct `dbBase` per test FILE: suites run in parallel vitest workers, and a flushdb
 * from one file wipes another file's locks mid-test if they share a database index.
 */
export function createRedisClients(count: number, dbBase: number = TEST_DB_BASE): Redis[] {
  if (process.env.REDLOCK_TEST_CLIENT === 'mock') {
    return Array.from({ length: count }, (_, i) => mockNode(dbBase + i));
  }
  return Array.from({ length: count }, (_, i) =>
    new Redis({
      host: TEST_HOST,
      port: TEST_PORT,
      db: dbBase + i,
      maxRetriesPerRequest: 3,
    }),
  );
}

/**
 * Create one ioredis client on the configured host/port with custom options
 * (e.g. `lazyConnect`, `enableOfflineQueue`) for tests that need them.
 */
export function createRedisClient(db: number, extra: RedisOptions = {}): Redis {
  if (process.env.REDLOCK_TEST_CLIENT === 'mock') return mockNode(db);
  return new Redis({
    host: TEST_HOST,
    port: TEST_PORT,
    db,
    maxRetriesPerRequest: 1,
    ...extra,
  });
}

/**
 * FLUSHDB on each client (flushes only the selected database).
 */
export async function flushClients(clients: Redis[]): Promise<void> {
  await Promise.all(clients.map((c) => c.flushdb()));
}

/**
 * Gracefully disconnect all clients.
 */
export async function disconnectClients(clients: Redis[]): Promise<void> {
  await closeToolkitClients(clients);
  await Promise.all(clients.map((c) => c.quit().catch(() => { /* ignore */ })));
}

/**
 * Client library the toolkit under test talks through. `ioredis` (default) passes the given clients as they
 * are; `redis`, `redis4` or `redis5` (node-redis 6, 4, 5) give the toolkit node-redis clients on the same
 * host/port/db, while the tests keep their ioredis clients for raw assertions:
 *   REDLOCK_TEST_CLIENT=redis4 pnpm vitest run tests/real-redis.test.ts
 */
export const TEST_CLIENT = process.env.REDLOCK_TEST_CLIENT ?? 'ioredis';

interface NodeRedisTestClient {
  connect(): Promise<unknown>;
  isOpen: boolean;
  on(event: 'error', listener: (error: Error) => void): unknown;
  quit?(): Promise<unknown>;
  close?(): Promise<unknown>;
}
const nodeRedisClients = new Map<Redis, NodeRedisTestClient[]>();

/** The toolkit-side counterpart of an ioredis test client, per REDLOCK_TEST_CLIENT. */
export function toolkitClient(client: Redis): RedlockToolkitConfig['clients'][number] {
  if (TEST_CLIENT === 'ioredis' || TEST_CLIENT === 'mock') return client;
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const { createClient } = require(TEST_CLIENT) as {
    createClient(options: object): NodeRedisTestClient;
  };
  const { host, port, db } = client.options;
  const nodeClient = createClient({ socket: { host, port }, database: db ?? 0 });
  nodeClient.on('error', () => {});
  // Commands sent before the connection is up are queued by node-redis
  void nodeClient.connect().catch(() => {});
  nodeRedisClients.set(client, [...(nodeRedisClients.get(client) ?? []), nodeClient]);
  return nodeClient as unknown as RedlockToolkitConfig['clients'][number];
}

/** Close the node-redis clients toolkitClient() created for these ioredis clients. */
export async function closeToolkitClients(clients: Redis[]): Promise<void> {
  const open = clients.flatMap((c) => nodeRedisClients.get(c) ?? []);
  clients.forEach((c) => nodeRedisClients.delete(c));
  await Promise.all(
    open.map((c) => (c.isOpen ? (c.close ?? c.quit)!.call(c).catch(() => {}) : undefined)),
  );
}

/**
 * Create a RedlockToolkit with sensible test defaults.
 */
export function createToolkit(
  clients: Redis[],
  overrides: Partial<RedlockToolkitConfig> = {},
): RedlockToolkit {
  return new RedlockToolkit({
    clients: clients.map(toolkitClient),
    defaultLockOptions: {
      ttl: 2000,
      retryCount: 3,
      retryDelay: 100,
      retryJitter: 50,
      driftFactor: 0.01,
      autoExtendThreshold: 500,
    },
    circuitBreaker: {
      failureThreshold: 1000,
      resetTimeout: 60000,
      maxRetries: 3,
      operationTimeout: 5000,
    },
    enableMetrics: true,
    ...overrides,
  });
}

/**
 * Create a single ioredis client that will never connect (for partial quorum tests).
 */
export function createUnreachableClient(): Redis {
  const client = new Redis({
    host: 'localhost',
    port: 16379, // nothing listens here
    connectTimeout: 200,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
    enableOfflineQueue: false,
    lazyConnect: true,
  });
  client.on('error', () => {});
  return client;
}

/**
 * Async sleep helper.
 */
export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
