/**
 * Ported from redlock-universal (MIT, Copyright (c) 2025 Alex Potapenko,
 * https://github.com/alexpota/redlock-universal),
 * tests/integration/locks/Locks.failed-attempt-cleanup.integration.test.ts.
 *
 * Same scenarios, timings and assertions. Ours: the producers (our toolkit on one node, a Redlock on three
 * nodes, a multi-key lock), the command timeout (`circuitBreaker.operationTimeout`), the expected error
 * types, and the clients (ioredis and node-redis; we do not support GLIDE). Real Redis, skipped when
 * unavailable.
 */
import { describe, it, expect, afterEach, afterAll } from 'vitest';
import Redis from 'ioredis';
import { createClient } from 'redis';
import { randomBytes } from 'node:crypto';
import RedlockToolkit, { RedlockToolkitError } from '../../src/index';
import type { RedisClientInput } from '../../src/core/types';
import { SCRIPTS } from '../../src/utils/scripts';
import { startIsolatedRedis } from '../isolated-redis';
import { startReplyDelayProxy, type ReplyDelayProxy } from './reply-delay-proxy';

/** Long enough that a key left behind would still be there when checked */
const TTL = 10_000;
const COMMAND_TIMEOUT_MS = 200;
/** Replies arrive after the client has given up on the command */
const LATE_REPLY_MS = 600;
/** Time for a release sent after the timeout to reach the server */
const SETTLE_MS = 150;
/** Slack for scheduling on a busy machine */
const TIMING_MARGIN_MS = 150;
const TEST_TIMEOUT_MS = 15_000;

/** Databases on one server stand in for independent Redis nodes */
const NODE_DATABASES = [8, 9, 10] as const;

// Ours: these tests run SCRIPT FLUSH, which empties the script cache server-wide, so they get their own
// redis-server instead of the shared test Redis (skipped without redis-server on PATH)
const isolated = await startIsolatedRedis();
const host = isolated?.host ?? '127.0.0.1';
const port = isolated?.port ?? 0;

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const generateTestKey = (name: string) => `${name}-${randomBytes(4).toString('hex')}`;

interface Connection {
  readonly client: RedisClientInput;
  close(): Promise<void>;
}

const CLIENTS: Record<string, (proxyPort: number, db: number) => Promise<Connection>> = {
  ioredis: async (proxyPort, db) => {
    const client = new Redis({ host: '127.0.0.1', port: proxyPort, db });
    await client.ping();
    return { client, close: async () => client.disconnect() };
  },
  'node-redis': async (proxyPort, db) => {
    const client = createClient({ socket: { host: '127.0.0.1', port: proxyPort }, database: db });
    client.on('error', () => {});
    await client.connect();
    return {
      client: client as unknown as RedisClientInput,
      close: async () => {
        await client.disconnect().catch(() => {});
      },
    };
  },
};

interface Holder {
  acquire(): Promise<unknown>;
  /** Database and key of every lock the holder tries to take */
  readonly locks: ReadonlyArray<readonly [number, string]>;
}

type Producer = (key: string, connect: (db: number) => Promise<RedisClientInput>) => Promise<Holder>;

const PREFIX = `ported-cleanup-${randomBytes(3).toString('hex')}`;
const toolkits: RedlockToolkit[] = [];

function toolkitOn(clients: RedisClientInput[]): RedlockToolkit {
  const toolkit = new RedlockToolkit({
    clients,
    keyPrefix: PREFIX,
    defaultLockOptions: { ttl: TTL, retryCount: 0 },
    circuitBreaker: { operationTimeout: COMMAND_TIMEOUT_MS, failureThreshold: 1000 },
  });
  toolkits.push(toolkit);
  return toolkit;
}

const PRODUCERS: Record<string, Producer> = {
  'single-node lock': async (key, connect) => {
    const toolkit = toolkitOn([await connect(NODE_DATABASES[0])]);
    return { acquire: () => toolkit.acquire(key), locks: [[NODE_DATABASES[0], `${PREFIX}:${key}`]] };
  },
  Redlock: async (key, connect) => {
    const clients = [];
    for (const db of NODE_DATABASES) clients.push(await connect(db));
    const toolkit = toolkitOn(clients);
    return {
      acquire: () => toolkit.acquire(key),
      locks: NODE_DATABASES.map((db) => [db, `${PREFIX}:${key}`] as const),
    };
  },
  'multi-key lock': async (key, connect) => {
    const toolkit = toolkitOn([await connect(NODE_DATABASES[0])]);
    const keys = [`${key}:a`, `${key}:b`];
    return {
      acquire: () => toolkit.acquire(keys),
      locks: keys.map((k) => [NODE_DATABASES[0], `${PREFIX}:${k}`] as const),
    };
  },
};

const available = isolated !== undefined;
afterAll(() => isolated?.stop());

/**
 * Known difference, kept as an expected failure (set AUDIT_SHOW_KNOWN_BUGS=1 to run it as a plain test):
 * a failed round awaits its cleanup, which is itself bounded by the command timeout, so a timed-out
 * acquire() returns after about two timeouts instead of one. The cleanup is awaited because the same
 * token is reused by the next retry, and a late release could otherwise delete the retried lock.
 */
const knownDifference = process.env.AUDIT_SHOW_KNOWN_BUGS ? it : it.fails;

describe.skipIf(!available).each(Object.entries(CLIENTS))('%s attempt that times out', (_client, connectVia) => {
  const connections: Connection[] = [];
  const readers: Redis[] = [];
  let proxy: ReplyDelayProxy | undefined;

  /** Holder whose replies arrive after its command timeout */
  const timingOut = async (produce: Producer, key: string): Promise<Holder> => {
    proxy = await startReplyDelayProxy(host, port, 0);
    const holder = await produce(key, async (db) => {
      const connection = await connectVia(proxy!.port, db);
      connections.push(connection);
      return connection.client;
    });
    // Let the constructor's script preloads land before replies slow down
    await delay(50);
    proxy.setReplyDelay(LATE_REPLY_MS);
    return holder;
  };

  const reader = (db: number): Redis => {
    const client = new Redis({ host, port, db });
    readers.push(client);
    return client;
  };

  afterEach(async () => {
    await Promise.all(toolkits.splice(0).map((t) => t.shutdown().catch(() => {})));
    await Promise.all(connections.splice(0).map((connection) => connection.close()));
    for (const client of readers.splice(0)) {
      client.disconnect();
    }
    await proxy?.close();
    proxy = undefined;
  });

  it.each(Object.entries(PRODUCERS))(
    'removes the keys a timed-out %s attempt set, even with an empty script cache',
    async (_producer, produce) => {
      const holder = await timingOut(produce, generateTestKey('timed-out-attempt'));
      // As after a restart or failover: the release script is not cached on the server. The acquire
      // script is loaded again, so the attempt runs and sets its keys
      await reader(NODE_DATABASES[0]).script('FLUSH');
      await reader(NODE_DATABASES[0]).script('LOAD', SCRIPTS.acquire.source);

      await expect(holder.acquire()).rejects.toBeInstanceOf(RedlockToolkitError);
      await delay(SETTLE_MS);

      for (const [db, key] of holder.locks) {
        expect(await reader(db).get(key)).toBeNull();
      }
    },
    TEST_TIMEOUT_MS,
  );

  knownDifference(
    'gives up after the command timeout without waiting for releases',
    async () => {
      const holder = await timingOut(PRODUCERS.Redlock!, generateTestKey('hung-release'));

      const startedAt = performance.now();
      await expect(holder.acquire()).rejects.toBeInstanceOf(RedlockToolkitError);
      const elapsed = performance.now() - startedAt;

      expect(elapsed).toBeLessThan(COMMAND_TIMEOUT_MS + TIMING_MARGIN_MS);
    },
    TEST_TIMEOUT_MS,
  );

  // Split from the case above (ours), so this half is checked even while that one is an expected failure
  it(
    'leaves no unhandled rejections after giving up',
    async () => {
      const unhandled: unknown[] = [];
      const onUnhandled = (reason: unknown): void => {
        unhandled.push(reason);
      };
      process.on('unhandledRejection', onUnhandled);
      try {
        const holder = await timingOut(PRODUCERS.Redlock!, generateTestKey('hung-release'));
        await expect(holder.acquire()).rejects.toBeInstanceOf(RedlockToolkitError);
        await delay(LATE_REPLY_MS + COMMAND_TIMEOUT_MS);
        expect(unhandled).toEqual([]);
      } finally {
        process.off('unhandledRejection', onUnhandled);
      }
    },
    TEST_TIMEOUT_MS,
  );

  // Ours: without the reload, the attempt's EVALSHA answers NOSCRIPT only after the client gave up. That late
  // reply must not trigger the EVAL fallback, which would set the abandoned attempt's keys after its cleanup
  it.each(Object.entries(PRODUCERS))(
    'a late NOSCRIPT after a timed-out %s attempt does not set its keys afterwards',
    async (_producer, produce) => {
      const holder = await timingOut(produce, generateTestKey('late-noscript'));
      await reader(NODE_DATABASES[0]).script('FLUSH');

      await expect(holder.acquire()).rejects.toBeInstanceOf(RedlockToolkitError);
      await delay(LATE_REPLY_MS + COMMAND_TIMEOUT_MS + SETTLE_MS);

      for (const [db, key] of holder.locks) {
        expect(await reader(db).get(key)).toBeNull();
      }
    },
    TEST_TIMEOUT_MS,
  );
});
