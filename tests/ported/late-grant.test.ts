/**
 * Ported from redlock-universal (MIT, Copyright (c) 2025 Alex Potapenko,
 * https://github.com/alexpota/redlock-universal), tests/integration/locks/Locks.late-grant.integration.test.ts.
 *
 * Same scenarios, timings and assertions; only the producers (our toolkit on one node, a Redlock on three
 * nodes, a multi-key lock) and the expected error type are ours. Real Redis, skipped when unavailable.
 */
import { describe, it, expect, afterEach } from 'vitest';
import Redis from 'ioredis';
import { randomBytes } from 'node:crypto';
import RedlockToolkit, { LockTimeoutError } from '../../src/index';
import { SCRIPTS } from '../../src/utils/scripts';
import { isRedisAvailable } from '../real-redis-setup';
import { startReplyDelayProxy, type ReplyDelayProxy } from './reply-delay-proxy';

const TTL = 300;
/** Replies arrive after the key has already expired on the server */
const LATE_REPLY_MS = 450;
const LONG_TTL = 2_000;
/** Replies arrive within the TTL, late enough to show up in the server's PTTL */
const SLOW_REPLY_MS = 150;
/** PTTL has 1 ms resolution */
const PTTL_RESOLUTION_MS = 1;
const POLL_DELAY_MS = 20;
const POLL_DEADLINE_MS = 2_000;
const TEST_TIMEOUT_MS = 15_000;

/** Databases on one server stand in for independent Redis nodes */
const NODE_DATABASES = [8, 9, 10] as const;

const host = process.env.REDLOCK_TEST_REDIS_HOST ?? 'localhost';
const port = Number(process.env.REDLOCK_TEST_REDIS_PORT) || 6379;

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const generateTestKey = (name: string) => `${name}-${randomBytes(4).toString('hex')}`;

/** A taken lock as the test sees it: the Redis key, its token and what the client believes is left */
interface Handle {
  key: string;
  value: string;
  expiration: number;
}

interface Holder {
  acquire(): Promise<Handle[]>;
  readonly databases: readonly number[];
}

type Connect = (db: number) => Redis;
type Producer = (key: string, ttl: number, connect: Connect) => Holder;

const PREFIX = `ported-late-${randomBytes(3).toString('hex')}`;
const toolkits: RedlockToolkit[] = [];

function holderOf(resources: string[], ttl: number, clients: Redis[], databases: readonly number[]): Holder {
  const toolkit = new RedlockToolkit({
    clients,
    keyPrefix: PREFIX,
    defaultLockOptions: { ttl, retryCount: 0, autoExtendThreshold: 0 },
  });
  toolkits.push(toolkit);
  return {
    acquire: async () => {
      const lock = await toolkit.acquire(resources);
      return resources.map((r) => ({
        key: `${PREFIX}:${r}`,
        value: lock.identifier,
        expiration: lock.expiration,
      }));
    },
    databases,
  };
}

const PRODUCERS: Record<string, Producer> = {
  'single node': (key, ttl, connect) => holderOf([key], ttl, [connect(NODE_DATABASES[0])], [NODE_DATABASES[0]]),
  'Redlock on 3 nodes': (key, ttl, connect) =>
    holderOf([key], ttl, NODE_DATABASES.map((db) => connect(db)), NODE_DATABASES),
  'multi-key lock': (key, ttl, connect) =>
    holderOf([`${key}:a`, `${key}:b`], ttl, [connect(NODE_DATABASES[0])], [NODE_DATABASES[0]]),
};

const available = await isRedisAvailable();

describe.skipIf(!available).each(Object.entries(PRODUCERS))('%s with late replies', (_name, produce) => {
  const clients: Redis[] = [];
  let proxy: ReplyDelayProxy | undefined;

  const connectTo =
    (targetPort: number): Connect =>
    (db) => {
      const client = new Redis({ host, port: targetPort, db });
      clients.push(client);
      return client;
    };
  const direct = connectTo(port);

  /** Connect a holder through a proxy that delays every reply */
  const behindProxy = async (key: string, ttl: number, replyDelay: number): Promise<Holder> => {
    proxy = await startReplyDelayProxy(host, port, replyDelay);
    const connected: Redis[] = [];
    const holder = produce(key, ttl, (db) => {
      const client = connectTo(proxy!.port)(db);
      connected.push(client);
      return client;
    });
    await Promise.all(connected.map((client) => client.ping()));
    return holder;
  };

  const acquireWhenFree = async (holder: Holder): Promise<Handle[]> => {
    const deadline = Date.now() + POLL_DEADLINE_MS;
    for (;;) {
      try {
        return await holder.acquire();
      } catch (error) {
        if (Date.now() > deadline) {
          throw error;
        }
        await delay(POLL_DELAY_MS);
      }
    }
  };

  afterEach(async () => {
    await Promise.all(toolkits.splice(0).map((t) => t.shutdown()));
    for (const client of clients.splice(0)) {
      client.disconnect();
    }
    await proxy?.close();
    proxy = undefined;
  });

  it(
    'rejects a grant that arrives after its validity time and leaves the next holder alone',
    async () => {
      const key = generateTestKey('late-grant');
      const late = await behindProxy(key, TTL, LATE_REPLY_MS);
      // With the acquire script cached, the late attempt sets its keys at once instead of
      // spending a second slow round trip on the EVAL fallback
      await direct(NODE_DATABASES[0]).script('LOAD', SCRIPTS.acquire.source);
      // The competitor's lock outlives the late holder's attempt, so a wrong release would show
      const competitor = produce(key, LONG_TTL, direct);

      const lateOutcome = late.acquire().then(
        (handles) => ({ handles, error: undefined }),
        (error: unknown) => ({ handles: undefined, error }),
      );
      const competitorHandles = await acquireWhenFree(competitor);
      const { handles, error } = await lateOutcome;

      expect(handles).toBeUndefined();
      expect(error).toBeInstanceOf(LockTimeoutError);
      expect((error as LockTimeoutError).context?.reason).toMatch(/expired due to clock drift/i);

      const readers = competitor.databases.map((db) => direct(db));
      for (const handle of competitorHandles) {
        const values = await Promise.all(readers.map((reader) => reader.get(handle.key)));
        expect(values).toContain(handle.value);
      }
    },
    TEST_TIMEOUT_MS,
  );

  it(
    'never reports more lock time than the server holds',
    async () => {
      const key = generateTestKey('late-grant-pttl');
      const slow = await behindProxy(key, LONG_TTL, SLOW_REPLY_MS);
      const readers = slow.databases.map((db) => direct(db));
      await Promise.all(readers.map((reader) => reader.ping()));

      const handles = await slow.acquire();

      for (const handle of handles) {
        for (const reader of readers) {
          // Taken right before each read, so earlier reads do not count against this node
          const believedRemaining = handle.expiration - Date.now();
          const startedAt = performance.now();
          const [value, pttl] = await Promise.all([reader.get(handle.key), reader.pttl(handle.key)]);
          const roundTrip = performance.now() - startedAt;
          if (value === handle.value) {
            expect(believedRemaining).toBeLessThanOrEqual(pttl + roundTrip + PTTL_RESOLUTION_MS);
          }
        }
      }
    },
    TEST_TIMEOUT_MS,
  );
});
