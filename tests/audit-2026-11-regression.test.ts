/**
 * Regression tests for the November 2026 audit, run against a REAL Redis
 * (the mocked suites could not catch any of these).
 *
 * - `it`       — fixed findings (R1, R6, R14, R19): assert the correct behaviour.
 * - `knownBug` — open findings: `it.fails` around an assertion of the CORRECT
 *                behaviour. It stays green while the bug exists and turns red
 *                once the bug is fixed; then switch that test to a plain `it`.
 *                Run with AUDIT_SHOW_KNOWN_BUGS=1 to execute them as plain `it`
 *                and see each one fail at its intended assertion.
 *
 * Isolation: DBs 8–11 of the configured test Redis (REDLOCK_TEST_REDIS_HOST /
 * REDLOCK_TEST_REDIS_PORT), a random key prefix, and cleanup of only this
 * file's keys: no FLUSHDB. Skipped automatically when Redis is unavailable.
 */

import { describe, it, expect, afterAll } from 'vitest';
import Redis, { type RedisOptions } from 'ioredis';
import { randomBytes } from 'crypto';
import RedlockToolkit from '../src/index';
import type { RedlockToolkitConfig } from '../src/core/types';
import { HybridLockError, LockExpiredError, ResourceLockedError } from '../src/core/errors';
import { OptimisticRedlock } from '../src/algorithms/optimistic-redlock';
import { PubSubManager } from '../src/pubsub/pubsub-manager';
import { SilentLogger } from '../src/core/logger';
import { isRedisAvailable, createRedisClient, sleep } from './real-redis-setup';

const available = await isRedisAvailable();
const knownBug = process.env.AUDIT_SHOW_KNOWN_BUGS ? it : it.fails;

const DB = [8, 9, 10, 11] as const;
const P = `audit2611-${randomBytes(4).toString('hex')}`;
const opened: Redis[] = [];
const kits: RedlockToolkit[] = [];

const node = (db: number, extra: RedisOptions = {}): Redis => {
  const c = createRedisClient(db, extra);
  c.on('error', () => {});
  opened.push(c);
  return c;
};

/** A node that never answers. Port 1 (tcpmux) — 16379 may be taken locally. */
const unreachable = (): Redis => {
  const c = new Redis({
    host: '127.0.0.1',
    port: 1,
    lazyConnect: true,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  });
  c.on('error', () => {});
  opened.push(c);
  return c;
};

/** Inject one-way latency into selected client methods (per client/node pair). */
const delayed = (c: Redis, ms: number, methods = ['evalsha', 'eval']): Redis =>
  new Proxy(c, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (typeof prop === 'string' && methods.includes(prop)) {
        return (...args: unknown[]) =>
          sleep(ms).then(() => (value as (...a: unknown[]) => unknown).apply(target, args));
      }
      return typeof value === 'function' ? value.bind(target) : value;
    },
  }) as unknown as Redis;

const tk = (clients: Redis[], extra: Partial<RedlockToolkitConfig> = {}): RedlockToolkit => {
  const t = new RedlockToolkit({ clients, keyPrefix: P, ...extra } as RedlockToolkitConfig);
  kits.push(t);
  return t;
};

afterAll(async () => {
  if (!available) return;
  for (const t of kits) await t.shutdown().catch(() => {});
  for (const db of DB) {
    const c = createRedisClient(db);
    const keys = await c.keys(`${P}*`);
    if (keys.length) await c.del(...keys);
    await c.quit();
  }
  for (const c of opened) c.disconnect();
});

describe.skipIf(!available)('Audit 2026-11 regression (real Redis)', () => {
  // ──────────────────────────────────────────────────────────────────
  // Fixed
  // ──────────────────────────────────────────────────────────────────

  describe('R1: an empty identifier never reaches Redis', () => {
    it('two default acquireHybrid() calls cannot hold the same resource', async () => {
      const n = node(DB[0]);
      const t = tk([n]);
      const a = await t.acquireHybrid(['r1']);
      expect(a.identifier).not.toBe('');
      expect(await n.get(`${P}:r1`)).toBe(a.identifier);

      const second = await t.acquireHybrid(['r1']).catch((e) => e);
      expect(second).toBeInstanceOf(HybridLockError);
      await a.release();
    });

    it('acquire() treats identifier "" and undefined as "not provided"', async () => {
      const t = tk([node(DB[0])]);
      const a = await t.acquire('r1-empty', { identifier: '' });
      const b = await t.acquire('r1-undefined', { identifier: undefined });
      expect(a.identifier).toMatch(/^[0-9a-f]{32}$/);
      expect(b.identifier).toMatch(/^[0-9a-f]{32}$/);
      await a.release();
      await b.release();
    });
  });

  describe('R6: OptimisticRedlock rolls back only nodes that acknowledged the write', () => {
    it("sub-quorum first write keeps another client's committed write", async () => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      const key = `${P}:r6`;
      // B committed a first write on a quorum (n2, n3); n1 missed it.
      for (const n of [n2, n3]) {
        await n.set(key, 'B');
        await n.set(`${key}:version`, '1');
      }

      const A = new OptimisticRedlock([n1, n2, n3]);
      expect(await A.optimisticWrite(key, 'A', 0)).toBeNull(); // acked by n1 only

      for (const n of [n2, n3]) {
        expect(await n.get(key)).toBe('B');
        expect(await n.get(`${key}:version`)).toBe('1');
      }
      // A's own minority write is still rolled back.
      expect(await n1.get(key)).toBeNull();
      expect(await n1.get(`${key}:version`)).toBeNull();
    });

    it("sub-quorum compareAndSwap does not decrement another client's version", async () => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      const key = `${P}:r6-cas`;
      await n1.set(key, 'old');
      await n1.set(`${key}:version`, '5');
      // B already swapped on a quorum: version 6 there.
      for (const n of [n2, n3]) {
        await n.set(key, 'B');
        await n.set(`${key}:version`, '6');
      }

      const A = new OptimisticRedlock([n1, n2, n3]);
      expect(await A.compareAndSwap(key, 'old', 'A')).toBeNull(); // acked by n1 only

      for (const n of [n2, n3]) {
        expect(await n.get(key)).toBe('B');
        expect(await n.get(`${key}:version`)).toBe('6');
      }
      expect(await n1.get(`${key}:version`)).toBe('5');
    });
  });

  describe('R19: using() always reports a lost lock through the signal', () => {
    it('an event-loop stall past the TTL aborts the signal with LockExpiredError', async () => {
      const t = tk([node(DB[0])]);
      const seen = await t.using(
        'r19-stall',
        async (signal) => {
          // Block the event loop longer than the TTL. Kept short: a busy-wait
          // pins a CPU core and skews the timing assertions of suites running
          // in parallel workers (performance.test.ts).
          const until = Date.now() + 500;
          while (Date.now() < until) {
            /* stall */
          }
          await sleep(50); // let the late timers fire
          return { aborted: signal.aborted, error: signal.error };
        },
        { ttl: 400, autoExtendThreshold: 200 },
      );
      expect(seen.aborted).toBe(true);
      expect(seen.error).toBeInstanceOf(LockExpiredError);
    });

    it('with auto-extension disabled, outliving the TTL aborts the signal', async () => {
      const t = tk([node(DB[0])]);
      const seen = await t.using(
        'r19-no-extend',
        async (signal) => {
          await sleep(1300);
          return { aborted: signal.aborted, error: signal.error };
        },
        { ttl: 1000, autoExtendThreshold: 0 },
      );
      expect(seen.aborted).toBe(true);
      expect(seen.error).toBeInstanceOf(LockExpiredError);
    });

    it('healthy auto-extension across several TTLs keeps the signal un-aborted', async () => {
      const t = tk([node(DB[0])]);
      const seen = await t.using(
        'r19-healthy',
        async (signal) => {
          await sleep(2600);
          return { aborted: signal.aborted };
        },
        { ttl: 1000, autoExtendThreshold: 500 },
      );
      expect(seen.aborted).toBe(false);
    });

    it('releasing the lock inside the routine is not reported as a lost lock', async () => {
      const t = tk([node(DB[0])]);
      const lock = await t.acquire('r19-release', { ttl: 1000 });
      const seen = await lock.using(
        async (signal) => {
          await lock.release();
          await sleep(1300);
          return { aborted: signal.aborted };
        },
        { ttl: 1000, autoExtendThreshold: 500 },
      );
      expect(seen.aborted).toBe(false);
    });
  });

  describe('R14: shutdown() with pub/sub enabled', () => {
    it('resolves and closes the subscriber connection it created', async () => {
      const t = tk([node(DB[0])], { pubSub: { enabled: true } });
      const latch = await t.createCountDownLatch('r14', { count: 1, ttl: 1000 });
      await latch.await(10).catch(() => {}); // initialises the duplicated subscriber

      const manager = (t as unknown as { pubSubManager: { subscriber: Redis | null } }).pubSubManager;
      const subscriber = manager.subscriber;
      expect(subscriber).not.toBeNull();

      await expect(t.shutdown()).resolves.toBeUndefined();
      await sleep(50);
      expect(['end', 'close']).toContain(subscriber!.status);
      expect(manager.subscriber).toBeNull();
    });
  });

  // ──────────────────────────────────────────────────────────────────
  // Characterization (not a defect): command budget on 3 nodes
  // ──────────────────────────────────────────────────────────────────

  it('uncontended acquire + release costs exactly one EVALSHA per node each', async () => {
    const nodes = [node(DB[0]), node(DB[1]), node(DB[2])];
    const counts: Record<string, number> = {};
    for (const c of nodes) {
      const original = c.sendCommand.bind(c);
      (c as unknown as { sendCommand: unknown }).sendCommand = (cmd: { name: string }, ...rest: unknown[]) => {
        counts[cmd.name] = (counts[cmd.name] ?? 0) + 1;
        return (original as (...a: unknown[]) => unknown)(cmd, ...rest);
      };
    }
    const t = tk(nodes);
    await sleep(100); // let the script preload settle
    for (const k of Object.keys(counts)) delete counts[k];

    const lock = await t.acquire('r18', { ttl: 5000 });
    await lock.release();
    expect(counts.evalsha).toBe(6); // a late SCRIPT LOAD may also show up; ignore it
    expect(counts.eval ?? 0).toBe(0);

    // A failed contended attempt costs only its 3 acquire calls: every node
    // answered a definitive 0, so there is nothing to clean (it used to add a
    // full-source cleanup EVAL on every node).
    for (const k of Object.keys(counts)) delete counts[k];
    const holder = await t.acquire('r18', { ttl: 5000 });
    await expect(t.acquire('r18', { ttl: 5000 })).rejects.toThrow();
    await holder.release();
    expect(counts.evalsha).toBe(9); // holder acquire 3 + failed attempt 3 + holder release 3
    expect(counts.eval ?? 0).toBe(0);
  });

  // Fixed after 1.1.0: script preloading no longer goes through the circuit
  // breaker (see also tests/preload-breaker.test.ts).
  describe('R16: Redis unavailable at construction does not block locking', () => {
    it('locking works once the connection is up, though every script preload failed', async () => {
      const c = node(DB[0], { lazyConnect: true, enableOfflineQueue: false });
      const t = tk([c]); // script preload fails: not connected yet
      await sleep(300);
      expect(c.status).toBe('ready');
      const lock = await t.acquire('r16', { ttl: 1000 });
      expect(lock.isValid).toBe(true);
    });
  });

  // ──────────────────────────────────────────────────────────────────
  // Optimisation: cleanup after a failed quorum skips nodes that PROVED
  // they hold none of our tokens (single-key acquire answered 0)
  // ──────────────────────────────────────────────────────────────────

  describe('contended cleanup', () => {
    /** Count script calls per client by wrapping sendCommand. */
    const counted = (clients: Redis[]) => {
      const perClient = clients.map(() => ({ evalsha: 0, eval: 0 }));
      clients.forEach((c, i) => {
        const original = c.sendCommand.bind(c);
        (c as unknown as { sendCommand: unknown }).sendCommand = (cmd: { name: string }, ...rest: unknown[]) => {
          if (cmd.name === 'evalsha' || cmd.name === 'eval') perClient[i][cmd.name as 'evalsha' | 'eval']++;
          return (original as (...a: unknown[]) => unknown)(cmd, ...rest);
        };
      });
      return perClient;
    };
    const holdOn = async (nodes: Redis[], resource: string, owner = 'someone-else') => {
      for (const n of nodes) await n.set(`${P}:${resource}`, owner, 'PX', 10000);
    };

    it('all nodes busy: the failed attempt sends no cleanup at all', async () => {
      const nodes = [node(DB[0]), node(DB[1]), node(DB[2])];
      await holdOn(nodes, 'cc-busy');
      const mine = [node(DB[0]), node(DB[1]), node(DB[2])];
      const t = tk(mine);
      await sleep(100); // preload
      const perClient = counted(mine);
      await expect(t.acquire('cc-busy', { ttl: 5000 })).rejects.toThrow();
      expect(perClient).toEqual([{ evalsha: 1, eval: 0 }, { evalsha: 1, eval: 0 }, { evalsha: 1, eval: 0 }]);
    });

    it('minority acquired, quorum lost: our token is removed from that node only', async () => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      await holdOn([n2, n3], 'cc-minority');
      const t = tk([n1, n2, n3]);
      await sleep(100);
      const perClient = counted([n1, n2, n3]);
      await expect(t.acquire('cc-minority', { ttl: 5000 })).rejects.toThrow();
      expect(await n1.get(`${P}:cc-minority`)).toBeNull();
      expect(await n2.get(`${P}:cc-minority`)).toBe('someone-else');
      expect(perClient.map((c) => c.eval)).toEqual([1, 0, 0]);
    });

    it('lost acknowledgement: a node that wrote our token but answered with an error is still cleaned', async () => {
      const [raw1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      // The command runs on Redis, then the reply is "lost".
      const n1 = new Proxy(raw1, {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          if (prop === 'evalsha') {
            return (...args: unknown[]) =>
              (value as (...a: unknown[]) => Promise<unknown>).apply(target, args).then(() => {
                throw new Error('connection reset after write');
              });
          }
          return typeof value === 'function' ? value.bind(target) : value;
        },
      }) as unknown as Redis;
      await holdOn([n2, n3], 'cc-lost-ack');
      const t = tk([n1, n2, n3]);
      await sleep(100);
      await expect(t.acquire('cc-lost-ack', { ttl: 5000 })).rejects.toThrow();
      expect(await raw1.get(`${P}:cc-lost-ack`)).toBeNull();
    });

    it('multi-key lock: full cleanup on every node, as before', async () => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      await holdOn([n2, n3], 'cc-mk-b');
      const t = tk([n1, n2, n3]);
      await sleep(100);
      const perClient = counted([n1, n2, n3]);
      await expect(t.acquire(['cc-mk-a', 'cc-mk-b'], { ttl: 5000 })).rejects.toThrow();
      expect(await n1.get(`${P}:cc-mk-a`)).toBeNull();
      expect(perClient.map((c) => c.eval)).toEqual([1, 1, 1]);
    });
  });

  // ──────────────────────────────────────────────────────────────────
  // Open findings — `it.fails` around the CORRECT behaviour
  // ──────────────────────────────────────────────────────────────────

  describe('open findings', () => {
    knownBug('R2 an invalid per-call TTL is a validation error, not a quorum failure', async () => {
      const t = tk([node(DB[0])]);
      const err = await t.acquire('r2', { ttl: 1500.5 }).catch((e) => e);
      expect(err).toBeInstanceOf(Error);
      expect(err.constructor.name).not.toBe('ConsensusError');
    });

    knownBug('R2b failing extend() calls (bad TTL) do not block valid acquires', async () => {
      const t = tk([node(DB[0])]);
      const lock = await t.acquire('r2b', { ttl: 10000 });
      for (let i = 0; i < 5; i++) await lock.extend(1500.5).catch(() => {});
      const other = await t.acquire('r2b-other', { ttl: 1000 });
      expect(other.isValid).toBe(true);
    });

    knownBug('R3 a stale expectedVersion is rejected after the lock TTL elapses', async () => {
      const t = tk([node(DB[0])]);
      const a = await t.acquireOptimistic('r3', { ttl: 300 });
      await t.updateOptimistic('r3', 1, { identifier: a.identifier, ttl: 300 }); // -> version 2
      await sleep(400);
      const stale = await t.acquireOptimistic('r3', { expectedVersion: 1, ttl: 1000 });
      expect(stale.success).toBe(false);
    });

    knownBug('R4 semaphore admits at most maxPermits across partially reachable nodes', async () => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      const A = tk([n1, n2, unreachable()]);
      const B = tk([unreachable(), n2, n3]);
      const C = tk([n1, n2, n3]);
      const opts = { maxPermits: 2, ttl: 10000 };
      await A.acquireSemaphore('r4', opts);
      await B.acquireSemaphore('r4', opts);
      await expect(C.acquireSemaphore('r4', opts)).rejects.toThrow();
    });

    knownBug('R4b semaphore admits at most maxPermits on healthy nodes with latency jitter', async () => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      // Per-(client, node) one-way delays: arrival order differs per node.
      const A = tk([delayed(n1, 0), delayed(n2, 0), delayed(n3, 120)]);
      const B = tk([delayed(n1, 120), delayed(n2, 40), delayed(n3, 0)]);
      const C = tk([delayed(n1, 60), delayed(n2, 120), delayed(n3, 40)]);
      await sleep(100);
      const opts = { maxPermits: 2, ttl: 10000 };
      const res = await Promise.allSettled([A, B, C].map((t) => t.acquireSemaphore('r4b', opts)));
      expect(res.filter((r) => r.status === 'fulfilled').length).toBeLessThanOrEqual(2);
    });

    knownBug("R5 a short-TTL permit does not shorten other permits' lifetime", async () => {
      const t = tk([node(DB[0])]);
      await t.acquireSemaphore('r5', { maxPermits: 2, ttl: 60000 });
      await t.acquireSemaphore('r5', { maxPermits: 2, ttl: 400 });
      await sleep(1000);
      await t.acquireSemaphore('r5', { maxPermits: 2, ttl: 10000 }); // the slot the 400 ms permit freed
      await expect(t.acquireSemaphore('r5', { maxPermits: 2, ttl: 10000 })).rejects.toThrow();
    });

    knownBug('R7 fromEvent() does not break locking on the same connection', async () => {
      const t = tk([node(DB[0])]);
      t.fromEvent('some-channel').subscribe(() => {});
      await sleep(50);
      const lock = await t.acquire('r7');
      expect(lock.isValid).toBe(true);
    });

    knownBug('R8 the using() signal is a real AbortSignal', async () => {
      const t = tk([node(DB[0])]);
      const isAbortSignal = await t.using('r8', async (signal) => (signal as unknown) instanceof AbortSignal);
      expect(isAbortSignal).toBe(true);
    });

    // Fixed in 1.3.0: the late grant is released before the error (or a retry).
    it('R9 an acquire that ends with validity <= 0 releases its keys', async () => {
      const n = node(DB[0]);
      const t = tk([n]);
      const err = await t.acquire('r9', { ttl: 5000, driftFactor: 1 }).catch((e) => e);
      expect(err).toBeInstanceOf(Error);
      expect(await n.pttl(`${P}:r9`)).toBe(-2);
    });

    knownBug('R10 distinct nodes get distinct circuit breakers', async () => {
      const t = tk([node(DB[0]), node(DB[1]), node(DB[2])]);
      const lock = await t.acquire('r10', { ttl: 1000 });
      await lock.release();
      expect(t.circuitBreaker.getAllMetrics().size).toBe(3);
    });

    knownBug('R11 one waiter timing out does not unsubscribe the others', async () => {
      const sub = node(DB[3]);
      const pub = node(DB[3]);
      const m = new PubSubManager({ clients: [pub], subscriberClients: [sub], keyPrefix: P, logger: new SilentLogger() });
      try {
        const channel = `${P}:notify:lock:r11`;
        const short = m.waitForMessage(channel, 100);
        const long = m.waitForMessage(channel, 1500);
        await short;
        await sleep(50);
        await pub.publish(channel, 'released');
        expect(await long).toBe('released');
      } finally {
        await m.shutdown();
      }
    });

    knownBug('R12 latch await() ignores non-completing messages and waits the full timeout', async () => {
      const t = tk([node(DB[0])], { pubSub: { enabled: true } });
      const latch = await t.createCountDownLatch('r12', { count: 2, ttl: 10000 });
      const pub = node(DB[0]);
      setTimeout(() => pub.publish(`${P}:notify:latch:r12`, 'noise'), 150);
      const started = Date.now();
      await latch.await(2000).catch(() => {});
      expect(Date.now() - started).toBeGreaterThanOrEqual(1900);
    });

    knownBug('R13 a repeated release() of a stolen lock still reports failure', async () => {
      const t = tk([node(DB[0])]);
      const a = await t.acquire('r13', { ttl: 200 });
      await sleep(300);
      await t.acquire('r13', { ttl: 5000 });
      expect((await a.release()).success).toBe(false);
      expect((await a.release()).success).toBe(false);
    });

    knownBug("R15 release() still works while the node's breaker is open", async () => {
      const n = node(DB[0]);
      const t = tk([n]);
      const lock = await t.acquire('r15', { ttl: 10000 });
      for (let i = 0; i < 5; i++) await lock.extend(1500.5).catch(() => {});
      await lock.release();
      expect(await n.pttl(`${P}:r15`)).toBe(-2);
    });

    // Reported by a second reviewer (Codex, briefed that the breaker blocks
    // release()): same root cause as R15, on the failed-acquire cleanup path.
    knownBug('R15b a lost ack that opens the breaker does not leave our token behind', async () => {
      const [raw1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      // The acquire runs on Redis, then the reply is "lost": the node holds our token.
      const n1 = new Proxy(raw1, {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          if (prop === 'evalsha') {
            return (...args: unknown[]) =>
              (value as (...a: unknown[]) => Promise<unknown>).apply(target, args).then(() => {
                throw new Error('connection reset after write');
              });
          }
          return typeof value === 'function' ? value.bind(target) : value;
        },
      }) as unknown as Redis;
      for (const n of [n2, n3]) await n.set(`${P}:r15b`, 'someone-else', 'PX', 10000);
      const t = tk([n1, n2, n3], { circuitBreaker: { failureThreshold: 1, resetTimeout: 60000 } });
      await sleep(100);
      await expect(t.acquire('r15b', { ttl: 10000 })).rejects.toThrow();
      // That failure opened the breaker, which then rejects the cleanup locally.
      expect(await raw1.get(`${P}:r15b`)).toBeNull();
    });

    knownBug('R17 latch await() sees a countDown() that lands while SUBSCRIBE is in flight', async () => {
      const sub = delayed(node(DB[0]), 150, ['subscribe']);
      const t = tk([node(DB[0])], { pubSub: { enabled: true, subscriberClients: [sub] } });
      const latch = await t.createCountDownLatch('r17', { count: 1, ttl: 10000 });
      const started = Date.now();
      const done = latch.await(1500);
      setTimeout(() => latch.countDown(), 60);
      expect(await done).toBe(true);
      expect(Date.now() - started).toBeLessThan(1000);
    });

    knownBug('R20 lock:extended / lock:released events carry the resources', async () => {
      const t = tk([node(DB[0])]);
      const got: unknown[] = [];
      t.on('lock:extended', (resources) => got.push(resources));
      t.on('lock:released', (resources) => got.push(resources));
      const lock = await t.acquire('r20', { ttl: 5000 });
      await lock.extend(5000);
      await lock.release();
      expect(got).toEqual([['r20'], ['r20']]);
    });

    knownBug('R21 a sub-quorum acquireOptimistic() leaves no lock or bumped version behind', async () => {
      const live = node(DB[0]);
      const t = tk([live, unreachable(), unreachable()]);
      const err = await t.acquireOptimistic('r21', { ttl: 10000 }).catch((e) => e);
      expect(err).toBeInstanceOf(Error);
      expect(await live.get(`${P}:r21`)).toBeNull();
      expect(await live.get(`${P}:r21:version`)).toBeNull();
    });

    it('R22 a contended acquire() throws ResourceLockedError', async () => {
      const t = tk([node(DB[0])]);
      await t.acquire('r22', { ttl: 5000 });
      const err = await t.acquire('r22', { ttl: 5000 }).catch((e) => e);
      expect(err).toBeInstanceOf(ResourceLockedError);
    });
  });
});
