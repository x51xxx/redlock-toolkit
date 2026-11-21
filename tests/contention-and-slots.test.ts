/**
 * Typed contention errors (busy / split / unavailable), LockTimeoutError.cause, and the `slots` semaphore.
 * Real Redis: DBs 12–14 of the configured test Redis, a random key prefix, no FLUSHDB.
 */
import { describe, it, expect, afterAll } from 'vitest';
import Redis from 'ioredis';
import { randomBytes } from 'crypto';
import RedlockToolkit from '../src/index';
import {
  ConsensusError,
  LockTimeoutError,
  ResourceLockedError,
  SemaphoreFullError,
  classifyAcquireRound,
  holderFingerprint,
  isResourceLocked,
} from '../src/core/errors';
import type { LockStats, RedisClient } from '../src/core/types';
import { SilentLogger } from '../src/core/logger';
import { isRedisAvailable, createRedisClient, sleep } from './real-redis-setup';

const available = await isRedisAvailable();
const DB = [12, 13, 14] as const;
const P = `cs-${randomBytes(4).toString('hex')}`;
const opened: Redis[] = [];
const kits: RedlockToolkit[] = [];

const node = (db: number): Redis => {
  const c = createRedisClient(db);
  c.on('error', () => {});
  opened.push(c);
  return c;
};
const unreachable = (): Redis => {
  const c = new Redis({ host: '127.0.0.1', port: 1, lazyConnect: true, enableOfflineQueue: false, maxRetriesPerRequest: 0, retryStrategy: () => null });
  c.on('error', () => {});
  opened.push(c);
  return c;
};
/** Per-(client, node) one-way delay on lock scripts; `once` delays only the first call. */
const delayed = (c: Redis, ms: number, once = false): Redis => {
  let calls = 0;
  return new Proxy(c, {
    get(t, prop) {
      const v = Reflect.get(t, prop, t);
      if ((prop === 'evalsha' || prop === 'eval') && typeof v === 'function') {
        return async (...a: unknown[]) => {
          if (ms > 0 && (!once || calls++ === 0)) await sleep(ms);
          return (v as (...x: unknown[]) => unknown).apply(t, a);
        };
      }
      return typeof v === 'function' ? v.bind(t) : v;
    },
  });
};
const tk = (clients: Redis[], defaultLockOptions: Record<string, number> = {}): RedlockToolkit => {
  const t = new RedlockToolkit({
    clients,
    keyPrefix: P,
    logger: new SilentLogger(),
    defaultLockOptions: { ttl: 5000, retryDelay: 20, retryJitter: 10, ...defaultLockOptions },
    circuitBreaker: { failureThreshold: 1000, resetTimeout: 1000, operationTimeout: 1000 },
  });
  kits.push(t);
  return t;
};

afterAll(async () => {
  for (const t of kits) await t.shutdown().catch(() => {});
  if (available) {
    const c = node(DB[0]);
    for (const db of DB) {
      await c.select(db);
      const keys = await c.keys(`${P}:*`);
      if (keys.length) await c.del(...keys);
    }
  }
  opened.forEach((c) => c.disconnect());
});

describe('classifyAcquireRound', () => {
  const c = (n: number) => ({ n }) as unknown as RedisClient;
  const stats = (acquired: number, busy: number, errors: number): LockStats => {
    const votesAgainst = new Map<RedisClient, Error>();
    let i = 100;
    for (let k = 0; k < busy; k++) votesAgainst.set(c(i++), new ResourceLockedError(['r']));
    for (let k = 0; k < errors; k++) votesAgainst.set(c(i++), new Error('ECONNREFUSED'));
    const n = acquired + busy + errors;
    return { totalClients: n, quorumSize: Math.floor(n / 2) + 1, votesFor: new Set(Array.from({ length: acquired }, (_, k) => c(k))), votesAgainst, startTime: 0 };
  };
  it('one holder on a quorum is busy even when we won a node; scattered holders are a split', () => {
    const mk = (holders: string[], acquired: number): LockStats => {
      const votesAgainst = new Map<RedisClient, Error>();
      holders.forEach((h, k) => votesAgainst.set(c(200 + k), new ResourceLockedError(['r'], undefined, undefined, undefined, h)));
      const n = acquired + holders.length;
      return { totalClients: n, quorumSize: Math.floor(n / 2) + 1, votesFor: new Set(Array.from({ length: acquired }, (_, k) => c(k))), votesAgainst, startTime: 0 };
    };
    expect(classifyAcquireRound(mk(['A', 'A'], 1))).toBe('busy');
    expect(classifyAcquireRound(mk(['A', 'B'], 1))).toBe('split');
    expect(classifyAcquireRound(mk(['A', 'B', 'C'], 0))).toBe('split'); // nobody holds it, even though we won nothing
    expect(classifyAcquireRound(stats(1, 2, 0))).toBe('busy'); // holders unknown (1.1.0 scripts, mocks): no split retries
  });
  it.each([
    [0, 3, 0, 'busy'],
    [0, 2, 1, 'busy'],
    [0, 1, 2, 'unavailable'],
    [1, 1, 1, 'unavailable'],
    [0, 0, 3, 'unavailable'],
    [0, 1, 0, 'busy'],
  ] as const)('acquired=%i busy=%i errors=%i → %s', (a, b, e, kind) => {
    expect(classifyAcquireRound(stats(a, b, e))).toBe(kind);
  });
});

describe.skipIf(!available)('typed contention errors (real Redis)', () => {
  it('busy: ResourceLockedError that is still a ConsensusError, with per-node outcomes', async () => {
    const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
    const held = await tk([n1, n2, n3]).acquire('busy');
    const err = await tk([n1, n2, n3]).acquire('busy').catch((e) => e);
    expect(err).toBeInstanceOf(ResourceLockedError);
    expect(err).toBeInstanceOf(ConsensusError); // code that catches ConsensusError keeps working
    expect(err.kind).toBe('busy');
    expect(err.currentHolder).toBeUndefined(); // the raw token is an ownership capability: never exposed
    expect(err.holderFingerprint).toBe(holderFingerprint(held.identifier));
    expect(err.nodes.map((n: { outcome: string }) => n.outcome)).toEqual(['busy', 'busy', 'busy']);
    expect((await err.attempts[0]).votesAgainst.size).toBe(3); // 1.1.0 workaround still works
    expect(isResourceLocked(err)).toBe(true);
  });

  it('busy with retries: LockTimeoutError carries the last attempt as cause', async () => {
    const n1 = node(DB[0]);
    await tk([n1]).acquire('busy-retry');
    const err = await tk([n1], { retryCount: 2 }).acquire('busy-retry').catch((e) => e);
    expect(err).toBeInstanceOf(LockTimeoutError);
    expect(err.cause).toBeInstanceOf(ResourceLockedError);
    expect(err.lastFailure).toBe('busy');
    expect(isResourceLocked(err)).toBe(true);
  });

  it('unavailable: no quorum because of node errors is NOT reported as busy', async () => {
    const err = await tk([node(DB[0]), unreachable(), unreachable()]).acquire('down').catch((e) => e);
    expect(err).toBeInstanceOf(ConsensusError);
    expect(err).not.toBeInstanceOf(ResourceLockedError);
    expect(err.kind).toBe('unavailable');
    expect(isResourceLocked(err)).toBe(false);
  });

  it('split votes: splitRetries: 0 reports kind "split" (not busy); the default retries pick exactly one winner', async () => {
    const run = async (key: string, splitRetries?: number) => {
      const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
      const opts = splitRetries === undefined ? {} : { splitRetries };
      // First call only: each contender reaches a different node first, so each wins exactly one node.
      const A = tk([delayed(n1, 0, true), delayed(n2, 60, true), delayed(n3, 120, true)], opts);
      const B = tk([delayed(n1, 120, true), delayed(n2, 0, true), delayed(n3, 60, true)], opts);
      const C = tk([delayed(n1, 60, true), delayed(n2, 120, true), delayed(n3, 0, true)], opts);
      await sleep(100);
      return Promise.allSettled([A, B, C].map((t) => t.acquire(key)));
    };
    const noRetry = await run('split-0', 0);
    expect(noRetry.filter((r) => r.status === 'fulfilled')).toHaveLength(0);
    for (const r of noRetry) {
      const reason = (r as PromiseRejectedResult).reason;
      expect(reason).toBeInstanceOf(ConsensusError);
      expect(reason).not.toBeInstanceOf(ResourceLockedError); // nobody holds it: "another worker has it" would be wrong
      expect(reason.kind).toBe('split');
      expect(isResourceLocked(reason)).toBe(false);
    }
    const withRetry = await run('split-default');
    expect(withRetry.filter((r) => r.status === 'fulfilled')).toHaveLength(1);
  });
});

describe.skipIf(!available)('semaphore mode: slots (real Redis)', () => {
  const S = { mode: 'slots' as const, ttl: 10000 };

  it('R4 scenario: never more than maxPermits holders across partially reachable nodes', async () => {
    const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
    const A = tk([n1, n2, unreachable()]);
    const B = tk([unreachable(), n2, n3]);
    const C = tk([n1, n2, n3]);
    const opts = { ...S, maxPermits: 2 };
    await A.acquireSemaphore('r4', opts);
    await B.acquireSemaphore('r4', opts);
    await expect(C.acquireSemaphore('r4', opts)).rejects.toThrow();
  });

  it('R4b scenario: never more than maxPermits holders on healthy nodes with latency jitter', async () => {
    const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
    const A = tk([delayed(n1, 0), delayed(n2, 0), delayed(n3, 120)]);
    const B = tk([delayed(n1, 120), delayed(n2, 40), delayed(n3, 0)]);
    const C = tk([delayed(n1, 60), delayed(n2, 120), delayed(n3, 40)]);
    await sleep(100);
    const res = await Promise.allSettled([A, B, C].map((t) => t.acquireSemaphore('r4b', { ...S, maxPermits: 2 })));
    expect(res.filter((r) => r.status === 'fulfilled').length).toBeLessThanOrEqual(2);
  });

  it("R5 scenario: a short-TTL permit does not shorten another permit's lifetime", async () => {
    const t = tk([node(DB[0])]);
    await t.acquireSemaphore('r5', { mode: 'slots', maxPermits: 2, ttl: 60000 });
    await t.acquireSemaphore('r5', { mode: 'slots', maxPermits: 2, ttl: 400 });
    await sleep(1000);
    await t.acquireSemaphore('r5', { ...S, maxPermits: 2 }); // the slot the 400 ms permit freed
    await expect(t.acquireSemaphore('r5', { ...S, maxPermits: 2 })).rejects.toBeInstanceOf(SemaphoreFullError);
  });

  it('full → SemaphoreFullError; release frees a slot; status counts quorum holders; re-acquire is idempotent', async () => {
    const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
    const t = tk([n1, n2, n3]);
    const opts = { ...S, maxPermits: 3 };
    const p1 = await t.acquireSemaphore('basic', { ...opts, identifier: `${P}-fixed` });
    const again = await t.acquireSemaphore('basic', { ...opts, identifier: `${P}-fixed` });
    expect(again.slot).toBe(p1.slot);
    await t.acquireSemaphore('basic', opts);
    const p3 = await t.acquireSemaphore('basic', opts);
    expect((await t.getSemaphoreStatus('basic', 3, { mode: 'slots' })).activePermits).toBe(3);
    await expect(t.acquireSemaphore('basic', opts)).rejects.toBeInstanceOf(SemaphoreFullError);
    expect((await p3.release()).success).toBe(true);
    expect((await t.getSemaphoreStatus('basic', 3, { mode: 'slots' })).activePermits).toBe(2);
    const p4 = await t.acquireSemaphore('basic', opts);
    expect(p4.slot).toBe(p3.slot);
    const before = p4.expiration;
    await sleep(20);
    await p4.extend(10000);
    expect(p4.expiration).toBeGreaterThan(before);
  });

  it('30 concurrent callers with jitter never exceed maxPermits', async () => {
    const [n1, n2, n3] = [node(DB[0]), node(DB[1]), node(DB[2])];
    const jitter = (c: Redis) => new Proxy(c, {
      get(t, prop) {
        const v = Reflect.get(t, prop, t);
        if ((prop === 'evalsha' || prop === 'eval') && typeof v === 'function') {
          return async (...a: unknown[]) => { await sleep(Math.floor(Math.random() * 4)); return (v as (...x: unknown[]) => unknown).apply(t, a); };
        }
        return typeof v === 'function' ? v.bind(t) : v;
      },
    });
    const callers = Array.from({ length: 30 }, () => tk([jitter(n1), jitter(n2), jitter(n3)]));
    await sleep(100);
    for (let round = 0; round < 5; round++) {
      const res = await Promise.allSettled(callers.map((t) => t.acquireSemaphore(`stress-${round}`, { ...S, maxPermits: 5 })));
      const won = res.filter((r) => r.status === 'fulfilled').length;
      expect(won).toBeLessThanOrEqual(5);
      expect(won).toBeGreaterThanOrEqual(1);
      const status = await callers[0].getSemaphoreStatus(`stress-${round}`, 5, { mode: 'slots' });
      expect(status.activePermits).toBeLessThanOrEqual(5);
    }
  });
});
