/**
 * Script preloading must not be able to open a client's circuit breaker.
 *
 * The constructor sends one `SCRIPT LOAD` per Lua script (~16) to every client. That is only an
 * optimisation: every script runs through `executeScript`, which falls back from EVALSHA to EVAL
 * on NOSCRIPT. In 1.1.0 the loads went through the circuit breaker, so a start-up where they
 * failed — or merely did not settle within `operationTimeout`, which an event loop busy for a
 * moment after construction is enough for, since the breaker's timers run before the socket
 * replies are read — counted as consecutive failures, opened the breaker, and refused every lock
 * on a healthy Redis for `resetTimeout` (60 s by default). Seen in a downstream service's
 * integration run: "Redis operation 'script_load' failed … Operation timed out after 5000ms",
 * then "Circuit breaker is open" for every reservation.
 *
 * Isolation: DB 12 of the configured test Redis, a random key prefix, cleanup of only this
 * file's keys (no FLUSHDB). Skipped when Redis is unavailable.
 */

import { describe, it, expect, afterAll } from 'vitest';
import Redis from 'ioredis';
import { randomBytes } from 'crypto';
import RedlockToolkit from '../src/index';
import type { RedlockToolkitConfig } from '../src/core/types';
import { RedisOperationError } from '../src/core/errors';
import { isRedisAvailable, createRedisClient, sleep } from './real-redis-setup';

const available = await isRedisAvailable();

const DB = 12;
const P = `preload-${randomBytes(4).toString('hex')}`;
const opened: Redis[] = [];
const kits: RedlockToolkit[] = [];

const node = (): Redis => {
  const c = createRedisClient(DB);
  c.on('error', () => {});
  opened.push(c);
  return c;
};

/** The same client, but every `SCRIPT …` call rejects. */
const scriptLoadFails = (c: Redis): Redis =>
  new Proxy(c, {
    get(target, prop, receiver) {
      if (prop === 'script') return () => Promise.reject(new Error('ERR simulated SCRIPT LOAD failure'));
      const value = Reflect.get(target, prop, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  }) as unknown as Redis;

/** A breaker that opens on the first failure and times an operation out after `timeoutMs`. */
const tk = (clients: Redis[], timeoutMs: number): RedlockToolkit => {
  const t = new RedlockToolkit({
    clients,
    keyPrefix: P,
    circuitBreaker: { failureThreshold: 1, resetTimeout: 60_000, operationTimeout: timeoutMs },
    defaultLockOptions: { ttl: 2000, retryCount: 0, retryDelay: 50 },
  } as RedlockToolkitConfig);
  t.on('error', () => {});
  kits.push(t);
  return t;
};

/** The aggregated breaker state: `open` as soon as any client's breaker is open. */
const breakerState = (t: RedlockToolkit): string => t.getCircuitBreakerMetrics().state;

/** Block the event loop synchronously — a GC pause, a heavy module init, a busy bootstrap. */
const stall = (ms: number): void => {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    /* busy */
  }
};

afterAll(async () => {
  if (!available) return;
  for (const t of kits) await t.shutdown().catch(() => {});
  const c = createRedisClient(DB);
  let cursor = '0';
  do {
    const [next, keys] = await c.scan(cursor, 'MATCH', `${P}*`, 'COUNT', 500);
    if (keys.length) await c.del(...keys);
    cursor = next;
  } while (cursor !== '0');
  await c.quit().catch(() => {});
  for (const o of opened) await o.quit().catch(() => {});
});

describe.skipIf(!available)('script preloading never opens the circuit breaker', () => {
  it('a SCRIPT LOAD that fails is reported, and the breaker stays closed — locks still work', async () => {
    const client = node();
    await client.ping();
    const t = tk([scriptLoadFails(client)], 1000);
    const errors: unknown[] = [];
    t.on('error', (e: unknown) => errors.push(e));
    await sleep(50);

    // Still visible: one `script_load` error per script…
    expect(errors.length).toBeGreaterThan(0);
    expect(errors.every((e) => e instanceof RedisOperationError)).toBe(true);
    // …but none of them counted against the client.
    expect(breakerState(t)).toBe('closed');

    const lock = await t.acquire(`${P}:fails`);
    expect(lock.identifier).toBeTruthy();
    await lock.release();
  });

  it('an event loop stalled past operationTimeout right after construction does not open the breaker', async () => {
    const client = node();
    await client.ping();
    const t = tk([client], 20);
    // The loads are on the wire and their timers armed; the loop is now busy for longer than
    // the timeout, so when it resumes the timers run before the replies are read.
    stall(150);
    await sleep(100);

    expect(breakerState(t)).toBe('closed');
    const lock = await t.acquire(`${P}:stall`);
    expect(lock.identifier).toBeTruthy();
    await lock.release();
  });
});
