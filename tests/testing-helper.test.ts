/**
 * `@trishchuk/redlock-toolkit/testing`: in-memory clients on ioredis-mock. No Redis needed.
 * The real-server suites also pass on these clients: REDLOCK_TEST_CLIENT=mock pnpm vitest run
 * tests/real-redis.test.ts tests/real-redis-semaphore-latch.test.ts tests/redlock-compat-exclusivity.test.ts
 */

import { describe, it, expect, afterEach } from 'vitest';
import { createHash } from 'node:crypto';
import RedlockToolkit, { ResourceLockedError, holderFingerprint } from '../src/index';
import { createMockClients } from '../src/testing';
import { SCRIPTS } from '../src/utils/scripts';

type Mock = {
  eval(s: string, n: number, ...a: Array<string | number>): Promise<unknown>;
  evalsha(h: string, n: number, ...a: Array<string | number>): Promise<unknown>;
  script(sub: string, ...a: string[]): Promise<unknown>;
  get(k: string): Promise<string | null>;
  set(k: string, v: string): Promise<unknown>;
  duplicate(): Mock;
};
const mocks = (n: number) => createMockClients(n) as unknown as Mock[];

describe('createMockClients', () => {
  it('redis.sha1hex matches SHA-1 for inputs of 0..130 bytes', async () => {
    const [c] = mocks(1);
    for (let n = 0; n <= 130; n++) {
      const s = 'ab'.repeat(n).slice(0, n);
      expect(await c.eval('return redis.sha1hex(ARGV[1])', 0, s)).toBe(
        createHash('sha1').update(s).digest('hex'),
      );
    }
  });

  it('keeps a per-node script cache: LOAD, EXISTS, FLUSH and NOSCRIPT', async () => {
    const [a, b] = mocks(2);
    const hash = (await a.script('LOAD', 'return 7')) as string;
    expect(hash).toBe(createHash('sha1').update('return 7').digest('hex'));
    expect(await a.evalsha(hash, 0)).toBe(7);
    expect(await a.script('EXISTS', hash)).toEqual([1]);
    await expect(b.evalsha(hash, 0)).rejects.toThrow(/NOSCRIPT/);
    await a.script('FLUSH');
    await expect(a.evalsha(hash, 0)).rejects.toThrow(/NOSCRIPT/);
  });

  it('nodes are isolated; a duplicate shares its node', async () => {
    const [a, b] = mocks(2);
    await a.set('k', 'v');
    expect(await b.get('k')).toBeNull();
    expect(await a.duplicate().get('k')).toBe('v');
  });

  it('gives scripts Lua 5.1 numbers, as on Redis', async () => {
    const [c] = mocks(1);
    await c.eval("redis.call('SET', KEYS[1], 3) return 1", 1, 'n');
    expect(await c.get('n')).toBe('3');
    expect(await c.eval('return tostring(tonumber(ARGV[1]) + 1)', 0, '4')).toBe('5');
    const ms = Number(
      await c.eval("local t = redis.call('TIME') return tostring(tonumber(t[1]) * 1000)", 0),
    );
    expect(Math.abs(ms - Date.now())).toBeLessThan(5_000);
  });

  it('returns arrays built after construction (ioredis-mock drops them otherwise)', async () => {
    const [c] = mocks(1);
    expect(await c.eval("local r = {} r[#r+1] = 'a' r[#r+1] = 'b' return r", 0)).toEqual(['a', 'b']);
  });
});

describe('createMockClients: script cache like a server (1.3.0)', () => {
  it('clients of one node share its script cache, across calls', async () => {
    const [a] = createMockClients(1, { basePort: 47_100 }) as unknown as Mock[];
    const [b] = createMockClients(1, { basePort: 47_100 }) as unknown as Mock[];
    const hash = (await a.script('LOAD', 'return 11')) as string;
    expect(await b.evalsha(hash, 0)).toBe(11);
    await a.script('FLUSH');
    await expect(b.evalsha(hash, 0)).rejects.toThrow(/NOSCRIPT/);
  });

  it('EVAL caches the script it ran, and only one that ran', async () => {
    const [c] = mocks(1);
    const hash = createHash('sha1').update('return 7').digest('hex');
    expect(await c.eval('return 7', 0)).toBe(7);
    expect(await c.script('EXISTS', hash)).toEqual([1]);
    expect(await c.evalsha(hash, 0)).toBe(7);
    const broken = 'return (';
    await expect(c.eval(broken, 0)).rejects.toThrow();
    expect(await c.script('EXISTS', createHash('sha1').update(broken).digest('hex'))).toEqual([0]);
  });
});

describe('RedlockToolkit on mock clients', () => {
  let toolkit: RedlockToolkit | undefined;
  afterEach(async () => {
    await toolkit?.shutdown();
  });

  it('locks across three nodes and reports the holder', async () => {
    toolkit = new RedlockToolkit({ clients: createMockClients(3) });
    const lock = await toolkit.acquire('order:1', { ttl: 5000 });
    const error = await toolkit.acquire('order:1').catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ResourceLockedError);
    expect((error as ResourceLockedError).holderFingerprint).toBe(holderFingerprint(lock.identifier));
    expect((await toolkit.getStatus('order:1'))[0]).toMatchObject({ locked: true });
    await lock.release();
    expect((await toolkit.getStatus('order:1'))[0]).toMatchObject({ locked: false });
  });

  it('runs semaphores, latches, optimistic locks and pub/sub waiting', async () => {
    toolkit = new RedlockToolkit({ clients: createMockClients(1), pubSub: { enabled: true } });

    const permit = await toolkit.acquireSemaphore('pool', { maxPermits: 2 });
    expect((await toolkit.getSemaphoreStatus('pool', 2)).activePermits).toBe(1);
    await permit.release();

    const latch = await toolkit.createCountDownLatch('fan-in', { count: 1, ttl: 5000 });
    await latch.countDown('only');
    expect(await latch.await(1000)).toBe(true);

    const opt = await toolkit.acquireOptimistic('doc', { ttl: 5000 });
    expect(opt.success).toBe(true);

    const holder = await toolkit.acquire('busy', { ttl: 5000 });
    const started = Date.now();
    const waiter = toolkit.acquire('busy', { retryCount: 2, retryDelay: 2000, retryJitter: 0 });
    setTimeout(() => void holder.release(), 100);
    await (await waiter).release();
    expect(Date.now() - started).toBeLessThan(1500);
  });

  it('falls back to EVAL after SCRIPT FLUSH', async () => {
    const clients = createMockClients(1);
    toolkit = new RedlockToolkit({ clients });
    await (await toolkit.acquire('r')).release();
    await (clients[0] as unknown as Mock).script('FLUSH');
    await (await toolkit.acquire('r')).release();
    expect(SCRIPTS.acquire.hash).toMatch(/^[0-9a-f]{40}$/);
  });
});
