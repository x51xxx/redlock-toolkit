/**
 * The waiting side of a barrier: latch.await() in 1.1.0 (reads clients[0] only; R17) and a coordinator that does
 * not depend on it for correctness or for liveness.
 */
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { CircuitBreakerOpenError, LatchNotFoundError, LatchTimeoutError } from '../../../src/index';
import { closeAll, connect, deadRedisPort, freshPrefix, pod, redisPorts } from '../harness/redis';
import { AliasRegistry, FakeObjectStore } from './fake-object-store';
import { IndexCutover } from './rag-cutover';
import { closeToolkits, eventually, instrument, preloadScripts, toolkitOn } from './test-helpers';

afterEach(async () => {
  await closeToolkits();
  await closeAll();
});
beforeAll(() => preloadScripts(redisPorts()));

const breaker = { failureThreshold: 3, resetTimeout: 1_000, operationTimeout: 500 };
const SHARDS = ['confluence:0', 'confluence:1', 'jira:0', 'slack:0', 'gdrive:0', 'github:0'];

/** Resolves once someone is SUBSCRIBEd to the latch's completion channel on node 0 (rules out the R17 window). */
async function subscribed(keyPrefix: string, latch: string): Promise<void> {
  const c = connect(redisPorts()[0]);
  const channel = `${keyPrefix}:notify:latch:${latch}`;
  const ok = await eventually(async () => {
    const [, n] = (await c.pubsub('NUMSUB', channel)) as [string, number];
    return Number(n) >= 1;
  }, 5_000, 5);
  if (!ok) throw new Error('waiter never subscribed');
}

describe('RAG index cutover barrier: await() is a latency hint, receipts are the gate', () => {
  it('happy path: connectors on 3 pods report shards concurrently (one duplicated) → the coordinator promotes the alias right after the last receipt', async () => {
    const keyPrefix = freshPrefix('rag');
    const store = new FakeObjectStore(2);
    const aliases = new AliasRegistry();
    const [coord, ...connectors] = [0, 1, 2, 3].map(
      () =>
        new IndexCutover({
          toolkit: pod({ keyPrefix, jitterMs: 3, pubSub: { enabled: true } }),
          store,
          aliases,
          awaitSliceMs: 8_000,
        }),
    );
    await coord.begin('acme', 7, SHARDS);
    const waiting = coord.awaitAndPromote('acme', 7, 10_000);
    await subscribed(keyPrefix, '{reindex:acme:v7}');
    await Promise.all([...SHARDS, 'jira:0'].map((s, n) => connectors[n % 3].shardIndexed('acme', 7, s)));
    const res = await waiting;
    expect(res.promoted).toBe(true);
    expect(aliases.current('search:acme')).toBe(7);
    expect(res.signals).toEqual(['latch']);
    expect(res.waitedMs).toBeLessThan(4_000); // pub/sub woke the coordinator well before the 8 s slice ended
    await expect(connectors[0].shardIndexed('acme', 7, 'notion:0')).rejects.toThrow('unexpected shard');
  });

  it('a stale coordinator cannot move the alias backwards: v8 promoted, then v7 finishing late is refused by the version CAS', async () => {
    const keyPrefix = freshPrefix('rag');
    const store = new FakeObjectStore();
    const aliases = new AliasRegistry();
    const c = new IndexCutover({ toolkit: pod({ keyPrefix, pubSub: { enabled: true } }), store, aliases });
    for (const v of [7, 8]) await c.begin('acme', v, ['a', 'b']);
    for (const s of ['a', 'b']) await c.shardIndexed('acme', 8, s);
    expect((await c.awaitAndPromote('acme', 8, 2_000)).promoted).toBe(true);
    for (const s of ['a', 'b']) await c.shardIndexed('acme', 7, s);
    expect((await c.awaitAndPromote('acme', 7, 2_000)).promoted).toBe(false);
    expect(aliases.current('search:acme')).toBe(8);
  });

  it('node 0 down (pinned 1.1.0): create and countDown reach quorum on nodes 1–2, but getCountDownLatchStatus() and await() read clients[0] and throw the raw ioredis "Connection is closed." error, not a latch error', async () => {
    const keyPrefix = freshPrefix('rag');
    const [p1, p2] = redisPorts().slice(1);
    const lenient = { ...breaker, failureThreshold: 100 }; // keep the breaker closed: see the raw error
    const t = pod({ keyPrefix, ports: [deadRedisPort(), p1, p2], circuitBreaker: lenient, pubSub: { enabled: true } });
    const latch = await t.createCountDownLatch('n0', { count: 2, ttl: 30_000 });
    expect(await latch.countDown('a')).toMatchObject({ success: true, remainingCount: 1 });
    expect(await latch.countDown('b')).toEqual({ success: true, remainingCount: 0, justCompleted: true });

    const statusErr = await t.getCountDownLatchStatus('n0').catch((e: unknown) => e);
    const awaitErr = await latch.await(500).catch((e: unknown) => e);
    for (const err of [statusErr, awaitErr]) {
      expect(err).toBeInstanceOf(Error);
      expect((err as Error).message).toBe('Connection is closed.');
      expect(err).not.toBeInstanceOf(LatchTimeoutError);
      expect(err).not.toBeInstanceOf(LatchNotFoundError);
    }
  });

  it('node 0 down (pinned 1.1.0): once node 0’s breaker has counted enough failures, the same reads throw CircuitBreakerOpenError', async () => {
    const keyPrefix = freshPrefix('rag');
    const [p1, p2] = redisPorts().slice(1);
    const t = pod({ keyPrefix, ports: [deadRedisPort(), p1, p2], circuitBreaker: breaker, pubSub: { enabled: true } });
    const latch = await t.createCountDownLatch('n0', { count: 1, ttl: 30_000 });
    await latch.countDown('only');
    let last: unknown;
    const opened = await eventually(async () => {
      last = await t.getCountDownLatchStatus('n0').catch((e: unknown) => e);
      return last instanceof CircuitBreakerOpenError;
    }, 3_000);
    expect(opened).toBe(true);
    await expect(latch.await(500)).rejects.toBeInstanceOf(CircuitBreakerOpenError);
  });

  it('node 0 down: the coordinator still promotes, because every failed await() slice falls through to verifying the receipts', async () => {
    const keyPrefix = freshPrefix('rag');
    const [p1, p2] = redisPorts().slice(1);
    const store = new FakeObjectStore();
    const aliases = new AliasRegistry();
    const mk = () =>
      new IndexCutover({
        toolkit: pod({ keyPrefix, ports: [deadRedisPort(), p1, p2], circuitBreaker: breaker, pubSub: { enabled: true } }),
        store,
        aliases,
        awaitSliceMs: 300,
      });
    const [coord, conn] = [mk(), mk()];
    await coord.begin('acme', 3, SHARDS);
    const waiting = coord.awaitAndPromote('acme', 3, 10_000);
    for (const s of SHARDS) await conn.shardIndexed('acme', 3, s);
    const res = await waiting;
    expect(res.promoted).toBe(true);
    expect(res.signals).not.toContain('latch'); // the latch never told it anything
    expect(res.signals).toContain('latch-error');
  });

  it('control: when the last countDown lands after await() subscribed, pub/sub wakes the waiter at once', async () => {
    const keyPrefix = freshPrefix('rag');
    const waiter = pod({ keyPrefix, pubSub: { enabled: true } });
    const latch = await pod({ keyPrefix }).createCountDownLatch('ctl', { count: 1, ttl: 30_000 });
    const done = waiter.getCountDownLatch('ctl').await(5_000);
    await subscribed(keyPrefix, 'ctl');
    const started = Date.now();
    await latch.countDown('only');
    expect(await done).toBe(true);
    expect(Date.now() - started).toBeLessThan(1_500);
  });

  it('R17 (pinned 1.1.0): a completion that lands between await()’s first status read and its SUBSCRIBE is missed — await() sleeps the whole timeout, then returns true', async () => {
    const keyPrefix = freshPrefix('rag');
    const completer = pod({ keyPrefix });
    const latch = await completer.createCountDownLatch('r17', { count: 1, ttl: 30_000 });
    let fired = false;
    const node0 = instrument(connect(redisPorts()[0]), {
      after: async (script) => {
        if (script !== 'latchStatus' || fired) return;
        fired = true;
        await latch.countDown('only'); // completes (and PUBLISHes) before the waiter subscribes
      },
    });
    const waiter = toolkitOn([node0, ...redisPorts().slice(1).map((p) => connect(p))], {
      keyPrefix,
      pubSub: { enabled: true },
    });
    const started = Date.now();
    expect(await waiter.getCountDownLatch('r17').await(1_500)).toBe(true);
    const waited = Date.now() - started;
    expect(fired).toBe(true);
    expect(waited).toBeGreaterThanOrEqual(1_450);
    console.log(`[R17] await(1500) returned true after ${waited} ms`);
  });

  it('R17 mitigated: the coordinator awaits in 300 ms slices, so the same missed completion costs one slice, not the whole timeout', async () => {
    const keyPrefix = freshPrefix('rag');
    const store = new FakeObjectStore();
    const aliases = new AliasRegistry();
    const conn = new IndexCutover({ toolkit: pod({ keyPrefix }), store, aliases });
    await conn.begin('acme', 5, ['a', 'b']);
    await conn.shardIndexed('acme', 5, 'a');
    let fired = false;
    const node0 = instrument(connect(redisPorts()[0]), {
      after: async (script) => {
        if (script !== 'latchStatus' || fired) return;
        fired = true;
        await conn.shardIndexed('acme', 5, 'b');
      },
    });
    const coordTk = toolkitOn([node0, ...redisPorts().slice(1).map((p) => connect(p))], {
      keyPrefix,
      pubSub: { enabled: true },
    });
    const coord = new IndexCutover({ toolkit: coordTk, store, aliases, awaitSliceMs: 300 });
    const res = await coord.awaitAndPromote('acme', 5, 20_000);
    expect(fired).toBe(true);
    expect(res.promoted).toBe(true);
    expect(res.waitedMs).toBeGreaterThanOrEqual(280);
    expect(res.waitedMs).toBeLessThan(2_000);
    console.log(`[R17 mitigated] promoted after ${res.waitedMs} ms, signals=${JSON.stringify(res.signals)}`);
  });
});
