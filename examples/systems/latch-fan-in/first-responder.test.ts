/**
 * countDown() returns the answer of the first node that responded, not the quorum's (1.1.0,
 * countdown-latch-strategy.ts: `if (!responseDataCaptured) responseData = response`). Each node reports
 * justCompleted for the event that took ITS counter to zero, and nodes may see concurrent events in different
 * orders. These tests pin what that does to a fan-in trigger, with healthy nodes and with damaged ones.
 */
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';
import { LatchNotFoundError, LatchTimeoutError, type CountDownResult } from '../../../src/index';
import { closeAll, connect, freshPrefix, redisPorts } from '../harness/redis';
import { FakeObjectStore } from './fake-object-store';
import {
  closeToolkits,
  deletePrefixOn,
  eventually,
  instrument,
  latchCountOn,
  preloadScripts,
  randomDelay,
  toolkitOn,
  type Shaping,
} from './test-helpers';
import { VideoFanIn, fakeChunkBytes, outputKey } from './video-fan-in';

afterEach(async () => {
  await closeToolkits();
  await closeAll();
});
beforeAll(() => preloadScripts(redisPorts()));

const CD = ['latchCountDown'];

/** A pod whose connection to node n is shaped by shapes[n] (countDown calls only, unless stated). */
function shapedPod(keyPrefix: string, shapes: Array<Shaping | undefined>) {
  const clients: Redis[] = redisPorts().map((p, n) => {
    const c = connect(p);
    return shapes[n] ? instrument(c, { only: CD, ...shapes[n] }) : c;
  });
  return toolkitOn(clients, { keyPrefix });
}

const allNodesAt = (keyPrefix: string, name: string, value: number | null) => async () => {
  for (const port of redisPorts()) if ((await latchCountOn(port, keyPrefix, name)) !== value) return false;
  return true;
};

describe('countDown() answers with the first responding node (1.1.0)', () => {
  it('lost trigger with healthy nodes: two last chunks reach the nodes in opposite orders → neither call reports justCompleted although every node reached 0; the reconciler publishes', async () => {
    const keyPrefix = freshPrefix('first');
    const store = new FakeObjectStore();
    // A reaches node 0 first; B reaches nodes 1 and 2 first. Each call's first answer comes from a node where it was
    // NOT the last event.
    const a = shapedPod(keyPrefix, [{ request: 0 }, { request: 150 }, { request: 150 }]);
    const b = shapedPod(keyPrefix, [{ request: 150 }, { request: 0 }, { request: 0 }]);
    const plain = shapedPod(keyPrefix, []);
    const opts = { store, latchTtlMs: 60_000, finalizeLock: { ttl: 3_000, autoExtendThreshold: 1_000 } };
    const [svcA, svcB, svc] = [a, b, plain].map((toolkit) => new VideoFanIn({ toolkit, ...opts }));

    await svc.startJob('lost', 4);
    await svc.processChunk('lost', 0);
    await svc.processChunk('lost', 1);
    const [ra, rb] = await Promise.all([svcA.processChunk('lost', 2), svcB.processChunk('lost', 3)]);

    expect(ra.latch).toEqual({ success: true, remainingCount: 1, justCompleted: false });
    expect(rb.latch).toEqual({ success: true, remainingCount: 1, justCompleted: false });
    expect(await eventually(allNodesAt(keyPrefix, 'transcode:lost', 0))).toBe(true); // the quorum did complete
    expect(await store.exists(outputKey('lost'))).toBe(false);
    expect(await svc.reconcile()).toEqual([{ jobId: 'lost', outcome: 'published' }]);
    expect(store.createdCount(outputKey('lost'))).toBe(1);
  });

  it('double trigger with healthy nodes: two distinct last events, with request and response legs skewed differently, BOTH report justCompleted; finalizeOnce still publishes once', async () => {
    const keyPrefix = freshPrefix('first');
    const store = new FakeObjectStore();
    // Node 0 sees B then A (A takes it to 0) and answers A fast; node 1 sees A then B (B takes it to 0) and answers
    // B fast. Node 2 mirrors node 1.
    const a = shapedPod(keyPrefix, [
      { request: 150, response: 0 },
      { request: 0, response: 300 },
      { request: 0, response: 300 },
    ]);
    const b = shapedPod(keyPrefix, [
      { request: 0, response: 300 },
      { request: 150, response: 0 },
      { request: 150, response: 0 },
    ]);
    const plain = shapedPod(keyPrefix, []);
    let muxRuns = 0;
    const opts = {
      store,
      latchTtlMs: 60_000,
      finalizeLock: { ttl: 3_000, autoExtendThreshold: 1_000 },
      mux: async (_j: string, c: Buffer[]) => (muxRuns++, Buffer.concat(c)),
    };
    const [svcA, svcB, svc] = [a, b, plain].map((toolkit) => new VideoFanIn({ toolkit, ...opts }));

    await svc.startJob('twice', 3);
    await svc.processChunk('twice', 0);
    const [ra, rb] = await Promise.all([svcA.processChunk('twice', 1), svcB.processChunk('twice', 2)]);

    expect((ra.latch as CountDownResult).justCompleted).toBe(true);
    expect((rb.latch as CountDownResult).justCompleted).toBe(true);
    expect([ra.finalize, rb.finalize]).toContain('published');
    expect([ra.finalize, rb.finalize].filter((o) => o === 'published')).toHaveLength(1);
    expect(muxRuns).toBe(1);
    expect(store.createdCount(outputKey('twice'))).toBe(1);
    expect((await store.get(outputKey('twice')))!.equals(Buffer.concat([0, 1, 2].map((i) => fakeChunkBytes('twice', i))))).toBe(true);
  });

  it('measured: two concurrent last countDowns under random 0–4 ms network spread — how often the trigger is lost or doubled', async () => {
    // Two kinds of "last two calls": distinct events (latch at 2, ids a and b) and two redelivered copies of the
    // last event (latch at 1, both with the same stable id). Rare outcomes get more rounds.
    const modes: Array<{ name: string; rounds: number; dup: boolean; shape: () => Shaping }> = [
      { name: 'distinct, request leg only', rounds: 150, dup: false, shape: () => ({ request: randomDelay(4) }) },
      { name: 'distinct, both legs', rounds: 400, dup: false, shape: () => ({ request: randomDelay(4), response: randomDelay(4) }) },
      { name: 'redelivered copies, request leg only', rounds: 150, dup: true, shape: () => ({ request: randomDelay(4) }) },
    ];
    const totals: Record<string, { lost: number; once: number; twice: number }> = {};
    const conns = redisPorts().map((p) => connect(p));
    for (const mode of modes) {
      const keyPrefix = freshPrefix('first');
      const a = shapedPod(keyPrefix, [mode.shape(), mode.shape(), mode.shape()]);
      const b = shapedPod(keyPrefix, [mode.shape(), mode.shape(), mode.shape()]);
      const t = { lost: 0, once: 0, twice: 0 };
      for (let r = 0; r < mode.rounds; r++) {
        const latch = await a.createCountDownLatch(`m${r}`, { count: mode.dup ? 1 : 2, ttl: 30_000 });
        const [x, y] = await Promise.all([
          latch.countDown(mode.dup ? 'chunk:last' : 'a'),
          b.getCountDownLatch(`m${r}`).countDown(mode.dup ? 'chunk:last' : 'b'),
        ]);
        const n = Number(x.justCompleted) + Number(y.justCompleted);
        if (n === 0) t.lost++;
        else if (n === 1) t.once++;
        else t.twice++;
      }
      // Safety is not in question: in EVERY round every node reached 0 (stragglers settle within milliseconds).
      const keys = Array.from({ length: mode.rounds }, (_, r) => `${keyPrefix}:latch:m${r}`);
      const settled = await eventually(async () => {
        for (const c of conns) if ((await c.mget(...keys)).some((v) => v !== '0')) return false;
        return true;
      });
      expect(settled).toBe(true);
      totals[mode.name] = t;
    }
    console.log(`[first-responder] ${JSON.stringify(totals)}`);
    // The article's claim: with no failure at all, a trigger is lost (about half the overlapping rounds here).
    expect(totals['distinct, request leg only'].lost).toBeGreaterThan(0);
    // Doubles are rarer; the deterministic tests above and below prove they happen, so they are only logged here.
  });

  it('double trigger from one redelivered message: two copies of the LAST chunk with the same stable eventId, reaching the nodes in opposite orders, both report justCompleted (request-leg skew alone is enough)', async () => {
    const keyPrefix = freshPrefix('first');
    const store = new FakeObjectStore();
    const a = shapedPod(keyPrefix, [{ request: 0 }, { request: 150 }, { request: 150 }]);
    const b = shapedPod(keyPrefix, [{ request: 150 }, { request: 0 }, { request: 0 }]);
    const plain = shapedPod(keyPrefix, []);
    let muxRuns = 0;
    const opts = {
      store,
      latchTtlMs: 60_000,
      finalizeLock: { ttl: 3_000, autoExtendThreshold: 1_000 },
      mux: async (_j: string, c: Buffer[]) => (muxRuns++, Buffer.concat(c)),
    };
    const [svcA, svcB, svc] = [a, b, plain].map((toolkit) => new VideoFanIn({ toolkit, ...opts }));
    await svc.startJob('redelivered', 3);
    await svc.processChunk('redelivered', 0);
    await svc.processChunk('redelivered', 1);
    // The queue hands the same message (chunk 2) to two workers at once.
    const [ra, rb] = await Promise.all([svcA.processChunk('redelivered', 2), svcB.processChunk('redelivered', 2)]);

    expect(ra.latch).toEqual({ success: true, remainingCount: 0, justCompleted: true });
    expect(rb.latch).toEqual({ success: true, remainingCount: 0, justCompleted: true });
    expect([ra.finalize, rb.finalize].filter((o) => o === 'published')).toHaveLength(1);
    expect(muxRuns).toBe(1);
    expect(store.createdCount(outputKey('redelivered'))).toBe(1);
  });

  it('control: the same race on ONE node never loses or doubles the trigger (the first answer is the only answer)', async () => {
    const keyPrefix = freshPrefix('first');
    const one = () =>
      toolkitOn([instrument(connect(redisPorts()[0]), { only: CD, request: randomDelay(4), response: randomDelay(4) })], {
        keyPrefix,
      });
    const [a, b] = [one(), one()];
    const t = { lost: 0, once: 0, twice: 0 };
    for (let r = 0; r < 200; r++) {
      const latch = await a.createCountDownLatch(`s${r}`, { count: 2, ttl: 30_000 });
      const [x, y] = await Promise.all([latch.countDown('a'), b.getCountDownLatch(`s${r}`).countDown('b')]);
      const n = Number(x.justCompleted) + Number(y.justCompleted);
      if (n === 0) t.lost++;
      else if (n === 1) t.once++;
      else t.twice++;
    }
    console.log(`[first-responder, one node] ${JSON.stringify(t)}`);
    expect(t).toEqual({ lost: 0, once: 200, twice: 0 });
  });

  it('node 0 lost its keys (restart without persistence) and answers first: the last countDown returns success:false, justCompleted:false without throwing, although nodes 1 and 2 completed', async () => {
    const keyPrefix = freshPrefix('first');
    const p = shapedPod(keyPrefix, [{ request: 0 }, { request: 80 }, { request: 80 }]);
    const latch = await p.createCountDownLatch('amnesia', { count: 3, ttl: 30_000 });
    await latch.countDown('a');
    await latch.countDown('b');
    expect(await deletePrefixOn(redisPorts()[0], keyPrefix)).toBeGreaterThan(0);

    const last = await latch.countDown('c');
    expect(last).toEqual({ success: false, remainingCount: 0, justCompleted: false });
    expect(await latchCountOn(redisPorts()[1], keyPrefix, 'amnesia')).toBe(0);
    expect(await latchCountOn(redisPorts()[2], keyPrefix, 'amnesia')).toBe(0);
    // Status and await() read clients[0] only: the latch "does not exist" there.
    expect(await p.getCountDownLatchStatus('amnesia')).toMatchObject({ exists: false, completed: false });
    await expect(latch.await(300)).rejects.toBeInstanceOf(LatchNotFoundError);
  });

  it('one transient error on node 0 during a countDown leaves node 0 one behind for good: the quorum completes, but node 0 answers remaining 1 and await() times out; re-sending the same eventId heals it', async () => {
    const keyPrefix = freshPrefix('first');
    let cdOnNode0 = 0;
    const p = shapedPod(keyPrefix, [
      {
        request: 0,
        before: (s) => {
          if (s === 'latchCountDown' && ++cdOnNode0 === 2) throw new Error('ECONNRESET (injected)');
        },
      },
      { request: 80 },
      { request: 80 },
    ]);
    const latch = await p.createCountDownLatch('behind', { count: 3, ttl: 30_000 });
    await latch.countDown('a');
    expect(await latch.countDown('b')).toMatchObject({ success: true, remainingCount: 1 }); // quorum 2/3, no error
    const last = await latch.countDown('c');
    expect(last).toEqual({ success: true, remainingCount: 1, justCompleted: false }); // node 0's view
    expect(await latchCountOn(redisPorts()[1], keyPrefix, 'behind')).toBe(0);
    expect(await latchCountOn(redisPorts()[2], keyPrefix, 'behind')).toBe(0);
    expect(await p.getCountDownLatchStatus('behind')).toMatchObject({ remainingCount: 1, completed: false });
    await expect(latch.await(300)).rejects.toBeInstanceOf(LatchTimeoutError);

    // A redelivery of event b (same stable id): node 0 has not seen it and decrements; nodes 1, 2 are at 0 already.
    const healed = await latch.countDown('b');
    expect(healed).toEqual({ success: true, remainingCount: 0, justCompleted: true }); // a late, second "last" event
    expect(await p.getCountDownLatchStatus('behind')).toMatchObject({ completed: true });
  });
});
