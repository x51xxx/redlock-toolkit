import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import type RedlockToolkit from '../../../src/index';
import { closeAll, connect, freshPrefix, pod, redisPorts } from '../harness/redis';
import { FakeObjectStore } from './fake-object-store';
import { AtLeastOnceQueue } from './fake-queue';
import { closeToolkits, eventually, latchCountOn, preloadScripts } from './test-helpers';
import {
  VideoFanIn,
  chunkKey,
  fakeChunkBytes,
  outputKey,
  type ChunkDoneResult,
  type FinalizeOutcome,
  type VideoFanInOptions,
} from './video-fan-in';

afterEach(async () => {
  await closeToolkits();
  await closeAll();
});
beforeAll(() => preloadScripts(redisPorts()));

type Msg = { jobId: string; i: number };

/** Shared mux probe: counts expensive executions per job, optionally holding them open. */
function muxProbe(holdMs = 0) {
  const runs = new Map<string, number>();
  const mux = async (jobId: string, chunks: Buffer[]): Promise<Buffer> => {
    runs.set(jobId, (runs.get(jobId) ?? 0) + 1);
    if (holdMs) await new Promise((r) => setTimeout(r, holdMs));
    return Buffer.concat(chunks);
  };
  return { runs, mux };
}

const expectedVideo = (jobId: string, k: number): Buffer =>
  Buffer.concat(Array.from({ length: k }, (_, i) => fakeChunkBytes(jobId, i)));

function services(pods: RedlockToolkit[], store: FakeObjectStore, extra: Partial<VideoFanInOptions> = {}) {
  return pods.map(
    (toolkit) =>
      new VideoFanIn({
        toolkit,
        store,
        latchTtlMs: 60_000,
        finalizeLock: { ttl: 3_000, autoExtendThreshold: 1_000 },
        ...extra,
      }),
  );
}

/** Runs the reconciler until it has nothing left to finish (a real deployment runs it on a timer). */
async function reconcileUntilQuiet(svc: VideoFanIn, rounds = 20): Promise<FinalizeOutcome[]> {
  const outcomes: FinalizeOutcome[] = [];
  for (let r = 0; r < rounds; r++) {
    const res = await svc.reconcile();
    const pending = res.filter((x) => x.outcome !== 'waiting-for-chunks');
    pending.forEach((x) => outcomes.push(x.outcome as FinalizeOutcome));
    if (pending.length === 0) break;
  }
  return outcomes;
}

describe('video fan-in on 3 Redis nodes: latch as the trigger, store as the truth', () => {
  it('happy path: 20 jobs × 12 chunks on 6 workers in 3 pods → each video is muxed and published exactly once, with every chunk', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore(2);
    const probe = muxProbe(20);
    const pods = [0, 1, 2].map(() => pod({ keyPrefix, jitterMs: 3 }));
    const svcs = services(pods, store, { mux: probe.mux });
    const JOBS = 20;
    const K = 12;
    const jobs = Array.from({ length: JOBS }, (_, j) => `video-${j}`);
    for (const jobId of jobs) await svcs[0].startJob(jobId, K);

    const queue = new AtLeastOnceQueue<Msg>({ shuffle: true });
    jobs.forEach((jobId) => Array.from({ length: K }, (_, i) => queue.send({ jobId, i })));
    const triggers = new Map<string, number>();
    const fastPath: FinalizeOutcome[] = [];
    const worker = (svc: VideoFanIn) => async ({ jobId, i }: Msg) => {
      const r: ChunkDoneResult = await svc.processChunk(jobId, i);
      if (r.finalize) {
        triggers.set(jobId, (triggers.get(jobId) ?? 0) + 1);
        fastPath.push(r.finalize);
      }
    };
    const report = await queue.drain([...svcs, ...svcs].map(worker));
    expect(report.failures).toBe(0);

    const viaReconciler = await reconcileUntilQuiet(svcs[1]);
    for (const jobId of jobs) {
      expect(store.createdCount(outputKey(jobId))).toBe(1);
      expect(probe.runs.get(jobId)).toBe(1);
      expect((await store.get(outputKey(jobId)))!.equals(expectedVideo(jobId, K))).toBe(true); // all chunks durable
    }
    expect([...fastPath, ...viaReconciler]).not.toContain('incomplete'); // stable ids: the latch never fired early
    const dist = { lost: 0, once: 0, twice: 0 };
    for (const jobId of jobs) {
      const n = triggers.get(jobId) ?? 0;
      if (n === 0) dist.lost++;
      else if (n === 1) dist.once++;
      else dist.twice++;
    }
    console.log(
      `[happy] ${JOBS} jobs: justCompleted seen 0×=${dist.lost} 1×=${dist.once} 2+×=${dist.twice}; ` +
        `fast-path outcomes=${JSON.stringify(fastPath)}; reconciler outcomes=${JSON.stringify(viaReconciler)}`,
    );
  });

  it('redelivery with a stable eventId: three copies of a message, concurrently on three pods, decrement the latch once', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore();
    const svcs = services([0, 1, 2].map(() => pod({ keyPrefix, jitterMs: 3 })), store);
    await svcs[0].startJob('v', 5);
    await Promise.all([0, 1].flatMap((i) => svcs.map((s) => s.processChunk('v', i))));
    for (const port of redisPorts()) expect(await latchCountOn(port, keyPrefix, 'transcode:v')).toBe(3);
  });

  it('redelivery with a stable eventId: every message delivered 3× in random order → the final step runs exactly once and never sees a missing chunk', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore(2);
    const probe = muxProbe(20);
    const svcs = services([0, 1, 2].map(() => pod({ keyPrefix, jitterMs: 3 })), store, { mux: probe.mux });
    const K = 10;
    await svcs[0].startJob('dup', K);
    const queue = new AtLeastOnceQueue<Msg>({ duplicates: () => 2, shuffle: true });
    for (let i = 0; i < K; i++) queue.send({ jobId: 'dup', i });
    const outcomes: FinalizeOutcome[] = [];
    const report = await queue.drain(
      [...svcs, ...svcs].map((svc) => async ({ jobId, i }: Msg) => {
        const r = await svc.processChunk(jobId, i);
        if (r.finalize) outcomes.push(r.finalize);
      }),
    );
    expect(report.deliveries).toBe(3 * K);
    outcomes.push(...(await reconcileUntilQuiet(svcs[0])));
    expect(outcomes).not.toContain('incomplete');
    expect(probe.runs.get('dup')).toBe(1);
    expect(store.createdCount(outputKey('dup'))).toBe(1);
    expect((await store.get(outputKey('dup')))!.equals(expectedVideo('dup', K))).toBe(true);
    for (const port of redisPorts()) expect(await latchCountOn(port, keyPrefix, 'transcode:dup')).toBe(0);
    console.log(`[redelivery] ${3 * K} deliveries, outcomes=${JSON.stringify(outcomes)}`);
  });

  it('1.1.0 default random eventId: a redelivered message counts again and the latch completes while chunks are missing; the verifying final step refuses, the reconciler publishes later', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore();
    const toolkit = pod({ keyPrefix });
    const [svc] = services([toolkit], store, { stableEventIds: false });
    const K = 4;
    await svc.startJob('early', K);
    for (let n = 0; n < 3; n++) await svc.processChunk('early', 0); // one message, three deliveries
    const fourth = await svc.processChunk('early', 1);

    expect(fourth.latch).toMatchObject({ justCompleted: true, remainingCount: 0 });
    expect(fourth.finalize).toBe('incomplete'); // the latch says done with 2 of 4 chunks
    expect(await toolkit.getCountDownLatchStatus('transcode:early')).toMatchObject({ completed: true });
    expect(await store.list('chunks/early/')).toEqual([chunkKey('early', 0), chunkKey('early', 1)]);
    expect(await store.exists(outputKey('early'))).toBe(false);

    // The real last chunks hit an already-completed latch: no trigger for them.
    for (const i of [2, 3]) {
      const r = await svc.processChunk('early', i);
      expect(r.latch).toEqual({ success: false, remainingCount: 0, justCompleted: false });
      expect(r.finalize).toBeUndefined();
    }
    expect(await reconcileUntilQuiet(svc)).toEqual(['published']);
    expect((await store.get(outputKey('early')))!.equals(expectedVideo('early', K))).toBe(true);
    expect(store.createdCount(outputKey('early'))).toBe(1);
  });

  it('1.1.0 default random eventId without verification: the early trigger publishes a video with missing chunks, and the marker then makes it permanent', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore();
    const [svc] = services([pod({ keyPrefix })], store, { stableEventIds: false, verifyBeforeMux: false });
    await svc.startJob('broken', 4);
    for (let n = 0; n < 3; n++) await svc.processChunk('broken', 0);
    expect((await svc.processChunk('broken', 1)).finalize).toBe('published');
    await svc.processChunk('broken', 2);
    await svc.processChunk('broken', 3);
    expect(await reconcileUntilQuiet(svc)).toEqual([]); // output exists → the reconciler considers the job done
    expect((await store.get(outputKey('broken')))!.equals(expectedVideo('broken', 2))).toBe(true); // 2 of 4 chunks
  });

  it('lost trigger: the worker that got justCompleted crashes before finalizing; the redelivered message gets justCompleted: false, and only the reconciler publishes (once)', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore();
    const probe = muxProbe();
    let crashed = false;
    const redelivered: ChunkDoneResult[] = [];
    const [svc] = services([pod({ keyPrefix })], store, {
      mux: probe.mux,
      afterCountDown: (_job, _i, res) => {
        if (res.justCompleted && !crashed) {
          crashed = true;
          throw new Error('worker killed (OOM) between countDown and finalize');
        }
      },
    });
    const K = 5;
    await svc.startJob('crash', K);
    const queue = new AtLeastOnceQueue<Msg>();
    for (let i = 0; i < K; i++) queue.send({ jobId: 'crash', i });
    const report = await queue.drain([
      async ({ jobId, i }, d) => {
        const r = await svc.processChunk(jobId, i);
        if (d.attempt > 1) redelivered.push(r);
      },
    ]);
    expect(crashed).toBe(true);
    expect(report.failures).toBe(1);
    expect(redelivered).toEqual([{ latch: { success: false, remainingCount: 0, justCompleted: false } }]);
    expect(await store.exists(outputKey('crash'))).toBe(false); // every chunk is durable, nobody finalized

    expect(await reconcileUntilQuiet(svc)).toEqual(['published']);
    expect(probe.runs.get('crash')).toBe(1);
    expect(store.createdCount(outputKey('crash'))).toBe(1);
  });

  it('latch expired before the job finished: countDown throws LatchNotFoundError on every node, onChunkDone reports latch-missing (no retry storm), and the reconciler publishes', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore();
    const [svc] = services([pod({ keyPrefix })], store, { latchTtlMs: 300 });
    const K = 3;
    await svc.startJob('slow', K);
    expect((await svc.processChunk('slow', 0)).latch).toMatchObject({ success: true, remainingCount: 2 });
    const gone = await eventually(async () => {
      for (const port of redisPorts()) if ((await latchCountOn(port, keyPrefix, 'transcode:slow')) !== null) return false;
      return true;
    }, 3_000);
    expect(gone).toBe(true);
    for (const i of [1, 2]) expect(await svc.processChunk('slow', i)).toEqual({ latch: 'latch-missing' });
    expect(await store.exists(outputKey('slow'))).toBe(false);
    expect(await reconcileUntilQuiet(svc)).toEqual(['published']);
    expect((await store.get(outputKey('slow')))!.equals(expectedVideo('slow', K))).toBe(true);
  });

  it('double trigger: 12 concurrent finalizeOnce calls on 3 pods racing 3 reconcilers → mux runs once, output created once', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore(2);
    const probe = muxProbe(200); // long enough that most contenders arrive while it runs
    const svcs = services([0, 1, 2].map(() => pod({ keyPrefix, jitterMs: 3 })), store, { mux: probe.mux });
    const K = 6;
    await svcs[0].startJob('race', K);
    for (let i = 0; i < K; i++) await store.put(chunkKey('race', i), fakeChunkBytes('race', i));

    const wave = await Promise.all([
      ...svcs.flatMap((s) => [0, 1, 2, 3].map(() => s.finalizeOnce('race'))),
      ...svcs.map((s) => s.reconcile().then((r) => r.map((x) => x.outcome as FinalizeOutcome))),
    ]);
    const outcomes = wave.flat();
    outcomes.push(...(await reconcileUntilQuiet(svcs[0]))); // in case every contender lost a split vote
    expect(outcomes.filter((o) => o === 'published')).toHaveLength(1);
    expect(outcomes.every((o) => ['published', 'busy', 'already-published'].includes(o))).toBe(true);
    expect(probe.runs.get('race')).toBe(1);
    expect(store.createdCount(outputKey('race'))).toBe(1);
    const tally = outcomes.reduce<Record<string, number>>((a, o) => ({ ...a, [o]: (a[o] ?? 0) + 1 }), {});
    console.log(`[double-trigger] outcomes ${JSON.stringify(tally)}`);
  });

  it('lock lost mid-mux (lease gone, as after a pause longer than the TTL): a second finalizer muxes too, and the conditional create keeps exactly one output', async () => {
    const keyPrefix = freshPrefix('fanin');
    const store = new FakeObjectStore();
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let entered!: () => void;
    const inMux = new Promise<void>((r) => (entered = r));
    let runs = 0;
    const mux = async (_job: string, chunks: Buffer[]): Promise<Buffer> => {
      runs++;
      if (runs === 1) {
        entered();
        await gate; // the first finalizer stalls inside mux
      }
      return Buffer.concat(chunks);
    };
    const [a, b] = services([pod({ keyPrefix }), pod({ keyPrefix })], store, { mux });
    await a.startJob('lease', 3);
    for (let i = 0; i < 3; i++) await store.put(chunkKey('lease', i), fakeChunkBytes('lease', i));

    const first = a.finalizeOnce('lease');
    await inMux;
    for (const port of redisPorts()) await connect(port).del(`${keyPrefix}:finalize:lease`); // the lease is gone
    expect(await b.finalizeOnce('lease')).toBe('published');
    release();
    expect(await first).toBe('lost-race'); // its signal had not fired yet; the store rejected the second create
    expect(runs).toBe(2); // the lock alone did not prevent duplicate work
    expect(store.createdCount(outputKey('lease'))).toBe(1);
    expect(store.rejectedCreates).toBe(1);
  });
});
