/**
 * Fan-in without an orchestrator: an uploaded video is cut into K chunks, queue workers transcode them in
 * parallel (at-least-once delivery), and exactly one mux + publish must run after the last chunk is durable.
 *
 * Roles of the pieces:
 *  - the object store is the source of truth: `chunks/<job>/<i>` exist or they do not, `out/<job>.mp4` is both the
 *    published result and the idempotency marker of the final step (created with a conditional put);
 *  - the countdown latch is a low-latency hint: `countDown("chunk:<i>")` after the durable write, and the call that
 *    reports `justCompleted` triggers the final step at once instead of waiting for the reconciler;
 *  - the final step runs under a lock (so concurrent triggers do not mux twice) and re-checks the store under it;
 *  - the reconciler ignores the latch entirely: "all chunks present, output missing" → the same finalizeOnce().
 *
 * The latch can be wrong in both directions in redlock-toolkit 1.3.0 (see README): a trigger may never come
 * (lost) or come twice (double), and with the default random eventId a redelivered message counts twice and the
 * latch completes early. finalizeOnce() is written so that none of these can publish twice or publish a video with
 * missing chunks.
 */
import RedlockToolkit, { LatchNotFoundError, type CountDownResult } from '../../../src/index';
import { acquireOrClassify } from '../shared/lock-failure';
import type { FakeObjectStore } from './fake-object-store';

export interface JobManifest {
  jobId: string;
  chunks: number;
}

export type FinalizeOutcome =
  | 'published' // this call created the output
  | 'already-published' // the output existed (checked before and again under the lock)
  | 'incomplete' // chunks are missing: the latch completed early, or someone triggered too soon; nothing written
  | 'busy' // another finalizer holds the lock; it (or the reconciler) finishes the job
  | 'degraded' // no lock quorum because Redis is unhealthy; the reconciler retries later
  | 'lock-lost' // the lock lease was lost during mux; result discarded before writing
  | 'lost-race'; // mux ran but the conditional create was rejected: someone else published first

export interface ChunkDoneResult {
  /** The latch answer, or 'latch-missing' if the latch expired or was never created (the reconciler covers it). */
  latch: CountDownResult | 'latch-missing';
  /** Set when this call took the fast path (justCompleted) and ran the final step. */
  finalize?: FinalizeOutcome;
}

export interface VideoFanInOptions {
  toolkit: RedlockToolkit;
  store: FakeObjectStore;
  /** Produces the transcoded bytes of chunk i. Default: deterministic fake bytes. */
  transcode?: (jobId: string, i: number) => Promise<Buffer>;
  /** The expensive final step. Default: concatenation. Tests wrap it to count runs and slow it down. */
  mux?: (jobId: string, chunks: Buffer[]) => Promise<Buffer>;
  /** Latch lifetime; must outlive the slowest job, after that the reconciler alone finishes it. Default 6 h. */
  latchTtlMs?: number;
  /** Final-step lock lease. Default ttl 30 s, auto-extended 10 s before expiry. */
  finalizeLock?: { ttl: number; autoExtendThreshold: number };
  /**
   * true (default): countDown("chunk:<i>"), so a redelivered message is counted once.
   * false reproduces the naive call countDown() with the library's random default eventId.
   */
  stableEventIds?: boolean;
  /** true (default): the final step refuses to run unless every expected chunk exists. false = naive. */
  verifyBeforeMux?: boolean;
  /** Test seam: runs right after countDown, before the fast path (a crash here loses the trigger). */
  afterCountDown?: (jobId: string, i: number, res: CountDownResult) => void | Promise<void>;
}

export const manifestKey = (jobId: string): string => `jobs/${jobId}.json`;
export const chunkKey = (jobId: string, i: number): string => `chunks/${jobId}/${String(i).padStart(5, '0')}`;
export const outputKey = (jobId: string): string => `out/${jobId}.mp4`;
const latchName = (jobId: string): string => `transcode:${jobId}`;

export const fakeChunkBytes = (jobId: string, i: number): Buffer => Buffer.from(`[${jobId}#${i}]`);

export class VideoFanIn {
  private readonly toolkit: RedlockToolkit;
  private readonly store: FakeObjectStore;
  private readonly transcode: (jobId: string, i: number) => Promise<Buffer>;
  private readonly mux: (jobId: string, chunks: Buffer[]) => Promise<Buffer>;
  private readonly latchTtlMs: number;
  private readonly lockOpts: { ttl: number; autoExtendThreshold: number };
  private readonly stableEventIds: boolean;
  private readonly verifyBeforeMux: boolean;
  private readonly afterCountDown?: VideoFanInOptions['afterCountDown'];

  constructor(o: VideoFanInOptions) {
    this.toolkit = o.toolkit;
    this.store = o.store;
    this.transcode = o.transcode ?? (async (jobId, i) => fakeChunkBytes(jobId, i));
    this.mux = o.mux ?? (async (_jobId, chunks) => Buffer.concat(chunks));
    this.latchTtlMs = o.latchTtlMs ?? 6 * 3_600_000;
    this.lockOpts = o.finalizeLock ?? { ttl: 30_000, autoExtendThreshold: 10_000 };
    this.stableEventIds = o.stableEventIds ?? true;
    this.verifyBeforeMux = o.verifyBeforeMux ?? true;
    this.afterCountDown = o.afterCountDown;
  }

  /** Durable job record first (the reconciler's work list), then the latch (the fast-path hint). */
  async startJob(jobId: string, chunks: number): Promise<void> {
    const manifest: JobManifest = { jobId, chunks };
    await this.store.put(manifestKey(jobId), Buffer.from(JSON.stringify(manifest)));
    await this.toolkit.createCountDownLatch(latchName(jobId), { count: chunks, ttl: this.latchTtlMs });
  }

  /** Queue handler body: transcode, durable write, then report. Safe to run any number of times per chunk. */
  async processChunk(jobId: string, i: number): Promise<ChunkDoneResult> {
    const bytes = await this.transcode(jobId, i);
    await this.store.put(chunkKey(jobId, i), bytes);
    return this.onChunkDone(jobId, i);
  }

  /** Called after chunk i is durable. Throws on Redis trouble, so the queue redelivers (stable ids make it safe). */
  async onChunkDone(jobId: string, i: number): Promise<ChunkDoneResult> {
    const manifest = await this.manifest(jobId);
    if (!Number.isInteger(i) || i < 0 || i >= manifest.chunks) throw new Error(`unexpected chunk ${i} for ${jobId}`);

    let res: CountDownResult;
    try {
      const latch = this.toolkit.getCountDownLatch(latchName(jobId));
      res = await latch.countDown(this.stableEventIds ? `chunk:${i}` : undefined);
    } catch (err) {
      if (err instanceof LatchNotFoundError) return { latch: 'latch-missing' }; // expired: reconciler's job now
      throw err;
    }
    await this.afterCountDown?.(jobId, i, res);
    if (!res.justCompleted) return { latch: res };
    return { latch: res, finalize: await this.finalizeOnce(jobId) };
  }

  /**
   * The final step, idempotent and safe under any number of concurrent callers:
   * cheap pre-check → lock → re-check marker → verify every chunk → mux → conditional create.
   */
  async finalizeOnce(jobId: string): Promise<FinalizeOutcome> {
    if (await this.store.exists(outputKey(jobId))) return 'already-published';
    const manifest = await this.manifest(jobId);

    const lock = await acquireOrClassify(this.toolkit, `finalize:${jobId}`, { ...this.lockOpts, splitRetries: 3 });
    if (typeof lock === 'string') return lock;

    return lock.using(async (signal) => {
      if (await this.store.exists(outputKey(jobId))) return 'already-published';

      const keys = Array.from({ length: manifest.chunks }, (_, i) => chunkKey(jobId, i));
      const parts = await Promise.all(keys.map((k) => this.store.get(k)));
      const present = parts.filter((p): p is Buffer => p !== undefined);
      if (this.verifyBeforeMux && present.length !== manifest.chunks) return 'incomplete';

      const video = await this.mux(jobId, present);
      if (signal.aborted) return 'lock-lost'; // best effort: the conditional create below is the real guard
      return (await this.store.putIfAbsent(outputKey(jobId), video)) ? 'published' : 'lost-race';
    });
  }

  /**
   * Periodic sweep that does not look at the latch: every job with all chunks present and no output gets the same
   * finalizeOnce(). This is what turns a lost trigger into a delay instead of a stuck job.
   */
  async reconcile(): Promise<Array<{ jobId: string; outcome: FinalizeOutcome | 'waiting-for-chunks' }>> {
    const out: Array<{ jobId: string; outcome: FinalizeOutcome | 'waiting-for-chunks' }> = [];
    for (const key of await this.store.list('jobs/')) {
      const { jobId, chunks } = JSON.parse((await this.store.get(key))!.toString()) as JobManifest;
      if (await this.store.exists(outputKey(jobId))) continue;
      const present = await this.store.list(`chunks/${jobId}/`);
      const expected = new Set(Array.from({ length: chunks }, (_, i) => chunkKey(jobId, i)));
      if (present.filter((k) => expected.has(k)).length < chunks) {
        out.push({ jobId, outcome: 'waiting-for-chunks' });
        continue;
      }
      out.push({ jobId, outcome: await this.finalizeOnce(jobId) });
    }
    return out;
  }

  private async manifest(jobId: string): Promise<JobManifest> {
    const raw = await this.store.get(manifestKey(jobId));
    if (!raw) throw new Error(`unknown job ${jobId}`);
    return JSON.parse(raw.toString()) as JobManifest;
  }
}
