/**
 * Variant: a barrier with a waiting side. A RAG platform rebuilds a tenant's search index from N connector shards
 * (each ingested by its own service, at-least-once) into a staging index, then switches the tenant's alias to the
 * new version once every shard is in.
 *
 * Unlike the video fan-in, a coordinator is waiting here, so it is tempting to write `await latch.await(20 min)` and
 * cut over when it returns. In 1.1.0 that wait is not trustworthy as a gate or as a timer (see README):
 *  - await() reads clients[0] only; with that node down it throws at once, with that node behind it never completes;
 *  - a completion that lands before the SUBSCRIBE is missed, and await() sleeps its whole timeout (R17).
 *
 * So the coordinator waits in short slices and, after each slice (whatever await() said, including an error),
 * verifies the shard receipts in the store itself. The alias switch is a compare-and-set on the version, so a
 * stale coordinator cannot move the alias backwards.
 */
import RedlockToolkit, { LatchNotFoundError, LatchTimeoutError } from '../../../src/index';
import type { AliasRegistry, FakeObjectStore } from './fake-object-store';

export interface CutoverOptions {
  toolkit: RedlockToolkit;
  store: FakeObjectStore;
  aliases: AliasRegistry;
  /** Longest single latch.await(); bounds the R17 delay. Default 1 s. */
  awaitSliceMs?: number;
  /** Pause after await() threw something other than a timeout (e.g. node 0 down), so the loop does not spin. */
  errorBackoffMs?: number;
}

export type WaitSignal = 'latch' | 'timeout' | 'latch-missing' | 'latch-error';

export interface CutoverResult {
  promoted: boolean;
  /** What each await() slice ended with, in order (diagnostics for the article). */
  signals: WaitSignal[];
  waitedMs: number;
}

const base = (tenant: string, version: number): string => `rag/${tenant}/v${version}`;
const shardKey = (tenant: string, version: number, shard: string): string =>
  `${base(tenant, version)}/shards/${shard}`;
// Hash tag: on Redis Cluster the latch's three keys must share a slot (see CLAUDE.md, Redis requirements).
const latchName = (tenant: string, version: number): string => `{reindex:${tenant}:v${version}}`;

export class IndexCutover {
  private readonly slice: number;
  private readonly backoff: number;

  constructor(private readonly o: CutoverOptions) {
    this.slice = o.awaitSliceMs ?? 1_000;
    this.backoff = o.errorBackoffMs ?? 100;
  }

  /** Explicit participant list first (durable), then the latch. */
  async begin(tenant: string, version: number, shards: string[], latchTtlMs = 25 * 60_000): Promise<void> {
    if (new Set(shards).size !== shards.length || shards.length === 0) throw new Error('shards must be unique');
    await this.o.store.put(`${base(tenant, version)}/manifest.json`, Buffer.from(JSON.stringify(shards)));
    await this.o.toolkit.createCountDownLatch(latchName(tenant, version), { count: shards.length, ttl: latchTtlMs });
  }

  /** Connector side: durable receipt, then countDown with the shard name as the stable eventId. */
  async shardIndexed(tenant: string, version: number, shard: string): Promise<boolean> {
    const shards = await this.shards(tenant, version);
    if (!shards.includes(shard)) throw new Error(`unexpected shard ${shard}`); // a stray id must not count
    await this.o.store.put(shardKey(tenant, version, shard), Buffer.from('indexed'));
    const res = await this.o.toolkit.getCountDownLatch(latchName(tenant, version)).countDown(shard);
    return res.justCompleted;
  }

  /** Coordinator side: wait in slices, verify independently after each, then promote with a version CAS. */
  async awaitAndPromote(tenant: string, version: number, deadlineMs: number): Promise<CutoverResult> {
    const started = Date.now();
    const until = started + deadlineMs;
    const signals: WaitSignal[] = [];
    const latch = this.o.toolkit.getCountDownLatch(latchName(tenant, version));

    for (;;) {
      const left = until - Date.now();
      if (left <= 0) return { promoted: false, signals, waitedMs: Date.now() - started };
      try {
        await latch.await(Math.min(this.slice, left));
        signals.push('latch');
      } catch (err) {
        if (err instanceof LatchTimeoutError) signals.push('timeout');
        else if (err instanceof LatchNotFoundError) signals.push('latch-missing');
        else signals.push('latch-error');
        if (!(err instanceof LatchTimeoutError)) await new Promise((r) => setTimeout(r, this.backoff));
      }
      // The latch only says "probably ready". The receipts decide.
      if (await this.allShardsIndexed(tenant, version)) {
        const promoted = await this.o.aliases.promoteIfNewer(`search:${tenant}`, version);
        return { promoted, signals, waitedMs: Date.now() - started };
      }
    }
  }

  async allShardsIndexed(tenant: string, version: number): Promise<boolean> {
    const shards = await this.shards(tenant, version);
    const present = new Set(await this.o.store.list(`${base(tenant, version)}/shards/`));
    return shards.every((s) => present.has(shardKey(tenant, version, s)));
  }

  private async shards(tenant: string, version: number): Promise<string[]> {
    const raw = await this.o.store.get(`${base(tenant, version)}/manifest.json`);
    if (!raw) throw new Error(`unknown build ${tenant} v${version}`);
    return JSON.parse(raw.toString()) as string[];
  }
}
