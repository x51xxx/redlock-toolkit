/**
 * Expiry sweeper: a singleton job under a lease from the library. The lease is for efficiency too — the batch is
 * idempotent (FOR UPDATE SKIP LOCKED + a transition out of 'active'), so two sweepers at once only waste work.
 */
import type { Pool } from 'pg';
import type RedlockToolkit from '../../../src/index';
import type { Lock, LockSignal } from '../../../src/index';
import { classify } from '../shared/lock-failure';
import { withTx } from './db';
import { releaseHoldInventory, type HoldRow } from './store';

export const SWEEPER_LEASE = 'sweeper:holds';

export interface BatchInfo { podId: string; batch: number; released: number; startedAt: number; finishedAt: number; signal?: LockSignal }

export interface SweepOptions {
  podId?: string;
  /** Lease TTL. 30 s in production; every pod tries every ~15 s. */
  leaseTtlMs?: number;
  /** Must be < leaseTtlMs - 100 (Lock.using throws otherwise, after the lease is already taken). */
  autoExtendThresholdMs?: number;
  batchSize?: number;
  /** Extra seconds after expires_at before a hold is swept. */
  graceSeconds?: number;
  hooks?: { afterBatch?: (info: BatchInfo) => Promise<void> | void };
  /** Extra singleton work under the same lease, e.g. payments.reconcileStalePayments for 'paying' past deadline. */
  reconcile?: () => Promise<number>;
}

export type SweepResult =
  | { ran: true; leased: boolean; batches: number; released: number; stoppedByLeaseLoss: boolean }
  | { ran: false; reason: 'busy' };

export async function sweepExpiredHolds(toolkit: RedlockToolkit, pool: Pool, opts: SweepOptions = {}): Promise<SweepResult> {
  const ttl = opts.leaseTtlMs ?? 30_000;
  const autoExtendThreshold = opts.autoExtendThresholdMs ?? Math.floor(ttl / 3);
  if (autoExtendThreshold >= ttl - 100) throw new Error('autoExtendThresholdMs must be < leaseTtlMs - 100');

  // toolkit.using() = acquire() + lock.using(). Split here so that a Postgres error inside the batch loop is not
  // classified as a lock failure (classify() calls anything that is not a ConsensusError "degraded").
  let lease: Lock;
  try {
    lease = await toolkit.acquire(SWEEPER_LEASE, { ttl, retryCount: 0 });
  } catch (err) {
    if ((await classify(err)) !== 'degraded') return { ran: false, reason: 'busy' }; // another pod has (or is taking) it
    // Redis is unavailable: sweep without the lease. Holds must not live forever because Redis is down, and
    // the batch is safe to run on several pods at once.
    return runBatches(pool, opts, undefined);
  }
  return lease.using((signal) => runBatches(pool, opts, signal), { ttl, autoExtendThreshold });
}

async function runBatches(pool: Pool, opts: SweepOptions, signal: LockSignal | undefined): Promise<SweepResult> {
  const batchSize = opts.batchSize ?? 500;
  let batches = 0;
  let released = 0;
  // The lease is checked between batches: a sweeper that lost it finishes the current batch and stops.
  while (!signal?.aborted) {
    const startedAt = performance.now();
    const ids = await releaseExpiredBatch(pool, batchSize, opts.graceSeconds ?? 0);
    batches++;
    released += ids.length;
    await opts.hooks?.afterBatch?.({ podId: opts.podId ?? '', batch: batches, released: ids.length, startedAt, finishedAt: performance.now(), signal });
    if (ids.length < batchSize) break;
  }
  if (opts.reconcile && !signal?.aborted) await opts.reconcile();
  return { ran: true, leased: signal !== undefined, batches, released, stoppedByLeaseLoss: signal?.aborted ?? false };
}

/**
 * One batch in one transaction: due 'active' holds → 'expired', their 'held' seats and GA quantities back to the
 * pool, one outbox row per expired hold. 'paying' holds are not due here: the reconciler owns them.
 */
export async function releaseExpiredBatch(pool: Pool, limit: number, graceSeconds = 0): Promise<string[]> {
  return withTx(pool, async (c) => {
    const { rows } = await c.query<HoldRow>(
      `SELECT * FROM holds WHERE status = 'active' AND expires_at < now() - make_interval(secs => $2)
        ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED`,
      [limit, graceSeconds],
    );
    if (!rows.length) return [];
    const ids = rows.map((r) => r.id);
    await c.query(`UPDATE holds SET status = 'expired' WHERE id = ANY($1::uuid[])`, [ids]);
    await releaseHoldInventory(c, rows, ['held']);
    await c.query(
      `INSERT INTO outbox (topic, payload) SELECT 'hold_expired', jsonb_build_object('holdId', id) FROM unnest($1::uuid[]) AS id`,
      [ids],
    );
    return ids;
  });
}
