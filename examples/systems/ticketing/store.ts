/**
 * SQL shared by inventory, payments and the sweeper.
 *
 * Lock order, everywhere: orders → holds → seats by (event_id, seat_id) → ga_buckets by (zone_id, bucket).
 * Every multi-row change is preceded by an ordered SELECT … FOR UPDATE, so concurrent transactions queue
 * instead of deadlocking.
 */
import type { PoolClient } from 'pg';

export type HoldStatus = 'active' | 'paying' | 'converted' | 'expired' | 'cancelled';

export interface HoldRow {
  id: string;
  idempotency_key: string;
  request_hash: string;
  user_id: string;
  kind: 'seats' | 'ga';
  event_id: string | null;
  seat_ids: string[] | null;
  zone_id: string | null;
  qty: number;
  status: HoldStatus;
  expires_at: Date;
  pay_deadline: Date | null;
}

export interface Hold {
  id: string;
  kind: 'seats' | 'ga';
  status: HoldStatus;
  expiresAt: Date;
  qty: number;
  eventId?: string;
  seatIds?: string[];
  zoneId?: string;
}

export function toHold(r: HoldRow): Hold {
  return {
    id: r.id,
    kind: r.kind,
    status: r.status,
    expiresAt: r.expires_at,
    qty: r.qty,
    ...(r.kind === 'seats' ? { eventId: r.event_id!, seatIds: r.seat_ids! } : { zoneId: r.zone_id! }),
  };
}

export interface SeatLockRow {
  seat_id: string;
  status: 'available' | 'held' | 'paying' | 'sold';
  hold_id: string | null;
  /** status = 'held' and the hold behind it has expired: free to take over. */
  stale: boolean;
}

/** Ordered row locks on the given seats. nowait: fail with 55P03 instead of queueing behind another transaction. */
export async function lockSeats(c: PoolClient, eventId: string, seatIds: string[], nowait = false): Promise<SeatLockRow[]> {
  const { rows } = await c.query<SeatLockRow>(
    `SELECT seat_id, status, hold_id, (status = 'held' AND hold_expires_at < now()) AS stale
       FROM seats WHERE event_id = $1 AND seat_id = ANY($2::text[])
      ORDER BY seat_id FOR UPDATE ${nowait ? 'NOWAIT' : ''}`,
    [eventId, seatIds],
  );
  return rows;
}

/**
 * Returns what the given holds still own to the pool. The caller has locked the hold rows and already moved them
 * out of 'active'/'paying'. Seats are fenced by hold_id: a seat someone else took over is not touched.
 * GA quantities are returned only for allocations that were counted in `held` (holds that were active or paying).
 */
export async function releaseHoldInventory(
  c: PoolClient,
  holds: Pick<HoldRow, 'id' | 'kind'>[],
  seatStatuses: Array<'held' | 'paying'>,
): Promise<void> {
  const seatHolds = holds.filter((h) => h.kind === 'seats').map((h) => h.id);
  if (seatHolds.length) {
    await c.query(
      `SELECT 1 FROM seats WHERE hold_id = ANY($1::uuid[]) AND status = ANY($2::text[])
        ORDER BY event_id, seat_id FOR UPDATE`,
      [seatHolds, seatStatuses],
    );
    await c.query(
      `UPDATE seats SET status = 'available', hold_id = NULL, hold_expires_at = NULL
        WHERE hold_id = ANY($1::uuid[]) AND status = ANY($2::text[])`,
      [seatHolds, seatStatuses],
    );
  }
  const gaHolds = holds.filter((h) => h.kind === 'ga').map((h) => h.id);
  if (gaHolds.length) {
    const { rows } = await c.query<{ zone_id: string; bucket: number; qty: number }>(
      `SELECT zone_id, bucket, sum(qty)::int AS qty FROM hold_ga_allocations
        WHERE hold_id = ANY($1::uuid[]) GROUP BY zone_id, bucket ORDER BY zone_id, bucket`,
      [gaHolds],
    );
    for (const r of rows) {
      // Row order above is the lock order: each UPDATE locks one bucket, ascending.
      await c.query(`UPDATE ga_buckets SET held = held - $3 WHERE zone_id = $1 AND bucket = $2`, [r.zone_id, r.bucket, r.qty]);
    }
  }
}

export interface Allocation {
  bucket: number;
  qty: number;
}

/**
 * Takes qty units of a GA zone into `held` (a new hold) or `sold` (a late payment re-claiming capacity).
 *  - 'fast': one random bucket that fits everything; locks only that bucket. null if it does not fit.
 *  - 'scan': locks every bucket of the zone in order and fills from several. null only if the zone really lacks qty.
 * Never call 'scan' after 'fast' in the same transaction: a fast attempt that waited on a bucket keeps its row lock,
 * and then the ordered scan could deadlock. Inventory.holdGa runs them as two transactions.
 * The CHECK (held + sold <= capacity) backs both paths.
 */
export async function allocateGa(
  c: PoolClient,
  zoneId: string,
  qty: number,
  target: 'held' | 'sold',
  mode: 'fast' | 'scan',
  buckets: number[],
): Promise<Allocation[] | null> {
  if (mode === 'fast') {
    const bucket = buckets[Math.floor(Math.random() * buckets.length)];
    const r = await c.query(
      `UPDATE ga_buckets SET ${target} = ${target} + $3
        WHERE zone_id = $1 AND bucket = $2 AND held + sold + $3 <= capacity`,
      [zoneId, bucket, qty],
    );
    return r.rowCount === 1 ? [{ bucket, qty }] : null;
  }
  // Sold-out short-circuit without locks. Near sold-out almost every request misses the fast path, and without this
  // check each of them would queue for the whole zone's row locks just to learn "no". A plain read is a truthful
  // answer as of this statement; the locked scan below re-checks before writing.
  const { rows: [{ free }] } = await c.query<{ free: number }>(
    `SELECT coalesce(sum(capacity - held - sold), 0)::int AS free FROM ga_buckets WHERE zone_id = $1`, [zoneId],
  );
  if (free < qty) return null;
  const { rows } = await c.query<{ bucket: number; free: number }>(
    `SELECT bucket, capacity - held - sold AS free FROM ga_buckets WHERE zone_id = $1 ORDER BY bucket FOR UPDATE`,
    [zoneId],
  );
  const plan: Allocation[] = [];
  let need = qty;
  for (const r of rows) {
    if (need === 0) break;
    const take = Math.min(r.free, need);
    if (take > 0) {
      plan.push({ bucket: r.bucket, qty: take });
      need -= take;
    }
  }
  if (need > 0) return null;
  for (const a of plan) {
    await c.query(`UPDATE ga_buckets SET ${target} = ${target} + $3 WHERE zone_id = $1 AND bucket = $2`, [zoneId, a.bucket, a.qty]);
  }
  return plan;
}

export async function insertAllocations(c: PoolClient, holdId: string, zoneId: string, plan: Allocation[]): Promise<void> {
  for (const a of plan) {
    await c.query(`INSERT INTO hold_ga_allocations (hold_id, zone_id, bucket, qty) VALUES ($1, $2, $3, $4)`, [holdId, zoneId, a.bucket, a.qty]);
  }
}
