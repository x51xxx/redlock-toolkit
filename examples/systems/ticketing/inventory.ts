/**
 * Holds, checkout and cancellation. Postgres decides; the seat shield only keeps the crowd out of the transaction.
 */
import { randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import { PG, Rollback, pgCode, withTx } from './db';
import type { FakePsp } from './fake-psp';
import type { InFlightLimiter, SeatShield } from './shield';
import {
  allocateGa, insertAllocations, lockSeats, releaseHoldInventory, toHold,
  type Hold, type HoldRow,
} from './store';

export interface SeatHoldRequest { eventId: string; seatIds: string[]; userId: string; idempotencyKey: string }
export interface GaHoldRequest { zoneId: string; qty: number; userId: string; idempotencyKey: string }

export type HoldResult =
  | { ok: true; hold: Hold; path: 'shield' | 'degraded' | 'replay' | 'db' }
  | { ok: false; reason: 'busy' | 'taken' | 'limited' | 'sold-out' | 'idempotency-mismatch' };

export type CheckoutResult =
  | { ok: true; orderId: string; intentId: string; payDeadline: Date }
  | { ok: false; reason: string };

export interface InventoryDeps {
  pool: Pool;
  psp: FakePsp;
  /** Absent: every seat hold goes straight to Postgres (the "no shield" baseline). */
  shield?: SeatShield;
  /** Caps the unshielded path when the shield reports 'degraded'. Absent: unlimited. */
  degradedLimiter?: InFlightLimiter;
  /** 600 in production. Fractional seconds are fine: tests use ~1 s so holds expire for real. */
  holdSeconds?: number;
  /** How long checkout may stay in 'paying' before the reconciler asks the PSP. */
  checkoutSeconds?: number;
  /** statement_timeout inside hold transactions; with pool wait it must stay under the shield TTL. */
  statementTimeoutMs?: number;
  /** Fault injection for tests: runs inside the seat transaction around the row lock. */
  faults?: {
    beforeSeatLock?: (c: PoolClient) => Promise<void>;
    afterSeatLock?: (c: PoolClient) => Promise<void>;
  };
}

export class Inventory {
  private readonly holdSeconds: number;
  private readonly checkoutSeconds: number;
  private readonly statementTimeoutMs: number;
  private readonly bucketCache = new Map<string, number[]>();

  constructor(private readonly deps: InventoryDeps) {
    this.holdSeconds = deps.holdSeconds ?? 600;
    this.checkoutSeconds = deps.checkoutSeconds ?? 1_200;
    this.statementTimeoutMs = deps.statementTimeoutMs ?? 1_500;
  }

  /** Hold 1–8 named seats, all or nothing. */
  async holdSeats(req: SeatHoldRequest): Promise<HoldResult> {
    const seatIds = [...new Set(req.seatIds)].sort();
    if (seatIds.length !== req.seatIds.length || seatIds.length < 1 || seatIds.length > 8) {
      throw new Error('a hold covers 1..8 distinct seats');
    }
    const hash = `seats:${req.eventId}:${seatIds.join(',')}`;

    // Idempotency first: a retried request must get its own hold, not "unavailable" because of its own seats.
    const replay = await this.findByKey(this.deps.pool, req.idempotencyKey);
    if (replay) return this.replayResult(replay, hash);

    const lock = this.deps.shield ? await this.deps.shield.acquire(req.eventId, seatIds) : 'degraded';
    // A concurrent duplicate of the same request also lands here; the client retries with the same key.
    if (lock === 'busy') return { ok: false, reason: 'busy' };
    if (lock === 'degraded') {
      // Redis is gone (or there is no shield): Postgres alone keeps the invariant, but only a bounded stream gets in.
      const release = this.deps.degradedLimiter ? this.deps.degradedLimiter.tryAcquire() : () => undefined;
      if (!release) return { ok: false, reason: 'limited' };
      try {
        return await this.holdSeatsTx(req, seatIds, hash, this.deps.shield ? 'degraded' : 'db');
      } finally {
        release();
      }
    }
    try {
      return await this.holdSeatsTx(req, seatIds, hash, 'shield');
    } finally {
      await lock.release().catch(() => undefined); // worst case the shield TTL frees the keys
    }
  }

  private async holdSeatsTx(
    req: SeatHoldRequest, seatIds: string[], hash: string, path: 'shield' | 'degraded' | 'db',
  ): Promise<HoldResult> {
    try {
      return await withTx(this.deps.pool, async (c) => {
        // The hold row first: a concurrent duplicate (same key) waits here on the unique index, then replays.
        const ins = await c.query<HoldRow>(
          `INSERT INTO holds (id, idempotency_key, request_hash, user_id, kind, event_id, seat_ids, qty, expires_at)
           VALUES ($1, $2, $3, $4, 'seats', $5, $6, $7, now() + make_interval(secs => $8))
           ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
          [randomUUID(), req.idempotencyKey, hash, req.userId, req.eventId, seatIds, seatIds.length, this.holdSeconds],
        );
        if (ins.rowCount === 0) return this.replayResult((await this.findByKey(c, req.idempotencyKey))!, hash);
        const hold = ins.rows[0];

        await this.deps.faults?.beforeSeatLock?.(c);
        await lockSeats(c, req.eventId, seatIds, true); // NOWAIT: someone is mid-transaction on these seats → lose now
        await this.deps.faults?.afterSeatLock?.(c);

        // hold_id is the fencing token: every later transition of these seats is conditional on it.
        // 'paying' seats are never taken over, expired 'held' ones are.
        const upd = await c.query(
          `UPDATE seats SET status = 'held', hold_id = $3, hold_expires_at = $4
            WHERE event_id = $1 AND seat_id = ANY($2::text[])
              AND (status = 'available' OR (status = 'held' AND hold_expires_at < now()))`,
          [req.eventId, seatIds, hold.id, hold.expires_at],
        );
        if (upd.rowCount !== seatIds.length) throw new Rollback('taken'); // all or nothing
        return { ok: true as const, hold: toHold(hold), path };
      }, { statementTimeoutMs: this.statementTimeoutMs });
    } catch (err) {
      if (err instanceof Rollback || pgCode(err) === PG.lockNotAvailable) return { ok: false, reason: 'taken' };
      throw err;
    }
  }

  /** Hold qty GA tickets. No Redis: the bucket CHECK is the guard and row contention is spread over buckets. */
  async holdGa(req: GaHoldRequest): Promise<HoldResult> {
    if (!Number.isInteger(req.qty) || req.qty < 1 || req.qty > 8) throw new Error('GA qty must be 1..8');
    const hash = `ga:${req.zoneId}:${req.qty}`;
    const replay = await this.findByKey(this.deps.pool, req.idempotencyKey);
    if (replay) return this.replayResult(replay, hash);
    const buckets = await this.buckets(req.zoneId);

    // Two transactions, not one: see allocateGa on why 'scan' must not follow 'fast' in the same transaction.
    for (const mode of ['fast', 'scan'] as const) {
      try {
        return await withTx(this.deps.pool, async (c) => {
          const ins = await c.query<HoldRow>(
            `INSERT INTO holds (id, idempotency_key, request_hash, user_id, kind, zone_id, qty, expires_at)
             VALUES ($1, $2, $3, $4, 'ga', $5, $6, now() + make_interval(secs => $7))
             ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
            [randomUUID(), req.idempotencyKey, hash, req.userId, req.zoneId, req.qty, this.holdSeconds],
          );
          if (ins.rowCount === 0) return this.replayResult((await this.findByKey(c, req.idempotencyKey))!, hash);
          const plan = await allocateGa(c, req.zoneId, req.qty, 'held', mode, buckets);
          if (!plan) throw new Rollback(mode === 'fast' ? 'try-scan' : 'sold-out');
          await insertAllocations(c, ins.rows[0].id, req.zoneId, plan);
          return { ok: true as const, hold: toHold(ins.rows[0]), path: 'db' as const };
        }, { statementTimeoutMs: this.statementTimeoutMs });
      } catch (err) {
        if (err instanceof Rollback && err.reason === 'try-scan') continue;
        if (err instanceof Rollback) return { ok: false, reason: 'sold-out' };
        throw err;
      }
    }
    return { ok: false, reason: 'sold-out' };
  }

  /**
   * Hold → 'paying' plus an order and a PSP intent. 'paying' seats are skipped by the sweeper and never taken
   * over, so 3-D Secure cannot lose them; the pay deadline bounds that state (see reconcileStalePayments).
   * Idempotent: a repeated call returns the same order and intent.
   */
  async startCheckout(holdId: string, amountCents: number): Promise<CheckoutResult> {
    let r: { orderId: string; payDeadline: Date; amountCents: number };
    try {
      r = await withTx(this.deps.pool, async (c) => {
        const { rows: [h] } = await c.query<HoldRow & { live: boolean }>(
          `SELECT *, expires_at > now() AS live FROM holds WHERE id = $1 FOR UPDATE`, [holdId],
        );
        if (!h) throw new Rollback('not-found');
        if (h.status === 'paying') {
          const { rows: [o] } = await c.query(`SELECT id, amount_cents FROM orders WHERE hold_id = $1`, [holdId]);
          return { orderId: o.id, payDeadline: h.pay_deadline!, amountCents: o.amount_cents };
        }
        if (h.status !== 'active') throw new Rollback(h.status);
        if (!h.live) throw new Rollback('expired');
        if (h.kind === 'seats') {
          const seats = await lockSeats(c, h.event_id!, h.seat_ids!);
          if (seats.filter((s) => s.hold_id === h.id && s.status === 'held').length !== h.qty) throw new Rollback('seats-lost');
          await c.query(`UPDATE seats SET status = 'paying' WHERE hold_id = $1 AND status = 'held'`, [h.id]);
        }
        const { rows: [u] } = await c.query<{ pay_deadline: Date }>(
          `UPDATE holds SET status = 'paying', pay_deadline = now() + make_interval(secs => $2) WHERE id = $1 RETURNING pay_deadline`,
          [h.id, this.checkoutSeconds],
        );
        const orderId = randomUUID();
        await c.query(`INSERT INTO orders (id, hold_id, amount_cents) VALUES ($1, $2, $3)`, [orderId, h.id, amountCents]);
        return { orderId, payDeadline: u.pay_deadline, amountCents };
      });
    } catch (err) {
      if (err instanceof Rollback) return { ok: false, reason: err.reason };
      throw err;
    }
    // Outside the transaction: the PSP call is idempotent per order, so a crash here is repaired by a retry.
    const intent = this.deps.psp.createIntent({ orderId: r.orderId, amountCents: r.amountCents, idempotencyKey: `order:${r.orderId}` });
    await this.deps.pool.query(`UPDATE orders SET psp_intent_id = $2 WHERE id = $1 AND psp_intent_id IS NULL`, [r.orderId, intent.id]);
    return { ok: true, orderId: r.orderId, intentId: intent.id, payDeadline: r.payDeadline };
  }

  /** User gives the hold back. Only an 'active' hold can be cancelled; 'paying' waits for the PSP outcome. */
  async cancelHold(holdId: string): Promise<{ ok: true } | { ok: false; reason: string }> {
    return withTx(this.deps.pool, async (c) => {
      const { rows: [h] } = await c.query<HoldRow>(`SELECT * FROM holds WHERE id = $1 FOR UPDATE`, [holdId]);
      if (!h) return { ok: false, reason: 'not-found' };
      if (h.status === 'cancelled') return { ok: true }; // idempotent
      if (h.status !== 'active') return { ok: false, reason: h.status };
      await c.query(`UPDATE holds SET status = 'cancelled' WHERE id = $1`, [h.id]);
      await releaseHoldInventory(c, [h], ['held']);
      await c.query(`INSERT INTO outbox (topic, payload) VALUES ('hold_cancelled', $1)`, [{ holdId: h.id }]);
      return { ok: true };
    });
  }

  private async findByKey(q: Pool | PoolClient, key: string): Promise<HoldRow | undefined> {
    const { rows } = await q.query<HoldRow>(`SELECT * FROM holds WHERE idempotency_key = $1`, [key]);
    return rows[0];
  }

  private replayResult(row: HoldRow, hash: string): HoldResult {
    return row.request_hash === hash ? { ok: true, hold: toHold(row), path: 'replay' } : { ok: false, reason: 'idempotency-mismatch' };
  }

  private async buckets(zoneId: string): Promise<number[]> {
    let b = this.bucketCache.get(zoneId);
    if (!b) {
      const { rows } = await this.deps.pool.query<{ bucket: number }>(`SELECT bucket FROM ga_buckets WHERE zone_id = $1 ORDER BY bucket`, [zoneId]);
      b = rows.map((r) => r.bucket);
      this.bucketCache.set(zoneId, b);
    }
    return b;
  }
}
