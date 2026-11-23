/**
 * PSP webhooks, refunds and the reconciler for stuck checkouts. No Redis anywhere: per-order serialisation is a
 * row lock (SELECT … FOR UPDATE on the order), and dedupe, the state change and the refund request commit together.
 */
import type { Pool, PoolClient } from 'pg';
import { withTx } from './db';
import type { FakePsp, WebhookEvent } from './fake-psp';
import { allocateGa, insertAllocations, lockSeats, releaseHoldInventory, type HoldRow } from './store';

export type PaymentOutcome =
  | 'duplicate'        // this PSP event was already applied
  | 'already-settled'  // another event (or the reconciler) settled the order first
  | 'paid'             // the hold was still ours: sold
  | 'reclaimed'        // the hold had been released, but the same seats/quantity were still free: sold again
  | 'refund-queued'    // someone else has the seats/capacity: refund_required + outbox row, same transaction
  | 'failure-recorded';

interface OrderRow { id: string; hold_id: string; status: string; amount_cents: number; psp_intent_id: string | null }

export interface PaymentsDeps {
  pool: Pool;
  psp: FakePsp;
  /** Fault injection for tests: throw from these to simulate a crash inside the webhook transaction. */
  faults?: {
    afterDedupe?: () => Promise<void> | void;
    beforeRefundRow?: () => Promise<void> | void;
  };
}

export class Payments {
  constructor(private readonly deps: PaymentsDeps) {}

  async onPaymentSucceeded(evt: WebhookEvent): Promise<PaymentOutcome> {
    return withTx(this.deps.pool, async (c) => {
      // 1. Dedupe. Rolled back together with everything else if anything below throws, so a crash never leaves
      //    "seen" without the effect: the PSP's retry is processed in full.
      const seen = await c.query(
        `INSERT INTO psp_events (id, order_id, type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING RETURNING id`,
        [evt.id, evt.orderId, evt.type],
      );
      if (seen.rowCount === 0) return 'duplicate';
      await this.deps.faults?.afterDedupe?.();

      // 2. Per-order serialisation: webhook vs duplicate webhook vs reconciler vs refund worker queue here.
      const order = await this.lockOrder(c, evt.orderId);
      if (order.status === 'paid' || order.status === 'refund_required' || order.status === 'refunded') return 'already-settled';
      const { rows: [hold] } = await c.query<HoldRow>(`SELECT * FROM holds WHERE id = $1 FOR UPDATE`, [order.hold_id]);

      // 3. Sell what the hold owns, or re-claim the same thing if it is still free.
      const sold = hold.kind === 'seats' ? await this.sellSeats(c, hold, order.id) : await this.sellGa(c, hold);
      if (sold) {
        await c.query(`UPDATE orders SET status = 'paid', updated_at = now() WHERE id = $1`, [order.id]);
        await c.query(`UPDATE holds SET status = 'converted' WHERE id = $1`, [hold.id]);
        await c.query(`INSERT INTO outbox (topic, payload) VALUES ('order_paid', $1)`, [{ orderId: order.id }]);
        return sold;
      }

      // 4. Taken by someone else: the money must come back, and the request for it commits with the dedupe row.
      await this.deps.faults?.beforeRefundRow?.();
      if (hold.status === 'active' || hold.status === 'paying') {
        await c.query(`UPDATE holds SET status = 'expired' WHERE id = $1`, [hold.id]);
        await releaseHoldInventory(c, [hold], ['held', 'paying']); // whatever this hold still owns
      }
      await c.query(`UPDATE orders SET status = 'refund_required', updated_at = now() WHERE id = $1`, [order.id]);
      await c.query(
        `INSERT INTO outbox (topic, dedup_key, payload) VALUES ('refund_requested', $1, $2)`,
        [`refund:${order.id}`, { orderId: order.id, intentId: evt.intentId, amountCents: evt.amountCents }],
      );
      return 'refund-queued';
    });
  }

  async onPaymentFailed(evt: WebhookEvent): Promise<PaymentOutcome> {
    return withTx(this.deps.pool, async (c) => {
      const seen = await c.query(
        `INSERT INTO psp_events (id, order_id, type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING RETURNING id`,
        [evt.id, evt.orderId, evt.type],
      );
      if (seen.rowCount === 0) return 'duplicate';
      const order = await this.lockOrder(c, evt.orderId);
      if (order.status !== 'pending_payment') return 'already-settled';
      await this.closeUnpaid(c, order, 'payment_failed', 'cancelled');
      return 'failure-recorded';
    });
  }

  /**
   * A 'paying' hold past its pay deadline: ask the PSP. This is what bounds 'paying'.
   *  - paid → the same path as the webhook;
   *  - unpaid → cancel the intent (a payment that already went through wins the cancel), release, order 'expired';
   *  - processing (async method, cannot be cancelled) → release the inventory, keep the order 'pending_payment':
   *    the final webhook arrives late and either re-claims or queues a refund.
   * Runs under the sweeper lease (SweepOptions.reconcile); idempotent either way.
   */
  async reconcileStalePayments(limit = 100): Promise<number> {
    const { rows } = await this.deps.pool.query<OrderRow>(
      `SELECT o.* FROM holds h JOIN orders o ON o.hold_id = h.id
        WHERE h.status = 'paying' AND h.pay_deadline < now() AND o.status = 'pending_payment'
        ORDER BY h.pay_deadline LIMIT $1`,
      [limit],
    );
    for (const o of rows) {
      const intent = o.psp_intent_id ? this.deps.psp.getIntent(o.psp_intent_id) : undefined;
      const status = intent ? (intent.status === 'requires_payment' ? this.deps.psp.cancelIntent(intent.id) : intent.status) : 'canceled';
      if (status === 'succeeded') {
        await this.onPaymentSucceeded({ id: `reconcile:${intent!.id}`, type: 'payment.succeeded', intentId: intent!.id, orderId: o.id, amountCents: o.amount_cents });
        continue;
      }
      await withTx(this.deps.pool, async (c) => {
        const order = await this.lockOrder(c, o.id);
        if (order.status !== 'pending_payment') return;
        if (status === 'processing') await this.releaseHold(c, order.hold_id);
        else await this.closeUnpaid(c, order, 'expired', 'expired');
      });
    }
    return rows.length;
  }

  /** Refund worker: drains refund requests. The PSP refund is idempotent per key, so a re-run never pays twice. */
  async processRefunds(limit = 100): Promise<number> {
    return withTx(this.deps.pool, async (c) => {
      const { rows } = await c.query<{ id: string; dedup_key: string; payload: { orderId: string; intentId: string; amountCents: number } }>(
        `SELECT id, dedup_key, payload FROM outbox WHERE topic = 'refund_requested' AND processed_at IS NULL
          ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`,
        [limit],
      );
      for (const r of rows) {
        this.deps.psp.refund({ intentId: r.payload.intentId, amountCents: r.payload.amountCents, idempotencyKey: r.dedup_key });
        await c.query(`UPDATE outbox SET processed_at = now() WHERE id = $1`, [r.id]);
        await c.query(`UPDATE orders SET status = 'refunded', updated_at = now() WHERE id = $1 AND status = 'refund_required'`, [r.payload.orderId]);
      }
      return rows.length;
    });
  }

  private async lockOrder(c: PoolClient, orderId: string): Promise<OrderRow> {
    const { rows: [order] } = await c.query<OrderRow>(`SELECT * FROM orders WHERE id = $1 FOR UPDATE`, [orderId]);
    if (!order) throw new Error(`unknown order ${orderId}`); // 5xx: the PSP retries, an alert fires
    return order;
  }

  /** Seats: all of them become 'sold' for this order, or none. Claimable = ours, free, or held by an expired hold. */
  private async sellSeats(c: PoolClient, hold: HoldRow, orderId: string): Promise<'paid' | 'reclaimed' | null> {
    const seats = await lockSeats(c, hold.event_id!, hold.seat_ids!);
    const ours = (s: (typeof seats)[number]) => s.hold_id === hold.id && (s.status === 'held' || s.status === 'paying');
    const claimable = seats.length === hold.qty && seats.every((s) => ours(s) || s.status === 'available' || s.stale);
    if (!claimable) return null;
    await c.query(
      `UPDATE seats SET status = 'sold', hold_id = $3, order_id = $4, hold_expires_at = NULL
        WHERE event_id = $1 AND seat_id = ANY($2::text[])`,
      [hold.event_id, hold.seat_ids, hold.id, orderId],
    );
    return seats.every(ours) ? 'paid' : 'reclaimed';
  }

  /** GA: a live hold moves its allocation held → sold; a released one re-allocates straight into sold if it fits. */
  private async sellGa(c: PoolClient, hold: HoldRow): Promise<'paid' | 'reclaimed' | null> {
    if (hold.status === 'active' || hold.status === 'paying') {
      const { rows } = await c.query<{ zone_id: string; bucket: number; qty: number }>(
        `SELECT zone_id, bucket, qty FROM hold_ga_allocations WHERE hold_id = $1 ORDER BY zone_id, bucket`, [hold.id],
      );
      for (const a of rows) {
        await c.query(`UPDATE ga_buckets SET held = held - $3, sold = sold + $3 WHERE zone_id = $1 AND bucket = $2`, [a.zone_id, a.bucket, a.qty]);
      }
      return 'paid';
    }
    const { rows } = await c.query<{ bucket: number }>(`SELECT bucket FROM ga_buckets WHERE zone_id = $1 ORDER BY bucket`, [hold.zone_id]);
    const plan = await allocateGa(c, hold.zone_id!, hold.qty, 'sold', 'scan', rows.map((r) => r.bucket));
    if (!plan) return null;
    await c.query(`DELETE FROM hold_ga_allocations WHERE hold_id = $1`, [hold.id]);
    await insertAllocations(c, hold.id, hold.zone_id!, plan);
    return 'reclaimed';
  }

  private async closeUnpaid(c: PoolClient, order: OrderRow, orderStatus: 'payment_failed' | 'expired', holdStatus: 'cancelled' | 'expired'): Promise<void> {
    await this.releaseHold(c, order.hold_id, holdStatus);
    await c.query(`UPDATE orders SET status = $2, updated_at = now() WHERE id = $1`, [order.id, orderStatus]);
  }

  private async releaseHold(c: PoolClient, holdId: string, holdStatus: 'cancelled' | 'expired' = 'expired'): Promise<void> {
    const { rows: [hold] } = await c.query<HoldRow>(`SELECT * FROM holds WHERE id = $1 FOR UPDATE`, [holdId]);
    if (hold.status === 'active' || hold.status === 'paying') {
      await c.query(`UPDATE holds SET status = $2 WHERE id = $1`, [hold.id, holdStatus]);
      await releaseHoldInventory(c, [hold], ['held', 'paying']);
      await c.query(`INSERT INTO outbox (topic, payload) VALUES ('hold_released', $1)`, [{ holdId: hold.id, status: holdStatus }]);
    }
  }
}
