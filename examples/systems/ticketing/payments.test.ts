import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { closeAll } from '../harness/redis';
import { withTx } from './db';
import type { WebhookEvent } from './fake-psp';
import { seatId, seedGaZone, seedSeats } from './seed';
import { sweepExpiredHolds } from './sweeper';
import { createEnv, untilExpiredInDb, type Env, type TicketPod } from './test-env';

let env: Env;
beforeEach(async () => {
  env = await createEnv('tix-pay');
  await seedSeats(env.admin, EVENT, 'A', 1, 10);
});
afterEach(async () => {
  await closeAll();
  await env.drop();
});

const EVENT = 'e1';
const S1 = seatId('A', 1, 1);
const S2 = seatId('A', 1, 2);

async function holdAndCheckout(p: TicketPod, seatIds: string[], key: string): Promise<{ holdId: string; orderId: string; intentId: string }> {
  const h = await p.inventory.holdSeats({ eventId: EVENT, seatIds, userId: key, idempotencyKey: key });
  if (!h.ok) throw new Error(`hold failed: ${h.reason}`);
  const c = await p.inventory.startCheckout(h.hold.id, 5_000);
  if (!c.ok) throw new Error(`checkout failed: ${c.reason}`);
  return { holdId: h.hold.id, orderId: c.orderId, intentId: c.intentId };
}

async function q<T = Record<string, unknown>>(sql: string, args: unknown[] = []): Promise<T[]> {
  return (await env.admin.query(sql, args)).rows as T[];
}
const seats = (ids: string[]) => q<{ seat_id: string; status: string; hold_id: string | null; order_id: string | null }>(
  `SELECT seat_id, status, hold_id, order_id FROM seats WHERE seat_id = ANY($1::text[]) ORDER BY seat_id`, [ids],
);
const orderStatus = async (id: string) => (await q<{ status: string }>(`SELECT status FROM orders WHERE id = $1`, [id]))[0].status;
const outbox = (topic: string) => q<{ payload: Record<string, string> }>(`SELECT payload FROM outbox WHERE topic = $1`, [topic]);

/**
 * A hold whose payment went asynchronous (bank transfer): the reconciler, running under the sweeper lease after the
 * pay deadline, releases the seats but keeps the order pending. The final webhook arrives after that.
 */
async function releasedWhilePaymentPending(p: TicketPod, seatIds: string[], key: string) {
  const r = await holdAndCheckout(p, seatIds, key);
  env.psp.startAsyncPayment(r.intentId);
  await untilExpiredInDb(env.admin, [r.holdId], 'pay_deadline');
  const sweep = await sweepExpiredHolds(p.toolkit, p.pool, { leaseTtlMs: 2_000, autoExtendThresholdMs: 700, reconcile: () => p.payments.reconcileStalePayments() });
  expect(sweep.ran).toBe(true);
  expect((await seats(seatIds)).every((s) => s.status === 'available')).toBe(true);
  expect(await orderStatus(r.orderId)).toBe('pending_payment');
  return r;
}

describe('webhooks: duplicates', () => {
  it('a webhook delivered three times (two of them concurrently) is applied once: one sale, one order_paid row, one dedupe row', async () => {
    const p = env.pod();
    const { orderId, intentId } = await holdAndCheckout(p, [S1, S2], 'buyer');
    const evt = env.psp.succeed(intentId);
    const outcomes = await Promise.all([p.payments.onPaymentSucceeded(evt), env.pod().payments.onPaymentSucceeded(evt)]);
    outcomes.push(await p.payments.onPaymentSucceeded(evt));
    expect(outcomes.sort()).toEqual(['duplicate', 'duplicate', 'paid']);
    expect(await orderStatus(orderId)).toBe('paid');
    expect(await seats([S1, S2])).toEqual([S1, S2].map((s) => expect.objectContaining({ seat_id: s, status: 'sold', order_id: orderId })));
    expect(await outbox('order_paid')).toHaveLength(1);
    expect(await q(`SELECT 1 FROM psp_events`)).toHaveLength(1);
  });

  it('per-order serialisation is a row lock: two distinct success events for one payment plus the reconciler settle the order exactly once', async () => {
    const p = env.pod({ checkoutSeconds: 0.3 });
    const { holdId, orderId, intentId } = await holdAndCheckout(p, [S1], 'buyer');
    const evt = env.psp.succeed(intentId);
    await untilExpiredInDb(env.admin, [holdId], 'pay_deadline'); // so the reconciler also picks the order up
    const pods = [p, env.pod(), env.pod()];
    const outcomes = await Promise.all([
      pods[0].payments.onPaymentSucceeded(evt),
      pods[1].payments.onPaymentSucceeded({ ...evt, id: `${evt.id}-redelivered-with-new-id` }),
      pods[2].payments.reconcileStalePayments(),
    ]);
    // Whoever got the order row lock first sold it (possibly the reconciler); the others found it settled.
    const [w1, w2] = outcomes as string[];
    expect([w1, w2].filter((o) => o === 'paid').length).toBeLessThanOrEqual(1);
    for (const o of [w1, w2]) expect(['paid', 'already-settled']).toContain(o);
    expect(await orderStatus(orderId)).toBe('paid');
    expect(await outbox('order_paid')).toHaveLength(1);
  });

  it('checkout and cancel racing on one hold: exactly one of them wins', async () => {
    const p = env.pod();
    for (let i = 0; i < 10; i++) {
      const h = await p.inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', 1, i + 1)], userId: 'u', idempotencyKey: `race${i}` });
      if (!h.ok) throw new Error('hold');
      const [co, ca] = await Promise.all([p.inventory.startCheckout(h.hold.id, 100), env.pod().inventory.cancelHold(h.hold.id)]);
      expect([co.ok, ca.ok].filter(Boolean)).toHaveLength(1);
      const [{ status }] = await q<{ status: string }>(`SELECT status FROM holds WHERE id = $1`, [h.hold.id]);
      expect(status).toBe(co.ok ? 'paying' : 'cancelled');
    }
  });
});

describe('webhooks: payment failed', () => {
  it('a failed payment releases the paying seats and GA quantity once (duplicate is a no-op) and another buyer can take them; a repeated checkout returned the same order and intent', async () => {
    await seedGaZone(env.admin, 'ga', 4, 2);
    const p = env.pod();
    const seat = await holdAndCheckout(p, [S1, S2], 'buyer');
    const again = await p.inventory.startCheckout(seat.holdId, 5_000);
    expect(again).toMatchObject({ ok: true, orderId: seat.orderId, intentId: seat.intentId });
    const ga = await p.inventory.holdGa({ zoneId: 'ga', qty: 3, userId: 'g', idempotencyKey: 'g' });
    if (!ga.ok) throw new Error(ga.reason);
    const gaCo = await p.inventory.startCheckout(ga.hold.id, 900);
    if (!gaCo.ok) throw new Error(gaCo.reason);

    for (const intentId of [seat.intentId, gaCo.intentId]) {
      const evt = env.psp.fail(intentId);
      expect(await p.payments.onPaymentFailed(evt)).toBe('failure-recorded');
      expect(await env.pod().payments.onPaymentFailed(evt)).toBe('duplicate');
    }
    expect(await orderStatus(seat.orderId)).toBe('payment_failed');
    expect(await orderStatus(gaCo.orderId)).toBe('payment_failed');
    expect((await seats([S1, S2])).every((s) => s.status === 'available' && s.hold_id === null)).toBe(true);
    expect((await q<{ held: number }>(`SELECT sum(held)::int AS held FROM ga_buckets`))[0].held).toBe(0);
    expect(await p.inventory.holdSeats({ eventId: EVENT, seatIds: [S1, S2], userId: 'next', idempotencyKey: 'next' })).toMatchObject({ ok: true });
    expect(await p.inventory.holdGa({ zoneId: 'ga', qty: 4, userId: 'next', idempotencyKey: 'next-ga' })).toMatchObject({ ok: true });
  });
});

describe('webhooks: late, after the hold was released', () => {
  it('seats still free: the late payment re-claims the same seats and sells them', async () => {
    const p = env.pod({ checkoutSeconds: 0.3 });
    const { orderId, intentId } = await releasedWhilePaymentPending(p, [S1, S2], 'late');
    expect(await p.payments.onPaymentSucceeded(env.psp.succeed(intentId))).toBe('reclaimed');
    expect(await orderStatus(orderId)).toBe('paid');
    expect((await seats([S1, S2])).every((s) => s.status === 'sold' && s.order_id === orderId)).toBe(true);
  });

  it('seats taken by another buyer: order becomes refund_required and a refund row is queued in the same transaction; the other buyer keeps the seats', async () => {
    const p = env.pod({ checkoutSeconds: 0.3 });
    const { orderId, intentId } = await releasedWhilePaymentPending(p, [S1, S2], 'late');
    const other = await p.inventory.holdSeats({ eventId: EVENT, seatIds: [S2], userId: 'other', idempotencyKey: 'other' });
    expect(other.ok).toBe(true);
    const evt = env.psp.succeed(intentId);
    expect(await p.payments.onPaymentSucceeded(evt)).toBe('refund-queued');
    expect(await orderStatus(orderId)).toBe('refund_required');
    expect(await outbox('refund_requested')).toEqual([{ payload: { orderId, intentId, amountCents: 5_000 } }]);
    expect(await seats([S1, S2])).toEqual([
      expect.objectContaining({ seat_id: S1, status: 'available' }),
      expect.objectContaining({ seat_id: S2, status: 'held', hold_id: other.ok ? other.hold.id : '' }),
    ]);
    // Redelivery after the refund was queued: still exactly one refund request.
    expect(await p.payments.onPaymentSucceeded(evt)).toBe('duplicate');
    expect(await outbox('refund_requested')).toHaveLength(1);
  });

  it('a crash between dedupe and the refund row loses nothing: the transaction rolls back as a whole and the PSP retry queues the refund once', async () => {
    let crash: 'afterDedupe' | 'beforeRefundRow' | null = 'afterDedupe';
    const boom = (where: typeof crash) => () => {
      if (crash === where) throw new Error(`simulated crash at ${where}`);
    };
    const p = env.pod({ checkoutSeconds: 0.3, paymentFaults: { afterDedupe: boom('afterDedupe'), beforeRefundRow: boom('beforeRefundRow') } });
    const { orderId, intentId } = await releasedWhilePaymentPending(p, [S1], 'late');
    await p.inventory.holdSeats({ eventId: EVENT, seatIds: [S1], userId: 'other', idempotencyKey: 'other' });
    const evt = env.psp.succeed(intentId);

    for (const where of ['afterDedupe', 'beforeRefundRow'] as const) {
      crash = where;
      await expect(p.payments.onPaymentSucceeded(evt)).rejects.toThrow(/simulated crash/);
      // Nothing of the half-done transaction survived: not the dedupe row, not the state change.
      expect(await q(`SELECT 1 FROM psp_events`)).toHaveLength(0);
      expect(await orderStatus(orderId)).toBe('pending_payment');
      expect(await outbox('refund_requested')).toHaveLength(0);
    }
    crash = null; // the PSP retries the webhook (non-2xx earlier)
    expect(await p.payments.onPaymentSucceeded(evt)).toBe('refund-queued');
    expect(await p.payments.onPaymentSucceeded(evt)).toBe('duplicate');
    expect(await outbox('refund_requested')).toHaveLength(1);

    // The refund worker can run twice (or on two pods at once): the PSP refunds once.
    await Promise.all([p.payments.processRefunds(), env.pod().payments.processRefunds()]);
    await p.payments.processRefunds();
    expect(env.psp.refundsFor(intentId)).toHaveLength(1);
    expect(await orderStatus(orderId)).toBe('refunded');
  });

  it('anti-pattern: queueing the refund in a separate step after the dedupe commit loses it when the process dies in between', async () => {
    const p = env.pod({ checkoutSeconds: 0.3 });
    const { orderId, intentId } = await releasedWhilePaymentPending(p, [S1], 'late');
    await p.inventory.holdSeats({ eventId: EVENT, seatIds: [S1], userId: 'other', idempotencyKey: 'other' });
    const evt = env.psp.succeed(intentId);

    // Naive handler: transaction 1 = dedupe + state; transaction 2 = refund request. A crash sits between them.
    const naive = async (e: WebhookEvent, crashBetween: boolean): Promise<string> => {
      const fresh = await withTx(p.pool, async (c) => {
        const r = await c.query(`INSERT INTO psp_events (id, order_id, type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING RETURNING id`, [e.id, e.orderId, e.type]);
        if (r.rowCount === 0) return false;
        await c.query(`UPDATE orders SET status = 'refund_required' WHERE id = $1`, [e.orderId]);
        return true;
      });
      if (!fresh) return 'duplicate';
      if (crashBetween) throw new Error('process died');
      await p.pool.query(`INSERT INTO outbox (topic, dedup_key, payload) VALUES ('refund_requested', $1, $2)`, [`refund:${e.orderId}`, { orderId: e.orderId }]);
      return 'refund-queued';
    };
    await expect(naive(evt, true)).rejects.toThrow('process died');
    expect(await naive(evt, false)).toBe('duplicate'); // the PSP retry is now "already seen"
    expect(await orderStatus(orderId)).toBe('refund_required');
    expect(await outbox('refund_requested')).toHaveLength(0); // nobody will ever refund this customer
  });

  it('GA: a late payment re-claims the quantity if the zone still has room, and queues a refund once it is sold out', async () => {
    await seedGaZone(env.admin, 'ga', 6, 2);
    const p = env.pod({ checkoutSeconds: 0.3, shield: false });
    const gaOrder = async (key: string) => {
      const h = await p.inventory.holdGa({ zoneId: 'ga', qty: 3, userId: key, idempotencyKey: key });
      if (!h.ok) throw new Error(h.reason);
      const c = await p.inventory.startCheckout(h.hold.id, 900);
      if (!c.ok) throw new Error(c.reason);
      env.psp.startAsyncPayment(c.intentId);
      return { holdId: h.hold.id, ...c };
    };
    const a = await gaOrder('a');
    const b = await gaOrder('b');
    await untilExpiredInDb(env.admin, [a.holdId, b.holdId], 'pay_deadline');
    expect(await p.payments.reconcileStalePayments()).toBe(2); // both released, orders still pending
    const heldNow = async () => (await q<{ held: number; sold: number }>(`SELECT sum(held)::int AS held, sum(sold)::int AS sold FROM ga_buckets`))[0];
    expect(await heldNow()).toEqual({ held: 0, sold: 0 });

    expect(await p.payments.onPaymentSucceeded(env.psp.succeed(a.intentId))).toBe('reclaimed');
    const c = await p.inventory.holdGa({ zoneId: 'ga', qty: 3, userId: 'c', idempotencyKey: 'c' }); // takes the rest
    expect(c.ok).toBe(true);
    expect(await p.payments.onPaymentSucceeded(env.psp.succeed(b.intentId))).toBe('refund-queued');
    expect(await heldNow()).toEqual({ held: 3, sold: 3 });
    expect(await orderStatus(b.orderId)).toBe('refund_required');
  });
});

describe('paying protects seats during 3-D Secure; the pay deadline bounds it', () => {
  it("'paying' seats past the hold expiry are neither swept nor taken over (shield path and unshielded path), and the payment then sells them", async () => {
    const p = env.pod({ holdSeconds: 0.3 });
    const { holdId, orderId, intentId } = await holdAndCheckout(p, [S1, S2], 'buyer');
    await untilExpiredInDb(env.admin, [holdId]);
    const sweep = await sweepExpiredHolds(p.toolkit, p.pool, { leaseTtlMs: 2_000, autoExtendThresholdMs: 700 });
    expect(sweep).toMatchObject({ ran: true, released: 0 });
    expect((await seats([S1, S2])).every((s) => s.status === 'paying' && s.hold_id === holdId)).toBe(true);
    expect(await p.inventory.holdSeats({ eventId: EVENT, seatIds: [S1], userId: 'x', idempotencyKey: 'x1' })).toEqual({ ok: false, reason: 'taken' });
    expect(await env.pod({ shield: false }).inventory.holdSeats({ eventId: EVENT, seatIds: [S2], userId: 'x', idempotencyKey: 'x2' })).toEqual({ ok: false, reason: 'taken' });
    expect(await p.payments.onPaymentSucceeded(env.psp.succeed(intentId))).toBe('paid');
    expect(await orderStatus(orderId)).toBe('paid');
  });

  it("an expired 'held' seat (no checkout) IS taken over lazily by the next buyer, and the old hold's late transitions find nothing (hold_id fencing)", async () => {
    const p = env.pod({ holdSeconds: 0.3 });
    const old = await p.inventory.holdSeats({ eventId: EVENT, seatIds: [S1], userId: 'old', idempotencyKey: 'old' });
    if (!old.ok) throw new Error('hold');
    await untilExpiredInDb(env.admin, [old.hold.id]);
    const next = await env.pod().inventory.holdSeats({ eventId: EVENT, seatIds: [S1], userId: 'next', idempotencyKey: 'next' });
    expect(next.ok).toBe(true);
    expect(await p.inventory.startCheckout(old.hold.id, 100)).toEqual({ ok: false, reason: 'expired' });
    await sweepExpiredHolds(p.toolkit, p.pool, { leaseTtlMs: 2_000, autoExtendThresholdMs: 700 }); // expires the old hold row
    expect((await seats([S1]))[0]).toMatchObject({ status: 'held', hold_id: next.ok ? next.hold.id : '' });
  });

  it("no hold lives forever: a 'paying' hold past its pay deadline is resolved against the PSP — unpaid is cancelled and released, paid-but-webhook-lost is sold", async () => {
    const p = env.pod({ checkoutSeconds: 0.3 });
    const unpaid = await holdAndCheckout(p, [S1], 'unpaid');
    const lost = await holdAndCheckout(p, [S2], 'lost-webhook');
    env.psp.succeed(lost.intentId); // the webhook never arrives
    await untilExpiredInDb(env.admin, [unpaid.holdId, lost.holdId], 'pay_deadline');
    await sweepExpiredHolds(p.toolkit, p.pool, { leaseTtlMs: 2_000, autoExtendThresholdMs: 700, reconcile: () => p.payments.reconcileStalePayments() });

    expect(await orderStatus(unpaid.orderId)).toBe('expired');
    expect(env.psp.getIntent(unpaid.intentId)?.status).toBe('canceled');
    expect(() => env.psp.succeed(unpaid.intentId)).toThrow(/canceled/); // the customer can no longer pay it
    expect(await orderStatus(lost.orderId)).toBe('paid');
    expect(await seats([S1, S2])).toEqual([
      expect.objectContaining({ seat_id: S1, status: 'available', hold_id: null }),
      expect.objectContaining({ seat_id: S2, status: 'sold', order_id: lost.orderId }),
    ]);
    expect(await q(`SELECT 1 FROM holds WHERE status IN ('active', 'paying')`)).toHaveLength(0);
  });
});
