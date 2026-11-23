/**
 * In-memory stand-in for an external payment service provider, with exactly the semantics the design relies on:
 *  - createIntent and refund are idempotent per idempotency key (same key → same object, no second charge/refund);
 *  - a succeeded payment produces a webhook event that the PSP delivers AT LEAST once: tests deliver it as often
 *    and as late as they like (duplicates, after the hold expired, after a crash);
 *  - cancelIntent loses to a payment that already succeeded (returns 'succeeded'), as real PSPs do;
 *  - an asynchronous payment method (bank transfer, delayed capture) leaves the intent 'processing': it can no
 *    longer be cancelled and settles later, possibly long after the hold expired. That is where late webhooks
 *    come from even though checkout protects the seats with 'paying'.
 */
export type IntentStatus = 'requires_payment' | 'processing' | 'succeeded' | 'failed' | 'canceled';

export interface Intent {
  id: string;
  orderId: string;
  amountCents: number;
  status: IntentStatus;
}

export interface WebhookEvent {
  id: string; // PSP event id: the dedupe key
  type: 'payment.succeeded' | 'payment.failed';
  intentId: string;
  orderId: string;
  amountCents: number;
}

export interface Refund {
  id: string;
  intentId: string;
  amountCents: number;
}

export class FakePsp {
  private seq = 0;
  private readonly intents = new Map<string, Intent>();
  private readonly intentByKey = new Map<string, string>();
  private readonly events = new Map<string, WebhookEvent>();
  readonly refunds = new Map<string, Refund>(); // by idempotency key

  createIntent(a: { orderId: string; amountCents: number; idempotencyKey: string }): Intent {
    const existing = this.intentByKey.get(a.idempotencyKey);
    if (existing) return { ...this.intents.get(existing)! };
    const intent: Intent = { id: `pi_${++this.seq}`, orderId: a.orderId, amountCents: a.amountCents, status: 'requires_payment' };
    this.intents.set(intent.id, intent);
    this.intentByKey.set(a.idempotencyKey, intent.id);
    return { ...intent };
  }

  getIntent(id: string): Intent | undefined {
    const i = this.intents.get(id);
    return i && { ...i };
  }

  /** The customer chose an asynchronous method: the outcome arrives later and the intent cannot be cancelled. */
  startAsyncPayment(intentId: string): void {
    const i = this.mustGet(intentId);
    if (i.status !== 'requires_payment') throw new Error(`intent ${intentId} is ${i.status}`);
    i.status = 'processing';
  }

  /** The payment went through (3-D Secure done, or the async payment settled). Returns the webhook the PSP will (re)deliver. */
  succeed(intentId: string): WebhookEvent {
    const i = this.mustGet(intentId);
    if (i.status === 'canceled' || i.status === 'failed') throw new Error(`intent ${intentId} is ${i.status}`);
    i.status = 'succeeded';
    return this.event(i, 'payment.succeeded');
  }

  fail(intentId: string): WebhookEvent {
    const i = this.mustGet(intentId);
    if (i.status === 'succeeded') throw new Error(`intent ${intentId} already succeeded`);
    i.status = 'failed';
    return this.event(i, 'payment.failed');
  }

  /** Cancels an unpaid intent. A payment that already succeeded wins: the result says so. */
  cancelIntent(intentId: string): IntentStatus {
    const i = this.mustGet(intentId);
    if (i.status === 'requires_payment') i.status = 'canceled';
    return i.status;
  }

  refund(a: { intentId: string; amountCents: number; idempotencyKey: string }): Refund {
    const existing = this.refunds.get(a.idempotencyKey);
    if (existing) return existing;
    if (this.mustGet(a.intentId).status !== 'succeeded') throw new Error(`intent ${a.intentId} was not paid`);
    const r: Refund = { id: `re_${++this.seq}`, intentId: a.intentId, amountCents: a.amountCents };
    this.refunds.set(a.idempotencyKey, r);
    return r;
  }

  refundsFor(intentId: string): Refund[] {
    return [...this.refunds.values()].filter((r) => r.intentId === intentId);
  }

  private event(i: Intent, type: WebhookEvent['type']): WebhookEvent {
    const id = `evt_${type}_${i.id}`;
    const e = this.events.get(id) ?? { id, type, intentId: i.id, orderId: i.orderId, amountCents: i.amountCents };
    this.events.set(id, e);
    return { ...e };
  }

  private mustGet(id: string): Intent {
    const i = this.intents.get(id);
    if (!i) throw new Error(`no intent ${id}`);
    return i;
  }
}
