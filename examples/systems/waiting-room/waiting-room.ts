/**
 * The queue itself: enqueue (INCR or pre-queue lottery), admit (signed ticket -> access token), ADVANCE.
 *
 * Lives on the queue's own Redis connection, injected. The library is not involved here: the only thing
 * redlock-toolkit does in this system is the admitter lease (admitter.ts).
 */
import { randomInt } from 'node:crypto';
import type Redis from 'ioredis';
import { ADMIT, ADVANCE, CAS_SET, ENQUEUE, START_SALE } from './scripts';
import { InvalidTicketError, TicketSigner } from './tickets';

export interface WaitingRoomOptions {
  eventId: string;
  secret: string | Buffer;
  /** Key prefix, default 'wr'. Keys are `${prefix}:${eventId}:…`. */
  prefix?: string;
  /** Access token lifetime, default 900 s (15 min). */
  accessTtlSec?: number;
  /** How long a used ticket is remembered, default 3600 s. */
  usedTtlSec?: number;
  now?: () => number;
}

export type EnqueueResult =
  | { status: 'queued'; n: number; ticket: string }
  | { status: 'pre-queued' }
  | { status: 'closed' };

export type AdmitResult =
  | { status: 'admitted'; token: string }
  | { status: 'wait'; admitted: number; ahead: number }
  | { status: 'sold-out'; admitted: number };

/** A valid ticket presented by a session it was not issued to, or a number already exchanged by another session. */
export class TicketRejectedError extends Error {
  constructor(public readonly reason: 'wrong-event' | 'wrong-session' | 'used-by-another-session') {
    super(`ticket rejected: ${reason}`);
    this.name = 'TicketRejectedError';
  }
}

export class WaitingRoom {
  readonly eventId: string;
  readonly signer: TicketSigner;
  readonly keys: {
    seq: string;
    admitted: string;
    tick: string;
    started: string;
    pre: string;
    numbers: string;
    closed: string;
    used: (n: number) => string;
  };
  private readonly accessTtlSec: number;
  private readonly usedTtlSec: number;
  private readonly now: () => number;

  constructor(
    private readonly redis: Redis,
    opts: WaitingRoomOptions,
  ) {
    this.eventId = opts.eventId;
    this.signer = new TicketSigner(opts.secret);
    this.accessTtlSec = opts.accessTtlSec ?? 900;
    this.usedTtlSec = opts.usedTtlSec ?? 3_600;
    this.now = opts.now ?? Date.now;
    const k = `${opts.prefix ?? 'wr'}:${opts.eventId}`;
    this.keys = {
      seq: `${k}:seq`,
      admitted: `${k}:admitted`,
      tick: `${k}:tick`,
      started: `${k}:started`,
      pre: `${k}:pre`,
      numbers: `${k}:numbers`,
      closed: `${k}:closed`,
      used: (n) => `${k}:used:${n}`,
    };
  }

  /** Before the start: joins the pre-queue (lottery). After: gets the next number. Same session, same number. */
  async enqueue(sessionId: string): Promise<EnqueueResult> {
    const k = this.keys;
    const n = Number(
      await this.redis.eval(ENQUEUE, 5, k.seq, k.started, k.pre, k.numbers, k.closed, sessionId, randomInt(0, 2 ** 48 - 1)),
    );
    if (n === -1) return { status: 'closed' };
    if (n === 0) return { status: 'pre-queued' };
    return { status: 'queued', n, ticket: this.signer.signTicket({ eventId: this.eventId, n, sessionId }) };
  }

  /** Draws the pre-queue: numbers 1..M in random order, INCR continues from M+1. Idempotent; -1 if already started. */
  async startSale(): Promise<number> {
    const k = this.keys;
    return Number(await this.redis.eval(START_SALE, 4, k.seq, k.started, k.pre, k.numbers));
  }

  /**
   * Exchanges a ticket for an access token once its number is admitted.
   * `sessionId` is the session presenting the ticket (from the request cookie), not the one written in the ticket.
   * Throws InvalidTicketError (forged/altered) before touching Redis, TicketRejectedError (someone else's ticket),
   * or a Redis error (fail closed: no Redis, no token). Re-admitting the same session returns the same token.
   */
  async admit(ticket: string, sessionId: string): Promise<AdmitResult> {
    const t = this.signer.verifyTicket(ticket);
    if (t.eventId !== this.eventId) throw new TicketRejectedError('wrong-event');
    if (t.sessionId !== sessionId) throw new TicketRejectedError('wrong-session');
    const k = this.keys;
    const [ok, value] = (await this.redis.eval(
      ADMIT,
      2,
      k.admitted,
      k.used(t.n),
      t.n,
      sessionId,
      this.now(),
      this.usedTtlSec,
    )) as [number, string];
    if (ok === 0) {
      const admitted = Number(value);
      if (await this.redis.exists(k.closed)) return { status: 'sold-out', admitted };
      return { status: 'wait', admitted, ahead: t.n - admitted };
    }
    const sep = value.lastIndexOf('|');
    const owner = value.slice(0, sep);
    const issuedAt = Number(value.slice(sep + 1));
    // Defense in depth: unreachable while numbers are unique per signed ticket, but a reissued/duplicated number
    // (secret rotation, restored seq) must not hand out a second token.
    if (owner !== sessionId) throw new TicketRejectedError('used-by-another-session');
    return {
      status: 'admitted',
      token: this.signer.signAccessToken({
        eventId: this.eventId,
        sessionId,
        n: t.n,
        exp: issuedAt + this.accessTtlSec * 1_000,
      }),
    };
  }

  /** ADVANCE: new `admitted`, or -1 if this Redis second was already advanced. */
  async advance(rate: number): Promise<number> {
    const k = this.keys;
    return Number(await this.redis.eval(ADVANCE, 3, k.admitted, k.tick, k.seq, Math.max(0, Math.floor(rate))));
  }

  /**
   * The rejected alternative, kept for the comparison test: read, then CAS "admitted = read + rate".
   * Retries on conflict (a real CAS loop would), so every call admits exactly `rate` more. Returns the new value.
   */
  async advanceCas(rate: number, maxAttempts = 10): Promise<number> {
    const k = this.keys;
    for (let i = 0; i < maxAttempts; i++) {
      const cur = await this.redis.get(k.admitted);
      const next = Number(cur ?? 0) + rate;
      if (Number(await this.redis.eval(CAS_SET, 1, k.admitted, cur ?? '', next)) === 1) return next;
    }
    return -1;
  }

  /** Closes the queue (sold out): new arrivals get 'closed', waiting tickets get 'sold-out'. */
  async close(): Promise<void> {
    await this.redis.set(this.keys.closed, '1');
  }

  /** `admitted` and `tick` (Redis second of the last accepted ADVANCE) in one read. */
  async counters(): Promise<{ admitted: number; tick: number }> {
    const [admitted, tick] = await this.redis.mget(this.keys.admitted, this.keys.tick);
    return { admitted: Number(admitted ?? 0), tick: Number(tick ?? 0) };
  }

  async snapshot(): Promise<{ admitted: number; issued: number; closed: boolean }> {
    const [admitted, issued, closed] = await this.redis.mget(this.keys.admitted, this.keys.seq, this.keys.closed);
    return { admitted: Number(admitted ?? 0), issued: Number(issued ?? 0), closed: closed === '1' };
  }
}

export { InvalidTicketError };
