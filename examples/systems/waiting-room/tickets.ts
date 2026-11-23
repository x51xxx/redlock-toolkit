/**
 * Signed queue tickets and access tokens (HMAC-SHA256, Node crypto).
 *
 * A ticket is `base64url(json).base64url(mac)`. The MAC covers a "kind" label as well as the body, so a queue
 * ticket can never be replayed as an access token and vice versa. The secret is injected; nothing here touches Redis.
 */
import { createHmac, timingSafeEqual } from 'node:crypto';

export interface Ticket {
  eventId: string;
  /** Queue number from INCR (or from the pre-queue lottery). */
  n: number;
  /** Session the ticket was issued to. Only that session may exchange it. */
  sessionId: string;
}

export interface AccessToken {
  eventId: string;
  sessionId: string;
  n: number;
  /** Expiry, ms since epoch. */
  exp: number;
}

export class InvalidTicketError extends Error {
  constructor(reason: string) {
    super(`invalid ticket: ${reason}`);
    this.name = 'InvalidTicketError';
  }
}

type Kind = 'ticket' | 'access';

function mac(secret: Buffer, kind: Kind, body: string): Buffer {
  return createHmac('sha256', secret).update(`${kind}.${body}`).digest();
}

function sign(secret: Buffer, kind: Kind, payload: object): string {
  const body = Buffer.from(JSON.stringify(payload)).toString('base64url');
  return `${body}.${mac(secret, kind, body).toString('base64url')}`;
}

function verify<T>(secret: Buffer, kind: Kind, token: string): T {
  const parts = typeof token === 'string' ? token.split('.') : [];
  if (parts.length !== 2) throw new InvalidTicketError('malformed');
  const [body, sig] = parts;
  const expected = mac(secret, kind, body);
  const got = Buffer.from(sig, 'base64url');
  // timingSafeEqual throws on length mismatch, so guard first.
  if (got.length !== expected.length || !timingSafeEqual(got, expected)) throw new InvalidTicketError('bad signature');
  try {
    return JSON.parse(Buffer.from(body, 'base64url').toString('utf8')) as T;
  } catch {
    throw new InvalidTicketError('malformed body');
  }
}

export class TicketSigner {
  private readonly secret: Buffer;

  constructor(secret: string | Buffer) {
    this.secret = Buffer.isBuffer(secret) ? secret : Buffer.from(secret, 'utf8');
    if (this.secret.length < 16) throw new Error('ticket secret must be at least 16 bytes');
  }

  signTicket(t: Ticket): string {
    return sign(this.secret, 'ticket', { e: t.eventId, n: t.n, s: t.sessionId });
  }

  verifyTicket(token: string): Ticket {
    const p = verify<{ e: unknown; n: unknown; s: unknown }>(this.secret, 'ticket', token);
    if (typeof p.e !== 'string' || typeof p.s !== 'string' || !Number.isSafeInteger(p.n) || (p.n as number) < 1) {
      throw new InvalidTicketError('malformed body');
    }
    return { eventId: p.e, n: p.n as number, sessionId: p.s };
  }

  signAccessToken(a: AccessToken): string {
    return sign(this.secret, 'access', a);
  }

  verifyAccessToken(token: string, now = Date.now()): AccessToken {
    const a = verify<AccessToken>(this.secret, 'access', token);
    if (!(a.exp > now)) throw new InvalidTicketError('access token expired');
    return a;
  }
}
