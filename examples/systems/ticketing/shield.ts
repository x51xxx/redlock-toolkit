/**
 * The seat shield: a short Redis lock on all requested seats at once, so that of hundreds of simultaneous
 * contenders one reaches the Postgres transaction and the rest get "unavailable" without touching the database.
 *
 * It is an EFFICIENCY lock. Two holders at once (lock expired mid-transaction, Redis restart, partition) cost
 * one extra transaction that loses on FOR UPDATE NOWAIT or on the conditional UPDATE — never a double sale.
 */
import type RedlockToolkit from '../../../src/index';
import type { Lock } from '../../../src/index';
import type { RedlockToolkitConfig } from '../../../src/core/types';
import { acquireOrClassify } from '../shared/lock-failure';

/**
 * Recommended toolkit config for the shield (pass it with your clients when building the toolkit).
 *  - ttl 3 s: longer than the whole hold transaction budget (pool wait ≤ 500 ms + statement_timeout 1.5 s);
 *  - retryCount 0: a taken seat is an answer, not a reason to wait: a loser that retries gets the lock after the
 *    winner and only spends a transaction to hear "taken" (holds.test.ts, "hot seat with library retries …").
 *    Split rounds are retried separately by the library (splitRetries);
 *  - operationTimeout 300 ms: a failed acquire waits for every node, so a blackholed node costs each "busy"
 *    answer this long until its breaker opens;
 *  - failureThreshold 20 / resetTimeout 5 s: tolerate bursts, come back fast.
 */
export const SHIELD_TOOLKIT_CONFIG = {
  keyPrefix: 'tix',
  defaultLockOptions: { ttl: 3_000, retryCount: 0 },
  circuitBreaker: { failureThreshold: 20, resetTimeout: 5_000, operationTimeout: 300 },
} satisfies Omit<RedlockToolkitConfig, 'clients'>;

export type ShieldResult = Lock | 'busy' | 'degraded';

export interface ShieldOptions {
  ttlMs?: number;
  /** Library retries for split rounds only (3 nodes; a single node never splits). Default 2. */
  splitRetries?: number;
  /** Replaces the acquire step. Exists so a test can plug in a naive variant (library retries) and compare. */
  acquire?: (toolkit: RedlockToolkit, keys: string[]) => Promise<ShieldResult>;
}

export const seatKey = (eventId: string, seatId: string): string => `seat:${eventId}:${seatId}`;

export class SeatShield {
  constructor(
    private readonly toolkit: RedlockToolkit,
    private readonly opts: ShieldOptions = {},
  ) {}

  /** One multi-key lock: the acquire script checks every key before writing any, so groups never half-lock. */
  async acquire(eventId: string, seatIds: string[]): Promise<ShieldResult> {
    const keys = [...seatIds].sort().map((s) => seatKey(eventId, s));
    if (this.opts.acquire) return this.opts.acquire(this.toolkit, keys);
    return acquireOrClassify(this.toolkit, keys, {
      ttl: this.opts.ttlMs ?? 3_000,
      splitRetries: this.opts.splitRetries ?? 2,
    });
  }
}

/**
 * Per-pod cap on transactions that go to Postgres WITHOUT the shield (Redis degraded). Without it every request
 * of every pod would hit the primary at once the moment Redis disappears.
 */
export class InFlightLimiter {
  private inFlight = 0;
  constructor(readonly max: number) {}

  /** Returns a release function, or null when the pod is at its cap. */
  tryAcquire(): (() => void) | null {
    if (this.inFlight >= this.max) return null;
    this.inFlight++;
    let done = false;
    return () => {
      if (!done) {
        done = true;
        this.inFlight--;
      }
    };
  }
}
