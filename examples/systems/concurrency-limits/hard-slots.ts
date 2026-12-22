/**
 * HARD limit (a boundary): exceeding it by one costs an outage, e.g. the bank locks the client certificate on the
 * 4th concurrent SFTP session. A quorum semaphore is wrong here (it can admit ⌊N·K/Q⌋ holders); instead the limit
 * is built from K separate mutexes `<pool>:slot:0..K-1` on three nodes. Two majority quorums always intersect and a
 * node never gives one key to two owners, so each slot has at most one owner within Redlock's timing assumptions.
 * Since 1.2.0 the library has the same construction built in: acquireSemaphore(…, { mode: 'slots' }). It is spelled out
 * here because the policy below (fail fast without Redis, slot number, deadline) is the point of the example.
 *
 * Policy decisions encoded here:
 *  - callers pass slots = limit - 1: one spare slot absorbs a single "ghost" owner (a paused process whose slot
 *    expired and was taken by someone else);
 *  - retryCount is 0: a busy slot means "try the next one", not "wait for this one"; split rounds are retried by the
 *    library (splitRetries);
 *  - when the lock service is degraded, refuse to work: never open a session without a slot.
 */
import type RedlockToolkit from '../../../src/index';
import { acquireOrClassify } from '../shared/lock-failure';
import { toAbortSignal } from './abort-bridge';

export class LockServiceUnavailableError extends Error {
  constructor(slotKey: string) {
    super(`lock service unavailable (${slotKey}): refusing to open a session without a slot`);
    this.name = 'LockServiceUnavailableError';
  }
}

export class NoFreeSlotError extends Error {
  constructor(pool: string, deadlineMs: number) {
    super(`no free slot in ${pool} within ${deadlineMs} ms`);
    this.name = 'NoFreeSlotError';
  }
}

export interface SlotOptions {
  /** Slot lease TTL. Default 30 s. */
  ttl?: number;
  /** Must exceed operationTimeout + the time a session needs to close cleanly. Default 12 s. */
  autoExtendThreshold?: number;
  /** Library retries for split rounds on one slot. Default 2. */
  splitRetries?: number;
  /** Pause after every slot was busy: [min, max] ms. Default [500, 1500]. */
  idleBackoffMs?: [number, number];
  /** Give up with NoFreeSlotError after this long. Default 120 s. */
  deadlineMs?: number;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const shuffled = (n: number): number[] =>
  [...Array(n).keys()].map((i) => [Math.random(), i] as const).sort((a, b) => a[0] - b[0]).map(([, i]) => i);

/**
 * Runs `fn` while holding one of `slots` mutex slots of `pool`. `fn` gets a real AbortSignal that fires when the
 * slot lease is lost; it must close its session at once, because from that moment the slot may be someone else's.
 * Throws LockServiceUnavailableError (without calling fn) when Redis cannot form a quorum.
 */
export async function withSlot<T>(
  toolkit: RedlockToolkit,
  pool: string,
  slots: number,
  fn: (signal: AbortSignal, slot: number) => Promise<T>,
  options: SlotOptions = {},
): Promise<T> {
  const {
    ttl = 30_000,
    autoExtendThreshold = 12_000,
    splitRetries = 2,
    idleBackoffMs = [500, 1_500],
    deadlineMs = 120_000,
  } = options;
  // Lock.using() rejects this combination only AFTER the lock was taken, leaking the slot for a whole TTL.
  if (autoExtendThreshold >= ttl - 100) {
    throw new Error(`autoExtendThreshold (${autoExtendThreshold}) must be < ttl - 100 (${ttl})`);
  }

  const until = Date.now() + deadlineMs;
  while (Date.now() < until) {
    for (const slot of shuffled(slots)) {
      const key = `${pool}:slot:${slot}`;
      const lock = await acquireOrClassify(toolkit, key, { ttl, autoExtendThreshold, splitRetries });
      if (lock === 'degraded') throw new LockServiceUnavailableError(key);
      if (lock === 'busy') continue;
      return lock.using((lease) => fn(toAbortSignal(lease), slot), { ttl, autoExtendThreshold });
    }
    const [min, max] = idleBackoffMs;
    await sleep(min + Math.random() * (max - min));
  }
  throw new NoFreeSlotError(pool, deadlineMs);
}
