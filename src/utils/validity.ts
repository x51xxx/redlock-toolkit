/**
 * Lock validity on the monotonic clock.
 *
 * Every node starts a key's TTL when it receives the write, so a grant is valid from the moment the
 * request was sent, minus the clock-drift allowance. The elapsed time is measured with
 * `performance.now()`, so a wall-clock step (NTP, manual change) cannot stretch or shrink it; only the
 * final result is anchored to `Date.now()`, because callers compare expirations with the wall clock.
 */

/** Clock-drift allowance for a TTL: `round(driftFactor * ttl) + 2` ms. */
export function clockDrift(ttl: number, driftFactor: number): number {
  return Math.round(driftFactor * ttl) + 2;
}

/** Milliseconds of validity left for a grant whose request was sent at `startedAt` (a `performance.now()` value). */
export function remainingValidity(
  startedAt: number,
  ttl: number,
  driftFactor: number,
): number {
  return ttl - (performance.now() - startedAt) - clockDrift(ttl, driftFactor);
}

/** Wall-clock expiration (ms since epoch) for a grant whose request was sent at `startedAt` (a `performance.now()` value). */
export function validUntil(
  startedAt: number,
  ttl: number,
  driftFactor: number,
): number {
  return Date.now() + remainingValidity(startedAt, ttl, driftFactor);
}
