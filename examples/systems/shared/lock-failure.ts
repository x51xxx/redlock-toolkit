/**
 * Three answers for a caller that must react differently to "taken" and to "Redis is down".
 *
 * Since 1.2.0 the library classifies a failed acquire() itself: `ConsensusError.kind`, or
 * `LockTimeoutError.lastFailure` when library retries ran out. This file only folds that into the vocabulary of the
 * example systems:
 *  - busy:     another owner holds the resource (acquire() throws ResourceLockedError); retrying now is pointless;
 *  - split:    simultaneous contenders split the votes and nobody holds a quorum (only possible with several nodes);
 *  - degraded: node errors decided the round, or the error is not about locking at all. Infrastructure trouble.
 */
import { ConsensusError, LockTimeoutError, type Lock } from '../../../src/index';
import type RedlockToolkit from '../../../src/index';
import type { LockOptions } from '../../../src/core/types';

export type LockFailure = 'busy' | 'split' | 'degraded';

export function classify(err: unknown): LockFailure {
  const kind =
    err instanceof ConsensusError ? err.kind : err instanceof LockTimeoutError ? err.lastFailure : undefined;
  return kind === 'busy' || kind === 'split' ? kind : 'degraded';
}

/**
 * One acquire() without waiting for the owner (retryCount 0). Split rounds are retried by the library
 * (`splitRetries`, 5–25 ms apart). Returns the lock, or why it was not taken; a split that outlived its retries is
 * reported as busy (someone else probably got it meanwhile).
 */
export async function acquireOrClassify(
  toolkit: RedlockToolkit,
  resources: string | string[],
  { splitRetries = 2, ...options }: Partial<LockOptions> = {},
): Promise<Lock | Exclude<LockFailure, 'split'>> {
  try {
    return await toolkit.acquire(resources, { ...options, splitRetries, retryCount: 0 });
  } catch (err) {
    return classify(err) === 'degraded' ? 'degraded' : 'busy';
  }
}
