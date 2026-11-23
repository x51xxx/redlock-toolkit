/**
 * Telling "busy" from "Redis is down" in redlock-toolkit 1.1.0.
 *
 * A busy resource does not surface as ResourceLockedError at the top level (audit R22): acquire() throws a
 * ConsensusError whose per-node votes hold the ResourceLockedError answers. With retryCount > 0 the strategy
 * throws LockTimeoutError instead, which carries no votes at all — so callers that need to classify failures
 * keep retryCount at 0 and retry themselves.
 *
 * Three outcomes, not two:
 *  - busy:     another owner holds the resource; retrying now is pointless;
 *  - split:    we won some nodes but not a quorum, and the rest answered "busy" — simultaneous contenders split
 *              the votes and released, the resource is most likely free (only possible with several nodes);
 *  - degraded: no node said "busy": errors, timeouts, open breakers. Infrastructure trouble.
 */
import { ConsensusError, ResourceLockedError, type Lock } from '../../../src/index';
import type RedlockToolkit from '../../../src/index';
import type { LockOptions } from '../../../src/core/types';

export type LockFailure = 'busy' | 'split' | 'degraded';

export async function classify(err: unknown): Promise<LockFailure> {
  if (!(err instanceof ConsensusError)) return 'degraded';
  const stats = await err.attempts[0];
  if (!stats || ![...stats.votesAgainst.values()].some((e) => e instanceof ResourceLockedError)) return 'degraded';
  return stats.votesFor.size > 0 ? 'split' : 'busy';
}

export interface ShieldOptions extends Partial<LockOptions> {
  /** Extra attempts for split rounds only. They do not apply to "busy" answers. Default 2. */
  splitRetries?: number;
}

/**
 * acquire() with retryCount 0 plus a short retry of split rounds only. Returns the lock, or why it was not taken;
 * a final split is reported as busy (someone else probably got it on the retry).
 */
export async function acquireOrClassify(
  toolkit: RedlockToolkit,
  resources: string | string[],
  { splitRetries = 2, ...options }: ShieldOptions = {},
): Promise<Lock | Exclude<LockFailure, 'split'>> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await toolkit.acquire(resources, { ...options, retryCount: 0 });
    } catch (err) {
      const kind = await classify(err);
      if (kind === 'split' && attempt < splitRetries) {
        await new Promise((r) => setTimeout(r, 15 + Math.random() * 15));
        continue;
      }
      return kind === 'degraded' ? 'degraded' : 'busy';
    }
  }
}
