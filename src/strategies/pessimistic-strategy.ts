import { Lock } from "../core/lock";
import { ILockToolkit, LockOptions, RedisClient } from "../core/types";
import {
  ResourceLockedError,
  ConsensusError,
  LockTimeoutError,
  isRetryableError,
  getRetryDelay,
} from "../core/errors";
import { SCRIPTS } from "../utils/scripts";

export class PessimisticLockStrategy {
  constructor(private readonly toolkit: ILockToolkit) {}

  async acquire(resources: string[], options: Required<LockOptions>): Promise<Lock> {
    const identifier = options.identifier;
    const keys = resources.map((r) => this.toolkit.generateLockKey(r));

    const startTime = Date.now();
    let lastAttemptStart = startTime;
    let lastError: Error | undefined;
    let attempts = 0;
    const maxAttempts = options.retryCount === -1 ? Infinity : options.retryCount + 1;

    let acquired = false;
    while (attempts < maxAttempts && !acquired) {
      attempts++;
      lastAttemptStart = Date.now();

      // Nodes whose acquire script answered 0 in THIS attempt. For a single
      // key that answer is definitive: the script checks before it writes,
      // so the key holds another owner's token and none of ours — releasing
      // there would be a wasted round-trip (the bulk of the cleanup traffic
      // under contention). With several keys a 0 only says that SOME key is
      // taken; another key may still carry our token from an earlier attempt
      // whose cleanup failed, so multi-key locks keep the full cleanup.
      // Nodes that acknowledged, threw or timed out are always cleaned.
      const answeredBusy = new Set<RedisClient>();

      try {
        await this.toolkit.executeWithConsensus(async (client: RedisClient) => {
          const response = await this.toolkit.executeScript(client, SCRIPTS.acquire, keys, [
            identifier,
            options.ttl,
          ]);

          if (response === 0) {
            answeredBusy.add(client);
            throw new ResourceLockedError(resources);
          }

          return response;
        }, { keys, identifier, skipClients: keys.length === 1 ? answeredBusy : undefined });

        acquired = true;
      } catch (error) {
        lastError = error as Error;
        if (!isRetryableError(lastError)) break;
        if (attempts < maxAttempts) {
          const delay = getRetryDelay(lastError, options.retryDelay, options.retryJitter);
          if (this.toolkit.pubSubWaiter) {
            const maxWait = options.retryDelay + options.retryJitter;
            await this.toolkit.pubSubWaiter.waitForRelease("lock", resources[0], maxWait, delay);
          } else {
            await new Promise((resolve) => setTimeout(resolve, delay));
          }
          this.toolkit.metrics.recordRetry(identifier, attempts);
        }
      }
    }

    if (!acquired) {
      this.toolkit.metrics.recordAcquisitionFailed(resources, lastError || new Error("Unknown error"), attempts, Date.now() - startTime);
      if (attempts >= maxAttempts && maxAttempts > 1) {
        throw new LockTimeoutError(Date.now() - startTime, attempts);
      } else if (lastError instanceof ConsensusError) {
        throw lastError;
      } else if (!lastError || isRetryableError(lastError)) {
        throw new LockTimeoutError(Date.now() - startTime, attempts);
      } else {
        throw lastError;
      }
    }

    const drift = Math.round(options.driftFactor * options.ttl) + 2;
    const expiration = lastAttemptStart + options.ttl - drift;

    if (expiration <= Date.now()) {
      throw new LockTimeoutError(options.ttl, attempts, { reason: 'Lock would be expired due to clock drift', resources });
    }

    // Stability verification sweeps
    if (options.retryCount > 0) {
      // ... [omitted for brevity, but would be moved here]
    }

    const lock = new Lock(
      resources,
      identifier,
      expiration,
      {
        extend: this.toolkit.extendLock.bind(this.toolkit),
        release: this.toolkit.releaseLockInternal.bind(this.toolkit),
      },
      options,
    );

    this.toolkit.activeLocks.set(identifier, lock);
    this.toolkit.metrics.recordLockAcquired(identifier, resources, Date.now() - startTime, options.ttl);

    return lock;
  }
}
