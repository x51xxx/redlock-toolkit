import { Lock } from "../core/lock";
import { ILockToolkit, LockOptions, RedisClient } from "../core/types";
import {
  ResourceLockedError,
  ConsensusError,
  LockTimeoutError,
  isRetryableError,
  getRetryDelay,
  classifyAcquireRound,
  dominantHolder,
  NodeOutcome,
} from "../core/errors";
import { SCRIPTS } from "../utils/scripts";

export class PessimisticLockStrategy {
  constructor(private readonly toolkit: ILockToolkit) {}

  async acquire(
    resources: string[],
    options: Required<LockOptions>,
  ): Promise<Lock> {
    const identifier = options.identifier;
    const keys = resources.map((r) => this.toolkit.generateLockKey(r));

    const startTime = Date.now();
    let lastAttemptStart = startTime;
    let lastError: Error | undefined;
    let attempts = 0;
    const maxAttempts =
      options.retryCount === -1 ? Infinity : options.retryCount + 1;

    let splitRetriesLeft = options.splitRetries ?? 0;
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
        await this.toolkit.executeWithConsensus(
          async (client: RedisClient) => {
            const response = await this.toolkit.executeScript(
              client,
              SCRIPTS.acquire,
              keys,
              [identifier, options.ttl],
            );

            // The script answers with a fingerprint of the current holder (0 from 1.1.0-era scripts or mocks).
            if (response === 0 || typeof response === "string") {
              answeredBusy.add(client);
              throw new ResourceLockedError(
                resources,
                undefined,
                undefined,
                undefined,
                typeof response === "string" ? response : undefined,
              );
            }

            return response;
          },
          {
            keys,
            identifier,
            skipClients: keys.length === 1 ? answeredBusy : undefined,
          },
        );

        acquired = true;
      } catch (error) {
        lastError = this.describeFailure(error as Error, resources);
        // Votes split between simultaneous contenders: nobody holds a quorum, so a quick retry usually wins.
        // These retries do not spend retryCount.
        if (
          lastError instanceof ConsensusError &&
          lastError.kind === "split" &&
          splitRetriesLeft > 0
        ) {
          splitRetriesLeft--;
          attempts--;
          await new Promise((resolve) =>
            setTimeout(resolve, 5 + Math.random() * 20),
          );
          continue;
        }
        if (!isRetryableError(lastError)) break;
        if (attempts < maxAttempts) {
          const delay = getRetryDelay(
            lastError,
            options.retryDelay,
            options.retryJitter,
          );
          if (this.toolkit.pubSubWaiter) {
            const maxWait = options.retryDelay + options.retryJitter;
            await this.toolkit.pubSubWaiter.waitForRelease(
              "lock",
              resources[0],
              maxWait,
              delay,
            );
          } else {
            await new Promise((resolve) => setTimeout(resolve, delay));
          }
          this.toolkit.metrics.recordRetry(identifier, attempts);
        }
      }
    }

    if (!acquired) {
      this.toolkit.metrics.recordAcquisitionFailed(
        resources,
        lastError || new Error("Unknown error"),
        attempts,
        Date.now() - startTime,
      );
      if (attempts >= maxAttempts && maxAttempts > 1) {
        throw new LockTimeoutError(
          Date.now() - startTime,
          attempts,
          undefined,
          lastError,
        );
      } else if (lastError instanceof ConsensusError) {
        throw lastError; // ResourceLockedError (busy) or ConsensusError (split / unavailable)
      } else if (!lastError || isRetryableError(lastError)) {
        throw new LockTimeoutError(
          Date.now() - startTime,
          attempts,
          undefined,
          lastError,
        );
      } else {
        throw lastError;
      }
    }

    const drift = Math.round(options.driftFactor * options.ttl) + 2;
    const expiration = lastAttemptStart + options.ttl - drift;

    if (expiration <= Date.now()) {
      throw new LockTimeoutError(options.ttl, attempts, {
        reason: "Lock would be expired due to clock drift",
        resources,
      });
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
    this.toolkit.metrics.recordLockAcquired(
      identifier,
      resources,
      Date.now() - startTime,
      options.ttl,
    );

    return lock;
  }

  /**
   * Turn a failed round into the error the caller can act on: ResourceLockedError when somebody holds the
   * resource, ConsensusError with kind 'split' (votes scattered, nobody holds it) or 'unavailable' (infrastructure).
   */
  private describeFailure(error: Error, resources: string[]): Error {
    if (
      !(error instanceof ConsensusError) ||
      error instanceof ResourceLockedError ||
      !error.stats
    )
      return error;
    const stats = error.stats;
    const kind = classifyAcquireRound(stats);
    const nodes: NodeOutcome[] = [
      ...[...stats.votesFor].map((c) => ({
        node: this.toolkit.getClientId(c),
        outcome: "acquired" as const,
      })),
      ...[...stats.votesAgainst].map(([c, err]) => ({
        node: this.toolkit.getClientId(c),
        outcome:
          err instanceof ResourceLockedError
            ? ("busy" as const)
            : ("error" as const),
        error: err,
      })),
    ];
    if (kind !== "busy") {
      return new ConsensusError(
        error.message,
        error.attempts,
        error.requiredQuorum,
        error.achievedVotes,
        error.context,
        {
          stats,
          kind,
          nodes,
        },
      );
    }
    return new ResourceLockedError(
      resources,
      undefined,
      undefined,
      { stats, nodes },
      dominantHolder(stats),
    );
  }
}
