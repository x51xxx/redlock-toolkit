/**
 * Lock Instance Class
 * Represents an acquired lock with extension and release capabilities
 */

import {
  LockOptions,
  LockExtensionResult,
  LockReleaseResult,
  LockSignal,
  ActiveLockInfo,
} from "./types";
import {
  CircuitBreakerOpenError,
  ConfigurationError,
  ConsensusError,
  LockExpiredError,
  LockExtensionError,
  LockReleaseError,
  LockValidationError,
} from "./errors";
import { AutoExtensionManager } from "../utils/auto-extension-manager";

/**
 * Redis replies that a retry cannot fix: permissions, authentication, a wrong key type, a cross-slot request,
 * or a script/command the server rejects.
 */
const PERMANENT_REPLY =
  /^(?:NOPERM|NOAUTH|WRONGPASS|WRONGTYPE|CROSSSLOT)\b|^ERR (?:unknown command|Error running script|Error compiling script|syntax error|wrong number of arguments)/;

function isPermanentNodeError(error: Error): boolean {
  if (
    error instanceof ConfigurationError ||
    error instanceof LockValidationError
  ) {
    return true;
  }
  const original = (error as { originalError?: unknown }).originalError;
  const messages = [
    error.message,
    original instanceof Error ? original.message : "",
  ];
  return messages.some((message) => PERMANENT_REPLY.test(message));
}

/**
 * Whether a failed extension round is worth retrying while validity remains.
 *
 * - Any node answering that it no longer holds our token: never (the lock may belong to someone else).
 * - Every node's circuit breaker open: yes; the breakers may half-open before the lock runs out.
 * - Otherwise only if the nodes that failed for transport reasons (timeouts, connection errors) could still
 *   make up the quorum together with the nodes that extended; permanent replies such as NOPERM or WRONGTYPE
 *   do not count.
 *
 * `isRetryableError(LockExtensionError)` must stay true: the consensus round throws a bare error only when
 * every failure is non-retryable, so a bare CircuitBreakerOpenError here proves no node said the token is gone.
 */
export function isTransientExtensionFailure(error: Error): boolean {
  const original =
    error instanceof LockExtensionError
      ? (error.context?.originalError as Error | undefined)
      : error;
  if (original instanceof CircuitBreakerOpenError) return true;
  if (!(original instanceof ConsensusError) || !original.stats) return false;
  const failures = [...original.stats.votesAgainst.values()];
  if (failures.length === 0) return false;
  if (failures.some((failure) => failure instanceof LockExtensionError)) {
    return false;
  }
  const transient = failures.filter(
    (failure) => !isPermanentNodeError(failure),
  ).length;
  if (transient === 0) return false;
  const achieved = original.stats.votesFor?.size ?? original.achievedVotes;
  const quorum = original.stats.quorumSize ?? original.requiredQuorum;
  return achieved + transient >= quorum;
}

/**
 * Represents an acquired distributed lock
 */
export class Lock {
  private _expiration: number;
  private _extensions = 0;
  private _released = false;
  private _releasePromise: Promise<LockReleaseResult> | null = null;
  private readonly acquisitionTime = Date.now();
  private autoExtensionManager?: AutoExtensionManager;

  constructor(
    public readonly resources: string[],
    public readonly identifier: string,
    expiration: number,
    private readonly lockManager: {
      extend: (
        lock: Lock,
        ttl: number,
        options?: Partial<LockOptions>,
      ) => Promise<LockExtensionResult>;
      release: (
        lock: Lock,
        options?: Partial<LockOptions>,
      ) => Promise<LockReleaseResult>;
    },
    private readonly options: Required<LockOptions>,
  ) {
    this._expiration = expiration;
  }

  /**
   * Get current expiration time
   */
  get expiration(): number {
    return this._expiration;
  }

  /**
   * Get number of extensions performed
   */
  get extensions(): number {
    return this._extensions;
  }

  /**
   * Check if lock is released
   */
  get released(): boolean {
    return this._released;
  }

  /**
   * Get lock duration so far
   */
  get duration(): number {
    return Date.now() - this.acquisitionTime;
  }

  /**
   * Get time until expiration
   */
  get timeToExpiration(): number {
    return Math.max(0, this._expiration - Date.now());
  }

  /**
   * Check if lock is expired
   */
  get isExpired(): boolean {
    return Date.now() >= this._expiration;
  }

  /**
   * Check if lock is valid (not expired and not released)
   */
  get isValid(): boolean {
    return !this._released && !this.isExpired;
  }

  /**
   * Get active lock information
   */
  getInfo(): ActiveLockInfo {
    return {
      resources: [...this.resources],
      identifier: this.identifier,
      expiration: this._expiration,
      acquisitionTime: this.acquisitionTime,
      extensions: this._extensions,
    };
  }

  /**
   * Extend the lock with new TTL
   */
  async extend(ttl?: number, options?: Partial<LockOptions>): Promise<Lock> {
    if (this._released) {
      throw new LockReleaseError(this.resources, this.identifier, 0, 1, {
        reason: "Cannot extend released lock",
      });
    }

    if (this.isExpired) {
      throw new LockExpiredError(this._expiration, {
        identifier: this.identifier,
        resources: this.resources,
      });
    }

    const extensionTtl = ttl ?? this.options.ttl;
    const result = await this.lockManager.extend(this, extensionTtl, options);

    if (result.success) {
      this._expiration = result.expiration;
      this._extensions++;
      // Update auto-extension manager if active
      this.autoExtensionManager?.updateExpiration(result.expiration);
      return this;
    } else {
      throw new LockExtensionError(
        this.resources,
        this.identifier,
        this._expiration,
        { ttl: extensionTtl },
      );
    }
  }

  /**
   * Release the lock
   */
  async release(options?: Partial<LockOptions>): Promise<LockReleaseResult> {
    if (this._released) {
      // Idempotent operation - return success if already released
      return {
        success: true,
        releasedCount: 0,
        totalClients: 1,
        stats: Promise.resolve({
          totalClients: 1,
          quorumSize: 1,
          votesFor: new Set(),
          votesAgainst: new Map(),
          startTime: Date.now(),
        }),
      };
    }

    // Serialize concurrent releases: only the first call performs the Redis
    // round-trip, the others share its outcome. Without this a concurrent
    // second release reaches Redis after the keys are already gone, sees 0
    // deletions and becomes indistinguishable from a stolen lock.
    if (!this._releasePromise) {
      this._releasePromise = (async () => {
        try {
          const result = await this.lockManager.release(this, options);
          this._released = true; // Mark as released even if partially successful
          return result;
        } catch (error) {
          // Allow a retry after a failed release attempt
          this._releasePromise = null;
          throw error;
        }
      })();
    }

    return this._releasePromise;
  }

  /**
   * Create auto-extending lock context
   */
  async using<T>(
    routine: (signal: LockSignal) => Promise<T>,
    options?: Partial<LockOptions>,
  ): Promise<T> {
    if (this._released) {
      throw new LockReleaseError(this.resources, this.identifier, 0, 1, {
        reason: "Cannot use released lock",
      });
    }

    const autoExtendThreshold =
      options?.autoExtendThreshold ?? this.options.autoExtendThreshold;
    const extensionTtl = options?.ttl ?? this.options.ttl;

    if (autoExtendThreshold > 0 && autoExtendThreshold >= extensionTtl - 100) {
      throw new Error(
        `autoExtendThreshold (${autoExtendThreshold}ms) must be at least 100ms less than TTL (${extensionTtl}ms)`,
      );
    }

    // Create auto-extension manager
    this.autoExtensionManager = new AutoExtensionManager({
      ttl: extensionTtl,
      autoExtendThreshold,
      autoExtendRatio: options?.autoExtendRatio ?? this.options.autoExtendRatio,
      expiration: this._expiration,
      isValid: () => !this._released && !this.isExpired,
      isReleased: () => this._released || this._releasePromise !== null,
      extend: async (ttl) => {
        const result = await this.lockManager.extend(this, ttl, options);
        if (result.success) {
          this._expiration = result.expiration;
          this._extensions++;
        }
        return result;
      },
      isTransientFailure: isTransientExtensionFailure,
      onError: (error) => {
        if (error instanceof LockExpiredError) {
          // Already a proper error type
        } else {
          // Convert to LockExtensionError
          error = new LockExtensionError(
            this.resources,
            this.identifier,
            this._expiration,
            { message: error.message },
          );
        }
      },
    });

    // Start auto-extension and get signal
    const signal = this.autoExtensionManager.start() as LockSignal;

    try {
      return await routine(signal);
    } finally {
      // Stop auto-extension
      await this.autoExtensionManager.stop();
      this.autoExtensionManager = undefined;

      // Release the lock
      await this.release(options).catch(() => {
        // Ignore release errors - lock will expire naturally
      });
    }
  }

  /**
   * Wait for lock to expire naturally
   */
  async waitForExpiration(): Promise<void> {
    if (this._released || this.isExpired) {
      return;
    }

    const waitTime = this.timeToExpiration;
    if (waitTime <= 0) {
      return;
    }

    return new Promise((resolve) => {
      setTimeout(resolve, waitTime);
    });
  }

  /**
   * Convert lock to JSON representation
   */
  toJSON(): Record<string, unknown> {
    return {
      resources: this.resources,
      identifier: this.identifier,
      expiration: this._expiration,
      acquisitionTime: this.acquisitionTime,
      extensions: this._extensions,
      released: this._released,
      duration: this.duration,
      timeToExpiration: this.timeToExpiration,
      isExpired: this.isExpired,
      isValid: this.isValid,
    };
  }

  /**
   * String representation of the lock
   */
  toString(): string {
    const status = this._released
      ? "released"
      : this.isExpired
        ? "expired"
        : "active";
    return `Lock(${this.identifier}, ${this.resources.join(",")}, ${status})`;
  }
}
