/**
 * AutoExtensionManager - Unified auto-extension logic for locks
 * Eliminates duplication between Lock and InternalRedlockLock classes
 */

import { EventEmitter } from "events";
import { LockExpiredError } from "../core/errors";

export interface AutoExtensionConfig {
  /** Time-to-live for the lock in milliseconds */
  ttl: number;
  /** Threshold in milliseconds before expiration to trigger extension */
  autoExtendThreshold: number;
  /** Current expiration timestamp */
  expiration: number;
  /** Whether the lock is still valid */
  isValid: () => boolean;
  /**
   * Whether the owner released the lock on purpose. A released lock is not a
   * lost lock: the manager stays quiet instead of aborting the signal.
   */
  isReleased?: () => boolean;
  /** Function to extend the lock */
  extend: (ttl: number) => Promise<{ success: boolean; expiration: number }>;
  /** Optional error handler */
  onError?: (error: Error) => void;
}

export interface AutoExtensionSignal extends EventEmitter {
  aborted: boolean;
  error?: Error;
  expiration: number;
  abort(error?: Error): void;
  addEventListener(type: "abort", listener: () => void): void;
  removeEventListener(type: "abort", listener: () => void): void;
}

class AutoExtensionSignalImpl
  extends EventEmitter
  implements AutoExtensionSignal
{
  private _aborted = false;
  private _error?: Error;

  constructor(public readonly expiration: number) {
    super();
  }

  get aborted(): boolean {
    return this._aborted;
  }

  get error(): Error | undefined {
    return this._error;
  }

  abort(error?: Error): void {
    if (this._aborted) return;

    this._aborted = true;
    this._error = error;
    this.emit("abort");
  }

  addEventListener(type: "abort", listener: () => void): void {
    this.on(type, listener);
  }

  removeEventListener(type: "abort", listener: () => void): void {
    this.off(type, listener);
  }
}

/**
 * Manages automatic lock extension with configurable thresholds
 */
export class AutoExtensionManager {
  private extensionTimer?: NodeJS.Timeout;
  private expiryTimer?: NodeJS.Timeout;
  private extensionPromise?: Promise<void>;
  private signal?: AutoExtensionSignal;
  private _expiration: number;
  private _extensions = 0;
  private _stopped = false;

  constructor(private config: AutoExtensionConfig) {
    this._expiration = config.expiration;
  }

  /**
   * Get current expiration timestamp
   */
  get expiration(): number {
    return this._expiration;
  }

  /**
   * Get number of successful extensions
   */
  get extensions(): number {
    return this._extensions;
  }

  /**
   * Get time until expiration in milliseconds
   */
  get timeToExpiration(): number {
    return Math.max(0, this._expiration - Date.now());
  }

  /**
   * Start auto-extension cycle
   */
  start(): AutoExtensionSignal {
    if (this.signal) {
      throw new Error("Auto-extension already started");
    }

    this._stopped = false;
    this.signal = new AutoExtensionSignalImpl(this._expiration);

    if (this.config.autoExtendThreshold > 0) {
      this.scheduleNextExtension();
    }
    // Armed regardless of the threshold: the signal must report a lost lock
    // even when auto-extension is off or an extension request is still in
    // flight when the validity window closes.
    this.armExpiryWatchdog();

    return this.signal;
  }

  /**
   * Stop auto-extension cycle
   */
  async stop(): Promise<void> {
    this._stopped = true;

    // Clear any scheduled timer
    if (this.extensionTimer) {
      clearTimeout(this.extensionTimer);
      this.extensionTimer = undefined;
    }
    if (this.expiryTimer) {
      clearTimeout(this.expiryTimer);
      this.expiryTimer = undefined;
    }

    // Wait for any ongoing extension to complete.
    // Loop handles the edge case where a new extension promise is set
    // between our check and the await yielding.
    while (this.extensionPromise) {
      const current = this.extensionPromise;
      await current.catch(() => {
        // Ignore extension errors during cleanup
      });
      // If the promise reference hasn't changed, we're done
      if (this.extensionPromise === current) {
        this.extensionPromise = undefined;
        break;
      }
    }

    // Clear signal
    this.signal = undefined;
  }

  /**
   * Schedule the next extension check
   */
  private scheduleNextExtension(): void {
    if (this._stopped) return;

    const timeUntilExtension =
      this.timeToExpiration - this.config.autoExtendThreshold;
    const delay = Math.max(0, timeUntilExtension);

    this.extensionTimer = setTimeout(() => {
      this.extensionTimer = undefined;
      // Do NOT bail out on `!isValid()` here: a timer that fires late (event
      // loop stall, GC pause, CPU starvation) finds the lock already expired,
      // and returning silently left the routine believing it still held it.
      // performExtension() tells "expired" (abort) from "released" (quiet).
      if (this._stopped) {
        return;
      }
      this.extensionPromise = this.performExtension();
    }, delay);
  }

  /**
   * Abort the signal once the validity window has closed without a
   * successful extension. Re-arms itself when the expiration moved forward.
   */
  private armExpiryWatchdog(): void {
    if (this.expiryTimer) {
      clearTimeout(this.expiryTimer);
      this.expiryTimer = undefined;
    }
    if (this._stopped) return;

    this.expiryTimer = setTimeout(() => {
      this.expiryTimer = undefined;
      if (this._stopped || !this.signal || this.signal.aborted) return;
      if (this.config.isReleased?.()) return;
      if (this.timeToExpiration > 0) {
        this.armExpiryWatchdog();
        return;
      }
      this.abortExpired();
    }, this.timeToExpiration);
  }

  /** Abort the signal with a LockExpiredError (lock lost, not released). */
  private abortExpired(): void {
    if (!this.signal || this.signal.aborted) return;
    const error = new LockExpiredError(this._expiration, {
      reason: "lock validity window closed before a successful extension",
      extensions: this._extensions,
    });
    this.signal.abort(error);
    this.config.onError?.(error);
  }

  /**
   * Perform lock extension
   */
  private async performExtension(): Promise<void> {
    try {
      // Check if extension is still needed
      if (this._stopped || !this.signal || this.signal.aborted) {
        return;
      }

      // Released on purpose by the owner: nothing was lost, nothing to extend.
      if (this.config.isReleased?.()) {
        return;
      }

      // Expired (by our clock or the lock's own): the lock may already belong
      // to someone else, so the routine has to be told.
      if (this.timeToExpiration <= 0 || !this.config.isValid()) {
        this.abortExpired();
        return;
      }

      // Attempt to extend the lock
      const result = await this.config.extend(this.config.ttl);

      // Re-check stopped state after async operation
      if (this._stopped) {
        return;
      }

      if (!result.success) {
        const error = new Error("Failed to extend lock");
        this.signal.abort(error);
        this.config.onError?.(error);
        return;
      }

      // Update expiration and increment counter
      this._expiration = result.expiration;
      this._extensions++;
      this.armExpiryWatchdog();

      // Schedule next extension if still valid and not stopped
      if (
        !this._stopped &&
        this.signal &&
        !this.signal.aborted &&
        this.config.isValid()
      ) {
        this.scheduleNextExtension();
      }
    } catch (error) {
      const err = error as Error;
      this.signal?.abort(err);
      this.config.onError?.(err);
    } finally {
      this.extensionPromise = undefined;
    }
  }

  /**
   * Update expiration (for manual extensions)
   */
  updateExpiration(expiration: number): void {
    this._expiration = expiration;
    this._extensions++;
    if (this.signal && !this._stopped) {
      this.armExpiryWatchdog();
    }
  }
}
