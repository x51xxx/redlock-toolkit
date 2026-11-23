/**
 * RedlockToolkit Error Classes
 * Comprehensive error handling with detailed context
 */

import { createHash } from "crypto";
import { LockStats } from "./types";

/**
 * Base class for all RedlockToolkit errors
 */
export abstract class RedlockToolkitError extends Error {
  public readonly timestamp: number;
  public readonly context?: Record<string, unknown>;

  constructor(
    message: string,
    context?: Record<string, unknown>,
    options?: { cause?: unknown },
  ) {
    super(message, options);
    this.name = this.constructor.name;
    this.timestamp = Date.now();
    this.context = context;

    // Maintain proper stack trace
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, this.constructor);
    }
  }

  /**
   * Get error details as JSON
   */
  toJSON(): Record<string, unknown> {
    return {
      name: this.name,
      message: this.message,
      timestamp: this.timestamp,
      context: this.context,
      stack: this.stack,
    };
  }
}

/**
 * Thrown when unable to acquire lock due to consensus failure
 */
/** Outcome of one node in a consensus round. */
export interface NodeOutcome {
  /** Node id (`host:port`). */
  node: string;
  outcome: "acquired" | "busy" | "error";
  error?: Error;
}

/**
 * Why an acquisition round failed:
 * - `busy`: another owner holds the resource on enough nodes that we could not have won;
 * - `split`: simultaneous contenders split the votes; nobody holds a quorum, so a quick retry usually wins;
 * - `unavailable`: node errors/timeouts decided the round (infrastructure, not contention).
 */
export type AcquireFailureKind = "busy" | "split" | "unavailable";

export interface ConsensusErrorDetails {
  stats?: LockStats;
  kind?: AcquireFailureKind;
  nodes?: NodeOutcome[];
}

export class ConsensusError extends RedlockToolkitError {
  public readonly attempts: Promise<LockStats>[];
  public readonly requiredQuorum: number;
  public readonly achievedVotes: number;
  /** Synchronous copy of the failed round's stats (the same object `attempts[0]` resolves to). */
  public readonly stats?: LockStats;
  /** Why the round failed; set by the strategies for acquisition rounds. */
  public readonly kind?: AcquireFailureKind;
  /** Per-node outcomes of the failed round. */
  public readonly nodes?: NodeOutcome[];

  constructor(
    message: string,
    attempts: Promise<LockStats>[],
    requiredQuorum: number,
    achievedVotes: number,
    context?: Record<string, unknown>,
    details: ConsensusErrorDetails = {},
  ) {
    super(message, context);
    this.attempts = attempts;
    this.requiredQuorum = requiredQuorum;
    this.achievedVotes = achievedVotes;
    this.stats = details.stats;
    this.kind = details.kind;
    this.nodes = details.nodes;
  }
}

/**
 * Thrown when a resource is already locked.
 *
 * Two roles: inside a consensus round it is one node's vote against ("this node has the key taken"); at the
 * top level `acquire()` throws it when somebody else holds the resource (`kind: 'busy'`). A split vote is NOT a
 * ResourceLockedError (nobody holds the resource, so "skip, another worker has it" would be wrong): it surfaces
 * as ConsensusError with `kind: 'split'`. It extends ConsensusError, so code that catches ConsensusError keeps working.
 */
export class ResourceLockedError extends ConsensusError {
  public readonly resources: string[];
  public readonly currentHolder?: string;
  /** First 16 hex chars of sha1(holder token); compare with holderFingerprint(lock.identifier). */
  public readonly holderFingerprint?: string;

  constructor(
    resources: string[],
    currentHolder?: string,
    context?: Record<string, unknown>,
    round?: { stats: LockStats; nodes: NodeOutcome[] },
    holderFingerprint?: string,
  ) {
    const resourceList = resources.join(", ");
    const holderInfo = currentHolder ? ` (held by: ${currentHolder})` : "";
    // Round-level errors keep the 1.1.0 ConsensusError wording as a suffix, for callers that match on it.
    const quorumInfo = round
      ? ` (Failed to achieve quorum: ${round.stats.votesFor.size}/${round.stats.quorumSize} votes)`
      : "";
    const message = `Resources already locked: ${resourceList}${holderInfo}${quorumInfo}`;
    super(
      message,
      round ? [Promise.resolve(round.stats)] : [],
      round?.stats.quorumSize ?? 0,
      round?.stats.votesFor.size ?? 0,
      context,
      round ? { stats: round.stats, nodes: round.nodes, kind: "busy" } : {},
    );
    this.resources = resources;
    this.currentHolder = currentHolder;
    this.holderFingerprint = holderFingerprint;
  }
}

/**
 * Classify a failed acquisition round from its per-node votes. A node that answered "taken" votes with a
 * ResourceLockedError (or a SemaphoreFullError); any other error is infrastructure.
 */
export function classifyAcquireRound(stats: LockStats): AcquireFailureKind {
  let busy = 0;
  for (const err of stats.votesAgainst.values()) {
    if (err instanceof ResourceLockedError || err instanceof SemaphoreFullError)
      busy++;
  }
  const errors = stats.votesAgainst.size - busy;
  const acquired = stats.votesFor.size;
  if (busy === 0) return "unavailable";
  // Had the failing nodes answered "yes", could we have won? Then the outage decided the round.
  if (acquired + errors >= stats.quorumSize) return "unavailable";
  // It is a split only if every "taken" answer named its holder and no single holder covers a quorum: owners
  // scattered by simultaneous requests, nobody holds the resource. One owner on a quorum, or an answer without a
  // holder (1.1.0-era script, mocks, semaphores), means somebody really holds it.
  const holders = new Map<string, number>();
  for (const err of stats.votesAgainst.values()) {
    if (!(err instanceof ResourceLockedError) || !err.holderFingerprint)
      return "busy";
    holders.set(
      err.holderFingerprint,
      (holders.get(err.holderFingerprint) ?? 0) + 1,
    );
  }
  return [...holders.values()].some((n) => n >= stats.quorumSize)
    ? "busy"
    : "split";
}

/** Fingerprint of a lock token as reported by contended acquires (`ResourceLockedError.holderFingerprint`). */
export function holderFingerprint(identifier: string): string {
  return createHash("sha1").update(identifier).digest("hex").slice(0, 16);
}

/** The holder fingerprint reported by most nodes in a failed round, if the nodes reported one. */
export function dominantHolder(stats: LockStats): string | undefined {
  const holders = new Map<string, number>();
  for (const err of stats.votesAgainst.values()) {
    if (err instanceof ResourceLockedError && err.holderFingerprint) {
      holders.set(
        err.holderFingerprint,
        (holders.get(err.holderFingerprint) ?? 0) + 1,
      );
    }
  }
  let best: string | undefined;
  let bestCount = 0;
  for (const [holder, count] of holders) {
    if (count > bestCount) [best, bestCount] = [holder, count];
  }
  return best;
}

/** True when an acquisition failed because the resource is contended, with or without retries. */
export function isResourceLocked(error: unknown): boolean {
  if (error instanceof ResourceLockedError) return true;
  return (
    error instanceof LockTimeoutError &&
    error.cause instanceof ResourceLockedError
  );
}

/**
 * Thrown when lock acquisition times out
 */
export class LockTimeoutError extends RedlockToolkitError {
  public readonly timeoutMs: number;
  public readonly attemptsCount: number;
  /** Why the last attempt failed (`busy`, `split` or `unavailable`); the error itself is in `cause`. */
  public readonly lastFailure?: AcquireFailureKind;

  constructor(
    timeoutMs: number,
    attemptsCount: number,
    context?: Record<string, unknown>,
    lastError?: Error,
  ) {
    super(
      `Lock acquisition timed out after ${timeoutMs}ms (${attemptsCount} attempts)` +
        (lastError ? `: ${lastError.message}` : ""),
      context,
      lastError ? { cause: lastError } : undefined,
    );
    this.timeoutMs = timeoutMs;
    this.attemptsCount = attemptsCount;
    this.lastFailure =
      lastError instanceof ConsensusError ? lastError.kind : undefined;
  }
}

/**
 * Thrown when trying to operate on an expired lock
 */
export class LockExpiredError extends RedlockToolkitError {
  public readonly expiration: number;
  public readonly currentTime: number;

  constructor(expiration: number, context?: Record<string, unknown>) {
    const currentTime = Date.now();
    super(
      `Lock expired at ${new Date(expiration).toISOString()} (current: ${new Date(currentTime).toISOString()})`,
      context,
    );
    this.expiration = expiration;
    this.currentTime = currentTime;
  }
}

/**
 * Thrown when lock release fails
 */
export class LockReleaseError extends RedlockToolkitError {
  public readonly resources: string[];
  public readonly identifier: string;
  public readonly releasedCount: number;
  public readonly totalClients: number;

  constructor(
    resources: string[],
    identifier: string,
    releasedCount: number,
    totalClients: number,
    context?: Record<string, unknown>,
  ) {
    super(
      `Failed to release lock on ${resources.join(", ")} (released: ${releasedCount}/${totalClients})`,
      context,
    );
    this.resources = resources;
    this.identifier = identifier;
    this.releasedCount = releasedCount;
    this.totalClients = totalClients;
  }
}

/**
 * Thrown when lock extension fails
 */
export class LockExtensionError extends RedlockToolkitError {
  public readonly resources: string[];
  public readonly identifier: string;
  public readonly currentExpiration: number;

  constructor(
    resources: string[],
    identifier: string,
    currentExpiration: number,
    context?: Record<string, unknown>,
  ) {
    super(`Failed to extend lock on ${resources.join(", ")}`, context);
    this.resources = resources;
    this.identifier = identifier;
    this.currentExpiration = currentExpiration;
  }
}

/**
 * Thrown when circuit breaker is open
 */
export class CircuitBreakerOpenError extends RedlockToolkitError {
  public readonly lastFailureTime: number;
  public readonly failureCount: number;

  constructor(
    lastFailureTime: number,
    failureCount: number,
    context?: Record<string, unknown>,
  ) {
    super(
      `Circuit breaker is open (last failure: ${new Date(lastFailureTime).toISOString()}, failures: ${failureCount})`,
      context,
    );
    this.lastFailureTime = lastFailureTime;
    this.failureCount = failureCount;
  }
}

/**
 * Thrown when Redis operation fails
 */
export class RedisOperationError extends RedlockToolkitError {
  public readonly operation: string;
  public readonly client: string;
  public readonly originalError: Error;

  constructor(
    operation: string,
    client: string,
    originalError: Error,
    context?: Record<string, unknown>,
  ) {
    super(
      `Redis operation '${operation}' failed on client ${client}: ${originalError.message}`,
      context,
    );
    this.operation = operation;
    this.client = client;
    this.originalError = originalError;
  }
}

/**
 * Thrown when configuration is invalid
 */
export class ConfigurationError extends RedlockToolkitError {
  public readonly parameter: string;
  public readonly value: unknown;

  constructor(
    parameter: string,
    value: unknown,
    reason: string,
    context?: Record<string, unknown>,
  ) {
    super(
      `Invalid configuration for '${parameter}': ${reason} (value: ${JSON.stringify(value)})`,
      context,
    );
    this.parameter = parameter;
    this.value = value;
  }
}

/**
 * Thrown when lock validation fails
 */
export class LockValidationError extends RedlockToolkitError {
  public readonly validationType: string;
  public readonly expected: unknown;
  public readonly actual: unknown;

  constructor(
    validationType: string,
    expected: unknown,
    actual: unknown,
    context?: Record<string, unknown>,
  ) {
    super(
      `Lock validation failed for '${validationType}': expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`,
      context,
    );
    this.validationType = validationType;
    this.expected = expected;
    this.actual = actual;
  }
}

/**
 * Thrown when optimistic locking detects a conflict
 */
export class OptimisticLockConflictError extends RedlockToolkitError {
  public readonly resources: string[];
  public readonly expectedVersion: number;
  public readonly currentVersion: number;
  public readonly conflictType: "version" | "value" | "locked";

  constructor(
    resources: string[],
    expectedVersion: number,
    currentVersion: number,
    conflictType: "version" | "value" | "locked",
    context?: Record<string, unknown>,
  ) {
    const resourceList = resources.join(", ");
    super(
      `Optimistic lock conflict on ${resourceList}: expected version ${expectedVersion}, got ${currentVersion} (${conflictType})`,
      context,
    );
    this.resources = resources;
    this.expectedVersion = expectedVersion;
    this.currentVersion = currentVersion;
    this.conflictType = conflictType;
  }
}

/**
 * Thrown when hybrid locking strategy fails
 */
export class HybridLockError extends RedlockToolkitError {
  public readonly primaryStrategy: string;
  public readonly fallbackStrategy: string;
  public readonly primaryError: Error;
  public readonly fallbackError?: Error;

  constructor(
    primaryStrategy: string,
    fallbackStrategy: string,
    primaryError: Error,
    fallbackError?: Error,
    context?: Record<string, unknown>,
  ) {
    const message = fallbackError
      ? `Hybrid locking failed: ${primaryStrategy} (${primaryError.message}) and ${fallbackStrategy} (${fallbackError.message})`
      : `Hybrid locking failed: ${primaryStrategy} (${primaryError.message}), fallback ${fallbackStrategy} not attempted`;

    super(message, context);
    this.primaryStrategy = primaryStrategy;
    this.fallbackStrategy = fallbackStrategy;
    this.primaryError = primaryError;
    this.fallbackError = fallbackError;
  }
}

/**
 * Thrown when semaphore is at capacity
 */
export class SemaphoreFullError extends RedlockToolkitError {
  public readonly resource: string;
  public readonly activePermits: number;
  public readonly maxPermits: number;

  constructor(
    resource: string,
    activePermits: number,
    maxPermits: number,
    context?: Record<string, unknown>,
  ) {
    super(
      `Semaphore full for ${resource}: ${activePermits}/${maxPermits} permits in use`,
      context,
    );
    this.resource = resource;
    this.activePermits = activePermits;
    this.maxPermits = maxPermits;
  }
}

/**
 * Thrown when permit extension fails
 */
export class PermitExtensionError extends RedlockToolkitError {
  public readonly resource: string;
  public readonly identifier: string;

  constructor(
    resource: string,
    identifier: string,
    context?: Record<string, unknown>,
  ) {
    const reason = context?.reason ? `: ${context.reason}` : "";
    super(`Failed to extend semaphore permit on ${resource}${reason}`, context);
    this.resource = resource;
    this.identifier = identifier;
  }
}

/**
 * Thrown when CountDownLatch doesn't exist or has expired
 */
export class LatchNotFoundError extends RedlockToolkitError {
  public readonly latchName: string;

  constructor(name: string, context?: Record<string, unknown>) {
    super(`CountDownLatch '${name}' not found or expired`, context);
    this.latchName = name;
  }
}

/**
 * Thrown when CountDownLatch already exists
 */
export class LatchExistsError extends RedlockToolkitError {
  public readonly latchName: string;

  constructor(name: string, context?: Record<string, unknown>) {
    super(`CountDownLatch '${name}' already exists`, context);
    this.latchName = name;
  }
}

/**
 * Thrown when awaiting CountDownLatch times out
 */
export class LatchTimeoutError extends RedlockToolkitError {
  public readonly latchName: string;
  public readonly remainingCount: number;
  public readonly timeoutMs: number;

  constructor(
    name: string,
    remainingCount: number,
    timeoutMs: number,
    context?: Record<string, unknown>,
  ) {
    super(
      `CountDownLatch '${name}' timed out with ${remainingCount} remaining (timeout: ${timeoutMs}ms)`,
      context,
    );
    this.latchName = name;
    this.remainingCount = remainingCount;
    this.timeoutMs = timeoutMs;
  }
}

/**
 * Utility function to determine if an error is retryable
 */
export function isRetryableError(error: Error): boolean {
  // Circuit breaker open - not retryable until circuit resets
  if (error instanceof CircuitBreakerOpenError) {
    return false;
  }

  // Configuration errors - not retryable
  if (error instanceof ConfigurationError) {
    return false;
  }

  // Lock validation errors - not retryable
  if (error instanceof LockValidationError) {
    return false;
  }

  // Hybrid lock errors - depends on the underlying errors
  if (error instanceof HybridLockError) {
    // Retry if either primary or fallback error is retryable
    return (
      isRetryableError(error.primaryError) ||
      (error.fallbackError ? isRetryableError(error.fallbackError) : false)
    );
  }

  // Semaphore full - retryable with backoff
  if (error instanceof SemaphoreFullError) {
    return true;
  }

  // Optimistic lock conflicts - not retryable (version won't change by retrying)
  if (error instanceof OptimisticLockConflictError) {
    return false;
  }

  // Permit extension errors - not retryable
  if (error instanceof PermitExtensionError) {
    return false;
  }

  // Latch errors - not retryable
  if (
    error instanceof LatchNotFoundError ||
    error instanceof LatchExistsError ||
    error instanceof LatchTimeoutError
  ) {
    return false;
  }

  // Resource locked - retryable with backoff
  if (error instanceof ResourceLockedError) {
    return true;
  }

  // Consensus errors - retryable
  if (error instanceof ConsensusError) {
    return true;
  }

  // Redis operation errors - might be retryable
  if (error instanceof RedisOperationError) {
    // Network errors are typically retryable
    return (
      error.originalError.message.includes("connect") ||
      error.originalError.message.includes("timeout") ||
      error.originalError.message.includes("network")
    );
  }

  // Other errors - generally retryable
  return true;
}

/**
 * Utility function to get retry delay based on error type
 */
export function getRetryDelay(
  error: Error,
  baseDelay: number,
  jitter: number,
): number {
  let multiplier = 1;

  if (error instanceof SemaphoreFullError) {
    // Moderate delay for full semaphore
    multiplier = 1.5;
  } else if (error instanceof ResourceLockedError) {
    // Longer delay for resource conflicts. (In 1.1.0 a contended round surfaced as ConsensusError, x1.5.)
    multiplier = 2;
  } else if (error instanceof ConsensusError) {
    // Moderate delay for consensus failures
    multiplier = 1.5;
  } else if (error instanceof OptimisticLockConflictError) {
    // Shorter delay for optimistic conflicts (they resolve quickly)
    multiplier = 0.5;
  } else if (error instanceof HybridLockError) {
    // Use the delay from the primary error
    return getRetryDelay(error.primaryError, baseDelay, jitter);
  }

  const delay = baseDelay * multiplier;
  // Apply jitter as ±jitter amount around the calculated delay
  const jitterAmount = (Math.random() - 0.5) * 2 * jitter;

  // Ensure delay is never negative
  return Math.max(1, Math.floor(delay + jitterAmount));
}
