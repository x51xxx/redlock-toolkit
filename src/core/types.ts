/**
 * RedlockToolkit - Advanced Redis distributed locking library
 * Combines best practices from multiple locking approaches
 */

// ioredis is an optional peer. scripts/build-esm.mjs marks this import in the emitted .d.ts so the
// declarations still compile when only node-redis is installed (the ioredis types then degrade to `any`).
import type {
  Redis as IORedisClient,
  Cluster as IORedisCluster,
} from "ioredis";
import { Logger } from "./logger";

export type RedisClient = IORedisClient | IORedisCluster;

/**
 * A client accepted in `clients` / `pubSub.subscriberClients`: an ioredis client or cluster, or a node-redis
 * (v4–v6) standalone client, which is wrapped in a `NodeRedisAdapter`.
 */
export type RedisClientInput =
  | RedisClient
  | import("../adapters/node-redis").NodeRedisClientLike;

/**
 * What `getClients()` / `getClientForRead()` hand back for a configured client type: ioredis clients as they
 * are, node-redis clients as their `NodeRedisAdapter`. The node-redis test comes first so it still holds when
 * ioredis is not installed and `RedisClient` degrades to `any`. `any` clients map to either kind.
 *
 * Deliberately no special case for `any` (`0 extends 1 & T`): it makes TypeScript treat the toolkit's type
 * parameter as invariant, and an ioredis toolkit would no longer fit a bare `RedlockToolkit` annotation.
 */
export type ToolkitClient<T = RedisClient> =
  T extends import("../adapters/node-redis").NodeRedisClientLike
    ? import("../adapters/node-redis").NodeRedisAdapter
    : RedisClient;

/**
 * Lock configuration options
 */
export interface LockOptions {
  /** Time to live for the lock in milliseconds */
  ttl?: number;
  /** Maximum number of retry attempts */
  retryCount?: number;
  /** Base delay between retries in milliseconds */
  retryDelay?: number;
  /** Maximum jitter to add to retry delay */
  retryJitter?: number;
  /** Clock drift factor for Redlock algorithm */
  driftFactor?: number;
  /**
   * using(): extend when this many milliseconds are left before expiration (default 500). 0 disables
   * auto-extension. The timer fires at the larger of this and `autoExtendRatio × ttl`.
   */
  autoExtendThreshold?: number;
  /**
   * using(): extend when this share of the TTL is left (default 0.2, so after ~80% of the TTL). 0 keeps only
   * `autoExtendThreshold`, the 1.2.0 behaviour.
   */
  autoExtendRatio?: number;
  /** Custom lock identifier */
  identifier?: string;
  /**
   * Quick retries (5–25 ms apart) when simultaneous contenders split the votes and nobody holds a quorum.
   * They do not count toward retryCount. Default 2; 0 restores the 1.1.0 behaviour.
   */
  splitRetries?: number;
}

/**
 * Circuit breaker configuration
 */
export interface CircuitBreakerOptions {
  /** Number of failures before opening circuit */
  failureThreshold?: number;
  /** Reset timeout in milliseconds */
  resetTimeout?: number;
  /** Maximum number of probe operations allowed in flight while the circuit is half-open (min 1) */
  maxRetries?: number;
  /** Timeout for individual operations */
  operationTimeout?: number;
}

/**
 * Pub/Sub configuration for notification-based waiting
 */
export interface PubSubConfig {
  /** Enable pub/sub waiting for lock acquisition */
  enabled: boolean;
  /** User-provided subscriber clients (optional; will use client.duplicate() if not provided) */
  subscriberClients?: RedisClientInput[];
}

/**
 * RedlockToolkit configuration
 */
export interface RedlockToolkitConfig<
  TClient extends RedisClientInput = RedisClientInput,
> {
  /** Redis clients for distributed consensus: ioredis clients or clusters, or node-redis v4–v6 clients */
  clients: TClient[];
  /** Default lock options */
  defaultLockOptions?: Partial<LockOptions>;
  /** Circuit breaker configuration */
  circuitBreaker?: CircuitBreakerOptions;
  /** Enable metrics collection */
  enableMetrics?: boolean;
  /** Custom lock key prefix */
  keyPrefix?: string;
  /** Logger instance or boolean (true for console, false for silent) */
  logger?: Logger | boolean;
  /** Pub/Sub configuration for notification-based waiting */
  pubSub?: PubSubConfig;
}

/**
 * Lock execution statistics
 */
export interface LockStats {
  /** Total number of clients */
  totalClients: number;
  /** Required quorum size */
  quorumSize: number;
  /** Clients that voted for the operation */
  votesFor: Set<RedisClient>;
  /** Clients that voted against with their errors */
  votesAgainst: Map<RedisClient, Error>;
  /** Operation start time */
  startTime: number;
  /** Operation duration */
  duration?: number;
}

/**
 * Circuit breaker metrics
 */
export interface CircuitBreakerMetrics {
  /** Current state (closed, open, half-open) */
  state: "closed" | "open" | "half-open";
  /** Total number of operations */
  totalOperations: number;
  /** Number of successful operations */
  successfulOperations: number;
  /** Number of failed operations */
  failedOperations: number;
  /** Last failure time */
  lastFailureTime?: number;
  /** Time when circuit was last opened */
  lastOpenTime?: number;
}

/**
 * Lock metrics
 */
export interface LockMetrics {
  /** Total locks acquired */
  locksAcquired: number;
  /** Total locks released */
  locksReleased: number;
  /** Total lock extensions */
  lockExtensions: number;
  /** Failed lock attempts */
  failedAcquisitions: number;
  /** Average lock duration */
  averageLockDuration: number;
  /** Active locks count */
  activeLocks: number;
  /** Circuit breaker metrics */
  circuitBreaker: CircuitBreakerMetrics;
}

/**
 * Lock attempt result
 */
export type LockAttemptResult =
  | { success: true; value: number; client: RedisClient }
  | { success: false; error: Error; client: RedisClient };

/**
 * Lock execution result
 */
export interface LockExecutionResult {
  /** Array of attempt statistics */
  attempts: Promise<LockStats>[];
  /** Operation start time */
  startTime: number;
  /** Whether operation succeeded */
  success: boolean;
}

/**
 * Active lock information
 */
export interface ActiveLockInfo {
  /** Lock resources */
  resources: string[];
  /** Lock identifier */
  identifier: string;
  /** Expiration time */
  expiration: number;
  /** Acquisition time */
  acquisitionTime: number;
  /** Number of extensions */
  extensions: number;
}

/**
 * Lock release result
 */
export interface LockReleaseResult {
  /** Whether release was successful */
  success: boolean;
  /** Number of clients that released the lock */
  releasedCount: number;
  /** Total number of clients attempted */
  totalClients: number;
  /** Execution statistics */
  stats: Promise<LockStats>;
}

/**
 * Lock extension result
 */
export interface LockExtensionResult {
  /** Whether extension was successful */
  success: boolean;
  /** New expiration time */
  expiration: number;
  /** Execution statistics */
  stats: Promise<LockStats>;
}

/**
 * Auto-extending lock signal
 */
export interface LockSignal {
  /** Whether the lock has been aborted */
  readonly aborted: boolean;
  /** Error that caused abortion (if any) */
  readonly error?: Error;
  /** Current lock expiration time */
  readonly expiration: number;
  /** Add abort listener */
  addEventListener(type: "abort", listener: () => void): void;
  /** Remove abort listener */
  removeEventListener(type: "abort", listener: () => void): void;
}

/**
 * Optimistic locking options
 */
export interface OptimisticLockOptions extends LockOptions {
  /** Expected version for optimistic locking */
  expectedVersion?: number;
  /** Expected value for compare-and-swap */
  expectedValue?: unknown;
  /** Conflict resolution strategy */
  conflictResolution?: "fail" | "retry" | "fallback";
  /** Maximum retries for conflict resolution */
  maxRetries?: number;
}

/**
 * Optimistic lock result
 */
export interface OptimisticLockResult {
  /** Whether operation succeeded */
  success: boolean;
  /** Current version after operation */
  currentVersion?: number;
  /** Conflict detected */
  conflict?: boolean;
  /** Number of retries performed */
  retries?: number;
  /** Identifier written to Redis by the acquire script (needed to extend/release the lock) */
  identifier?: string;
}

/**
 * Hybrid locking strategy options
 */
export interface HybridLockOptions extends LockOptions, OptimisticLockOptions {
  /** Primary strategy: 'pessimistic' | 'optimistic' | 'adaptive' */
  primaryStrategy?: "pessimistic" | "optimistic" | "adaptive";
  /** Fallback strategy when primary fails */
  fallbackStrategy?: "pessimistic" | "optimistic";
  /** Concurrency threshold for adaptive switching */
  concurrencyThreshold?: number;
  /** Performance metrics window for adaptive decisions */
  metricsWindow?: number;
}

/**
 * Lock caching options
 */
export interface LockCacheOptions {
  /** Cache TTL in milliseconds */
  ttl?: number;
  /** Maximum cache size */
  maxSize?: number;
  /** Cache strategy: 'lru' | 'lfu' | 'ttl' */
  strategy?: "lru" | "lfu" | "ttl";
  /** Enable negative caching */
  negativeCaching?: boolean;
}

/**
 * Cached lock information
 */
export interface CachedLockInfo {
  /** Lock identifier */
  identifier: string;
  /** Expiration timestamp */
  expiration: number;
  /** Cache timestamp */
  cachedAt: number;
  /** Lock status */
  status: "acquired" | "expired" | "released";
}

/**
 * Interface that strategies use to interact with the toolkit.
 * Prevents strategies from depending on the concrete RedlockToolkit class
 * and accessing private members via bracket notation.
 */
/**
 * The toolkit as its strategies see it. `TClient` is what the public client accessors return; inside the
 * library every client, node-redis adapters included, offers the ioredis-shaped surface of `RedisClient`.
 */
export interface ILockToolkit<TClient = RedisClient> {
  /** Default lock options */
  readonly defaultOptions: Required<LockOptions>;
  /** Active locks map */
  readonly activeLocks: Map<string, import("./lock").Lock>;
  /** Metrics collector */
  readonly metrics: {
    recordLockAcquired(
      identifier: string,
      resources: string[],
      latencyMs: number,
      ttl?: number,
    ): void;
    recordAcquisitionFailed(
      resources: string[],
      error: Error,
      attempts: number,
      durationMs: number,
    ): void;
    recordRetry(identifier: string, attempt: number): void;
  };
  /** Cache manager */
  readonly cacheManager: {
    set(identifier: string, resources: string[], ttl: number): void;
  };
  /** Generate a prefixed lock key */
  generateLockKey(resource: string): string;
  /** Generate unique lock identifier */
  generateIdentifier(): string;
  /** Execute Lua script on a single client */
  executeScript(
    client: RedisClient,
    script: import("../utils/scripts").LuaScript,
    keys: string[],
    args: (string | number)[],
  ): Promise<unknown>;
  /** Execute operation across all clients with consensus */
  executeWithConsensus<T>(
    operation: (client: RedisClient) => Promise<T>,
    cleanupContext?: {
      keys: string[];
      identifier: string;
      script?: import("../utils/scripts").LuaScript;
      args?: (string | number)[];
      /** Clients proven to hold none of our tokens; the cleanup skips them. */
      skipClients?: ReadonlySet<RedisClient>;
    },
    options?: {
      evaluateResult?: (result: unknown) => boolean;
      successPolicy?: "quorum" | "any";
    },
  ): Promise<LockExecutionResult>;
  /** Extend a lock */
  extendLock(
    lock: import("./lock").Lock,
    ttl: number,
    options?: Partial<LockOptions>,
  ): Promise<LockExtensionResult>;
  /** Release a lock internally */
  releaseLockInternal(
    lock: import("./lock").Lock,
    options?: Partial<LockOptions>,
  ): Promise<LockReleaseResult>;
  /** Emit an event */
  emit(event: string, ...args: unknown[]): boolean;
  /** Acquire a lock (pessimistic) */
  acquire(
    resources: string | string[],
    options?: Partial<LockOptions>,
  ): Promise<import("./lock").Lock>;
  /** Acquire an optimistic lock */
  acquireOptimistic(
    resources: string | string[],
    options?: OptimisticLockOptions,
  ): Promise<OptimisticLockResult>;
  /** Create a Lock from an optimistic result */
  createLockFromOptimistic(
    resources: string | string[],
    result: OptimisticLockResult,
    options: HybridLockOptions,
  ): import("./lock").Lock;
  /** Pub/sub waiter (null if not enabled) */
  readonly pubSubWaiter: import("../pubsub/pubsub-waiter").PubSubWaiter | null;
  /** Get a single Redis client for non-consensus read operations */
  getClientForRead(): TClient;
  /** All Redis clients (nodes), in configuration order */
  getClients(): readonly TClient[];
  /** Stable node id (`host:port`) of a client */
  getClientId(client: RedisClient | TClient): string;
}

/**
 * Semaphore configuration options
 */
export interface SemaphoreOptions {
  /** Maximum number of concurrent permit holders */
  maxPermits: number;
  /**
   * How permits are counted across nodes.
   * - `counter` (default in 1.x): one ZSET per node. Exact on a single node; on several nodes up to
   *   ⌊N·K/(⌊N/2⌋+1)⌋ holders can be admitted.
   * - `slots`: K mutex slots, each acquired on a quorum. Never more than K holders (under the usual Redlock
   *   timing assumptions). Keys differ from `counter`, so all clients of one semaphore must use the same mode.
   */
  mode?: "counter" | "slots";
  /** Time to live for each permit in milliseconds */
  ttl?: number;
  /** Maximum number of retry attempts when semaphore is full */
  retryCount?: number;
  /** Base delay between retries in milliseconds */
  retryDelay?: number;
  /** Maximum jitter to add to retry delay */
  retryJitter?: number;
  /** Clock drift factor */
  driftFactor?: number;
  /** using(): extend when this many milliseconds are left (default 500); 0 disables auto-extension */
  autoExtendThreshold?: number;
  /** using(): extend when this share of the TTL is left (default 0.2); 0 keeps only `autoExtendThreshold` */
  autoExtendRatio?: number;
  /** Custom permit identifier */
  identifier?: string;
}

/**
 * Semaphore status
 */
export interface SemaphoreStatus {
  /** Resource name */
  resource: string;
  /** Number of active permits */
  activePermits: number;
  /** Maximum permits */
  maxPermits: number;
  /** Details of current holders */
  holders: Array<{ identifier: string; expiresAt: number }>;
}

/**
 * CountDownLatch options
 */
export interface CountDownLatchOptions {
  /** Number of events to count down from */
  count: number;
  /** Time to live for the latch in milliseconds (expires if not completed) */
  ttl?: number;
  /** Timeout for await in milliseconds */
  awaitTimeout?: number;
  /** Polling interval when waiting (if pub/sub not enabled) */
  pollInterval?: number;
}

/**
 * CountDownLatch status
 */
export interface CountDownLatchStatus {
  /** Whether the latch exists */
  exists: boolean;
  /** Current remaining count */
  remainingCount: number;
  /** Original target count */
  targetCount: number;
  /** Whether the latch has completed (count reached 0) */
  completed: boolean;
  /** Remaining TTL in milliseconds */
  ttl?: number;
}

/**
 * CountDown result
 */
export interface CountDownResult {
  /** Whether the countdown was successful */
  success: boolean;
  /** Remaining count after this countdown */
  remainingCount: number;
  /** Whether this countdown caused the latch to complete */
  justCompleted: boolean;
}

/**
 * Lock events
 */
export interface LockEvents {
  /** Lock acquired successfully */
  "lock:acquired": (resources: string[], identifier: string) => void;
  /** Lock released */
  "lock:released": (resources: string[], identifier: string) => void;
  /** Lock extended */
  "lock:extended": (
    resources: string[],
    identifier: string,
    newExpiration: number,
  ) => void;
  /** Lock acquisition failed */
  "lock:failed": (resources: string[], error: Error) => void;
  /** Lock expired */
  "lock:expired": (resources: string[], identifier: string) => void;
  /** Optimistic lock conflict detected */
  "lock:conflict": (
    resources: string[],
    expectedVersion: number,
    currentVersion: number,
  ) => void;
  /** Circuit breaker state changed */
  "circuit:stateChanged": (state: "closed" | "open" | "half-open") => void;
  /** General error */
  error: (error: Error) => void;
}
