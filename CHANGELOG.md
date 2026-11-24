# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `autoExtendRatio` lock and semaphore option (default `0.2`). `using()` now extends when `max(autoExtendThreshold, autoExtendRatio × ttl)` is left, so a 30 s lock is extended after ~24 s instead of 500 ms before it expires. The old margin left too little room for a slow node, a GC pause or a command timeout. `autoExtendRatio: 0` restores the 1.2.0 timing; `autoExtendThreshold: 0` still disables auto-extension. TTLs up to 2.5 s are unaffected with the default threshold.

### Deprecated

- The deep imports `@trishchuk/redlock-toolkit/algorithms/redlock` and `@trishchuk/redlock-toolkit/algorithms/optimistic-redlock`. They expose internal classes (`InternalRedlock`, `OptimisticRedlock`) that the public API does not need, and they will be removed in 2.0.0. They still work, but loading one emits a one-time `DeprecationWarning` with code `REDLOCK_TOOLKIT_DEEP_IMPORT`. The package root never warns. Use `RedlockToolkit` (`acquire()`, `using()`, `acquireOptimistic()`, `updateOptimistic()`).

### Fixed

- A lock whose quorum answered after its validity window (audit finding R9) now releases those grants on every node at once and retries while `retryCount` allows. Before, `acquire()` threw `LockTimeoutError` and left the keys to block other clients until their TTL. With no retries left it still throws `LockTimeoutError` with `context.reason: 'Lock would be expired due to clock drift'`, now without the leftover keys.
- Lock and permit validity is measured on the monotonic clock (`performance.now()`) and only anchored to `Date.now()` at the end, so a wall-clock step during acquisition or extension cannot stretch or shrink a lock's expiration. Applies to `acquire()`, `extend()`, semaphores and the internal Redlock used by optimistic locking.
- Counter-mode semaphore permits were dated from when the quorum's reply arrived, not from when the request was sent, so their `expiration` overstated validity by the length of the round. They are now dated from the send, like locks.
- Removed an empty `Stability verification sweeps` placeholder from the acquire path.

### Documentation

- Valkey support: the real-server suites pass on Valkey 8.1.12 and 9.2.0 (123/123, same as on Redis 8.10), and the example systems pass on three Valkey 9.2 nodes and on a mixed set of two Valkey nodes and one Redis node (155/155 each), all through ioredis with no code changes. New `docs/valkey.md` lists what was tested, what was not (Valkey 7.2, Valkey Cluster, the iovalkey client; Valkey GLIDE is not supported), how to run the suites against Valkey and the recommended server settings. The README, `docs/overview.md` and `CLAUDE.md` now name Valkey next to Redis.

## [1.2.0] - 2026-11-23

Typed contention errors, quick retries for split votes, an exact multi-node semaphore mode, and the R16 preload fix.

### Added

- `acquire()` on a resource somebody else holds now throws `ResourceLockedError` (audit finding R22), as the README and docs already promised. It extends `ConsensusError`, so existing `catch (e instanceof ConsensusError)` code keeps working, and its message keeps the 1.1.0 `Failed to achieve quorum: x/y votes` wording as a suffix.
- `ConsensusError` gains `kind` (`'busy'`, `'split'` or `'unavailable'`), `nodes` (per-node outcomes: `acquired` / `busy` / `error`) and `stats` (a synchronous copy of what `attempts[0]` resolves to). A split vote, where simultaneous contenders each won some nodes and nobody holds a quorum, surfaces as `ConsensusError` with `kind: 'split'`, not as `ResourceLockedError`.
- `ResourceLockedError.holderFingerprint`: the first 16 hex chars of sha1 of the holder's token, so callers can tell holders apart without seeing raw tokens. Compare with `holderFingerprint(lock.identifier)`.
- `LockTimeoutError` carries the last attempt's error as `cause` and its classification as `lastFailure`; the message appends the last error's message.
- Helpers `isResourceLocked(error)` (true for `ResourceLockedError`, or a `LockTimeoutError` caused by one), `holderFingerprint()`, `classifyAcquireRound()` and `dominantHolder()`.
- `splitRetries` lock option (default `2`): quick retries 5–25 ms apart for split rounds only. They do not count toward `retryCount`. Measured on three Redis nodes, they cut split rounds under contention from 15–55% to 0%. Set `0` to restore the 1.1.0 behaviour.
- Semaphore `mode: 'slots'` (opt-in): K mutex slots, each acquired on a quorum, so a multi-node semaphore never admits more than K holders (audit findings R4/R4b, R5). The default `counter` mode can admit up to ⌊N·K/(⌊N/2⌋+1)⌋ holders on several nodes. The two modes use different keys, so every client of one semaphore must use the same mode. `getSemaphoreStatus(resource, maxPermits, { mode })` reads either.
- `RedlockToolkit.getClients()` returns all Redis clients in configuration order.
- Example systems in `examples/systems/`: ticketing, set leases for an agent fleet, soft and hard concurrency limits, a waiting room, and latch fan-in. Each runs against three real Redis nodes and Postgres (`pnpm run test:examples`; needs `redis-server` and Docker). See `docs/example-systems.md`.

### Fixed

- Script preloading no longer goes through the circuit breaker (audit finding R16). The constructor sends one `SCRIPT LOAD` per Lua script to every client, and every script already falls back from EVALSHA to EVAL on NOSCRIPT, so the preload is only an optimisation. Through the breaker, loads that failed — Redis not yet connected — or merely did not settle within `operationTimeout` — an event loop busy for a moment after construction is enough, because the breaker's timers run before the socket replies are read — counted as consecutive failures, opened the breaker and refused every lock on a healthy Redis for `resetTimeout` (60 s by default). A failed load is still reported as an `error` event (`RedisOperationError`, operation `script_load`). Pinned by `tests/preload-breaker.test.ts` and the R16 regression test, now a plain test.
- A failed script preload emits `error` only when an `error` listener is attached. Without one, `EventEmitter` throws on `emit('error')`, which inside the preload's `catch` became an unhandled rejection.
- `tests/real-redis-semaphore-latch.test.ts` connects to the Redis configured by `REDLOCK_TEST_REDIS_*`, not a hardcoded `localhost:6379`. It checked one Redis for availability and could run `FLUSHDB` on another.

### Changed

- `CHANGELOG.md` is now included in the npm package.
- README links to the use cases on [trishchuk.com](https://trishchuk.com/projects/redlock-toolkit/).
- `examples/simple-demo.ts`, `basic-usage.ts` and `advanced-features.ts` read `REDIS_HOST` / `REDIS_PORT`. `advanced-features.ts` shows the 1.2.0 contention errors and the `slots` semaphore; its error-handling section printed nothing on 1.1.0, where a held resource threw a plain `ConsensusError`.
- API reference documents `splitRetries`, semaphore `mode`, the new error fields and the error helpers.
- Source files reformatted with Prettier; no behaviour change.
- Changelog: 0.9.2 and 0.10.0 are marked as never published to npm, and links that pointed at tags that do not exist now point at commits or at the npm versions.

## [1.1.0] - 2026-11-21

Fixes for the critical findings of the November 2026 audit (R1, R6, R14, R19), each pinned by a real-Redis regression test, plus a cheaper cleanup after contended acquire attempts and less per-call allocation in the consensus loop.

### Added

- Real-Redis regression suite `tests/audit-2026-11-regression.test.ts` (DBs 8–11, prefix-scoped cleanup without `FLUSHDB`, skipped when Redis is unavailable). Fixed findings are plain tests; open findings are pinned as `it.fails` around the correct behaviour, and `AUDIT_SHOW_KNOWN_BUGS=1` runs them as plain tests.
- `createRedisClient(db, options)` helper in `tests/real-redis-setup.ts`, honouring the `REDLOCK_TEST_REDIS_*` variables.
- Known-bug test R15b: a failed acquire whose lost acknowledgement opens the circuit breaker leaves our token on that node until TTL, because the breaker also rejects the cleanup (same root cause as R15; pinned with `it.fails`).
- Tests for consensus vote ordering, client attribution of out-of-order settlements, and circuit-breaker identity, options and event forwarding.

### Changed

- An explicit `identifier: ''` (or `undefined`) passed to `acquire()` now gets a generated identifier instead of being written to Redis as-is.
- Performance: after a failed quorum, the cleanup no longer sends the release script to nodes whose single-key acquire script answered `0` — that answer proves the key holds another owner's token and none of ours. Under contention this was most of the cleanup traffic: on 3 nodes with 16 contenders (retry 500 × 2 ± 2 ms) Redis round-trips per successful critical section fell from ~49 to ~31 (~29% fewer with 1 ms simulated latency) and full-source cleanup `EVAL`s from ~21.6 to 0. Client-side throughput did not improve: on loopback critical sections per second dropped ~6% with a lower median but higher p99 wait (failed attempts now retry sooner); with 1 ms latency it was unchanged. The gain is Redis load, not lock throughput. Nodes that acknowledged, errored or timed out — and every node of a multi-key lock — are still cleaned. `executeWithConsensus()` accepts the opt-in `skipClients` set for this.
- Performance: `ConsensusManager` tags each node operation once and races the pending settlements directly, instead of rebuilding an array and one wrapper promise per remaining operation for every vote; `CircuitBreakerManager.getBreaker()` does a single map lookup. Vote order, early quorum and draining on failure are unchanged. With in-process fake clients this cuts toolkit CPU per acquire/release by 8–15% (~0.4–1.3 µs); against real Redis the difference is within benchmark noise.
- The `using()` signal is backed by an expiry watchdog: it aborts with `LockExpiredError` as soon as the validity window closes without a confirmed extension — also when `autoExtendThreshold` is `0`, and when an extension succeeds only after the window has closed (the extension chain then stops). Releasing the lock inside the routine is not reported as a loss. `InternalRedlockLock.using()` aborts its `AbortController` the same way.

### Fixed

- **Critical**: `acquireHybrid()` with default options wrote the `defaultOptions` placeholder identifier `''` to Redis through the pessimistic path, so any two such calls held the same lock at once. `acquire()` now accepts only a non-empty string as a caller-supplied identifier; this closes the path the 1.0.0 empty-identifier fix missed.
- **Critical**: the sub-quorum rollback in `OptimisticRedlock.optimisticWrite()` ran on every node and deleted another client's committed first write on nodes that had rejected ours; `compareAndSwap()` likewise decremented another client's version. Rollback now targets only nodes that acknowledged the write, and the Lua guard also requires the stored value to still be ours. Nodes whose outcome is unknown (transport error) are left untouched, so a lost acknowledgement can still leave one minority node diverged.
- `using()` never reported a lost lock when the auto-extension timer fired after the validity window had closed (event-loop stall, GC pause): the timer returned silently and the signal stayed un-aborted while another client could already hold the lock.
- `shutdown()` threw `TypeError: Cannot read properties of undefined (reading 'catch')` with pub/sub enabled, because ioredis' `disconnect()` returns `void`; the rest of the shutdown sequence never ran.
- Flaky timing tests in `tests/performance.test.ts`. "Should fail fast when circuit is open" never opened the breaker (the shared test config sets `failureThreshold: 1000`) and timed six attempts plus retry back-off (~70–90 ms) against a 100 ms bound; it now opens a real breaker, asserts it is open, and asserts zero Redis calls while it stays open. Timing measurements use `performance.now()`, with outlier trimming / median instead of whole-millisecond `Date.now()` averages.

## [1.0.0] - 2026-06-12

Stabilization release driven by a full distributed-locking code audit (internal four-track review plus an external Codex review). Nine of ten critical findings are fixed, each pinned by regression tests.

### Added

- Backward-compatible Redlock-named shims: `acquireRedlock()` / `usingRedlock()`.
- `CacheManager.invalidate(resources)` — release now clears the cache entry instead of leaving a stale `acquired` record until TTL.
- `identifier` field on `OptimisticLockResult` — the token actually written to Redis by the acquire script.
- Runtime CROSSSLOT warning when a Redis Cluster client is detected (multi-key Lua scripts and derived `:version`/`:value` keys require hash-tagged resource names).
- Regression test suites for all audit findings (`tests/audit-2026-06-regression.test.ts`, `tests/audit-findings-repro.test.ts`, `tests/audit-fixes-regression.test.ts`).

### Changed

- **BREAKING**: `ioredis` is now a peer dependency only — install it explicitly alongside the toolkit.
- **BREAKING**: releasing a lock that has expired or been taken by another owner now returns `{ success: false, releasedCount: 0 }` instead of reporting success; `releasedCount` is the real number of confirming nodes, not `clients.length`.
- `CountDownLatch.countDown()` uses quorum consensus instead of `"any"` — a single node can no longer advance the latch while the majority diverges.
- Consensus failures are no longer fail-fast: in-flight node operations are drained before the error is reported, so cleanup runs after late side effects have landed.
- Consensus cleanup targets **all** clients, not only confirmed voters — covers writes that succeeded after the quorum decision or whose ack was lost.
- `Lock.release()` serializes concurrent calls via a shared promise: repeated release of your own lock is an idempotent success, distinct from the honest failure for a stolen lock.
- Circuit breaker trips on **consecutive** failures only (a success closes the window) and bounds concurrent half-open probes; the `maxRetries` option is now effective instead of being silently ignored.
- Optimistic acquire validates existing versions on **all** keys when `expectedVersion` is omitted, not just `KEYS[1]`.
- Documentation corrected: Redis Cluster is only safe with hash-tagged resource names; full hash-tag key layout is deliberately deferred as a breaking change.
- Tooling: project migrated from npm to pnpm (`packageManager` field, `pnpm-lock.yaml`, docs updated).

### Fixed

- **Critical**: a failed lock extension force-deleted the lock keys with an unconditional `DEL`, destroying a lock already acquired by another owner — extension failure now releases through the ownership-checked Lua script.
- **Critical**: hybrid `acquireHybrid({ primaryStrategy: 'optimistic' })` returned a `Lock` with a freshly generated identifier instead of the one written to Redis, so `extend()`/`release()` operated on the wrong token and the key survived until TTL.
- **Critical**: a failed-quorum acquire released only nodes with confirmed success, violating the Redlock specification — release is now attempted on every node, covering lost-ack partitions.
- **Critical**: sub-quorum optimistic writes left split-brain versions across nodes (minority at `N+1`, majority at `N`, no future CAS able to reach quorum) — minority nodes are now rolled back via a CAS-guarded script that never touches versions written by other clients.
- Empty-string TTL passed Lua's truthiness check (`""` is truthy in Lua), causing `PEXPIRE key ""` errors mid-script in optimistic write/CAS operations.
- Empty-string lock identifier (the `defaultOptions` placeholder) could reach Redis through the optimistic strategy in the hybrid path, making all such locks match each other's ownership checks.
- Parallel real-Redis test suites flushed each other's database mid-test; suites are now isolated by Redis database index.

## [0.10.0] - 2026-02-11

_Not published to npm: these changes were first released in 1.0.0._

### Added

- Distributed semaphore primitive (`acquireSemaphore`, `SemaphorePermit`).
- Distributed countdown latch primitive (`createCountDownLatch`, `CountDownLatch`).
- Pub/Sub-based waiting for lock acquisition and latch completion.
- `PubSubManager` and `PubSubWaiter` for notification-driven lock waiting.
- Lock caching layer (`CacheManager`) for performance optimization.
- `ILockToolkit` interface for strategy decoupling.
- Input validation for semaphore (`maxPermits`, `ttl`) and latch (`count`, `ttl`) options.

### Changed

- `executeWithConsensus` cleanup now accepts optional `script` and `args` in cleanup context, enabling correct per-strategy cleanup (e.g., semaphore release script instead of lock release script).
- Latch `create` operation uses quorum consensus (`successPolicy: "quorum"`) instead of `"any"` to prevent split-brain.
- Latch countdown Lua script uses `SISMEMBER`/`SADD` (O(1) idempotency check) instead of `LPOS`/`RPUSH` (O(n)).
- Latch `awaitLatch` verifies completion via `getStatus()` after receiving a pub/sub message instead of trusting the message blindly.
- Latch countdown captures `responseData` from the first successful consensus response only, preventing overwrite by later nodes.
- Semaphore expiration is computed from the timestamp after successful consensus, not before the retry loop.
- Semaphore `release()` returns actual `remainingCount` from the Lua script response instead of hardcoded `-1`.
- `acquireSemaphore()` wraps the returned permit's `release()` to clean up `activeSemaphores` map and publish a notification on the `notify:sem:*` channel.
- `PubSubManager.ensureInitialized()` uses a promise-based mutex to prevent concurrent duplicate subscriber creation.
- `PubSubManager.subscribe()` rolls back channel state on Redis SUBSCRIBE failure.
- `PubSubManager.subscribeSync()` cleans stale channel entries on async failure.
- Replaced silent `.catch(() => {})` with `.catch(err => logger.warn(...))` across `PubSubManager`, `RedlockToolkit` lock/semaphore release notifications, and shutdown paths.

### Fixed

- Semaphore permit leak on partial-consensus failure: cleanup now uses `SCRIPTS.semaphoreRelease` instead of the lock release script.
- `activeSemaphores` map entries never removed on individual permit release.
- Race condition in `PubSubManager.ensureInitialized()` where concurrent callers could create multiple subscriber connections.
- Stale channel listener map entries left behind when Redis SUBSCRIBE fails.
- Latch polling loop ignored the configured `pollInterval`, always using the default. Added `pollInterval` getter to `CountDownLatch`.

## [0.9.2] - 2025-09-08

_Not published to npm: these changes were first released in 1.0.0._

### Changed

- Refactored lock acquisition logic for improved stability and error handling.
- Unified public API under `RedlockToolkit`; internal `InternalRedlock` and `InternalRedlockLock` are no longer exported.
- Pessimistic, optimistic, and hybrid locking extracted into dedicated strategy classes.
- Consensus logic extracted into `ConsensusManager`.
- Auto-extension switched from `setInterval` to recursive `setTimeout` to prevent request accumulation.

### Fixed

- Lock extension and release error propagation improved with structured `LockExtensionError` context.

## [0.9.1] - 2025-09-08

### Added

- Automatic lock extension with `AbortSignal`-based cancellation.
- `Logger` interface and `LoggerFactory` for pluggable logging.
- `AutoExtensionManager` for managing extension lifecycle.

### Changed

- Enhanced `Lock.using()` with auto-extension support and configurable thresholds.

## [0.9.0] - 2025-09-07

### Added

- Initial implementation of the Redlock distributed locking algorithm.
- Pessimistic lock acquisition with configurable retry (count, delay, jitter).
- Optimistic locking with version-based conflict detection and compare-and-swap.
- Hybrid locking strategy with adaptive primary/fallback selection.
- Circuit breaker pattern (`CircuitBreakerManager`) with closed/open/half-open states.
- Comprehensive metrics collection (`MetricsCollector`) with Prometheus export.
- Atomic Lua scripts for acquire, extend, release, force-release, status, and cleanup.
- Clock drift compensation per the Redlock specification.
- Custom error hierarchy: `ResourceLockedError`, `ConsensusError`, `LockTimeoutError`, `LockExpiredError`, `LockExtensionError`, `CircuitBreakerOpenError`, `ConfigurationError`, `OptimisticLockConflictError`, `HybridLockError`.
- Event-driven lock lifecycle: `lock:acquired`, `lock:released`, `lock:extended`, `lock:failed`, `circuit:stateChanged`.
- Full TypeScript strict-mode support with complete type definitions.
- Test suite: unit, integration, edge-case, stress, consensus-failure, data-integrity, and metrics tests.

[Unreleased]: https://github.com/x51xxx/redlock-toolkit/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/x51xxx/redlock-toolkit/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/x51xxx/redlock-toolkit/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/x51xxx/redlock-toolkit/compare/644e4da5f41ca0f32ea5bc8876315c7078fe715a...v1.0.0
[0.10.0]: https://github.com/x51xxx/redlock-toolkit/commit/644e4da5f41ca0f32ea5bc8876315c7078fe715a
[0.9.2]: https://github.com/x51xxx/redlock-toolkit/commit/92652dab0ef7753ed52b267228522b054bb042e4
[0.9.1]: https://www.npmjs.com/package/@trishchuk/redlock-toolkit/v/0.9.1
[0.9.0]: https://www.npmjs.com/package/@trishchuk/redlock-toolkit/v/0.9.0
