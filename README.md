# redlock-toolkit

Advanced Redis distributed locking library for Node.js/TypeScript. Implements the Redlock algorithm with distributed semaphores, countdown latches, circuit breaker, automatic lock extension, optimistic locking, and Prometheus-compatible metrics.

Want to see where it fits in practice? The [use cases on trishchuk.com](https://trishchuk.com/projects/redlock-toolkit/) walk through working systems: ticket sales, leases for an AI agent fleet, soft and hard concurrency limits, a waiting room, and fan-in with a countdown latch.

## Features

- **Distributed Mutex** — Redlock-algorithm based locking with quorum consensus
- **Distributed Semaphore** — N-permit concurrent access control backed by Redis ZSET
- **CountDownLatch** — Wait for N distributed events before proceeding
- **Pub/Sub Waiting** — Optional instant lock-release notifications (vs polling)
- **Circuit Breaker** — Fault tolerance against Redis failures
- **Automatic Lock Extension** — Prevents premature expiration of long-running operations
- **Optimistic Locking** — Version-based conflict detection for high-read/low-write workloads
- **Hybrid Strategies** — Combine pessimistic and optimistic approaches
- **Metrics & Prometheus Export** — Built-in performance tracking
- **TypeScript** — Full type definitions with IntelliSense support

## Installation

```bash
npm install @trishchuk/redlock-toolkit
# or
pnpm add @trishchuk/redlock-toolkit
```

**Requirements:** Node.js >= 18, Redis 3.2+ or Valkey, and one client: ioredis 4.x/5.x or node-redis (`redis`) 4.x/5.x/6.x. Both are optional peer dependencies; install the one you use.

### ioredis or node-redis

Pass either kind of client in `clients` (and `pubSub.subscriberClients`). ioredis clients are used as they are. A node-redis client is wrapped in a `NodeRedisAdapter`, which sends the toolkit's commands through `sendCommand()`:

```typescript
import RedlockToolkit from '@trishchuk/redlock-toolkit';
import { createClient } from 'redis';

const client = createClient({ url: 'redis://localhost:6379' });
await client.connect(); // pass connected clients

const toolkit = new RedlockToolkit({ clients: [client] });
await toolkit.using('orders:42', async (signal) => {
  // critical section
});
await toolkit.shutdown(); // closes the connections the adapter opened; your client stays open
```

- Pub/Sub waiting and latches run on a dedicated connection the adapter duplicates and opens on first use; `shutdown()` closes it and never touches your client.
- `getClients()` / `getClientForRead()` return the adapters for node-redis clients (the original is on `adapter.client`), and their types say so: `RedlockToolkit` is generic over the client type it was built with, so `getClients()[0]` is a `NodeRedisAdapter` for node-redis and stays the ioredis type for ioredis. A bare `RedlockToolkit` annotation still means an ioredis toolkit; use `RedlockToolkit<RedisClientInput>` for one that may hold either.
- node-redis cluster clients (`createCluster()`) are rejected with `ConfigurationError`; use standalone clients, or an ioredis `Cluster` with hash-tagged resource names.
- Replies are read as RESP2, the node-redis default.

Tested against real Redis with node-redis 4.7, 5.12 and 6.4: `tests/real-redis.test.ts` and `tests/real-redis-semaphore-latch.test.ts` (67 tests) with `REDLOCK_TEST_CLIENT=redis4|redis5|redis`, plus `tests/node-redis-adapter.test.ts` and the node-redis cases in `tests/ported/`.

### Redis and Valkey

The toolkit runs on [Valkey](https://valkey.io/) unchanged: connect an ioredis client to a Valkey server and pass it in `clients`. Redis and Valkey nodes can share one Redlock set (tested with two Valkey nodes and one Redis node).

| Server | Tested versions | Notes |
|--------|-----------------|-------|
| Redis  | requires 3.2+; 8.10 tested | |
| Valkey | 8.1, 9.2 | Real-server suites on one node; example systems on three Valkey 9.2 nodes. Valkey 7.2, Valkey Cluster and the iovalkey client are not tested; Valkey GLIDE is not supported (ioredis or node-redis only). |

See [Valkey](docs/valkey.md) for the test results, how to run the suites against Valkey, and server settings.

## Quick Start

```typescript
import RedlockToolkit from '@trishchuk/redlock-toolkit';
import Redis from 'ioredis';

// Use 3+ independent Redis instances for fault tolerance
const clients = [
  new Redis({ host: 'redis1.example.com', port: 6379 }),
  new Redis({ host: 'redis2.example.com', port: 6379 }),
  new Redis({ host: 'redis3.example.com', port: 6379 }),
];

const redlock = new RedlockToolkit({
  clients,
  defaultLockOptions: {
    ttl: 30000,
    retryCount: 3,
    retryDelay: 200,
    retryJitter: 100,
  },
});

// Manual acquire / release
const lock = await redlock.acquire('user:123');
try {
  await performCriticalWork();
} finally {
  await lock.release();
}

// Auto-managed lock with using() (recommended)
const result = await redlock.using(
  'payment:order:456',
  async (signal) => {
    if (signal.aborted) throw signal.error;
    return await processPayment();
    // Lock is automatically extended and released
  },
  { ttl: 60000, autoExtendThreshold: 5000 },
);
```

A lock prevents most duplicate work, but on its own it cannot guarantee that only one process acts at a time: a process pause or a failover can let a second client in. Read [Safety](docs/safety.md) before you rely on a lock for correctness.

## Distributed Semaphore

Allow up to N concurrent holders for the same resource.

```typescript
const permit = await redlock.acquireSemaphore('api-rate-limit', {
  maxPermits: 5,
  ttl: 30000,
  retryCount: 3,
  retryDelay: 200,
});

try {
  await callExternalApi();
} finally {
  await permit.release();
}
```

On several Redis nodes the default `counter` mode counts permits per node and can admit more than `maxPermits` holders. Pass `mode: 'slots'` for an exact limit across nodes: each permit is one of `maxPermits` mutex slots taken on a quorum.

## CountDownLatch

Synchronize N distributed processes.

```typescript
// Create a latch that waits for 3 events
const latch = await redlock.createCountDownLatch('migration-ready', {
  count: 3,
  ttl: 120000,
});

// Each worker counts down when ready (idempotent per eventId)
await latch.countDown('worker-db');
await latch.countDown('worker-cache');
await latch.countDown('worker-search');

// Waiter blocks until count reaches 0
const completed = await latch.await(60000);
```

## Optimistic Locking

Version-based conflict detection for high-read, low-write scenarios.

```typescript
const result = await redlock.acquireOptimistic('document:789', {
  expectedVersion: 5,
  conflictResolution: 'fail',
  ttl: 5000,
});

if (result.success) {
  await updateDocument(789);
  await redlock.updateOptimistic('document:789', result.currentVersion!, {
    ttl: 5000,
  });
}
```

## Circuit Breaker

Prevent cascading failures when Redis is unavailable.

```typescript
const redlock = new RedlockToolkit({
  clients,
  circuitBreaker: {
    failureThreshold: 5,
    resetTimeout: 60000,
    maxRetries: 3,
    operationTimeout: 5000,
  },
});

redlock.on('circuit:stateChanged', (newState) => {
  console.log(`Circuit breaker: ${newState}`); // 'closed' | 'open' | 'half-open'
});
```

## Metrics & Monitoring

```typescript
const redlock = new RedlockToolkit({
  clients,
  enableMetrics: true,
});

// Performance summary
const summary = redlock.getPerformanceSummary();
console.log(`Success rate: ${(summary.successRate * 100).toFixed(1)}%`);
console.log(`Avg acquire latency: ${summary.averageAcquisitionLatency.toFixed(2)}ms`);

// Prometheus export
const prometheusText = redlock.exportMetrics();
```

## Events

```typescript
redlock.on('lock:acquired', (resources, identifier) => { /* ... */ });
redlock.on('lock:released', (resources, identifier) => { /* ... */ });
redlock.on('lock:extended', (resources, identifier, timestamp) => { /* ... */ });
redlock.on('lock:failed', (resources, error) => { /* ... */ });
redlock.on('circuit:stateChanged', (newState) => { /* ... */ });
redlock.on('error', (error) => { /* ... */ });
```

## Configuration

```typescript
interface RedlockToolkitConfig {
  clients: RedisClient[];
  defaultLockOptions?: {
    ttl?: number;                    // Default: 30000 (30s)
    retryCount?: number;             // Default: 0 (no retries)
    retryDelay?: number;             // Default: 200ms
    retryJitter?: number;            // Default: 100ms
    driftFactor?: number;            // Default: 0.01 (1%)
    autoExtendThreshold?: number;    // Default: 500ms before expiration; 0 disables
    autoExtendRatio?: number;        // Default: 0.2 — extend when 20% of the TTL is left, if that is earlier
  };
  circuitBreaker?: CircuitBreakerOptions;
  pubSub?: { enabled: boolean; subscriberClients?: RedisClient[] };
  enableMetrics?: boolean;           // Default: true
  keyPrefix?: string;                // Default: 'neolock'
  logger?: Logger | boolean;
}
```

## Testing

### Unit tests without Redis

`@trishchuk/redlock-toolkit/testing` gives in-memory clients for testing code that uses the toolkit. They are built on [`ioredis-mock`](https://www.npmjs.com/package/ioredis-mock), an optional peer dependency (`npm i -D ioredis-mock`), which runs the toolkit's real Lua scripts:

```typescript
import RedlockToolkit from '@trishchuk/redlock-toolkit';
import { createMockClients } from '@trishchuk/redlock-toolkit/testing';

const toolkit = new RedlockToolkit({ clients: createMockClients(3) }); // three independent nodes
```

The helper fills what ioredis-mock lacks: `redis.sha1hex`, a per-node script cache (`SCRIPT LOAD` / `EXISTS` / `FLUSH`, `NOSCRIPT`), Lua 5.1 number semantics on its Lua 5.3 VM, and array replies built after construction. The library's own real-server suites for locks, auto-extension, optimistic locking, semaphores, latches, Pub/Sub waiting and exclusivity (71 tests) pass on it with `REDLOCK_TEST_CLIENT=mock`. It is a stand-in for unit tests, not a Redis: there is no network, latency or failover, and tests that inspect the server (`INFO`, `CLIENT LIST`) or need unreachable nodes do not apply. Run integration tests against a real Redis or Valkey.

### This repository

```bash
pnpm test               # Watch mode
pnpm run test:run       # Single run
pnpm run test:coverage  # Coverage report
```

The real-server suites connect to `localhost:6379` by default. Point them at a disposable Redis or Valkey with `REDLOCK_TEST_REDIS_HOST` / `REDLOCK_TEST_REDIS_PORT` (they run `FLUSHDB`), and point the example systems at already running nodes with `EXAMPLES_REDIS_PORTS=7101,7102,7103`. See [Valkey](docs/valkey.md#running-the-tests-against-valkey) for a Docker recipe.

## Examples

Quick tours of the API (need a Redis on `localhost:6379`; override with `REDIS_HOST` / `REDIS_PORT`):

```bash
pnpm tsx examples/simple-demo.ts         # acquire, using(), lock properties
pnpm tsx examples/basic-usage.ts         # multi-resource locks, auto-extension, retries
pnpm tsx examples/advanced-features.ts   # contention errors, metrics, admin ops, slots semaphore
```

### Example systems

[`examples/systems/`](examples/systems/) holds five complete systems with tests against three real Redis nodes and Postgres. Each one shows where the lock stops and the resource-side check takes over:

- **[ticketing](examples/systems/ticketing/)**: a short lock shields Postgres, which holds every invariant. No seat is sold twice.
- **[set-lease](examples/systems/set-lease/)**: a fleet of AI agents leases sets of packages; a merge queue fences stale work.
- **[concurrency-limits](examples/systems/concurrency-limits/)**: a semaphore for a soft budget, mutex slots for a hard limit.
- **[waiting-room](examples/systems/waiting-room/)**: a queue for a ticket sale, with the admission rate paced by the Redis clock.
- **[latch-fan-in](examples/systems/latch-fan-in/)**: a latch triggers the final step of a fan-in; the store and a reconciler keep it exactly-once.

```bash
pnpm run test:examples   # needs redis-server on PATH and Docker; starts and removes its own instances
```

See [Example Systems](docs/example-systems.md) for details.

## Documentation

- [Safety](docs/safety.md): what a lock guarantees, what it does not, and how to protect the data
- [Project Overview](docs/overview.md)
- [API Reference](docs/api-reference.md)
- [Advanced Usage](docs/advanced-usage.md)
- [Redlock Algorithm](docs/redlock-algorithm.md)
- [Troubleshooting](docs/troubleshooting.md)
- [AI Agent Guide](docs/ai-agent-guide.md)
- [Example Systems](docs/example-systems.md)
- [Valkey](docs/valkey.md)

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for details.

```bash
git clone https://github.com/x51xxx/redlock-toolkit.git
cd redlock-toolkit
pnpm install
pnpm test
pnpm run build
```

## License

MIT - see [LICENSE](LICENSE).

## Acknowledgments

- [Salvatore Sanfilippo](https://github.com/antirez) for the Redlock algorithm
- [Mike Marcacci](https://github.com/mike-marcacci) for the original node-redlock implementation
