# Valkey

[Valkey](https://valkey.io/) is the open-source fork of Redis 7.2.4. It speaks the same protocol, runs the same Lua scripts and supports the same Pub/Sub commands, so redlock-toolkit runs on it unchanged: point an ioredis client at a Valkey server and pass it in `clients`.

```typescript
import RedlockToolkit from '@trishchuk/redlock-toolkit';
import Redis from 'ioredis';

// ioredis connects to Valkey exactly as it connects to Redis
const toolkit = new RedlockToolkit({
  clients: [
    new Redis({ host: 'valkey-1', port: 6379 }),
    new Redis({ host: 'valkey-2', port: 6379 }),
    new Redis({ host: 'valkey-3', port: 6379 }),
  ],
});

await toolkit.using('orders:42', async (signal) => {
  // critical section
});
```

Redis and Valkey nodes can be mixed in one Redlock set: the example systems also pass on two Valkey 9.2 nodes plus one Redis 8.10 node.

## What has been tested

Runs on the 1.3.0 branch, default (non-cluster) server configuration. "Real-server set" is the six real-server suites below plus `tests/node-redis-adapter.test.ts`, `tests/semaphore-late-grant.test.ts` and `tests/ported/` (180 tests):

| Server  | Version | Client | Suites | Result |
|---------|---------|--------|--------|--------|
| Valkey  | 8.1.12  | ioredis 5 (node-redis 4–6 in the adapter tests) | Real-server set, one node | 180 / 180 passed |
| Valkey  | 9.2.0   | ioredis 5 (node-redis 4–6 in the adapter tests) | Real-server set, one node | 178 / 180 in the full run; the two failures (cross-process competition, audit R14 shutdown) passed 3 of 3 reruns |
| Valkey  | 9.2.0, 8.1.12 | node-redis 6 | `real-redis` and `real-redis-semaphore-latch` (`REDLOCK_TEST_CLIENT=redis`) | 67 / 67 passed on each |
| Valkey  | 9.2.0   | ioredis 5 | Example systems (`pnpm run test:examples`), three nodes + Postgres | 155 / 155 passed |

The machine was under heavy load during these runs; the same timing-sensitive tests occasionally fail on Redis under load too.

Measured earlier on the 1.2.0 code: the same real-server suites passed 123 / 123 on Valkey 9.2.0, Valkey 8.1.12 and Redis 8.10.2, and the example systems passed 155 / 155 on a mixed Redlock set of two Valkey 9.2 nodes and one Redis 8.10.2 node.

The real-server suites are `tests/real-redis.test.ts`, `tests/real-redis-semaphore-latch.test.ts`, `tests/audit-2026-11-regression.test.ts`, `tests/contention-and-slots.test.ts`, `tests/preload-breaker.test.ts` and `tests/redlock-compat-exclusivity.test.ts`. They cover the mutex, auto-extension and the lost-lock signal, the semaphore (counter and slots modes), the CountDownLatch, optimistic locking, Pub/Sub waiting, script preloading with the EVALSHA → EVAL fallback, and mutual exclusion of contended `acquire()` / `using()` calls, including the `acquireRedlock()` / `usingRedlock()` shims. Valkey's command statistics confirm the runs reached it, and the error counters matched the Redis baseline: 18 rejected `SCRIPT LOAD` and 12 failed `EVALSHA` calls on every server.

The example systems use three independent Valkey nodes for the Redlock quorum: ticketing, set leases, concurrency limits, the waiting room and the latch fan-in.

Not tested yet:

- **Valkey 7.2.** It is Redis 7.2.4 under a new name and should behave the same, but no run covers it.
- **Valkey Cluster.** The same rules apply as for Redis Cluster: every resource name needs a hash tag such as `{order:42}`, because the Lua scripts take several keys and derive `<key>:version` and `<key>:value`. See [Redis Cluster Considerations](./redlock-algorithm.md#redis-cluster-considerations).
- **Other clients.** ioredis and node-redis are supported. Valkey GLIDE has a different API and is not supported; iovalkey, an ioredis fork, is untested.

## Running the tests against Valkey

The test harness reads the server address from environment variables, so any disposable Valkey works. The suites run `FLUSHDB`: never point them at a server that holds data.

```bash
# One node for the real-server suites
docker run -d --rm --name rlt-valkey -p 127.0.0.1:6390:6379 valkey/valkey:9

REDLOCK_TEST_REDIS_PORT=6390 pnpm vitest run \
  tests/real-redis.test.ts tests/real-redis-semaphore-latch.test.ts \
  tests/audit-2026-11-regression.test.ts tests/contention-and-slots.test.ts \
  tests/preload-breaker.test.ts tests/redlock-compat-exclusivity.test.ts

docker stop rlt-valkey
```

```bash
# Three nodes for the example systems (Postgres is still started by the harness)
for p in 7101 7102 7103; do
  docker run -d --rm --name rlt-valkey-$p -p 127.0.0.1:$p:6379 valkey/valkey:9
done

EXAMPLES_REDIS_PORTS=7101,7102,7103 pnpm run test:examples

docker stop rlt-valkey-7101 rlt-valkey-7102 rlt-valkey-7103
```

`REDLOCK_TEST_REDIS_HOST` and `REDLOCK_TEST_REDIS_DB` are also available; see `tests/real-redis-setup.ts`.

## Server settings

The same advice applies as for Redis servers that hold locks:

- `maxmemory-policy noeviction`. Lock keys carry a TTL, so `volatile-*` policies can evict them under memory pressure.
- For Redlock nodes, AOF with `appendfsync always`, or keep a restarted node out of the set for longer than the longest lock TTL.
- Independent primaries for the Redlock set, not replicas of one another: replication is asynchronous, and a failover can lose a lock that was just written.

See [Redlock Algorithm](./redlock-algorithm.md) for what the quorum does and does not guarantee.
