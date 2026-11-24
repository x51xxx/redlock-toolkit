# Safety

What a lock from redlock-toolkit guarantees, what it does not, how fast a lost lock is noticed, and what to add when two holders at once would corrupt data. Read this before you rely on a lock for correctness.

## Summary

- A lock is a lease. It ends when its TTL runs out, whether or not your code has finished.
- The library cannot stop your code. If the process pauses or loses its connection, the lock can expire and another client can take it while your code keeps running. You find out afterwards: the `using()` signal is aborted, and `extend()` and `release()` fail.
- Use a lock to avoid duplicate work. If two holders at the same time would corrupt data, protect the data itself as well (see [Protect the resource](#protect-the-resource)).
- The library does not issue fencing tokens. The [example systems](./example-systems.md) show how to fence on the resource side.

## What a lock is

`acquire()` runs one Lua script per Redis node. The script checks every key of the request and writes all of them or none, with the lock's token and a TTL. The lock is granted when a quorum, `⌊N/2⌋ + 1` of the N configured nodes, accepted it. With one node the quorum is that node.

The lock is valid from when the request was sent, minus a clock-drift allowance (`driftFactor × ttl + 2 ms`, 1% + 2 ms by default). Elapsed time is measured on the monotonic clock, so a wall-clock step on the client does not stretch it. If the quorum's replies arrive after that window has closed, the grants are released on every node and the attempt is retried while `retryCount` allows, then `acquire()` throws `LockTimeoutError`.

`release()` and `extend()` compare the stored token with the lock's token inside a Lua script first, so a client can only release or extend its own lock.

## When two clients can hold the same lock

While the nodes keep the keys, only one client holds the lock. The keys can disappear early, or a second client can be granted the lock, when:

- **Your process pauses.** A garbage-collection pause, a suspended VM or container, or a blocked event loop can outlast the TTL. The key expires, another client takes the lock, and your code resumes without knowing.
- **A server's clock jumps.** Redis expires keys by its own wall clock. A forward jump on a node expires its keys early.
- **A failover happens.** Replication is asynchronous: a primary confirms the write before any replica has it. If it fails before the write reaches a replica, the promoted replica has no lock. This applies to Sentinel, Redis Cluster and managed services with replicas.
- **A node restarts without persistence**, or with `appendfsync everysec`, which can lose the last second of writes, or it restores an older snapshot.
- **Memory runs out.** Under any `maxmemory-policy` other than `noeviction`, the server can evict lock keys, because they carry a TTL. Some managed services default to a `volatile-*` policy.
- **The connection drops.** A client cut off from the servers keeps running until its next extension fails.

With several nodes, the Redlock quorum keeps the lock available while a minority of nodes is down, but it is not a consensus protocol. Its safety rests on assumptions the code cannot check:

- the nodes' clocks run at about the same rate and do not jump;
- process pauses and network delays stay well below the TTL;
- a node that restarts either keeps its data (AOF with `appendfsync always`) or stays out of service for longer than the longest TTL;
- the nodes are independent primaries, not replicas of one another.

The quorum is always a majority; it cannot be configured lower.

## When a lost lock is noticed

- **With `using()`**, the lock is extended while the routine runs. The extension fires when `max(autoExtendThreshold, autoExtendRatio × ttl)` is left: by default 500 ms or 20% of the TTL, whichever is earlier, so a 30 s lock is extended after about 24 s. An extension needs a quorum, like the acquisition.
- If an extension round fails only for transport reasons (nodes timed out, threw connection errors or have an open circuit breaker, and none said the token is gone), it is retried 50–500 ms apart. A retry starts only if, after its delay and a round as long as the one that just failed, more than `autoExtendThreshold` of validity would remain; otherwise the signal is aborted. That margin is the time your routine has to stop. A round that hangs on a silent node lasts up to `circuitBreaker.operationTimeout` (5 s by default) and shortens the margin by that much, so keep `autoExtendThreshold` above the command timeout if the margin matters.
- Otherwise the signal passed to the routine is aborted and `signal.error` says why: `LockExtensionError` when a node no longer holds the token or the extension failed for good, `LockExpiredError` when the validity window closed first.
- A watchdog aborts the signal when the validity window closes without a successful extension, even if the extension request is still in flight or the timer fired late after an event-loop stall. Releasing the lock on purpose inside the routine does not abort the signal.
- Before the extension runs, a lost lock goes unnoticed for up to `ttl − threshold`.
- `using()` does not stop your routine. Check `signal.aborted` in long-running work, or listen for `abort`, and stop when it fires.
- **With `acquire()` and `release()`**, nothing extends the lock. You learn that it was lost when `extend()` or `release()` fails.

## Semaphores and latches

- A semaphore in the default `counter` mode keeps a permit count on each node. With several nodes it can admit more than K holders: up to `⌊N·K / (⌊N/2⌋+1)⌋`. Use `mode: 'slots'` when the limit is hard; it takes one of K mutex slots on a quorum, so it never admits more than K. Every client of one semaphore must use the same mode.
- A CountDownLatch's `countDown(eventId)` is idempotent per event id; without one, every call counts. Pass an id when a worker may retry. `await()` is woken by Pub/Sub when it is enabled and polls every `pollInterval` otherwise; a missed message delays the waiter, it does not lose the count.
- Pub/Sub release notifications only shorten waiting. They are not delivered reliably, and a waiter always falls back to its retry delay.

## Efficiency or correctness

Ask what happens if two processes hold the lock at the same time.

- **Efficiency:** the work runs twice. That costs time or money, but the data stays correct: rebuilding a cache entry, running a cleanup job. A Redis lock fits well.
- **Correctness:** two holders corrupt data, charge a customer twice or send a message twice. A lock alone is not enough. Protect the resource itself.

### Protect the resource

Make the write fail when someone else changed the data after you read it:

- **Version check** in the data store:

  ```sql
  UPDATE orders SET status = 'paid', version = version + 1
  WHERE id = $1 AND version = $2;
  -- 0 rows updated: another writer got there first. Stop.
  ```

- **Compare-and-set**: a Lua script or `WATCH`/`MULTI` in Redis, a condition expression in DynamoDB, a conditional write (`If-Match`) in S3 or Google Cloud Storage, a transaction in etcd.
- **Idempotency keys or unique constraints**, so that repeating an operation has no second effect.
- **Fencing on the resource side**: the resource rejects writes from a holder whose lease it no longer recognises. In [`examples/systems/ticketing`](../examples/systems/ticketing/) Postgres owns every invariant and a short Redis lock only keeps contenders apart; in [`examples/systems/set-lease`](../examples/systems/set-lease/) a merge queue rejects work built on a stale base.

`acquireOptimistic()` / `updateOptimistic()` keep a version next to the lock key in Redis. They detect conflicting writes between clients that go through the toolkit, but they do not protect data stored elsewhere: check the version in that store too.

## When to use something else

- **Postgres advisory locks, or `SELECT … FOR UPDATE SKIP LOCKED`**, when the data lives in Postgres. The lock and the data share one transaction.
- **etcd or ZooKeeper**, when the lock must stay correct through failures. They are built on consensus, and the etcd revision or ZooKeeper zxid can serve as a fencing token.
- **A job queue or a durable-execution platform**, when work must run exactly once across retries and crashes.

## Checklist for servers that hold locks

- `maxmemory-policy noeviction`.
- For Redlock nodes: AOF with `appendfsync always`, or keep a restarted node out of service for longer than the longest TTL.
- Independent primaries, not replicas of one another.
- Server clocks kept in sync without step changes.
- On Redis or Valkey Cluster, a hash tag in every resource name, such as `{order:42}` (see [Redis Cluster Considerations](./redlock-algorithm.md#redis-cluster-considerations)).
- A TTL well above the expected run time plus possible pauses, and above the command timeout (`circuitBreaker.operationTimeout`, 5 s by default). Use `using()` for long work.

## Further reading

- Redis: [Distributed locks with Redis](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/)
- Martin Kleppmann: [How to do distributed locking](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
- Salvatore Sanfilippo: [Is Redlock safe?](https://antirez.com/news/101)
