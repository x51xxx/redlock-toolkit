# Example Systems

[`examples/systems/`](../examples/systems/) holds five small but complete systems built on redlock-toolkit. They are not snippets. Each one is working code with tests that run against real infrastructure: three independent `redis-server` processes, plus Postgres in Docker where Postgres is the source of truth.

One idea runs through all of them: **a lock saves work, and correctness comes from a check on the resource side.** Each system shows what that check is and what happens when the lock is lost.

Long-form write-ups of these use cases are on [trishchuk.com](https://trishchuk.com/projects/redlock-toolkit/).

## The systems

| System | Pattern | What it shows |
|---|---|---|
| [`ticketing/`](../examples/systems/ticketing/) | Short lock as a shield in front of Postgres | Selling seats with no double sale. Postgres holds every invariant (`CHECK`, row locks, a `hold_id` fencing token), and a 3 s Redis lock only keeps contenders from piling onto the same rows. Includes payments, a sweeper under a lease, and a split-vote measurement. |
| [`set-lease/`](../examples/systems/set-lease/) | Lease on a set of resources, fencing on the resource side | A fleet of AI agents in one monorepo. Each agent leases the set of packages it touches in one atomic step per node; a merge queue rejects stale bases, so a lost lease cannot corrupt `main`. |
| [`concurrency-limits/`](../examples/systems/concurrency-limits/) | Soft budget vs hard limit | When a distributed semaphore is the right tool (a soft budget, such as model warm-ups), and when it is not (a hard limit, such as a bank that blocks the certificate over L sessions). The hard limit uses L−1 mutex slots with one slot of headroom. |
| [`waiting-room/`](../examples/systems/waiting-room/) | Admitter under a lease, pacing by the Redis clock | A queue for hundreds of thousands of people with no backend requests while they wait: browsers poll state through a CDN. One admitter runs under a lease, and a Lua script paced by the Redis clock bounds the admission rate even when two admitters overlap. |
| [`latch-fan-in/`](../examples/systems/latch-fan-in/) | Latch as a fan-in trigger, idempotent final step, reconciler | Muxing a video from 12 chunks and publishing it exactly once, and a blue/green RAG index cutover. The latch only speeds things up; the object store and a reconciler decide what is done. |

Shared code:

- [`shared/lock-failure.ts`](../examples/systems/shared/lock-failure.ts) is a thin wrapper that maps the errors of `acquire()` to `busy` or `degraded`. The classification itself comes from the library (since 1.2.0): `ConsensusError.kind`, `isResourceLocked()` and `splitRetries`.
- [`harness/`](../examples/systems/harness/) starts and stops the disposable Redis nodes and Postgres container, and gives each test a toolkit that behaves like a separate pod.

External systems other than Redis and Postgres (payment provider, git remote, object store, bank, GPU) have small in-memory implementations with the semantics the design relies on. Their files are prefixed `fake-`.

## Running

You need `redis-server` on `PATH` and Docker.

```bash
pnpm run test:examples                                                  # all systems
pnpm vitest run --config examples/systems/vitest.config.ts ticketing     # one system
```

The harness starts three `redis-server` processes on free ports and a Postgres container, and removes them afterwards. It does not touch any existing Redis or database. To use your own disposable infrastructure instead, set `EXAMPLES_REDIS_PORTS=7001,7002,7003` and `EXAMPLES_PG_URL=postgres://…`. Do not point these at shared data: the tests write keys and create and drop schemas.

The library's own test suite (`pnpm run test:run`) does not run these systems.

The examples import the library from `src/`, so they test the working tree, not the published package. Each system's README (in Ukrainian) lists its claims and the test that proves each one.
