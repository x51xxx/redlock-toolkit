import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { closeAll, deadRedisPort } from '../harness/redis';
import { classify } from '../shared/lock-failure';
import { seatId, seedGaZone, seedSeats } from './seed';
import { SWEEPER_LEASE, releaseExpiredBatch, sweepExpiredHolds, type BatchInfo } from './sweeper';
import { createEnv, until, untilExpiredInDb, type Env, type TicketPod } from './test-env';

let env: Env;
beforeEach(async () => {
  env = await createEnv('tix-sweep');
});
afterEach(async () => {
  await closeAll();
  await env.drop();
});

const EVENT = 'e1';

/** n seat holds (one seat each) + g GA holds of 2, all with a short hold time, then wait until the DB says expired. */
async function expiredHolds(p: TicketPod, n: number, g = 0): Promise<string[]> {
  await seedSeats(env.admin, EVENT, 'A', Math.ceil(n / 20), 20);
  if (g) await seedGaZone(env.admin, 'ga', g * 2, 4);
  const ids: string[] = [];
  for (let i = 0; i < n; i += 20) {
    const chunk = await Promise.all(
      Array.from({ length: Math.min(20, n - i) }, (_, j) =>
        p.inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', Math.floor((i + j) / 20) + 1, ((i + j) % 20) + 1)], userId: 'u', idempotencyKey: `s${i + j}` }),
      ),
    );
    for (const r of chunk) {
      if (!r.ok) throw new Error(`setup hold failed: ${r.reason}`);
      ids.push(r.hold.id);
    }
  }
  for (let i = 0; i < g; i++) {
    const r = await p.inventory.holdGa({ zoneId: 'ga', qty: 2, userId: 'u', idempotencyKey: `g${i}` });
    if (!r.ok) throw new Error(`setup GA hold failed: ${r.reason}`);
    ids.push(r.hold.id);
  }
  await untilExpiredInDb(env.admin, ids);
  return ids;
}

/** Every hold expired exactly once, all inventory back. */
async function expectReleasedExactlyOnce(ids: string[]): Promise<void> {
  const { rows } = await env.admin.query(
    `SELECT h.id, h.status, (SELECT count(*)::int FROM outbox o WHERE o.topic = 'hold_expired' AND o.payload->>'holdId' = h.id::text) AS transitions
       FROM holds h WHERE h.id = ANY($1::uuid[])`,
    [ids],
  );
  expect(rows).toHaveLength(ids.length);
  for (const r of rows) expect(r).toMatchObject({ status: 'expired', transitions: 1 });
  const { rows: [s] } = await env.admin.query(`SELECT count(*)::int AS n FROM seats WHERE status <> 'available'`);
  expect(s.n).toBe(0);
  const { rows: [b] } = await env.admin.query(`SELECT coalesce(sum(held), 0)::int AS held FROM ga_buckets`);
  expect(b.held).toBe(0);
}

describe('sweeper lease', () => {
  it('several pods sweeping concurrently: only one does work at a time and every expired hold is released exactly once', async () => {
    const pods = Array.from({ length: 6 }, () => env.pod({ holdSeconds: 0.3, jitterMs: 2 }));
    const ids = await expiredHolds(pods[0], 200, 20);
    const intervals: Array<{ pod: string; from: number; to: number }> = [];
    let rounds = 0;
    let workers = 0;
    let busyWhileHeld = 0;
    await until('all expired holds swept', async () => {
      rounds++;
      const results = await Promise.all(
        pods.map((p, i) =>
          sweepExpiredHolds(p.toolkit, p.pool, {
            podId: `pod${i}`, batchSize: 30, leaseTtlMs: 3_000, autoExtendThresholdMs: 1_000,
            hooks: {
              afterBatch: async (b: BatchInfo) => {
                intervals.push({ pod: b.podId, from: b.startedAt, to: b.finishedAt });
                // While this pod holds the lease, another pod's attempt must be turned away, not run.
                const other = pods[(i + 1) % pods.length];
                const r = await sweepExpiredHolds(other.toolkit, other.pool, { leaseTtlMs: 3_000, autoExtendThresholdMs: 1_000 });
                expect(r).toEqual({ ran: false, reason: 'busy' });
                busyWhileHeld++;
              },
            },
          }),
        ),
      );
      workers += results.filter((r) => r.ran).length;
      for (const r of results) if (r.ran) expect(r.leased).toBe(true);
      const { rows } = await env.admin.query(`SELECT count(*)::int AS n FROM holds WHERE status = 'active'`);
      return rows[0].n === 0;
    }, 20_000, 0);
    // No two pods' batches overlap in time (they share one process clock, so the comparison is exact).
    const sorted = [...intervals].sort((a, b) => a.from - b.from);
    for (let i = 1; i < sorted.length; i++) {
      if (sorted[i].pod !== sorted[i - 1].pod) expect(sorted[i].from).toBeGreaterThanOrEqual(sorted[i - 1].to);
    }
    expect(busyWhileHeld).toBe(intervals.length);
    await expectReleasedExactlyOnce(ids);
    console.log(`[sweeper] ${ids.length} holds, 6 pods: ${rounds} round(s), ${workers} lease win(s), ${intervals.length} batches, ${busyWhileHeld} mid-run attempts by other pods → busy`);
  });

  it('a sweeper that loses its lease mid-run stops between batches; the new lease owner finishes, each hold released once', async () => {
    const a = env.pod({ holdSeconds: 0.3 });
    const b = env.pod();
    const ids = await expiredHolds(a, 120);
    let stolen = false;
    const ra = await sweepExpiredHolds(a.toolkit, a.pool, {
      podId: 'a', batchSize: 40, leaseTtlMs: 600, autoExtendThresholdMs: 300,
      hooks: {
        afterBatch: async ({ signal }) => {
          if (stolen) return;
          stolen = true;
          // Simulate a lost lease (e.g. a GC pause past the TTL): the key is gone and another pod holds it.
          await b.toolkit.forceRelease(SWEEPER_LEASE);
          const theirs = await b.toolkit.acquire(SWEEPER_LEASE, { ttl: 5_000, retryCount: 0 });
          await until('A notices the lost lease', () => signal!.aborted, 5_000);
          await theirs.release();
        },
      },
    });
    expect(ra).toMatchObject({ ran: true, leased: true, batches: 1, released: 40, stoppedByLeaseLoss: true });
    const { rows } = await env.admin.query(`SELECT count(*)::int AS n FROM holds WHERE status = 'active'`);
    expect(rows[0].n).toBe(80);
    const rb = await sweepExpiredHolds(b.toolkit, b.pool, { podId: 'b', batchSize: 40, leaseTtlMs: 3_000, autoExtendThresholdMs: 1_000 });
    expect(rb).toMatchObject({ ran: true, released: 80 });
    await expectReleasedExactlyOnce(ids);
  });

  it('double sweeping is harmless: batches run without any lease on several connections at once release each hold once', async () => {
    const p = env.pod({ holdSeconds: 0.3 });
    const ids = await expiredHolds(p, 100, 20);
    const pools = [p.pool, env.pod().pool, env.pod().pool, env.pod().pool];
    const drain = async (pool: (typeof pools)[number]) => {
      let n = 0;
      for (let got = -1; got !== 0; ) n += got = (await releaseExpiredBatch(pool, 15)).length;
      return n;
    };
    const released = await Promise.all(pools.map(drain));
    expect(released.reduce((s, n) => s + n, 0)).toBe(ids.length);
    expect(await drain(p.pool)).toBe(0); // a late extra sweep finds nothing
    await expectReleasedExactlyOnce(ids);
  });

  it('Redis down: the sweeper cannot get a lease, classifies degraded and sweeps without it, so holds still expire', async () => {
    const p = env.pod({ holdSeconds: 0.3, ports: [deadRedisPort()], circuitBreaker: { failureThreshold: 3, resetTimeout: 5_000, operationTimeout: 300 } });
    const ids = await expiredHolds(p, 40); // holdSeats itself ran on the degraded path
    const r = await sweepExpiredHolds(p.toolkit, p.pool, { leaseTtlMs: 2_000, autoExtendThresholdMs: 700 });
    expect(r).toMatchObject({ ran: true, leased: false, released: 40 });
    await expectReleasedExactlyOnce(ids);
  });

  it('why the sweeper splits toolkit.using() into acquire() + lock.using(): an error thrown by the routine itself classifies as "degraded"', async () => {
    const p = env.pod();
    const dbError = Object.assign(new Error('canceling statement due to statement timeout'), { code: '57014' });
    const err = await p.toolkit.using('some-lease', async () => { throw dbError; }, { ttl: 2_000, autoExtendThreshold: 700 }).catch((e) => e);
    expect(err).toBe(dbError); // using() rethrows the routine's error unchanged…
    expect(await classify(err)).toBe('degraded'); // …so "classify whatever using() threw" would treat a Postgres error as a Redis outage
  });

  it('a held lease makes other pods skip the round (busy), not sweep', async () => {
    const holder = env.pod();
    const p = env.pod({ holdSeconds: 0.3 });
    await expiredHolds(p, 10);
    await holder.toolkit.acquire(SWEEPER_LEASE, { ttl: 5_000, retryCount: 0 });
    expect(await sweepExpiredHolds(p.toolkit, p.pool, { leaseTtlMs: 2_000, autoExtendThresholdMs: 700 })).toEqual({ ran: false, reason: 'busy' });
    const { rows } = await env.admin.query(`SELECT count(*)::int AS n FROM holds WHERE status = 'active'`);
    expect(rows[0].n).toBe(10);
  });
});
