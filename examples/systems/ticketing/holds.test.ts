import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import type RedlockToolkit from '../../../src/index';
import { LockTimeoutError } from '../../../src/index';
import { closeAll, connect, deadRedisPort, redisPorts, sleep } from '../harness/redis';
import { classify } from '../shared/lock-failure';
import type { HoldResult } from './inventory';
import { seatKey, type ShieldResult } from './shield';
import { seatId, seedSeats } from './seed';
import { createEnv, until, type Env, type TicketPod } from './test-env';

let env: Env;
beforeEach(async () => {
  env = await createEnv('tix-holds');
});
afterEach(async () => {
  await closeAll();
  await env.drop();
});

const EVENT = 'e1';

async function seatRows(e: Env): Promise<Array<{ seat_id: string; status: string; hold_id: string | null }>> {
  const { rows } = await e.admin.query(`SELECT seat_id, status, hold_id FROM seats WHERE event_id = $1 ORDER BY seat_id`, [EVENT]);
  return rows;
}

/** How many of the given shield keys still exist, summed over all three nodes. */
async function shieldKeysLeft(keys: string[]): Promise<number> {
  let n = 0;
  for (const port of redisPorts()) {
    const c = connect(port);
    n += await c.exists(...keys.map((k) => `${env.keyPrefix}:${k}`));
    c.disconnect();
  }
  return n;
}

/** Fires every request at once from a set of pods (round-robin). */
async function burst(pods: TicketPod[], reqs: Array<{ seatIds: string[] }>): Promise<HoldResult[]> {
  return Promise.all(
    reqs.map((r, i) =>
      pods[i % pods.length].inventory.holdSeats({ eventId: EVENT, seatIds: r.seatIds, userId: `u${i}`, idempotencyKey: `k${i}` }),
    ),
  );
}

function tally(results: HoldResult[]): Record<string, number> {
  const t: Record<string, number> = {};
  for (const r of results) {
    const k = r.ok ? `ok:${r.path}` : r.reason;
    t[k] = (t[k] ?? 0) + 1;
  }
  return t;
}

describe('hot seat: hundreds of simultaneous holdSeats on the same few seats', () => {
  const SEATS = [1, 2, 3, 4].map((s) => seatId('A', 1, s));

  async function hotRound(pods: TicketPod[]): Promise<{ results: HoldResult[]; winners: Map<string, string> }> {
    await seedSeats(env.admin, EVENT, 'A', 1, 4);
    const results = await burst(pods, Array.from({ length: 200 }, (_, i) => ({ seatIds: [SEATS[i % 4]] })));
    const winners = new Map<string, string>();
    for (const r of results) {
      if (!r.ok) continue;
      const seat = r.hold.seatIds![0];
      expect(winners.has(seat), `seat ${seat} won twice`).toBe(false);
      winners.set(seat, r.hold.id);
    }
    // The database agrees with what the callers were told: every won seat is held by its winner, the rest are free.
    for (const row of await seatRows(env)) {
      if (winners.has(row.seat_id)) expect(row).toMatchObject({ status: 'held', hold_id: winners.get(row.seat_id) });
      else expect(row).toMatchObject({ status: 'available', hold_id: null });
    }
    const { rows } = await env.admin.query(`SELECT count(*)::int AS n FROM holds`);
    expect(rows[0].n).toBe(winners.size);
    for (const r of results) if (!r.ok) expect(['busy', 'taken']).toContain(r.reason);
    return { results, winners };
  }

  it('3 nodes + split retries, 10 pods, jitter 0–3 ms: every seat is held by at most one hold and losers get "unavailable"; an unwon seat is provably free', async () => {
    const pods = Array.from({ length: 10 }, () => env.pod({ jitterMs: 3 }));
    const { results, winners } = await hotRound(pods);
    const unwon = SEATS.filter((s) => !winners.has(s));
    // A seat nobody won (all its contenders split their votes) is free, not lost: one more request takes it.
    for (const s of unwon) {
      const r = await pods[0].inventory.holdSeats({ eventId: EVENT, seatIds: [s], userId: 'late', idempotencyKey: `late-${s}` });
      expect(r.ok).toBe(true);
    }
    console.log(`[hot seat, 3 nodes] 200 requests on 4 seats: winners=${winners.size} unwon=${unwon.length}`, tally(results));
  });

  it('1 node, 10 pods: every seat is held by exactly one hold', async () => {
    const pods = Array.from({ length: 10 }, () => env.pod({ ports: redisPorts().slice(0, 1), shield: { splitRetries: 0 } }));
    const { results, winners } = await hotRound(pods);
    expect(winners.size).toBe(SEATS.length);
    console.log(`[hot seat, 1 node] 200 requests on 4 seats:`, tally(results));
  });
});

describe('overlapping groups: 2–4 adjacent seats of a 12-seat row under concurrency', () => {
  it('no seat ends up in two holds and no hold is partial (every winner owns exactly its seats, losers own nothing)', async () => {
    const ROWS = 5;
    await seedSeats(env.admin, EVENT, 'B', ROWS, 12);
    const pods = Array.from({ length: 10 }, () => env.pod({ jitterMs: 3 }));
    let seated = 0;
    for (let row = 1; row <= ROWS; row++) {
      const reqs = Array.from({ length: 60 }, () => {
        const k = 2 + Math.floor(Math.random() * 3);
        const start = 1 + Math.floor(Math.random() * (12 - k + 1));
        return { seatIds: Array.from({ length: k }, (_, j) => seatId('B', row, start + j)) };
      });
      const results = await Promise.all(
        reqs.map((r, i) => pods[i % pods.length].inventory.holdSeats({ eventId: EVENT, seatIds: r.seatIds, userId: `u${row}-${i}`, idempotencyKey: `k${row}-${i}` })),
      );
      const owner = new Map<string, string>();
      for (const r of results) {
        if (!r.ok) continue;
        for (const s of r.hold.seatIds!) {
          expect(owner.has(s), `seat ${s} in two holds`).toBe(false);
          owner.set(s, r.hold.id);
        }
      }
      seated += results.filter((r) => r.ok).length;
      const { rows } = await env.admin.query(
        `SELECT seat_id, hold_id FROM seats WHERE event_id = $1 AND row_no = $2 AND hold_id IS NOT NULL`, [EVENT, row],
      );
      // DB ownership is exactly the union of the winners' seat sets: nothing partial, nothing extra.
      expect(new Map(rows.map((x) => [x.seat_id, x.hold_id]))).toEqual(owner);
    }
    const { rows } = await env.admin.query(`SELECT count(*)::int AS n FROM holds`);
    expect(rows[0].n).toBe(seated);
    console.log(`[overlapping groups, 3 nodes + split retries] ${ROWS} rows × 60 contenders: ${(seated / ROWS).toFixed(2)} groups seated per row`);
  });
});

describe('idempotency key on holds', () => {
  beforeEach(() => seedSeats(env.admin, EVENT, 'A', 1, 8));

  it('a replay with the same key returns the same hold; the same key with other seats is rejected', async () => {
    const p = env.pod();
    const req = { eventId: EVENT, seatIds: [seatId('A', 1, 1), seatId('A', 1, 2)], userId: 'u', idempotencyKey: 'same' };
    const first = await p.inventory.holdSeats(req);
    const again = await p.inventory.holdSeats(req);
    expect(first.ok && again.ok).toBe(true);
    if (!first.ok || !again.ok) return;
    expect(again.hold.id).toBe(first.hold.id);
    expect(again.path).toBe('replay');
    expect(await p.inventory.holdSeats({ ...req, seatIds: [seatId('A', 1, 3)] })).toEqual({ ok: false, reason: 'idempotency-mismatch' });
  });

  it('concurrent duplicates through the shield produce one hold; the losing duplicates get "unavailable" and their retry returns that hold', async () => {
    const pods = Array.from({ length: 5 }, () => env.pod({ jitterMs: 3 }));
    const req = { eventId: EVENT, seatIds: [seatId('A', 1, 4)], userId: 'u', idempotencyKey: 'dup' };
    const results = await Promise.all(Array.from({ length: 20 }, (_, i) => pods[i % 5].inventory.holdSeats(req)));
    const { rows } = await env.admin.query(`SELECT id FROM holds WHERE idempotency_key = 'dup'`);
    expect(rows).toHaveLength(1);
    for (const r of results) {
      if (r.ok) expect(r.hold.id).toBe(rows[0].id);
      else expect(['busy', 'taken']).toContain(r.reason);
    }
    const retry = await pods[0].inventory.holdSeats(req);
    expect(retry).toMatchObject({ ok: true, path: 'replay', hold: { id: rows[0].id } });
  });

  it('concurrent duplicates without the shield (straight to Postgres) all receive the same single hold: they queue on the unique key and replay', async () => {
    const pods = Array.from({ length: 5 }, () => env.pod({ shield: false }));
    const req = { eventId: EVENT, seatIds: [seatId('A', 1, 5), seatId('A', 1, 6)], userId: 'u', idempotencyKey: 'dup-db' };
    const results = await Promise.all(Array.from({ length: 20 }, (_, i) => pods[i % 5].inventory.holdSeats(req)));
    const { rows } = await env.admin.query(`SELECT id FROM holds WHERE idempotency_key = 'dup-db'`);
    expect(rows).toHaveLength(1);
    for (const r of results) expect(r).toMatchObject({ ok: true, hold: { id: rows[0].id } });
  });
});

describe('Redis unavailable: the shield degrades, Postgres keeps the invariant', () => {
  const SEATS = [1, 2, 3, 4].map((s) => seatId('A', 1, s));
  beforeEach(() => seedSeats(env.admin, EVENT, 'A', 1, 4));

  async function degradedRound(pods: TicketPod[]): Promise<HoldResult[]> {
    const results = await burst(pods, Array.from({ length: 100 }, (_, i) => ({ seatIds: [SEATS[i % 4]] })));
    const won = new Map<string, string>();
    for (const r of results) {
      if (!r.ok) continue;
      const s = r.hold.seatIds![0];
      expect(won.has(s), `seat ${s} won twice`).toBe(false);
      won.set(s, r.hold.id);
    }
    for (const row of await seatRows(env)) {
      if (won.has(row.seat_id)) expect(row.hold_id).toBe(won.get(row.seat_id));
      else expect(row.status).toBe('available');
    }
    return results;
  }

  it('single shield node down: every request classifies degraded, goes to Postgres behind the per-pod limiter, and each seat still gets at most one hold', async () => {
    const pods = Array.from({ length: 10 }, () =>
      env.pod({ ports: [deadRedisPort()], jitterMs: 0, degradedLimit: 2, circuitBreaker: { failureThreshold: 3, resetTimeout: 5_000, operationTimeout: 300 } }),
    );
    const results = await degradedRound(pods);
    for (const r of results) {
      if (r.ok) expect(r.path).toBe('degraded');
      else expect(['taken', 'limited']).toContain(r.reason); // never 'busy': nobody could answer "busy"
    }
    expect(results.some((r) => r.ok)).toBe(true);
    console.log('[shield node down] 100 requests on 4 seats:', tally(results));
  });

  it('2 of 3 nodes down under contention: invariant holds and every request takes the degraded path, never a false busy', async () => {
    const [live] = redisPorts();
    const pods = Array.from({ length: 10 }, () =>
      env.pod({ ports: [live, deadRedisPort(), deadRedisPort()], jitterMs: 3, degradedLimit: 2, circuitBreaker: { failureThreshold: 3, resetTimeout: 5_000, operationTimeout: 300 } }),
    );
    const results = await degradedRound(pods);
    for (const r of results) {
      if (r.ok) expect(r.path).toBe('degraded');
      else expect(['taken', 'limited']).toContain(r.reason);
    }
    console.log('[2 of 3 nodes down] 100 requests on 4 seats:', tally(results));
  });

  it('2 of 3 nodes down: a key present on the surviving node classifies as degraded, not busy (one "taken" cannot outvote two dead nodes)', async () => {
    const [live] = redisPorts();
    // Another pod's in-flight attempt left its key on the only reachable node.
    const other = env.pod({ ports: [live], shield: { splitRetries: 0 } });
    await other.toolkit.acquire(seatKey(EVENT, SEATS[0]), { ttl: 3_000, retryCount: 0 });
    const p = env.pod({ ports: [live, deadRedisPort(), deadRedisPort()], circuitBreaker: { failureThreshold: 3, resetTimeout: 5_000, operationTimeout: 300 } });
    const err = await p.toolkit.acquire(seatKey(EVENT, SEATS[0]), { retryCount: 0 }).catch((e) => e);
    expect(classify(err)).toBe('degraded');
    expect(await p.inventory.holdSeats({ eventId: EVENT, seatIds: [SEATS[0]], userId: 'u', idempotencyKey: 'k' })).toMatchObject({ ok: true, path: 'degraded' });
  });
});

describe('lock expires mid-transaction: Postgres is the guard', () => {
  const SEAT = seatId('A', 1, 1);
  beforeEach(() => seedSeats(env.admin, EVENT, 'A', 1, 12));

  /** A promise you can resolve from outside. */
  function gate(): { wait: Promise<void>; open: () => void } {
    let open!: () => void;
    const wait = new Promise<void>((r) => (open = r));
    return { wait, open };
  }

  const shieldKeyGone = async (keys: string[]) => (await shieldKeysLeft(keys)) === 0;

  it('A stalls after locking the rows, its shield lock (TTL 500 ms) expires, B passes the shield and loses on FOR UPDATE NOWAIT', async () => {
    const inside = gate();
    const resume = gate();
    const a = env.pod({ shield: { ttlMs: 500 }, inventoryFaults: { afterSeatLock: async () => { inside.open(); await resume.wait; } } });
    const b = env.pod({ shield: { ttlMs: 500 } });
    const pa = a.inventory.holdSeats({ eventId: EVENT, seatIds: [SEAT], userId: 'a', idempotencyKey: 'a' });
    try {
      await inside.wait;
      await until('A’s shield key expired', () => shieldKeyGone([seatKey(EVENT, SEAT)]));
      // 'taken' only comes from the database: B got through the shield while A still believes it holds it.
      expect(await b.inventory.holdSeats({ eventId: EVENT, seatIds: [SEAT], userId: 'b', idempotencyKey: 'b' })).toEqual({ ok: false, reason: 'taken' });
    } finally {
      resume.open(); // never leave A's transaction open, or dropping the schema hangs
    }
    const ra = await pa;
    expect(ra).toMatchObject({ ok: true, path: 'shield' });
    expect((await seatRows(env))[0]).toMatchObject({ seat_id: SEAT, status: 'held', hold_id: ra.ok ? ra.hold.id : null });
  });

  it('A stalls before locking the rows, its shield lock (TTL 500 ms) expires, B takes the shield and the seat; A then loses on the conditional UPDATE', async () => {
    const inside = gate();
    const resume = gate();
    const a = env.pod({ shield: { ttlMs: 500 }, inventoryFaults: { beforeSeatLock: async () => { inside.open(); await resume.wait; } } });
    const b = env.pod({ shield: { ttlMs: 500 } });
    const pa = a.inventory.holdSeats({ eventId: EVENT, seatIds: [SEAT], userId: 'a', idempotencyKey: 'a' });
    let rb!: HoldResult;
    try {
      await inside.wait;
      await until('A’s shield key expired', () => shieldKeyGone([seatKey(EVENT, SEAT)]));
      rb = await b.inventory.holdSeats({ eventId: EVENT, seatIds: [SEAT], userId: 'b', idempotencyKey: 'b' });
      expect(rb).toMatchObject({ ok: true, path: 'shield' }); // two "owners" of the same shield key at once
    } finally {
      resume.open();
    }
    expect(await pa).toEqual({ ok: false, reason: 'taken' });
    expect((await seatRows(env))[0]).toMatchObject({ status: 'held', hold_id: rb.ok ? rb.hold.id : null });
    const { rows } = await env.admin.query(`SELECT count(*)::int AS n FROM holds`);
    expect(rows[0].n).toBe(1);
  });

  it('stress: shield TTL 150 ms, transactions sleeping 0–250 ms, staggered overlapping groups — never a seat in two holds, never a partial hold', async () => {
    const pods = Array.from({ length: 8 }, () =>
      env.pod({ jitterMs: 3, shield: { ttlMs: 150 }, inventoryFaults: { afterSeatLock: async (c) => { await c.query(`SELECT pg_sleep($1)`, [Math.random() * 0.25]); } } }),
    );
    const results = await Promise.all(
      Array.from({ length: 40 }, async (_, i) => {
        await sleep(Math.random() * 600);
        const k = 2 + (i % 3);
        const start = 1 + Math.floor(Math.random() * (12 - k + 1));
        const seatIds = Array.from({ length: k }, (_, j) => seatId('A', 1, start + j));
        return pods[i % pods.length].inventory.holdSeats({ eventId: EVENT, seatIds, userId: `u${i}`, idempotencyKey: `k${i}` });
      }),
    );
    const owner = new Map<string, string>();
    for (const r of results) if (r.ok) for (const s of r.hold.seatIds!) {
      expect(owner.has(s)).toBe(false);
      owner.set(s, r.hold.id);
    }
    const { rows } = await env.admin.query(`SELECT seat_id, hold_id FROM seats WHERE hold_id IS NOT NULL`);
    expect(new Map(rows.map((x) => [x.seat_id, x.hold_id]))).toEqual(owner);
    console.log('[lock expiry stress] 40 staggered group requests:', tally(results));
  });
});

describe('library retryCount > 0 in front of the shield', () => {
  const SEAT = seatId('A', 1, 1);
  beforeEach(() => seedSeats(env.admin, EVENT, 'A', 1, 4));

  /** What a shield built on library retries would do: acquire with retryCount 2, then classify. */
  const naiveAcquire = async (tk: RedlockToolkit, keys: string[]): Promise<ShieldResult> => {
    try {
      return await tk.acquire(keys, { ttl: 3_000, retryCount: 2, retryDelay: 10, retryJitter: 0 });
    } catch (err) {
      return classify(err) === 'degraded' ? 'degraded' : 'busy';
    }
  };

  it('retryCount: 2 — a shield-locked seat surfaces as LockTimeoutError that still says busy, so the request does not bypass the shield', async () => {
    const holder = env.pod();
    await holder.toolkit.acquire(seatKey(EVENT, SEAT), { ttl: 3_000, retryCount: 0 }); // someone mid-transaction
    await sleep(50); // let the holder's third write land (acquire returns at quorum)
    const naive = env.pod({ shield: { acquire: naiveAcquire } });
    const err = await naive.toolkit.acquire(seatKey(EVENT, SEAT), { retryCount: 2, retryDelay: 10, retryJitter: 0 }).catch((e) => e);
    expect(err).toBeInstanceOf(LockTimeoutError);
    expect(classify(err)).toBe('busy');
    // On 1.1.0 this error carried no cause, classified as degraded, and the request went around the shield.
    expect(await naive.inventory.holdSeats({ eventId: EVENT, seatIds: [SEAT], userId: 'n', idempotencyKey: 'n' })).toEqual({ ok: false, reason: 'busy' });
    // The same answer with retryCount 0, without the two pointless waits.
    const proper = env.pod();
    expect(await proper.inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', 1, 2)], userId: 'p', idempotencyKey: 'p0' })).toMatchObject({ ok: true });
    await holder.toolkit.acquire(seatKey(EVENT, seatId('A', 1, 3)), { ttl: 3_000, retryCount: 0 });
    await sleep(50);
    expect(await proper.inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', 1, 3)], userId: 'p', idempotencyKey: 'p' })).toEqual({ ok: false, reason: 'busy' });
  });

  it('hot seat with library retries: a loser that outwaits the winner reaches Postgres, most are still turned away by the shield (measured)', async () => {
    const reachedDb = (rs: HoldResult[]) => rs.filter((r) => r.ok || r.reason === 'taken').length;
    const naivePods = Array.from({ length: 10 }, () => env.pod({ jitterMs: 3, shield: { acquire: naiveAcquire } }));
    const naive = await burst(naivePods, Array.from({ length: 100 }, () => ({ seatIds: [seatId('A', 1, 1)] })));
    const properPods = Array.from({ length: 10 }, () => env.pod({ jitterMs: 3 }));
    const proper = await Promise.all(
      Array.from({ length: 100 }, (_, i) => properPods[i % 10].inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', 1, 2)], userId: `p${i}`, idempotencyKey: `p${i}` })),
    );
    for (const rs of [naive, proper]) expect(rs.filter((r) => r.ok).length).toBeLessThanOrEqual(1);
    console.log(`[retryCount 2 vs 0] 100 requests on one seat — reached Postgres: retryCount 2 → ${reachedDb(naive)}, retryCount 0 + classify → ${reachedDb(proper)}`, tally(naive), tally(proper));
    // On 1.1.0 all 100 went around the shield. The two counts are close now (5–11 vs 1–7 in eight runs), so only the bound is asserted.
    expect(reachedDb(naive)).toBeLessThan(50);
    expect(reachedDb(proper)).toBeLessThan(50);
  });
});

describe('rolling deploy', () => {
  it('shutdown() of a pod releases only its shield locks; holds live in Postgres and survive it', async () => {
    await seedSeats(env.admin, EVENT, 'A', 1, 2);
    const a = env.pod();
    const r = await a.inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', 1, 1)], userId: 'u', idempotencyKey: 'k' });
    expect(r.ok).toBe(true);
    await a.toolkit.acquire(seatKey(EVENT, seatId('A', 1, 2)), { ttl: 30_000, retryCount: 0 }); // a shield lock in flight
    await sleep(50); // the third node's write lands after acquire() returns
    await a.toolkit.shutdown();
    expect(await shieldKeysLeft([seatKey(EVENT, seatId('A', 1, 2))])).toBe(0);
    const b = env.pod();
    expect(await b.inventory.holdSeats({ eventId: EVENT, seatIds: [seatId('A', 1, 1)], userId: 'v', idempotencyKey: 'v' })).toEqual({ ok: false, reason: 'taken' });
    expect((await seatRows(env))[0]).toMatchObject({ status: 'held', hold_id: r.ok ? r.hold.id : null });
  });
});
