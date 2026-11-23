import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { closeAll } from '../harness/redis';
import { PG, Rollback, pgCode, withTx } from './db';
import type { HoldResult } from './inventory';
import { seedGaZone } from './seed';
import { createEnv, type Env } from './test-env';

let env: Env;
beforeEach(async () => {
  env = await createEnv('tix-ga');
});
afterEach(async () => {
  await closeAll();
  await env.drop();
});

const ZONE = 'ga-floor';

async function buckets(e: Env): Promise<Array<{ bucket: number; capacity: number; held: number; sold: number }>> {
  const { rows } = await e.admin.query(`SELECT bucket, capacity, held, sold FROM ga_buckets WHERE zone_id = $1 ORDER BY bucket`, [ZONE]);
  return rows;
}

describe('GA zone: capacity as buckets with CHECK (held + sold <= capacity)', () => {
  it('concurrent holds asking for 10× the capacity: held never exceeds capacity, the successful holds add up to exactly what the DB holds, and nothing is refused while it would still fit', async () => {
    const CAPACITY = 100;
    await seedGaZone(env.admin, ZONE, CAPACITY, 8);
    const pods = Array.from({ length: 10 }, () => env.pod({ shield: false, poolMax: 4 }));
    const qtys = Array.from({ length: 300 }, (_, i) => 1 + ((i * 7) % 8)); // 1..8, ~1350 tickets requested
    const results: HoldResult[] = await Promise.all(
      qtys.map((qty, i) => pods[i % 10].inventory.holdGa({ zoneId: ZONE, qty, userId: `u${i}`, idempotencyKey: `g${i}` })),
    );
    const okQty = results.reduce((s, r, i) => s + (r.ok ? qtys[i] : 0), 0);
    const b = await buckets(env);
    const held = b.reduce((s, x) => s + x.held, 0);
    for (const x of b) expect(x.held + x.sold).toBeLessThanOrEqual(x.capacity);
    expect(held).toBe(okQty);
    expect(held).toBeLessThanOrEqual(CAPACITY);
    for (const r of results) if (!r.ok) expect(r.reason).toBe('sold-out');

    // Every successful hold's allocation rows add up to its quantity (a split over several buckets is fine).
    const { rows: alloc } = await env.admin.query(
      `SELECT h.id, h.qty, coalesce(sum(a.qty), 0)::int AS allocated FROM holds h LEFT JOIN hold_ga_allocations a ON a.hold_id = h.id GROUP BY h.id, h.qty`,
    );
    expect(alloc).toHaveLength(results.filter((r) => r.ok).length);
    for (const a of alloc) expect(a.allocated).toBe(a.qty);

    // Liveness of the bucket design: the ordered fallback scan refuses only when the whole zone lacks the quantity,
    // so whatever is left at the end is smaller than every refused request.
    const free = CAPACITY - held;
    const minRefused = Math.min(...results.flatMap((r, i) => (r.ok ? [] : [qtys[i]])));
    expect(free).toBeLessThan(minRefused);
    console.log(`[GA] capacity ${CAPACITY}, 300 requests (${qtys.reduce((s, q) => s + q, 0)} tickets): held ${held}, free ${free}, ok ${results.filter((r) => r.ok).length}, refused ${results.filter((r) => !r.ok).length}`);
  });

  it('the CHECK rejects an oversell even from buggy code that skips the conditional UPDATE', async () => {
    await seedGaZone(env.admin, ZONE, 10, 2);
    const err = await env.admin.query(`UPDATE ga_buckets SET held = capacity + 1 WHERE zone_id = $1 AND bucket = 0`, [ZONE]).catch((e) => e);
    expect(pgCode(err)).toBe(PG.checkViolation);
    expect((await buckets(env)).every((x) => x.held === 0)).toBe(true);
  });

  it('concurrent duplicates of one GA hold (same idempotency key) allocate the quantity once', async () => {
    await seedGaZone(env.admin, ZONE, 50, 4);
    const pods = Array.from({ length: 5 }, () => env.pod({ shield: false }));
    const results = await Promise.all(
      Array.from({ length: 20 }, (_, i) => pods[i % 5].inventory.holdGa({ zoneId: ZONE, qty: 4, userId: 'u', idempotencyKey: 'same' })),
    );
    const ids = new Set(results.map((r) => (r.ok ? r.hold.id : 'refused')));
    expect(ids.size).toBe(1);
    expect(ids.has('refused')).toBe(false);
    expect((await buckets(env)).reduce((s, x) => s + x.held, 0)).toBe(4);
  });

  it('cancelling a GA hold returns its quantity to the buckets it came from, once', async () => {
    await seedGaZone(env.admin, ZONE, 10, 3);
    const p = env.pod({ shield: false });
    const r = await p.inventory.holdGa({ zoneId: ZONE, qty: 8, userId: 'u', idempotencyKey: 'c' }); // must split over buckets of 4/3/3
    expect(r.ok).toBe(true);
    if (!r.ok) return;
    expect((await buckets(env)).reduce((s, x) => s + x.held, 0)).toBe(8);
    expect(await p.inventory.cancelHold(r.hold.id)).toEqual({ ok: true });
    expect(await p.inventory.cancelHold(r.hold.id)).toEqual({ ok: true }); // idempotent, no double return
    expect((await buckets(env)).every((x) => x.held === 0)).toBe(true);
  });

  it('comparison (measured, not asserted): unit rows with FOR UPDATE SKIP LOCKED (the Codex design) under the same load — final fill and requests refused although they would have fit', async () => {
    const CAPACITY = 100;
    // The alternative model: one row per ticket, N free rows picked with SKIP LOCKED, fewer than N → "sold out".
    await env.admin.query(`CREATE TABLE ga_units (zone_id text, unit int, hold_id text, PRIMARY KEY (zone_id, unit))`);
    await env.admin.query(`INSERT INTO ga_units SELECT $1, u, NULL FROM generate_series(1, $2::int) u`, [ZONE, CAPACITY]);
    const pools = Array.from({ length: 10 }, () => env.schema.pool(4));
    const qtys = Array.from({ length: 300 }, (_, i) => 1 + ((i * 7) % 8));
    const t0 = performance.now();
    const ok = await Promise.all(qtys.map(async (qty, i) => {
      try {
        return await withTx(pools[i % 10], async (c) => {
          const { rows } = await c.query(
            `SELECT unit FROM ga_units WHERE zone_id = $1 AND hold_id IS NULL ORDER BY unit LIMIT $2 FOR UPDATE SKIP LOCKED`, [ZONE, qty],
          );
          if (rows.length < qty) throw new Rollback('sold-out');
          await c.query(`UPDATE ga_units SET hold_id = $3 WHERE zone_id = $1 AND unit = ANY($2::int[])`, [ZONE, rows.map((r) => r.unit), `h${i}`]);
          return true;
        });
      } catch (err) {
        if (err instanceof Rollback) return false;
        throw err;
      }
    }));
    const ms = performance.now() - t0;
    const { rows: [{ taken }] } = await env.admin.query(`SELECT count(*)::int AS taken FROM ga_units WHERE hold_id IS NOT NULL`);
    expect(taken).toBeLessThanOrEqual(CAPACITY); // safety holds by construction
    const free = CAPACITY - taken;
    const wronglyRefused = qtys.filter((q, i) => !ok[i] && q <= free).length;
    console.log(`[GA units + SKIP LOCKED] capacity ${CAPACITY}, 300 requests: taken ${taken}, left free ${free}, refused although ≤ final free: ${wronglyRefused}, ${ms.toFixed(0)} ms`);
  });
});
