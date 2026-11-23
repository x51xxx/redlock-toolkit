import { afterEach, describe, expect, it } from 'vitest';
import { closeAll, connect, freshPrefix, redisPorts, sleep } from '../harness/redis';
import { freshRoom, redisSecond, roomOn, waitFor } from './test-helpers';

afterEach(closeAll);

const R = 100;

interface Scenario {
  mode: 'cas' | 'script';
  admitters: number;
}

/**
 * N admitters WITHOUT a lease, each on its own connection, each ticking once a second for `durationMs`, starts
 * staggered across the first second (pods are never in lockstep). Returns what they admitted together.
 */
async function race({ mode, admitters }: Scenario, durationMs: number) {
  const prefix = freshPrefix(`race-${mode}-${admitters}`);
  const port = redisPorts()[0];
  const probe = connect(port);
  const rooms = Array.from({ length: admitters }, () => roomOn(port, prefix).room);
  await probe.set(rooms[0].keys.seq, 1_000_000_000); // plenty of issued tickets: only the rate can limit
  const sec0 = await redisSecond(probe);
  const start = Date.now();
  const accepted = await Promise.all(
    rooms.map(async (room, i) => {
      await sleep((i * 1_000) / admitters);
      let ok = 0;
      while (Date.now() < start + durationMs) {
        const next = mode === 'cas' ? await room.advanceCas(R) : await room.advance(R);
        if (next >= 0) ok++;
        await sleep(1_000);
      }
      return ok;
    }),
  );
  const sec1 = await redisSecond(probe);
  const { admitted } = await rooms[0].snapshot();
  return { mode, admitters, admitted, ticks: accepted.reduce((a, b) => a + b, 0), redisSeconds: sec1 - sec0 + 1 };
}

describe('ADVANCE vs CAS', () => {
  it('without a lease, CAS admits R per admitter per second (2x, 5x), the ADVANCE script admits R per Redis second', async () => {
    const D = 6_000;
    const scenarios: Scenario[] = [
      { mode: 'cas', admitters: 1 },
      { mode: 'cas', admitters: 2 },
      { mode: 'cas', admitters: 5 },
      { mode: 'script', admitters: 1 },
      { mode: 'script', admitters: 2 },
      { mode: 'script', admitters: 5 },
    ];
    const results = await Promise.all(scenarios.map((s) => race(s, D)));
    console.log(`[advance-vs-cas] rate=${R}/s, ${D / 1000} s, all six scenarios concurrently:`);
    for (const r of results) {
      console.log(`  ${r.mode.padEnd(6)} x${r.admitters}: admitted=${r.admitted} accepted ticks=${r.ticks} redis seconds touched=${r.redisSeconds}`);
    }

    const get = (mode: Scenario['mode'], n: number) => results.find((r) => r.mode === mode && r.admitters === n)!;
    for (const r of results.filter((x) => x.mode === 'script')) {
      // Strict: increments telescope, so the total cannot exceed R per Redis second touched by the run.
      expect(r.admitted).toBeLessThanOrEqual(R * r.redisSeconds);
      expect(r.admitted).toBeGreaterThanOrEqual(R * (D / 1000 - 1)); // liveness, loose
    }
    for (const r of results.filter((x) => x.mode === 'cas')) {
      expect(r.admitted).toBe(R * r.ticks); // every successful CAS added a full R
    }
    expect(get('cas', 2).admitted).toBeGreaterThanOrEqual(1.5 * get('script', 2).admitted);
    expect(get('cas', 5).admitted).toBeGreaterThanOrEqual(3 * get('script', 5).admitted);
  });
});

describe('ADVANCE invariants', () => {
  it('admitted never moves beyond the number of issued tickets', async () => {
    const { room } = freshRoom('cap');
    await room.startSale();
    await Promise.all(Array.from({ length: 250 }, (_, i) => room.enqueue(`s${i}`)));

    expect(await room.advance(1_000)).toBe(250);
    const nextSecond = () => waitFor('next Redis second', async () => {
      const v = await room.advance(1_000);
      return v >= 0 ? { v } : null;
    });
    expect((await nextSecond()).v).toBe(250); // nothing new was issued
    await Promise.all(Array.from({ length: 10 }, (_, i) => room.enqueue(`late${i}`)));
    expect((await nextSecond()).v).toBe(260);
    const s = await room.snapshot();
    expect(s).toMatchObject({ admitted: 260, issued: 260 });
  });

  it('after a pause the script catches up at most 2 seconds of rate', async () => {
    const { room, redis } = freshRoom('catchup');
    await redis.set(room.keys.seq, 1_000_000);
    await redis.set(room.keys.admitted, 1_000);
    const now = await redisSecond(redis);
    await redis.set(room.keys.tick, now - 30); // the admitter was paused for 30 s
    expect(await room.advance(R)).toBe(1_000 + 2 * R);
  });

  it('three admitters hammering the script for 2 s get at most one advance per Redis second', async () => {
    const { prefix, port, redis, room } = freshRoom('hammer');
    await redis.set(room.keys.seq, 1_000_000);
    const rooms = [room, roomOn(port, prefix).room, roomOn(port, prefix).room];
    const sec0 = await redisSecond(redis);
    const until = Date.now() + 2_000;
    const results = await Promise.all(
      rooms.map(async (r) => {
        const out: number[] = [];
        while (Date.now() < until) out.push(await r.advance(R));
        return out;
      }),
    );
    const sec1 = await redisSecond(redis);
    const all = results.flat();
    const accepted = all.filter((v) => v >= 0);
    console.log(`[hammer] calls=${all.length} accepted=${accepted.length} redis seconds=${sec1 - sec0 + 1}`);
    expect(accepted.length).toBeLessThanOrEqual(sec1 - sec0 + 1);
    expect((await room.snapshot()).admitted).toBeLessThanOrEqual(R * (sec1 - sec0 + 1));
  });
});
