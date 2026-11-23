/**
 * Split votes on the seat shield — the measurement behind the article's tables (replaces the archived
 * split-vote-bench.ts). Probabilities are printed, not asserted; only safety is asserted (never two winners on a seat).
 *
 * Default run is short. Full run (200 rounds per cell, jitter 0–3 and 0–1 ms, both overlap sizes):
 *   EXAMPLES_FULL_BENCH=1 pnpm vitest run --config examples/systems/vitest.config.ts ticketing/split-votes
 */
import { afterEach, describe, expect, it } from 'vitest';
import type RedlockToolkit from '../../../src/index';
import { closeAll, freshPrefix, pod, redisPorts } from '../harness/redis';
import type { HoldResult } from './inventory';
import { seedSeats } from './seed';
import { SHIELD_TOOLKIT_CONFIG, SeatShield } from './shield';
import { createEnv } from './test-env';

const FULL = process.env.EXAMPLES_FULL_BENCH === '1';
const ROUNDS = FULL ? 200 : 20;
const JITTERS = FULL ? [3, 1] : [3];
const OVERLAP_CONTENDERS = FULL ? [10, 100] : [100];
// A timed-out test keeps running in the background and the next test's closeAll() would corrupt its numbers.
const TIMEOUT = FULL ? 20 * 60_000 : 60_000;

afterEach(closeAll);

type Config = { label: string; nodes: 'three' | 'one'; splitRetries: number };
const CONFIGS: Config[] = [
  { label: '3 nodes, retryCount 0', nodes: 'three', splitRetries: 0 },
  { label: '3 nodes + split retries', nodes: 'three', splitRetries: 2 },
  { label: '1 node', nodes: 'one', splitRetries: 0 },
];

/** Contender toolkits: one pod each. The two 3-node configs reuse the same pods; only the shield differs. */
function kits(n: number, nodes: Config['nodes'], jitterMs: number): RedlockToolkit[] {
  const keyPrefix = freshPrefix('split');
  const ports = nodes === 'three' ? redisPorts() : redisPorts().slice(0, 1);
  return Array.from({ length: n }, () => pod({ ...SHIELD_TOOLKIT_CONFIG, keyPrefix, ports, jitterMs: nodes === 'three' ? jitterMs : 0 }));
}

/** One round = every contender asks for its seat set at once; returns the winners. Asserts nobody shares a seat. */
async function round(shields: SeatShield[], event: string, sets: string[][]): Promise<number> {
  const res = await Promise.all(shields.map((s, i) => s.acquire(event, sets[i])));
  const owned = new Set<string>();
  let winners = 0;
  for (const [i, r] of res.entries()) {
    if (typeof r === 'string') continue;
    winners++;
    for (const seat of sets[i]) {
      expect(owned.has(seat), `seat ${seat} owned by two winners`).toBe(false);
      owned.add(seat);
    }
  }
  await Promise.all(res.map((r) => (typeof r === 'string' ? undefined : r.release().catch(() => undefined))));
  return winners;
}

const window = (): string[] => {
  const k = 2 + Math.floor(Math.random() * 3);
  const start = Math.floor(Math.random() * (12 - k + 1));
  return Array.from({ length: k }, (_, j) => `s${start + j}`);
};

const pct = (x: number) => `${(100 * x).toFixed(1)}%`;

describe(`split votes on the shield (${ROUNDS} rounds per cell${FULL ? ', full' : ''})`, () => {
  it('one hot seat: rate of rounds with NO winner — 3 nodes retryCount 0 vs 3 nodes + split retries vs 1 node (never two winners)', async () => {
    const table: string[] = [];
    for (const jitter of JITTERS) {
      for (const n of [3, 10, 100]) {
        const cells: string[] = [];
        for (const nodes of ['three', 'one'] as const) {
          const tks = kits(n, nodes, jitter);
          for (const cfg of CONFIGS.filter((c) => c.nodes === nodes)) {
            const shields = tks.map((t) => new SeatShield(t, { splitRetries: cfg.splitRetries }));
            let none = 0;
            for (let r = 0; r < ROUNDS; r++) if ((await round(shields, `${cfg.splitRetries}-r${r}`, shields.map(() => ['x']))) === 0) none++;
            cells.push(`${cfg.label}: ${pct(none / ROUNDS)}`);
          }
          await closeAll();
        }
        table.push(`jitter 0–${jitter} ms, ${String(n).padStart(3)} contenders | ${cells.join(' | ')}`);
      }
    }
    console.log(`[split votes: one seat, share of rounds with no winner]\n${table.join('\n')}`);
  }, TIMEOUT);

  it('overlapping groups (2–4 adjacent seats of a 12-seat row): groups seated per round (never a seat in two groups)', async () => {
    const table: string[] = [];
    for (const jitter of JITTERS) {
      for (const n of OVERLAP_CONTENDERS) {
        const cells: string[] = [];
        for (const nodes of ['three', 'one'] as const) {
          const tks = kits(n, nodes, jitter);
          for (const cfg of CONFIGS.filter((c) => c.nodes === nodes)) {
            const shields = tks.map((t) => new SeatShield(t, { splitRetries: cfg.splitRetries }));
            let seated = 0;
            for (let r = 0; r < ROUNDS; r++) seated += await round(shields, `${cfg.splitRetries}-r${r}`, shields.map(window));
            cells.push(`${cfg.label}: ${(seated / ROUNDS).toFixed(2)}`);
          }
          await closeAll();
        }
        table.push(`jitter 0–${jitter} ms, ${String(n).padStart(3)} contenders | ${cells.join(' | ')}`);
      }
    }
    console.log(`[split votes: overlapping groups, groups seated per round (max ≈ 4)]\n${table.join('\n')}`);
  }, TIMEOUT);

  it('end to end through holdSeats + Postgres, 10 contenders per seat: rounds where a free seat got no hold at all', async () => {
    const env = await createEnv('tix-split');
    try {
      const rounds = Math.min(ROUNDS, 50);
      const cells: string[] = [];
      for (const [ci, cfg] of CONFIGS.entries()) {
        const event = `split${ci}`;
        await seedSeats(env.admin, event, 'A', rounds, 1);
        const ports = cfg.nodes === 'three' ? redisPorts() : redisPorts().slice(0, 1);
        const pods = Array.from({ length: 10 }, () => env.pod({ ports, jitterMs: cfg.nodes === 'three' ? 3 : 0, shield: { splitRetries: cfg.splitRetries }, poolMax: 2 }));
        let none = 0;
        for (let r = 1; r <= rounds; r++) {
          const res: HoldResult[] = await Promise.all(
            pods.map((p, i) => p.inventory.holdSeats({ eventId: event, seatIds: [`A-${r}-1`], userId: `u${i}`, idempotencyKey: `${event}-${r}-${i}` })),
          );
          const ok = res.filter((x) => x.ok).length;
          expect(ok).toBeLessThanOrEqual(1);
          if (ok === 0) none++;
        }
        cells.push(`${cfg.label}: ${pct(none / rounds)}`);
        await closeAll();
      }
      console.log(`[split votes end to end: ${rounds} seats, 10 contenders each, jitter 0–3 ms, share of free seats left unsold]\n${cells.join(' | ')}`);
    } finally {
      await env.drop();
    }
  }, TIMEOUT);
});
