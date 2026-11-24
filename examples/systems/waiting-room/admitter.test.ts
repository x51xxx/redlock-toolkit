import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { afterEach, describe, expect, it } from 'vitest';
import RedlockToolkit, { ConsensusError } from '../../../src/index';
import { closeAll, connect, deadRedisPort, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { classify } from '../shared/lock-failure';
import { AdmitterPod, leaseResource, type AdmitterOptions, type PodOptions } from './admitter';
import { DEFAULT_AIMD, nextRate, type AimdPolicy } from './aimd';
import { HEALTHY, MutableHealth, RecordingPublisher } from './fakes';
import { redisSecond, roomOn, SECRET, waitFor } from './test-helpers';
import { WaitingRoom } from './waiting-room';

afterEach(closeAll);

const LEASE: AdmitterOptions = { ttl: 1_500, autoExtendThreshold: 600, tickMs: 250 };
const FIXED_100: AimdPolicy = { ...DEFAULT_AIMD, increase: 0, minRate: 100 }; // constant rate 100/s

interface Setup {
  prefix: string;
  port: number;
  health: MutableHealth;
  publisher: RecordingPublisher;
  admin: WaitingRoom;
}

async function setup(name: string, issued = 1_000_000_000): Promise<Setup> {
  const prefix = freshPrefix(name);
  const port = redisPorts()[0];
  const { room: admin, redis } = roomOn(port, prefix);
  await admin.startSale();
  await redis.set(admin.keys.seq, issued);
  return { prefix, port, health: new MutableHealth(), publisher: new RecordingPublisher(), admin };
}

/** One pod: its own lease toolkit (one node, as in the article) and its own queue connection. */
function startPod(s: Setup, opts: PodOptions = {}, toolkit?: RedlockToolkit, room?: WaitingRoom) {
  const tk = toolkit ?? pod({ ports: [s.port], keyPrefix: s.prefix });
  const r = room ?? roomOn(s.port, s.prefix).room;
  const p = new AdmitterPod(tk, r, { health: s.health, publisher: s.publisher }, { ...LEASE, retryEveryMs: 100, ...opts });
  return { tk, room: r, ap: p.start() };
}

/**
 * The tight bound: every accepted ADVANCE adds at most R x (now - last) and moves `tick` by exactly that gap, so
 * across any window `admitted` grows by at most R x (tick growth). One double advance in a second breaks it.
 */
function expectRateBound(before: { admitted: number; tick: number }, after: { admitted: number; tick: number }, R = 100) {
  expect(before.tick).toBeGreaterThan(0);
  expect(after.admitted - before.admitted).toBeLessThanOrEqual(R * (after.tick - before.tick));
}

const holders = (pods: Array<{ ap: AdmitterPod }>) => pods.filter((p) => p.ap.holding).length;

describe('admitter lease', () => {
  it('of three pods exactly one holds the lease; the others get ConsensusError (classify: busy) and retry', async () => {
    const s = await setup('lease-one');
    const pods = [startPod(s), startPod(s), startPod(s)];
    await waitFor('a holder', () => holders(pods) === 1);

    let maxHolders = 0;
    let samplesWithHolder = 0;
    let samples = 0;
    const until = Date.now() + 2_500;
    while (Date.now() < until) {
      const h = holders(pods);
      maxHolders = Math.max(maxHolders, h);
      samplesWithHolder += h === 1 ? 1 : 0;
      samples++;
      await sleep(10);
    }
    const probe = pod({ ports: [s.port], keyPrefix: s.prefix });
    const err = await probe.acquire(leaseResource('E1'), { ttl: 1_000, retryCount: 0 }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ConsensusError);
    expect(await classify(err)).toBe('busy');

    const busy = pods.map((p) => p.ap.stats.busy);
    console.log(`[lease-one] samples=${samples} with one holder=${samplesWithHolder} max holders=${maxHolders} lease runs=${pods.map((p) => p.ap.stats.leaseRuns)} busy retries=${busy}`);
    expect(maxHolders).toBe(1);
    expect(busy.reduce((a, b) => a + b, 0)).toBeGreaterThan(10);
    expect(pods.flatMap((p) => p.ap.stats.errors)).toEqual([]);
    expect(s.publisher.published.length).toBeGreaterThan(0);
    await Promise.all(pods.map((p) => p.ap.stop()));
  });

  it('graceful shutdown of the holder (stop loop, then toolkit.shutdown): another pod takes over within one retry interval', async () => {
    const s = await setup('lease-graceful');
    const pods = [startPod(s), startPod(s), startPod(s)];
    await waitFor('a holder', () => holders(pods) === 1);
    const holder = pods.find((p) => p.ap.holding)!;
    const t0 = Date.now();
    await holder.ap.stop();
    await holder.tk.shutdown();
    const rest = pods.filter((p) => p !== holder);
    await waitFor('takeover', () => holders(rest) === 1, 3_000, 5);
    const gap = Date.now() - t0;
    console.log(`[lease-graceful] takeover after ${gap} ms (retry interval 100 ms, ttl ${LEASE.ttl} ms)`);
    expect(holder.ap.stats.exits).toEqual(['stopped']);
    expect(gap).toBeLessThan(LEASE.ttl!); // released, so nobody waits for the TTL
    await Promise.all(rest.map((p) => p.ap.stop()));
  });

  it('holder pod dies (connections cut, lease not released): another pod takes over within ~TTL, the dead one reports errors', async () => {
    const s = await setup('lease-dead');
    // The victim is built from connections the test can cut.
    const leaseConn = connect(s.port);
    const roomConn = connect(s.port);
    const victimTk = new RedlockToolkit({ clients: [leaseConn], keyPrefix: s.prefix, logger: false, enableMetrics: false });
    victimTk.on('error', () => undefined);
    const victimRoom = new WaitingRoom(roomConn, { eventId: 'E1', prefix: s.prefix, secret: SECRET });
    const victim = startPod(s, {}, victimTk, victimRoom);
    await waitFor('victim holds', () => victim.ap.holding);
    const others = [startPod(s), startPod(s)];
    await sleep(300);
    expect(holders(others)).toBe(0);

    const t0 = Date.now();
    leaseConn.disconnect();
    roomConn.disconnect();
    await waitFor('takeover', () => holders(others) === 1, 5_000, 5);
    const gap = Date.now() - t0;
    await waitFor('victim surfaces the failure', () => victim.ap.stats.errors.length > 0);
    console.log(`[lease-dead] takeover after ${gap} ms (ttl ${LEASE.ttl} ms, retry 100 ms); victim errors: ${String(victim.ap.stats.errors[0])}`);
    expect(gap).toBeLessThanOrEqual(LEASE.ttl! + 1_000);
    expect(victim.ap.holding).toBe(false);
    await victim.ap.stop();
    await victimTk.shutdown();
    await Promise.all(others.map((p) => p.ap.stop()));
  });

  it('lease lost while the holder still believes it holds (key gone): two admitters overlap, the rate stays at R per Redis second', async () => {
    const s = await setup('lease-lost');
    const ticks: Array<{ pod: number; next: number; t: number }> = [];
    const mk = (i: number) =>
      startPod(s, { aimd: FIXED_100, initialRate: 100, onTick: ({ next }) => ticks.push({ pod: i, next, t: Date.now() }) });
    const victim = mk(0);
    await waitFor('victim holds and advanced once', () => victim.ap.holding && s.publisher.published.length > 0);
    const others = [mk(1), mk(2)];
    const probe = connect(s.port);
    const leaseKey = `${s.prefix}:${leaseResource('E1')}`;
    expect(await probe.exists(leaseKey)).toBe(1);

    const before = await s.admin.counters();
    const sec0 = await redisSecond(probe);
    const tDel = Date.now();
    await probe.del(leaseKey); // the lease is gone (expired during a pause, Redis restart without persistence, ...)
    let overlap = 0;
    const until = Date.now() + 3_000;
    while (Date.now() < until) {
      if (holders([victim, ...others]) > 1) overlap++;
      await sleep(10);
    }
    const sec1 = await redisSecond(probe);
    const after = await s.admin.counters();
    const staleTicks = ticks.filter((x) => x.pod === 0 && x.t > tDel);
    console.log(
      `[lease-lost] overlap samples=${overlap} victim ADVANCE calls after losing the lease=${staleTicks.length} (${staleTicks.map((x) => x.next)}) exits=${victim.ap.stats.exits}; admitted +${after.admitted - before.admitted} while tick moved ${after.tick - before.tick} s (${sec1 - sec0 + 1} Redis seconds)`,
    );
    expect(victim.ap.stats.exits).toContain('lease-lost');
    expect(staleTicks.length).toBeGreaterThanOrEqual(1); // the stale admitter really kept calling ADVANCE
    expect(holders([victim, ...others])).toBe(1);
    expectRateBound(before, after);
    await Promise.all([victim, ...others].map((p) => p.ap.stop()));
  });

  it('holder process frozen (SIGSTOP) past its TTL: another pod takes over; the resumed stale pod is aborted and the rate stays at R per Redis second', async () => {
    const s = await setup('lease-sigstop');
    const child = spawn(process.execPath, ['--import', 'tsx', join(__dirname, 'paused-pod.child.ts')], {
      env: { ...process.env, WR_PORT: String(s.port), WR_PREFIX: s.prefix, WR_SECRET: SECRET },
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    const events: Array<{ ev: string; t: number; next?: number; leaseAborted?: boolean }> = [];
    createInterface({ input: child.stdout! }).on('line', (l) => events.push(JSON.parse(l)));
    try {
      await waitFor('child holds the lease and ticks', () => events.some((e) => e.ev === 'tick' && e.next! >= 0), 20_000);
      const b = startPod(s, { aimd: FIXED_100, initialRate: 100 });
      await sleep(300);
      expect(b.ap.holding).toBe(false);

      const probe = connect(s.port);
      const before = await s.admin.counters();
      const sec0 = await redisSecond(probe);
      child.kill('SIGSTOP');
      const tStop = Date.now();
      await waitFor('B takes over', () => b.ap.holding, 5_000, 5);
      const takeover = Date.now() - tStop;
      await sleep(1_500);
      const tCont = Date.now();
      child.kill('SIGCONT');
      await waitFor('resumed child learns it lost the lease', () => events.some((e) => e.ev === 'abort' && e.t >= tCont), 5_000);
      await sleep(1_000);
      const sec1 = await redisSecond(probe);
      const after = await s.admin.counters();
      const delta = after.admitted - before.admitted;
      const stale = events.filter((e) => e.ev === 'tick' && e.t >= tCont);
      console.log(
        `[lease-sigstop] takeover ${takeover} ms after SIGSTOP; ticks of the resumed child: ${JSON.stringify(stale.map((e) => ({ next: e.next, leaseAborted: e.leaseAborted })))}; admitted +${delta} while tick moved ${after.tick - before.tick} s (${sec1 - sec0 + 1} Redis seconds)`,
      );
      expect(takeover).toBeLessThanOrEqual(LEASE.ttl! + 1_000);
      expectRateBound(before, after);
      expect(b.ap.holding).toBe(true);
      await b.ap.stop();
    } finally {
      child.kill('SIGCONT');
      child.kill('SIGTERM');
      if (child.exitCode === null) await once(child, 'exit');
    }
  });

  it('1.1.0: toolkit.shutdown() releases the lease but never aborts the signal; the orphaned loop keeps ticking and ADVANCE keeps the rate at R', async () => {
    const s = await setup('lease-orphan');
    const ticks: Array<{ pod: number; next: number }> = [];
    const opts = (i: number): PodOptions => ({ aimd: FIXED_100, initialRate: 100, tickMs: 1_000, onTick: ({ next }) => ticks.push({ pod: i, next }) });
    const a = startPod(s, opts(0));
    await waitFor('A holds', () => a.ap.holding);
    const lease = a.ap.lease!;

    await a.tk.shutdown(); // pod shutdown hook that forgot to stop the loop first
    const b = startPod(s, opts(1));
    await waitFor('B takes over', () => b.ap.holding, 3_000);
    expect(lease.aborted).toBe(false); // A's routine is never told
    expect(a.ap.holding).toBe(true);

    const probe = connect(s.port);
    const before = await s.admin.counters();
    const sec0 = await redisSecond(probe);
    const mark = ticks.length;
    await sleep(4_000);
    const sec1 = await redisSecond(probe);
    const after = await s.admin.counters();
    const window = ticks.slice(mark);
    const byPod = (i: number) => window.filter((t) => t.pod === i);
    const rejected = window.filter((t) => t.next === -1).length;
    const delta = after.admitted - before.admitted;
    console.log(
      `[lease-orphan] A ticks=${byPod(0).length} (accepted ${byPod(0).filter((t) => t.next >= 0).length}), B ticks=${byPod(1).length} (accepted ${byPod(1).filter((t) => t.next >= 0).length}), -1 answers=${rejected}; admitted +${delta} while tick moved ${after.tick - before.tick} s (${sec1 - sec0 + 1} Redis seconds)`,
    );
    expect(byPod(0).length).toBeGreaterThanOrEqual(2); // the orphan really keeps ticking
    expect(rejected).toBeGreaterThanOrEqual(1); // ... and loses seconds that were already advanced
    expectRateBound(before, after); // with CAS this would be ~2x
    await a.ap.stop(); // the app-level stop signal is what ends it
    expect(a.ap.stats.exits).toEqual(['stopped']);
    await b.ap.stop();
  });
});

describe('lease pitfalls', () => {
  // Up to 1.2.0 the check ran only after acquiring, outside using()'s try/finally, and the lease stayed locked
  // until its TTL. Since 1.3.0 toolkit.using() rejects the option before acquiring. This test shows the lease
  // is free afterwards; that acquire() is never called is pinned by tests/using-preflight.test.ts.
  it('(fixed in 1.3.0) using() rejects autoExtendThreshold >= ttl - 100 before acquiring: the lease stays free', async () => {
    const prefix = freshPrefix('lease-leak');
    const tk = pod({ ports: [redisPorts()[0]], keyPrefix: prefix });
    const probe = connect(redisPorts()[0]);
    let ran = false;
    await expect(
      tk.using('admitter:E1', async () => void (ran = true), { ttl: 1_000, autoExtendThreshold: 950, retryCount: 0 }),
    ).rejects.toThrow(/autoExtendThreshold/);
    expect(ran).toBe(false);
    expect(await probe.exists(`${prefix}:admitter:E1`)).toBe(0);
    const other = pod({ ports: [redisPorts()[0]], keyPrefix: prefix });
    const lease = await other.acquire('admitter:E1', { ttl: 1_000, retryCount: 0 });
    await lease.release();
  });
});

describe('AIMD', () => {
  it('rate grows additively while healthy, up to the cap', () => {
    const seq = [500];
    for (let i = 0; i < 30; i++) seq.push(nextRate(seq[seq.length - 1], HEALTHY));
    expect(seq.slice(0, 4)).toEqual([500, 700, 900, 1_100]);
    expect(Math.max(...seq)).toBe(5_000);
    expect(seq[seq.length - 1]).toBe(5_000);
  });

  it('rate drops multiplicatively (x0.7) on slow p95, errors or a full shop, down to the floor', () => {
    expect(nextRate(5_000, { ...HEALTHY, p95Ms: 400 })).toBe(3_500);
    expect(nextRate(3_500, { ...HEALTHY, errorRate: 0.05 })).toBe(2_450);
    expect(nextRate(2_450, { ...HEALTHY, activeShoppers: 10_000, shopperCap: 10_000 })).toBe(1_715);
    let r = 5_000;
    for (let i = 0; i < 30; i++) r = nextRate(r, { ...HEALTHY, p95Ms: 1_000 });
    expect(r).toBe(100);
  });

  it('the running admitter publishes the AIMD rate: up while healthy, x0.7 after the backend degrades', async () => {
    const s = await setup('aimd');
    const p = startPod(s);
    await waitFor('three healthy publications', () => s.publisher.published.length >= 3, 6_000);
    s.health.set({ p95Ms: 900 });
    const mark = s.publisher.published.length;
    await waitFor('a degraded publication', () => s.publisher.published.length >= mark + 1, 3_000);
    await p.ap.stop();
    const rates = s.publisher.published.map((x) => x.rate);
    console.log(`[aimd] published rates: ${rates.join(', ')}`);
    expect(rates.slice(0, 3)).toEqual([700, 900, 1_100]);
    const i = rates.findIndex((r, k) => k > 0 && r < rates[k - 1]);
    expect(rates[i]).toBe(Math.floor(rates[i - 1] * 0.7));
  });
});

describe('sold out vs all in carts', () => {
  it('no free seats but some held: publishes allInCarts with the rate capped at expected returns; queue stays open', async () => {
    const s = await setup('carts');
    const p = startPod(s);
    await waitFor('normal publication', () => s.publisher.last && !s.publisher.last.allInCarts);
    s.health.set({ seatsAvailable: 0, seatsHeld: 120, expectedReturnsPerSec: 7 });
    const st = await waitFor('allInCarts publication', () => s.publisher.last?.allInCarts && s.publisher.last);
    expect(st).toMatchObject({ soldOut: false, allInCarts: true, rate: 7 });
    expect((await s.admin.enqueue('newcomer')).status).toBe('queued');
    expect(p.ap.holding).toBe(true);
    await p.ap.stop();
  });

  it('AIMD stays put while allInCarts caps the rate: when seats come back the first rate is the pre-carts rate + one step, not a rate that kept climbing', async () => {
    const s = await setup('carts-aimd');
    const p = startPod(s);
    await waitFor('a normal publication', () => s.publisher.last && !s.publisher.last.allInCarts, 6_000);
    s.health.set({ seatsAvailable: 0, seatsHeld: 120, expectedReturnsPerSec: 7 });
    // Capped publications land once per accepted ADVANCE, i.e. once per Redis second.
    await waitFor('three capped publications', () => s.publisher.published.filter((x) => x.allInCarts).length >= 3, 10_000);
    s.health.set({ seatsAvailable: 60_000, seatsHeld: 0, expectedReturnsPerSec: undefined });
    const firstCapped = () => s.publisher.published.findIndex((x) => x.allInCarts);
    await waitFor('a normal publication after the carts', () => s.publisher.published.slice(firstCapped()).some((x) => !x.allInCarts), 6_000);
    await p.ap.stop();

    // Everything is derived from what the CDN got, not from when the test flipped the health reading.
    const pub = s.publisher.published;
    const i = firstCapped();
    const j = pub.findIndex((x, k) => k > i && !x.allInCarts);
    console.log(`[aimd + allInCarts] published rates: ${pub.map((x) => `${x.rate}${x.allInCarts ? '*' : ''}`).join(', ')} (* = allInCarts)`);
    expect(i).toBeGreaterThan(0);
    expect(j - i).toBeGreaterThanOrEqual(3);
    for (const x of pub.slice(i, j)) expect(x).toMatchObject({ allInCarts: true, soldOut: false, rate: 7 });
    // Healthy all along: a climbing AIMD would come back at pre + (j - i + 1) × 200; a frozen one at pre + 200.
    expect(pub[j].rate).toBe(pub[i - 1].rate + DEFAULT_AIMD.increase);
  });

  it('no free and no held seats: publishes soldOut once, closes the queue, the admitter exits', async () => {
    const s = await setup('soldout', 0);
    const waiting = await s.admin.enqueue('late-fan'); // n=1 while admitted is still 0 below
    const p = startPod(s);
    s.health.set({ seatsAvailable: 0, seatsHeld: 0 });
    await p.ap.done;
    expect(p.ap.stats.exits).toEqual(['sold-out']);
    expect(s.publisher.published).toHaveLength(1);
    expect(s.publisher.last).toMatchObject({ soldOut: true, allInCarts: false, rate: 0 });
    expect(await s.admin.enqueue('newcomer')).toEqual({ status: 'closed' });
    if (waiting.status !== 'queued') throw new Error('expected a ticket');
    expect(await s.admin.admit(waiting.ticket, 'late-fan')).toMatchObject({ status: 'sold-out' });
  });
});

describe('admitter fails closed', () => {
  it('lease Redis unreachable: the error surfaces as degraded (not busy), nothing is published, nobody is admitted', async () => {
    const s = await setup('dead-lease');
    const errors: unknown[] = [];
    const tk = pod({ ports: [deadRedisPort()], keyPrefix: s.prefix, circuitBreaker: { operationTimeout: 200, failureThreshold: 1_000 } });
    const p = startPod(s, { onError: (e) => errors.push(e) }, tk);
    await waitFor('an error', () => errors.length > 0);
    await p.ap.stop();
    expect(await classify(errors[0])).toBe('degraded');
    expect(p.ap.stats.busy).toBe(0);
    expect(s.publisher.published).toEqual([]);
    expect((await s.admin.snapshot()).admitted).toBe(0);
  });

  it('queue Redis lost mid-run: the error surfaces, publications stop, the CDN keeps the last state', async () => {
    const s = await setup('dead-queue');
    const errors: unknown[] = [];
    const queueConn = connect(s.port);
    const room = new WaitingRoom(queueConn, { eventId: 'E1', prefix: s.prefix, secret: SECRET });
    const p = startPod(s, { onError: (e) => errors.push(e) }, undefined, room);
    await waitFor('a publication', () => s.publisher.published.length >= 1);
    queueConn.disconnect();
    await waitFor('the error', () => errors.length > 0);
    const count = s.publisher.published.length;
    await sleep(1_200);
    await p.ap.stop();
    console.log(`[dead-queue] error: ${String(errors[0])}; last published: ${JSON.stringify(s.publisher.last)}`);
    expect(s.publisher.published.length).toBe(count);
    expect(s.publisher.last?.soldOut).toBe(false);
  });

  it('health read fails: no advance and no publication (never mistaken for "0 seats"), the error surfaces', async () => {
    const s = await setup('dead-health');
    s.health.failWith = new Error('metrics backend down');
    const errors: unknown[] = [];
    const p = startPod(s, { onError: (e) => errors.push(e) });
    await waitFor('an error', () => errors.length >= 2);
    await p.ap.stop();
    expect(String(errors[0])).toContain('metrics backend down');
    expect(s.publisher.published).toEqual([]);
    expect(await s.admin.snapshot()).toMatchObject({ admitted: 0, closed: false });
  });
});
