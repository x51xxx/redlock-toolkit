/**
 * Soft limits with the library semaphore, on real Redis nodes.
 * Claims: quorum over-admission up to ⌊N·K/Q⌋ (reachable, never exceeded), strict K on one node, self-release by
 * Redis time, idempotent re-acquire, mixed-TTL hazard (R5), extension under permit.using(), shutdown().
 */
import { afterEach, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';
import { ConsensusError, SemaphoreFullError } from '../../../src/index';
import { closeAll, connect, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { FakeNvencPool } from './fake-nvenc';
import { SoftBudget, maxHolders, quorum, safeMaxPermits } from './soft-budget';
import { Gate, closeKits, connectDb, kit, overAdmissionPlan, preload, redisNow } from './test-helpers';

afterEach(async () => {
  await closeKits();
  await closeAll();
});

const semKey = (keyPrefix: string, resource: string) => `${keyPrefix}:sem:${resource}`;

/**
 * Drives ⌊N·K/Q⌋ contenders through a gate so that every node sees "its" K holders first and everybody else
 * after it is full. No node ever has more than K entries, yet every contender collects a quorum of yes votes.
 */
async function reproduceWorstCase(nodes: Array<() => Redis>, maxPermits: number) {
  const n = nodes.length;
  const plan = overAdmissionPlan(n, maxPermits);
  const keyPrefix = freshPrefix('sem-worst');
  const raws = nodes.map((make) => make());
  await Promise.all(raws.map(preload));

  const gate = new Gate();
  const holders = plan.map((_, h) =>
    kit(
      nodes.map((make, node) => gate.client(make(), h, node)),
      { keyPrefix, circuitBreaker: { operationTimeout: 20_000 } },
    ),
  );
  const opts = { maxPermits, ttl: 60_000, retryCount: 0 };
  const settled = Promise.allSettled(holders.map((tk) => tk.acquireSemaphore('h2h', opts)));
  await gate.waitFor(plan.length * n);

  // Node by node: first the holders assigned to it (each is admitted), then everybody else (node is full).
  for (let node = 0; node < n; node++) {
    for (let h = 0; h < plan.length; h++) {
      if (plan[h].includes(node)) expect(((await gate.pass(h, node)) as number[])[0]).toBe(1);
    }
  }
  for (let node = 0; node < n; node++) {
    for (let h = 0; h < plan.length; h++) {
      if (!plan[h].includes(node)) expect(((await gate.pass(h, node)) as number[])[0]).toBe(0);
    }
  }
  const results = await settled;
  gate.open();
  const admitted = results.filter((r) => r.status === 'fulfilled').length;
  const perNode = await Promise.all(raws.map((r) => r.zcard(semKey(keyPrefix, 'h2h'))));

  // A late, ungated contender is refused: the worst case is a ceiling, not a leak.
  const late = kit(nodes.map((make) => make()), { keyPrefix });
  const lateErr = await late.acquireSemaphore('h2h', opts).catch((e) => e);
  return { admitted, perNode, lateErr };
}

describe('soft limit: the library semaphore (1.3.0)', () => {
  describe('over-admission on several independent nodes', () => {
    const rows: Array<[number, number]> = [
      [3, 2],
      [3, 8],
      [3, 12],
    ];
    for (const [n, k] of rows) {
      it(`N=${n}, K=${k}: a semaphore on healthy nodes admits ⌊N·K/Q⌋ = ${maxHolders(n, k)} holders when arrival order differs per node, while no node holds more than K`, async () => {
        const ports = redisPorts();
        const { admitted, perNode, lateErr } = await reproduceWorstCase(
          ports.map((p) => () => connect(p)),
          k,
        );
        console.log(`[sem worst case] N=${n} K=${k} Q=${quorum(n)}: admitted ${admitted}, bound ${maxHolders(n, k)}, per-node ZCARD ${perNode.join('/')}`);
        expect(admitted).toBe(maxHolders(n, k));
        expect(admitted).toBeGreaterThan(k);
        expect(perNode.every((c) => c === k)).toBe(true);
        expect(lateErr).toBeInstanceOf(SemaphoreFullError);
      });
    }

    it('N=5 (emulated as 5 logical databases on 3 redis-server processes), K=3: 5 holders, matching the article table', async () => {
      const [a, b, c] = redisPorts();
      const nodes: Array<[number, number]> = [[a, 0], [b, 0], [c, 0], [a, 1], [b, 1]];
      const { admitted, perNode, lateErr } = await reproduceWorstCase(
        nodes.map(([p, db]) => () => connectDb(p, db)),
        3,
      );
      console.log(`[sem worst case] N=5 K=3 Q=3 (emulated): admitted ${admitted}, per-node ZCARD ${perNode.join('/')}`);
      expect(admitted).toBe(5);
      expect(perNode.every((x) => x === 3)).toBe(true);
      expect(lateErr).toBeInstanceOf(SemaphoreFullError);
    });

    it('N=3, K=2 with random 0–5 ms network jitter: over-admission happens without any failure, and never exceeds ⌊N·K/Q⌋ = 3', async () => {
      const keyPrefix = freshPrefix('sem-jitter');
      const contenders = Array.from({ length: 6 }, () => pod({ keyPrefix, jitterMs: 5 }));
      await sleep(200); // script preload
      const rounds = 300;
      const histogram = new Map<number, number>();
      for (let round = 0; round < rounds; round++) {
        const res = await Promise.allSettled(
          contenders.map((tk) => tk.acquireSemaphore(`r${round}`, { maxPermits: 2, ttl: 60_000, retryCount: 0 })),
        );
        const admitted = res.filter((r) => r.status === 'fulfilled').length;
        histogram.set(admitted, (histogram.get(admitted) ?? 0) + 1);
        expect(admitted).toBeLessThanOrEqual(maxHolders(3, 2)); // strict: pigeonhole over equal long TTLs
      }
      const over = [...histogram].filter(([a]) => a > 2).reduce((s, [, c]) => s + c, 0);
      const dist = [...histogram].sort((x, y) => x[0] - y[0]).map(([a, c]) => `${a} holders: ${c}`).join(', ');
      console.log(`[sem jitter] 6 contenders, K=2, 3 nodes, ${rounds} rounds → ${dist}; rounds with > K holders: ${over} (${((100 * over) / rounds).toFixed(1)}%)`);
      expect(over).toBeGreaterThan(0); // the article's claim: ordinary latency spread is enough
    });

    it('safeMaxPermits: the largest K whose worst case fits a physical cap (16 NVENC sessions → 11 on 3 nodes, 16 on 1 node)', () => {
      expect(maxHolders(3, 12)).toBe(18);
      expect(maxHolders(3, 11)).toBe(16);
      expect(safeMaxPermits(3, 16)).toBe(11);
      expect(safeMaxPermits(1, 16)).toBe(16);
      expect(maxHolders(5, 3)).toBe(5);
    });
  });

  it('one node: 40 jobs from 8 pods with jitter never run more than K=4 encoder sessions at once (strict), and K is actually reached', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-one');
    const gpu = new FakeNvencPool(4); // physical cap = K: any over-admission shows up as a refusal
    const budgets = Array.from(
      { length: 8 },
      () =>
        new SoftBudget(pod({ ports: [p], keyPrefix, jitterMs: 2 }), 'nvenc:eu', {
          maxPermits: 4, ttl: 2_000, autoExtendThreshold: 800, retryCount: 1_000, retryDelay: 15, retryJitter: 15,
        }),
    );
    const started = Date.now();
    await Promise.all(
      Array.from({ length: 40 }, (_, i) =>
        budgets[i % 8].run((signal) => gpu.encode(20 + Math.random() * 40, signal), `pod-${i % 8}:job-${i}`),
      ),
    );
    console.log(`[sem one node] 40 jobs, K=4: peak ${gpu.peak}, refused ${gpu.refused}, ${Date.now() - started} ms`);
    expect(gpu.refused).toBe(0);
    expect(gpu.peak).toBeLessThanOrEqual(4);
    expect(gpu.peak).toBe(4);
    expect(gpu.completed).toBe(40);
  });

  it('permit.using() keeps extending a permit past its TTL while the job runs: another pod stays out for the whole job', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-extend');
    const opts = { maxPermits: 1, ttl: 1_000, autoExtendThreshold: 600, retryCount: 0, retryDelay: 0, retryJitter: 0 };
    const budget = new SoftBudget(pod({ ports: [p], keyPrefix }), 'warmup:zone-a', opts);
    const other = pod({ ports: [p], keyPrefix });
    let done = false;
    const job = budget.run(async (signal) => {
      const { work } = await import('./abort-bridge');
      await work(2_500, signal);
      done = true;
    });
    await sleep(50);
    let refusals = 0;
    while (!done) {
      const err = await other.acquireSemaphore('warmup:zone-a', { maxPermits: 1, ttl: 1_000, retryCount: 0 }).then(
        async (permit) => {
          await permit.release();
          return null;
        },
        (e) => e,
      );
      if (done) break;
      expect(err).toBeInstanceOf(SemaphoreFullError);
      refusals++;
      await sleep(100);
    }
    await job;
    console.log(`[sem extend] ttl 1000 ms, job 2500 ms: other pod refused ${refusals} times, never admitted`);
    expect(refusals).toBeGreaterThanOrEqual(3);
  });

  it('the LockSignal→AbortSignal bridge stops the job when the permit cannot be extended (key deleted under it); the reason is a ConsensusError', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-bridge');
    const raw = connect(p);
    const gpu = new FakeNvencPool(1);
    const budget = new SoftBudget(pod({ ports: [p], keyPrefix }), 'nvenc:eu', {
      maxPermits: 1, ttl: 400, autoExtendThreshold: 200, retryCount: 0, retryDelay: 0, retryJitter: 0,
    });
    const started = Date.now();
    const job = budget.run((signal) => gpu.encode(5_000, signal)).catch((e) => e);
    await sleep(50);
    await raw.del(semKey(keyPrefix, 'nvenc:eu')); // e.g. failover to a replica that never saw the permit
    const err = await job;
    const elapsed = Date.now() - started;
    console.log(`[sem bridge] job aborted after ${elapsed} ms: ${String(err)}`);
    expect(err).toBeInstanceOf(ConsensusError); // PINNED 1.3.0: not PermitExtensionError
    expect(gpu.aborted).toBe(1);
    expect(gpu.completed).toBe(0);
    expect(elapsed).toBeLessThan(1_500);
  });

  it('a pod that dies without release or shutdown frees its permit once the TTL passes by REDIS time (score = TIME + ttl)', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-crash');
    const raw = connect(p);
    const doomedConn = connect(p);
    const doomed = kit([doomedConn], { keyPrefix });
    const ttl = 800;
    await doomed.acquireSemaphore('gpu', { maxPermits: 1, ttl, identifier: 'pod-a:job-1' });
    const score = Number(await raw.zscore(semKey(keyPrefix, 'gpu'), 'pod-a:job-1'));
    const now = await redisNow(raw);
    expect(score - now).toBeGreaterThan(ttl - 100);
    expect(score - now).toBeLessThanOrEqual(ttl);
    doomedConn.disconnect(); // the pod is gone: nothing will ever release its permit

    const survivor = pod({ ports: [p], keyPrefix });
    const started = Date.now();
    let refused = 0;
    let lastRefusedAt = 0;
    for (;;) {
      const before = await redisNow(raw);
      const res = await survivor.acquireSemaphore('gpu', { maxPermits: 1, ttl: 5_000, retryCount: 0 }).catch((e) => e);
      if (!(res instanceof Error)) break;
      expect(res).toBeInstanceOf(SemaphoreFullError);
      refused++;
      lastRefusedAt = before;
      expect(Date.now() - started).toBeLessThan(5_000);
      await sleep(20);
    }
    const freedAt = await redisNow(raw);
    console.log(`[sem crash] permit freed after ${Date.now() - started} ms (ttl ${ttl}), refused ${refused} times`);
    expect(refused).toBeGreaterThan(0);
    expect(lastRefusedAt).toBeLessThan(score); // refused only while Redis time was before the score
    expect(freedAt).toBeGreaterThanOrEqual(score); // admitted only after it
  });

  it('re-acquire with the same identifier (a restarted pod retrying the job) refreshes the permit instead of taking a second one', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-reacq');
    const raw = connect(p);
    const key = semKey(keyPrefix, 'nvenc');
    const opts = { maxPermits: 2, ttl: 5_000, retryCount: 0 };
    await pod({ ports: [p], keyPrefix }).acquireSemaphore('nvenc', { ...opts, identifier: 'pod-a:job-42' });
    const first = Number(await raw.zscore(key, 'pod-a:job-42'));
    await sleep(20);
    await pod({ ports: [p], keyPrefix }).acquireSemaphore('nvenc', { ...opts, identifier: 'pod-a:job-42' });
    expect(await raw.zcard(key)).toBe(1);
    expect(Number(await raw.zscore(key, 'pod-a:job-42'))).toBeGreaterThan(first);

    const other = pod({ ports: [p], keyPrefix });
    await other.acquireSemaphore('nvenc', { ...opts, identifier: 'pod-b:job-7' }); // the second permit is still free
    await expect(other.acquireSemaphore('nvenc', { ...opts, identifier: 'pod-c:job-9' })).rejects.toBeInstanceOf(SemaphoreFullError);
  });

  it('PINNED 1.3.0: a refresh-only re-acquire does not move the ZSET expiry (no PEXPIRE), so the permit vanishes at 2×ttl after the first admission while its holder still believes it is valid', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-refresh');
    const raw = connect(p);
    const key = semKey(keyPrefix, 'gpu');
    const holder = pod({ ports: [p], keyPrefix });
    const opts = { maxPermits: 1, ttl: 1_000, retryCount: 0, identifier: 'pod-a:job-1' };
    await holder.acquireSemaphore('gpu', opts); // admission: PEXPIRE key 2000
    // Refresh twice, each time while the permit is still alive (score not reached): only the score moves.
    let refreshed = null as Awaited<ReturnType<typeof holder.acquireSemaphore>> | null;
    for (let i = 0; i < 2; i++) {
      await sleep(650);
      expect(await raw.zscore(key, 'pod-a:job-1')).not.toBeNull();
      refreshed = await holder.acquireSemaphore('gpu', opts); // refresh: score = now + 1000, key TTL untouched
    }
    const [pttl, score, now] = [await raw.pttl(key), Number(await raw.zscore(key, 'pod-a:job-1')), await redisNow(raw)];
    console.log(`[sem refresh] after refresh: permit score in ${score - now} ms, key PTTL ${pttl} ms`);
    expect(pttl).toBeGreaterThan(0);
    expect(pttl).toBeLessThan(score - now - 100);
    // The holder's local validity outlives the key: it will believe it holds the permit after the key is gone.
    expect(refreshed!.expiration).toBeGreaterThan(Date.now() + pttl + 100);

    const until = Date.now() + 3_000;
    while ((await raw.exists(key)) === 1 && Date.now() < until) await sleep(10);
    expect(await raw.exists(key)).toBe(0);
    const intruder = await pod({ ports: [p], keyPrefix }).acquireSemaphore('gpu', { maxPermits: 1, ttl: 1_000, retryCount: 0 });
    expect(intruder.isValid).toBe(true); // a second holder got in with K = 1
  });

  it('PINNED 1.3.0: two live attempts with the same identifier share one permit, so the first one releasing frees the slot under the second', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-same-id');
    const raw = connect(p);
    const opts = { maxPermits: 1, ttl: 30_000, retryCount: 0, identifier: 'pod-a:job-1' };
    const first = await pod({ ports: [p], keyPrefix }).acquireSemaphore('gpu', opts);
    const second = await pod({ ports: [p], keyPrefix }).acquireSemaphore('gpu', opts); // duplicate delivery of the job
    await first.release();
    expect(await raw.zscore(semKey(keyPrefix, 'gpu'), 'pod-a:job-1')).toBeNull();
    expect(second.isValid).toBe(true);
    await pod({ ports: [p], keyPrefix }).acquireSemaphore('gpu', { maxPermits: 1, ttl: 30_000, retryCount: 0 }); // admitted beside it
  });

  it('PINNED 1.3.0 (R5): a short-TTL admission sets PEXPIRE ttl*2 on the whole ZSET, so a long-TTL permit disappears early', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-r5');
    const raw = connect(p);
    const key = semKey(keyPrefix, 'llm');
    const a = pod({ ports: [p], keyPrefix });
    const long = await a.acquireSemaphore('llm', { maxPermits: 2, ttl: 60_000, identifier: 'long' });
    await a.acquireSemaphore('llm', { maxPermits: 2, ttl: 300, identifier: 'short' });
    const pttl = await raw.pttl(key);
    console.log(`[sem R5] key PTTL after the 300 ms admission: ${pttl} ms (long permit expects 60000)`);
    expect(pttl).toBeLessThanOrEqual(600);

    const until = Date.now() + 3_000;
    while ((await raw.exists(key)) === 1 && Date.now() < until) await sleep(10);
    expect(await raw.zscore(key, 'long')).toBeNull();
    expect(long.isValid).toBe(true); // locally the 60 s permit is fine
    const b = pod({ ports: [p], keyPrefix });
    await b.acquireSemaphore('llm', { maxPermits: 2, ttl: 60_000 });
    await b.acquireSemaphore('llm', { maxPermits: 2, ttl: 60_000 }); // two more fit: the long permit no longer counts
  });

  it('shutdown() releases every permit the pod holds (so a permit per HTTP session dies with any pod restart)', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-shutdown');
    const raw = connect(p);
    const a = kit([connect(p)], { keyPrefix });
    for (let i = 0; i < 3; i++) await a.acquireSemaphore('gpu', { maxPermits: 3, ttl: 60_000 });
    await a.acquireSemaphore('llm', { maxPermits: 8, ttl: 60_000 });
    expect(a.activeSemaphores.size).toBe(4); // every unreleased permit is held in the pod's memory
    const b = pod({ ports: [p], keyPrefix });
    await expect(b.acquireSemaphore('gpu', { maxPermits: 3, ttl: 60_000 })).rejects.toBeInstanceOf(SemaphoreFullError);

    await a.shutdown();
    expect(await raw.zcard(semKey(keyPrefix, 'gpu'))).toBe(0);
    expect(await raw.zcard(semKey(keyPrefix, 'llm'))).toBe(0);
    for (let i = 0; i < 3; i++) await b.acquireSemaphore('gpu', { maxPermits: 3, ttl: 60_000 }); // long TTL: freed, not expired
  });

  it('PINNED 1.3.0: permits are tracked by identifier, so one stable identifier on two resources leaves the first permit behind on shutdown()', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-shutdown-id');
    const raw = connect(p);
    const a = kit([connect(p)], { keyPrefix });
    await a.acquireSemaphore('gpu', { maxPermits: 2, ttl: 60_000, identifier: 'pod-a:job-1' });
    await a.acquireSemaphore('llm', { maxPermits: 2, ttl: 60_000, identifier: 'pod-a:job-1' });
    expect(a.activeSemaphores.size).toBe(1);
    await a.shutdown();
    const left = { gpu: await raw.zscore(semKey(keyPrefix, 'gpu'), 'pod-a:job-1'), llm: await raw.zscore(semKey(keyPrefix, 'llm'), 'pod-a:job-1') };
    console.log(`[sem shutdown same id] after shutdown: gpu permit ${left.gpu ? 'still held' : 'released'}, llm permit ${left.llm ? 'still held' : 'released'}`);
    expect(left.llm).toBeNull();
    expect(left.gpu).not.toBeNull();
  });

  it('SoftBudget scopes the identifier by resource: the same job id on two budgets keeps two permits, and shutdown() releases both', async () => {
    const [p] = redisPorts();
    const keyPrefix = freshPrefix('sem-budget-scope');
    const raw = connect(p);
    const a = kit([connect(p)], { keyPrefix });
    const opts = { maxPermits: 2, ttl: 60_000, autoExtendThreshold: 1_000, retryCount: 0, retryDelay: 0, retryJitter: 0 };
    let release!: () => void;
    const hold = new Promise<void>((resolve) => (release = resolve));
    const started: string[] = [];
    const job = (name: string) => async () => {
      started.push(name);
      await hold;
      return name;
    };
    const runs = [new SoftBudget(a, 'gpu', opts).run(job('gpu'), 'pod-a:job-1'), new SoftBudget(a, 'llm', opts).run(job('llm'), 'pod-a:job-1')];
    const deadline = Date.now() + 5_000;
    while (started.length < 2 && Date.now() < deadline) await sleep(10);
    expect(started.sort()).toEqual(['gpu', 'llm']);
    expect(await raw.zscore(semKey(keyPrefix, 'gpu'), 'gpu:pod-a:job-1')).not.toBeNull();
    expect(await raw.zscore(semKey(keyPrefix, 'llm'), 'llm:pod-a:job-1')).not.toBeNull();
    expect(a.activeSemaphores.size).toBe(2);
    await a.shutdown();
    expect(await raw.zcard(semKey(keyPrefix, 'gpu'))).toBe(0);
    expect(await raw.zcard(semKey(keyPrefix, 'llm'))).toBe(0);
    release();
    await Promise.allSettled(runs);
  });
});
