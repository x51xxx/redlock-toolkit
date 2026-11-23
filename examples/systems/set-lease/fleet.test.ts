import { afterEach, describe, expect, it } from 'vitest';
import type RedlockToolkit from '../../../src/index';
import { closeAll, connect, deadRedisPort, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { FakeLlm, OccupancyProbe, type AgentTask, type FleetDeps } from './agent-fleet';
import { FakeGitRemote } from './fake-git-remote';
import { FleetScheduler, runFleet, type FleetWorker } from './scheduler';
import type { LeaseContext } from './set-lease';
import { deferred, keysOn, prng, waitUntil } from './test-kit';

afterEach(closeAll);

const PACKAGES = ['core', 'billing', 'auth', 'ui', 'api', 'docs', 'search', 'infra'];
const HOT = ['core', 'billing', 'auth'];

/** Overlapping sets, biased to hot packages, plus deliberately opposite orderings of the same pair. */
function fleetTasks(n: number, seed: number): AgentTask[] {
  const rnd = prng(seed);
  const tasks: AgentTask[] = [];
  for (let i = 0; i < n; i++) {
    const size = 1 + Math.floor(rnd() * 4);
    const set = new Set<string>();
    while (set.size < size) set.add(rnd() < 0.6 ? HOT[Math.floor(rnd() * HOT.length)] : PACKAGES[Math.floor(rnd() * PACKAGES.length)]);
    tasks.push({ id: `task-${i}`, packages: [...set], steps: 2 + Math.floor(rnd() * 3) });
  }
  for (let i = 0; i < 6; i++) {
    tasks.push({ id: `ab-${i}`, packages: ['billing', 'auth'], steps: 2 });
    tasks.push({ id: `ba-${i}`, packages: ['auth', 'billing'], steps: 2 });
  }
  return tasks;
}

function workersOn(pods: RedlockToolkit[], perPod: number): FleetWorker[] {
  return pods.flatMap((toolkit, p) =>
    Array.from({ length: perPod }, (_, w) => ({ agentId: `agent-p${p}w${w}`, toolkit })),
  );
}

function deps(probe: OccupancyProbe): FleetDeps {
  return {
    remote: new FakeGitRemote(),
    llm: new FakeLlm({ stepMs: () => 5 + Math.floor(Math.random() * 15) }),
    probe,
    // TTL far above the work (tens of ms): no lease may be lost in these scenarios, even under CPU contention.
    lease: { ttl: 4_000, autoExtendThreshold: 2_000 },
  };
}

/** Every package's head must equal the number of merged tasks that touched it: no lost or duplicated merge. */
function expectMainConsistent(d: FleetDeps, tasks: AgentTask[]): void {
  for (const pkg of PACKAGES) {
    const touching = tasks.filter((t) => t.packages.includes(pkg));
    expect(d.remote.head(pkg).rev, pkg).toBe(touching.length);
    expect(d.remote.head(pkg).content.length, pkg).toBe(touching.reduce((a, t) => a + t.steps, 0));
  }
}

/**
 * After everything is released no key may survive on a quorum of nodes. A key on ONE node may still be there right
 * after the run: release() returns at quorum, the lagging node's DEL lands a moment later. Re-read after 300 ms:
 * what is gone was release lag; what stays is an orphan (a late acquire write that landed after the release — the
 * jitter model delays each command independently, which one TCP connection would not). Both printed.
 */
async function expectNoQuorumLeftovers(keyPrefix: string): Promise<void> {
  const scan = async () => {
    const seen = new Map<string, number>();
    for (const port of redisPorts()) for (const k of (await keysOn(port, keyPrefix)).keys()) seen.set(k, (seen.get(k) ?? 0) + 1);
    return seen;
  };
  const first = await scan();
  for (const [k, n] of first) expect(n, k).toBe(1);
  if (first.size === 0) return;
  await sleep(300);
  const later = await scan();
  console.log(`  leftovers right after the run: ${first.size} (single-node); still there after 300 ms (orphans until TTL): ${later.size}`);
  for (const [k, n] of later) expect(n, k).toBe(1);
}

describe('set lease: agent fleet on overlapping package sets', () => {
  it('3 nodes, 4 pods × 3 agents, jitter: per-package occupancy never exceeds 1, every task completes, no merge conflict, no deadlock (AB and BA orderings included)', async () => {
    const keyPrefix = freshPrefix('fleet');
    const pods = Array.from({ length: 4 }, () => pod({ keyPrefix, jitterMs: 3 }));
    const probe = new OccupancyProbe();
    const d = deps(probe);
    const tasks = fleetTasks(48, 42);
    const scheduler = new FleetScheduler({ backoffMs: [5, 30] });
    tasks.forEach((t) => scheduler.submit(t));

    const { elapsedMs, allDone } = await runFleet(scheduler, workersOn(pods, 3), d, { deadlineMs: 40_000 });
    const totals = scheduler.totals();
    console.log(
      `[fleet 3 nodes] ${tasks.length} tasks in ${elapsedMs} ms; attempts ${totals.attempts}, busy reschedules ${totals.busy}, ` +
        `blind ${totals.blind}, lease lost ${totals.leaseLost}, merge conflicts ${totals.conflicts}, errors ${totals.errors}, ` +
        `LLM steps ${d.llm.calls.length}, max occupancy ${probe.maxOverall()}`,
    );

    expect(allDone).toBe(true);
    expect(probe.maxOverall()).toBe(1);
    expect(probe.overlaps).toEqual([]);
    expect(totals.conflicts).toBe(0); // the lease prevented every wasted PR
    expect(totals.leaseLost).toBe(0);
    expect(totals.errors).toBe(0);
    expect(d.remote.count('reject')).toBe(0);
    expect(d.remote.count('merge')).toBe(tasks.length);
    // Exactly one LLM run per task: nobody burned tokens on work that was thrown away.
    expect(d.llm.calls.length).toBe(tasks.reduce((a, t) => a + t.steps, 0));
    expectMainConsistent(d, tasks);
    expect(totals.busy).toBeGreaterThan(0); // the scenario really had contention
    await expectNoQuorumLeftovers(keyPrefix);
  });

  it('opposite orderings passed straight to acquire (["a","b"] vs ["b","a"], unsorted, 3 nodes, jitter): both sides finish 30 cycles each — the per-node script is atomic, so ordering cannot deadlock', async () => {
    const keyPrefix = freshPrefix('abba');
    const x = pod({ keyPrefix, jitterMs: 3 });
    const y = pod({ keyPrefix, jitterMs: 3 });
    let inside = 0;
    let maxInside = 0;
    let failures = 0;
    const side = async (tk: RedlockToolkit, order: string[]) => {
      for (let done = 0; done < 30; ) {
        try {
          const lock = await tk.acquire(order, { ttl: 4_000, retryCount: 0 });
          inside++;
          maxInside = Math.max(maxInside, inside);
          await sleep(1);
          inside--;
          await lock.release();
          done++;
        } catch {
          failures++;
          await sleep(Math.random() * 5);
        }
      }
    };
    const started = Date.now();
    await Promise.all([side(x, ['a', 'b']), side(y, ['b', 'a'])]);
    console.log(`[AB/BA unsorted] 60 critical sections in ${Date.now() - started} ms, ${failures} failed attempts`);
    expect(maxInside).toBe(1);
    await expectNoQuorumLeftovers(keyPrefix);
  });

  it('one node is enough for an efficiency lease: the same fleet on a single node — occupancy 1, every task completes, no conflicts', async () => {
    const keyPrefix = freshPrefix('fleet1');
    const [port] = redisPorts();
    const pods = Array.from({ length: 3 }, () => pod({ keyPrefix, ports: [port], jitterMs: 2 }));
    const probe = new OccupancyProbe();
    const d = deps(probe);
    const tasks = fleetTasks(30, 7);
    const scheduler = new FleetScheduler();
    tasks.forEach((t) => scheduler.submit(t));
    const { elapsedMs, allDone } = await runFleet(scheduler, workersOn(pods, 3), d, { deadlineMs: 30_000 });
    const totals = scheduler.totals();
    console.log(`[fleet 1 node] ${tasks.length} tasks in ${elapsedMs} ms; attempts ${totals.attempts}, busy ${totals.busy}`);
    expect(allDone).toBe(true);
    expect(probe.maxOverall()).toBe(1);
    expect(totals.conflicts + totals.leaseLost + totals.errors + totals.blind).toBe(0);
    expectMainConsistent(d, tasks);
  });

  it('3 nodes with one node down (the last one): the fleet still runs on quorum — occupancy 1, every task completes', async () => {
    const keyPrefix = freshPrefix('fleet-q');
    const [a, b] = redisPorts();
    const ports = [a, b, deadRedisPort()];
    const cb = { operationTimeout: 300, failureThreshold: 3, resetTimeout: 60_000 };
    const pods = Array.from({ length: 3 }, () => pod({ keyPrefix, ports, jitterMs: 2, circuitBreaker: cb }));
    const probe = new OccupancyProbe();
    const d = deps(probe);
    const tasks = fleetTasks(24, 11);
    const scheduler = new FleetScheduler();
    tasks.forEach((t) => scheduler.submit(t));
    const { elapsedMs, allDone } = await runFleet(scheduler, workersOn(pods, 3), d, { deadlineMs: 40_000 });
    const totals = scheduler.totals();
    console.log(`[fleet 2 of 3 nodes] ${tasks.length} tasks in ${elapsedMs} ms; attempts ${totals.attempts}, busy ${totals.busy}, blind ${totals.blind}`);
    expect(allDone).toBe(true);
    expect(probe.maxOverall()).toBe(1);
    expect(totals.conflicts + totals.leaseLost + totals.errors).toBe(0);
    expectMainConsistent(d, tasks);
  });
});

describe('set lease: starvation of wide tasks (measured)', () => {
  const WIDE = Array.from({ length: 15 }, (_, i) => `hot${String(i).padStart(2, '0')}`);

  async function starvationRun(agingMs: number | undefined, windowMs: number) {
    const keyPrefix = freshPrefix('starve');
    const [port] = redisPorts();
    const pods = [pod({ keyPrefix, ports: [port] }), pod({ keyPrefix, ports: [port] })];
    const d: FleetDeps = {
      remote: new FakeGitRemote(),
      llm: new FakeLlm({ stepMs: () => 20 + Math.floor(Math.random() * 20) }),
      lease: { ttl: 4_000, autoExtendThreshold: 2_000 },
    };
    const scheduler = new FleetScheduler({ backoffMs: [5, 20], agingMs });
    const rnd = prng(agingMs ?? 1);
    let n = 0;
    const narrow = (): AgentTask => {
      const a = WIDE[Math.floor(rnd() * WIDE.length)];
      let b = WIDE[Math.floor(rnd() * WIDE.length)];
      while (b === a) b = WIDE[Math.floor(rnd() * WIDE.length)];
      return { id: `narrow-${n++}`, packages: [a, b], steps: 1 };
    };
    for (let i = 0; i < 16; i++) scheduler.submit(narrow());
    const started = Date.now();
    let wide: ReturnType<FleetScheduler['submit']> | undefined;
    let stopProducer = false;
    const producer = (async () => {
      while (!stopProducer) {
        if (!wide && Date.now() - started > 200) wide = scheduler.submit({ id: 'wide', packages: WIDE, steps: 1 });
        while (scheduler.pending.filter((t) => t.task.id !== 'wide').length < 16) scheduler.submit(narrow());
        await sleep(2);
      }
    })();
    const deadline = started + windowMs;
    await runFleet(scheduler, workersOn(pods, 4), d, {
      deadlineMs: windowMs,
      stop: () => wide?.doneAt !== undefined || Date.now() > deadline,
    });
    stopProducer = true;
    await producer;
    const narrowDone = scheduler.tasks.filter((t) => t.task.id !== 'wide' && t.doneAt !== undefined).length;
    return {
      wideDone: wide?.doneAt !== undefined,
      waitedMs: wide ? (wide.doneAt ?? Date.now()) - wide.submittedAt : NaN,
      attempts: wide?.attempts ?? 0,
      narrowDone,
      elapsedMs: Date.now() - started,
    };
  }

  it('a 15-package task against a stream of 2-package tasks on the same hot packages: baseline waits (printed), age priority in the scheduler gets it through', async () => {
    const base = await starvationRun(undefined, 4_000);
    console.log(
      `[starvation, no aging] wide done: ${base.wideDone}, waited ${base.waitedMs} ms, ${base.attempts} attempts; ` +
        `narrow tasks done: ${base.narrowDone} in ${base.elapsedMs} ms`,
    );
    const aged = await starvationRun(300, 8_000);
    console.log(
      `[starvation, aging 300 ms] wide done: ${aged.wideDone}, waited ${aged.waitedMs} ms, ${aged.attempts} attempts; ` +
        `narrow tasks done: ${aged.narrowDone} in ${aged.elapsedMs} ms`,
    );
    expect(aged.wideDone).toBe(true);
  });
});

describe('scheduler: redo after a merge-queue rejection', () => {
  it('a task whose merge is rejected as stale-base (its lease vanished, another task merged the same package) is counted as a conflict, redone under a fresh lease on a fresh base, and merged — the rejected edits never reach main', async () => {
    const keyPrefix = freshPrefix('redo');
    const [port] = redisPorts();
    const pods = [pod({ keyPrefix, ports: [port] }), pod({ keyPrefix, ports: [port] })];
    // Hold only the FIRST attempt of `wide` at its first LLM step (gate by task: which worker runs it is not fixed).
    const gate = deferred();
    let gated = false;
    const llm = new FakeLlm({
      gate: (req) => {
        if (req.task !== 'wide' || gated) return undefined;
        gated = true;
        return gate.promise;
      },
      stepMs: () => 5,
    });
    const probe = new OccupancyProbe();
    const leases: LeaseContext[] = [];
    const d: FleetDeps = {
      remote: new FakeGitRemote(),
      llm,
      probe,
      // The first extension is ~18 s away and the scenario takes tens of ms: the lost lease must stay UNDETECTED,
      // so the outcome is a merge rejection (conflict), not lease-lost — even under CPU contention.
      lease: { ttl: 20_000, autoExtendThreshold: 2_000 },
      onLease: (_agent, lease) => leases.push(lease),
    };
    const scheduler = new FleetScheduler();
    const wide = scheduler.submit({ id: 'wide', packages: ['billing', 'auth'], steps: 2 });
    const workers: FleetWorker[] = [
      { agentId: 'agent-a', toolkit: pods[0] },
      { agentId: 'agent-b', toolkit: pods[1] },
    ];
    const fleet = runFleet(scheduler, workers, d, { deadlineMs: 20_000 });

    await waitUntil('wide holds its lease and waits in its first LLM step', () => llm.calls.length === 1, 5_000);
    const first = leases[0];
    // The lease vanishes under `wide` (Redis restarted without persistence, eviction, an operator's DEL…).
    expect(await connect(port).del(`${keyPrefix}:pkg:billing`, `${keyPrefix}:pkg:auth`)).toBe(2);
    // Submitted only now, so it cannot win the race for the lease before `wide` holds it.
    const narrow = scheduler.submit({ id: 'narrow', packages: ['billing'], steps: 1 });
    await waitUntil('narrow merged', () => narrow.doneAt !== undefined, 10_000);
    gate.resolve();

    const run = await fleet;
    console.log(
      `[scheduler redo] wide: attempts ${wide.attempts}, conflicts ${wide.conflicts}, leaseLost ${wide.leaseLost}, busy ${wide.busy}; ` +
        `remote: ${d.remote.count('merge')} merged, ${d.remote.count('reject')} rejected; ` +
        `LLM steps of wide: ${llm.calls.filter((c) => c.task === 'wide').length} (2 wasted); run ${run.elapsedMs} ms`,
    );
    expect(run.allDone).toBe(true);
    expect(narrow).toMatchObject({ attempts: 1, conflicts: 0, leaseLost: 0 });
    expect(wide).toMatchObject({ attempts: 2, conflicts: 1, leaseLost: 0, errors: 0 });
    expect(wide.doneAt).toBeGreaterThan(narrow.doneAt!);
    expect(scheduler.totals().conflicts).toBe(1);

    // The redo ran under a NEW lease (fresh identifier) — not a continuation of the lost one.
    expect(leases).toHaveLength(3); // wide, narrow, wide again
    expect(leases[2].identifier).not.toBe(first.identifier);
    expect(leases[2].identifier).toMatch(/^agent-[ab]:wide:/);

    // Merge queue: one rejection (wide on the stale base), then narrow's and wide's redo merged in that order.
    expect(d.remote.events.filter((e) => e.type === 'merge' || e.type === 'reject').map((e) => e.type)).toEqual(['merge', 'reject', 'merge']);
    expect(d.remote.head('billing').rev).toBe(2);
    expect(d.remote.head('auth').rev).toBe(1);
    // Fresh base: billing holds narrow's line, then exactly ONE set of wide's lines (the rejected set never landed).
    const billing = d.remote.head('billing').content;
    expect(billing).toHaveLength(3);
    expect(billing[0]).toMatch(/^agent-[ab] narrow step 0$/);
    expect(billing.slice(1)).toEqual([expect.stringMatching(/ wide step 0$/), expect.stringMatching(/ wide step 1$/)]);
    expect(d.remote.head('auth').content).toEqual(billing.slice(1));
    // The wasted work is visible: the rejected attempt's 2 LLM steps plus the redo's 2.
    expect(llm.calls.filter((c) => c.task === 'wide')).toHaveLength(4);
    expect(probe.max.get('billing')).toBe(2); // the vanished lease let both work on billing; the merge queue fenced it
  });
});

describe('fake remote: what fences and what does not', () => {
  it('push of two overlapping branches both succeed (--force-with-lease protects only the agent’s own branch); the merge queue rejects the second one as stale', () => {
    const remote = new FakeGitRemote();
    const x = remote.createBranch('x/1', 'agent-x', ['billing']);
    const y = remote.createBranch('y/1', 'agent-y', ['billing']);
    remote.edit(x, 'billing', 'x change');
    remote.edit(y, 'billing', 'y change');
    remote.push(x);
    remote.push(y);
    expect(remote.count('push')).toBe(2);
    expect(remote.merge('x/1')).toMatchObject({ merged: true });
    expect(remote.merge('y/1')).toMatchObject({ merged: false, reason: 'stale-base', stale: [{ pkg: 'billing', base: 0, head: 1 }] });
    expect(remote.head('billing').content).toEqual(['x change']);
  });
});
