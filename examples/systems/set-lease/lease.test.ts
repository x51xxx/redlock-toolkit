import { afterEach, describe, expect, it } from 'vitest';
import { CircuitBreakerOpenError, ConsensusError } from '../../../src/index';
import { classify } from '../shared/lock-failure';
import { closeAll, connect, deadRedisPort, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { FakeLlm, OccupancyProbe, runAgentTask, type FleetDeps } from './agent-fleet';
import { FakeGitRemote } from './fake-git-remote';
import { runUnderSetLease, type LeaseContext, type SetLeaseResult } from './set-lease';
import { deferred, flakyPod, keysOn, shutdownFlaky, waitUntil } from './test-kit';

afterEach(async () => {
  await shutdownFlaky();
  await closeAll();
});

/** Poll until `port` carries the lock key of `resource` with the given owner (acquire returns at quorum). */
async function landed(port: number, keyPrefix: string, resource: string, identifier: string): Promise<void> {
  const c = connect(port);
  await waitUntil(`${resource} on :${port}`, async () => (await c.get(`${keyPrefix}:${resource}`)) === identifier, 5_000);
}

describe('set lease: all-or-nothing', () => {
  it('a contender whose set overlaps a held set fails and leaves no key behind on any node; the holder’s set is intact everywhere', async () => {
    const keyPrefix = freshPrefix('aon');
    const holder = pod({ keyPrefix });
    const contender = pod({ keyPrefix });
    const lock = await holder.acquire(['pkg:a', 'pkg:b'], { identifier: 'agent-h:t1:x', ttl: 10_000, retryCount: 0 });
    for (const port of redisPorts()) for (const r of ['pkg:a', 'pkg:b']) await landed(port, keyPrefix, r, lock.identifier);

    const result = await runUnderSetLease(contender, ['pkg:b', 'pkg:c'], async () => 'never', {
      owner: 'agent-c', task: 't2', ttl: 10_000, autoExtendThreshold: 5_000,
    });
    expect(result).toMatchObject({ status: 'rescheduled', reason: 'busy' });

    for (const port of redisPorts()) {
      const keys = await keysOn(port, keyPrefix);
      expect(Object.fromEntries(keys), `node :${port}`).toEqual({
        [`${keyPrefix}:pkg:a`]: 'agent-h:t1:x',
        [`${keyPrefix}:pkg:b`]: 'agent-h:t1:x',
      });
    }
    await lock.release();
  });

  /**
   * Rounds of {a,b} vs {b,c} launched together. Between rounds we wait until no lock key is left on any node
   * (release() returns at quorum; the lagging node's DEL lands a moment later), except an optional foreign key.
   */
  async function overlapRace(rounds: number, foreign?: { port: number; resource: string }, splitRetries?: number) {
    const keyPrefix = freshPrefix('aon-race');
    const x = pod({ keyPrefix, jitterMs: 3 });
    const y = pod({ keyPrefix, jitterMs: 3 });
    if (foreign) await connect(foreign.port).set(`${keyPrefix}:${foreign.resource}`, 'someone-else', 'PX', 60_000);
    const outcomes = { one: 0, none: 0, both: 0, loserWonANode: 0 };
    for (let round = 0; round < rounds; round++) {
      const ix = `agent-x:r${round}:id`;
      const iy = `agent-y:r${round}:id`;
      const [rx, ry] = await Promise.allSettled([
        x.acquire(['a', 'b'], { identifier: ix, ttl: 3_000, retryCount: 0, splitRetries }),
        y.acquire(['b', 'c'], { identifier: iy, ttl: 3_000, retryCount: 0, splitRetries }),
      ]);
      const winners = [rx, ry].filter((r) => r.status === 'fulfilled').length;
      for (const r of [rx, ry]) {
        if (r.status === 'rejected' && r.reason instanceof ConsensusError && (await r.reason.attempts[0]).votesFor.size > 0) {
          outcomes.loserWonANode++; // it wrote its whole set on one node before losing the quorum; cleanup must remove it
        }
      }
      if (winners === 2) outcomes.both++;
      else if (winners === 1) outcomes.one++;
      else outcomes.none++;
      const sets: Record<string, string[]> = { [ix]: ['a', 'b'], [iy]: ['b', 'c'] };
      const losers = [rx.status === 'rejected' ? ix : null, ry.status === 'rejected' ? iy : null].filter(Boolean) as string[];
      for (const port of redisPorts()) {
        const keys = await keysOn(port, keyPrefix);
        const values = [...keys.values()];
        for (const l of losers) expect(values, `loser ${l} on :${port}`).not.toContain(l);
        for (const [id, set] of Object.entries(sets)) {
          const held = set.filter((r) => keys.get(`${keyPrefix}:${r}`) === id).length;
          expect([0, set.length], `${id} on :${port}`).toContain(held);
        }
      }
      for (const r of [rx, ry]) if (r.status === 'fulfilled') await r.value.release();
      await waitUntil('nodes clean', async () => {
        for (const port of redisPorts()) {
          for (const v of (await keysOn(port, keyPrefix)).values()) if (v !== 'someone-else') return false;
        }
        return true;
      }, 5_000);
    }
    return outcomes;
  }

  it('simultaneous overlapping sets {a,b} vs {b,c} on 3 free nodes with jitter, 40 rounds: after each round settles the loser’s identifier is on no node, every node holds a winner’s set whole or not at all — and there is always exactly one winner', async () => {
    const o = await overlapRace(40);
    console.log(`[{a,b} vs {b,c} race, 3 free nodes] one winner: ${o.one}, none: ${o.none}, both: ${o.both}; loser had won a node before cleanup: ${o.loserWonANode}`);
    expect(o.both).toBe(0);
    expect(o.none).toBe(0); // two contenders, three free nodes: someone always gets two of them
    expect(o.loserWonANode).toBeGreaterThan(0); // the cleanup path was really exercised
  });

  it('the same race while one node still holds a foreign key on b, without split retries (splitRetries: 0, the 1.1.0 behaviour): rounds without any winner appear (each contender wins one node), and still nothing is left behind', async () => {
    const o = await overlapRace(40, { port: redisPorts()[2], resource: 'b' }, 0);
    console.log(`[{a,b} vs {b,c} race, node 3 busy] one winner: ${o.one}, none: ${o.none}, both: ${o.both}; loser had won a node: ${o.loserWonANode}`);
    expect(o.both).toBe(0);
    expect(o.none).toBeGreaterThan(0);
  });
});

describe('set lease: long task on a short TTL', () => {
  it('a task running ~3.5× TTL keeps its lease by auto-extension; getStatus from another pod shows the holder identifier (agent:task:uuid) and remaining TTL', async () => {
    const keyPrefix = freshPrefix('long');
    const worker = pod({ keyPrefix });
    const observer = pod({ keyPrefix });
    const ttl = 1_000;
    let seen: { holder?: string; ttl?: number } | undefined;
    const result = await runUnderSetLease(
      worker,
      ['pkg:core', 'pkg:billing'],
      async (lease) => {
        const until = Date.now() + 3_500;
        let step = 0;
        while (Date.now() < until) {
          lease.checkpoint(`step:${step++}`);
          await sleep(100);
          if (!seen && Date.now() > until - 2_000) {
            // getStatus reads clients[0] only; right after a 3-node acquire that node may lag — poll.
            await waitUntil('holder visible', async () => {
              const [s] = await observer.getStatus('pkg:core');
              if (s.holder === lease.identifier) seen = s;
              return seen !== undefined;
            }, 2_000);
          }
        }
        return step;
      },
      { owner: 'agent-7', task: 'migrate-api', ttl, autoExtendThreshold: 500 },
    );
    console.log(`[long task] result ${JSON.stringify({ ...result, value: undefined })}, status seen ${JSON.stringify(seen)}`);
    expect(result.status).toBe('done');
    if (result.status !== 'done') return;
    expect(result.extensions).toBeGreaterThanOrEqual(3);
    expect(seen!.holder).toMatch(/^agent-7:migrate-api:[0-9a-f-]{36}$/);
    expect(seen!.ttl).toBeGreaterThan(0);
    expect(seen!.ttl).toBeLessThanOrEqual(ttl);
    // release() returns at quorum and getStatus reads clients[0]: poll.
    await waitUntil('released', async () => (await observer.getStatus(['pkg:core', 'pkg:billing'])).every((s) => !s.locked), 2_000);
  });
});

describe('set lease: losing the lease', () => {
  function fleetDeps(llm: FakeLlm, probe?: OccupancyProbe): FleetDeps {
    return { remote: new FakeGitRemote(), llm, probe, lease: { ttl: 1_000, autoExtendThreshold: 500 } };
  }

  it('extensions start failing (node answers errors): the signal aborts while the keys are still alive, the in-flight LLM call is cancelled, no further step, push or merge runs — then another agent takes the set after TTL', async () => {
    const keyPrefix = freshPrefix('loss');
    const [port] = redisPorts();
    const { toolkit, nodes } = flakyPod([port], { keyPrefix, circuitBreaker: { operationTimeout: 300, failureThreshold: 100 } });
    const gates = new Map<number, ReturnType<typeof deferred>>();
    const llm = new FakeLlm({
      gate: (req) => {
        if (req.agent !== 'agent-a') return undefined;
        const g = deferred();
        gates.set(req.step, g);
        return g.promise;
      },
    });
    const d = fleetDeps(llm);
    const running = runAgentTask(toolkit, d, 'agent-a', { id: 'deps-bump', packages: ['billing', 'auth'], steps: 6 });

    await waitUntil('step 0 sent', () => gates.has(0));
    gates.get(0)!.resolve();
    await waitUntil('step 1 sent', () => gates.has(1));
    nodes[0].set('reject'); // from now on every extension (and the release) fails
    const raw = connect(port);
    let pttlAtAbort = -2;
    await waitUntil('in-flight call aborted', async () => {
      if (llm.calls[1].abortedAt === undefined) return false;
      pttlAtAbort = await raw.pttl(`${keyPrefix}:pkg:billing`);
      return true;
    }, 5_000);
    const result = await running;

    console.log(`[lease loss, reject] key PTTL when the signal fired: ${pttlAtAbort} ms; outcome ${result.status}`);
    expect(result.status).toBe('lease-lost');
    if (result.status !== 'lease-lost') return;
    expect(result.passed).toEqual(['llm:0', 'llm:1']);
    expect(llm.callsBy('agent-a')).toHaveLength(2);
    expect(d.remote.count('push') + d.remote.count('merge')).toBe(0);
    expect(pttlAtAbort).toBeGreaterThan(0); // the abort came ≈ autoExtendThreshold before anyone else could take the set

    // The failed release left the keys; they expire on their own and the set is free again.
    const b = pod({ keyPrefix, ports: [port] });
    let resB: SetLeaseResult<unknown> | undefined;
    await waitUntil('agent-b gets the set', async () => {
      resB = await runAgentTask(b, d, 'agent-b', { id: 'deps-bump', packages: ['auth', 'billing'], steps: 1 });
      return resB.status === 'done';
    }, 5_000);
    expect(d.remote.head('billing').lastAuthor).toBe('agent-b');
  });

  it('extensions hang (blackholed node): the signal aborts after the breaker operationTimeout; the agent stops before push', async () => {
    const keyPrefix = freshPrefix('loss-hang');
    const [port] = redisPorts();
    const { toolkit, nodes } = flakyPod([port], { keyPrefix, circuitBreaker: { operationTimeout: 250, failureThreshold: 100 } });
    const llm = new FakeLlm({ stepMs: () => 50 });
    const d: FleetDeps = { remote: new FakeGitRemote(), llm, lease: { ttl: 1_200, autoExtendThreshold: 600 } };
    const running = runAgentTask(toolkit, d, 'agent-h', { id: 'lint', packages: ['ui'], steps: 200 });
    await waitUntil('first steps', () => llm.calls.length >= 2);
    const brokenAt = Date.now();
    nodes[0].set('hang');
    const raw = connect(port);
    let pttlAtAbort = -2;
    let abortedAfter = -1;
    let abortedAt = 0;
    await waitUntil('in-flight call aborted', async () => {
      const aborted = llm.calls.find((c) => c.abortedAt !== undefined);
      if (!aborted) return false;
      abortedAt = aborted.abortedAt!;
      abortedAfter = abortedAt - brokenAt;
      pttlAtAbort = await raw.pttl(`${keyPrefix}:pkg:ui`);
      return true;
    }, 5_000);
    const result = await running;
    console.log(`[lease loss, hang] signal fired ${abortedAfter} ms after the node went silent; key PTTL then: ${pttlAtAbort} ms`);
    expect(result.status).toBe('lease-lost');
    expect(d.remote.count('push')).toBe(0);
    expect(llm.calls.filter((c) => c.startedAt > abortedAt)).toEqual([]); // no step sent after the abort
  });

  /** Agent A holds `billing`; its key vanishes; agent B takes `billing` and merges; then A is let go. */
  async function overlapScenario(opts: { lease: FleetDeps['lease']; respectLease: boolean; waitForAbort?: boolean }) {
    const keyPrefix = freshPrefix('fence');
    const [port] = redisPorts();
    const gateA = deferred();
    const llm = new FakeLlm({ gate: (req) => (req.agent === 'agent-a' ? gateA.promise : undefined), stepMs: () => 5 });
    const probe = new OccupancyProbe();
    const leases = new Map<string, LeaseContext>();
    const d: FleetDeps = { remote: new FakeGitRemote(), llm, probe, lease: opts.lease, onLease: (agent, l) => leases.set(agent, l) };
    const a = pod({ keyPrefix, ports: [port] });
    const b = pod({ keyPrefix, ports: [port] });

    const runningA = runAgentTask(a, d, 'agent-a', { id: 'fix-billing', packages: ['billing'], steps: 1 }, { respectLease: opts.respectLease });
    await waitUntil('agent-a working', () => llm.callsBy('agent-a').length === 1);
    // The lease vanishes under A (Redis restarted without persistence, key evicted, an operator's DEL…).
    await connect(port).del(`${keyPrefix}:pkg:billing`);

    const live = await runAgentTask(b, d, 'agent-b', { id: 'fix-billing-2', packages: ['billing'], steps: 1 });
    expect(live).toMatchObject({ status: 'done', value: { merged: true } });
    if (opts.waitForAbort) await waitUntil('agent-a lease signal aborted', () => leases.get('agent-a')!.signal.aborted, 5_000);
    gateA.resolve();
    return { result: await runningA, d, probe };
  }

  it('the lease is deleted under a well-behaved agent: nothing notices until the next extension tick, so its checkpoints pass and it reaches the merge queue after another agent merged the same package — the merge is REJECTED (stale base)', async () => {
    // ttl 4 s / threshold 2 s: the next extension is ~2 s away, the whole scenario takes tens of ms.
    const { result, d, probe } = await overlapScenario({ lease: { ttl: 4_000, autoExtendThreshold: 2_000 }, respectLease: true });
    console.log(`[fencing, undetected loss] agent-a: ${JSON.stringify({ ...result, error: undefined })}`);
    expect(result.status).toBe('done'); // the lease never reported the loss
    if (result.status !== 'done') return;
    expect(result.value).toMatchObject({ merged: false, reason: 'stale-base', stale: [{ pkg: 'billing', base: 0, head: 1 }] });
    expect(d.remote.head('billing')).toMatchObject({ rev: 1, lastAuthor: 'agent-b' });
    expect(d.remote.head('billing').content).toEqual(['agent-b fix-billing-2 step 0']);
    expect(probe.max.get('billing')).toBe(2); // the lease did not prevent the overlap; the merge queue kept main correct
  });

  it('a naive agent that ignores a DETECTED loss pushes and enqueues anyway: the merge queue rejects it, and runUnderSetLease still reports lease-lost (final signal check)', async () => {
    // ttl 1 s / threshold 0.5 s: the failed extension aborts the signal ~0.5 s after acquire; A is let go after that.
    const { result, d } = await overlapScenario({ lease: { ttl: 1_000, autoExtendThreshold: 500 }, respectLease: false, waitForAbort: true });
    console.log(`[fencing, ignored loss] agent-a: ${JSON.stringify({ ...result, error: undefined })}`);
    expect(result.status).toBe('lease-lost');
    if (result.status !== 'lease-lost') return;
    expect(result.value).toMatchObject({ merged: false, reason: 'stale-base' });
    expect(d.remote.head('billing')).toMatchObject({ rev: 1, lastAuthor: 'agent-b' });
  });
});

describe('set lease: 1.1.0 caveats pinned', () => {
  it('using() returns the routine’s result although the lock was lost midway (keys deleted → extension found no owner)', async () => {
    const keyPrefix = freshPrefix('caveat');
    const [port] = redisPorts();
    const tk = pod({ keyPrefix, ports: [port] });
    const raw = connect(port);
    let signalError: unknown;
    const value = await tk.using(
      ['pkg:x', 'pkg:y'],
      async (signal) => {
        await raw.del(`${keyPrefix}:pkg:x`, `${keyPrefix}:pkg:y`);
        await waitUntil('signal aborted', () => signal.aborted, 5_000);
        signalError = signal.error;
        return 'side effect done';
      },
      { ttl: 600, autoExtendThreshold: 300, retryCount: 0 },
    );
    console.log(`[caveat] using() resolved with "${value}"; signal.error: ${(signalError as Error)?.constructor.name}: ${(signalError as Error)?.message}`);
    expect(value).toBe('side effect done');
    expect(signalError).toBeInstanceOf(Error);
  });

  it('using() also resolves normally when the lease is lost because the node fails — the release then throws and using() swallows it', async () => {
    const keyPrefix = freshPrefix('caveat-rel');
    const [port] = redisPorts();
    const { toolkit, nodes } = flakyPod([port], { keyPrefix, circuitBreaker: { operationTimeout: 300, failureThreshold: 100 } });
    const lock = await toolkit.acquire(['pkg:x'], { ttl: 600, autoExtendThreshold: 300, retryCount: 0 });
    const value = await lock.using(async (signal) => {
      nodes[0].set('reject');
      await waitUntil('signal aborted', () => signal.aborted, 5_000);
      return 'side effect done';
    });
    expect(value).toBe('side effect done');
    // The same release called directly does throw: using() hid it.
    const direct = await toolkit.acquire(['pkg:other'], { ttl: 600, retryCount: 0 }).catch((e: Error) => e);
    expect(direct).toBeInstanceOf(Error);
    const released = await lock.release().then(() => 'resolved', (e: Error) => `${e.constructor.name}: ${e.message}`);
    console.log(`[caveat] release() after using(): ${released}`);
    expect(released).toMatch(/^RedisOperationError/);
  });

  it('runUnderSetLease turns the same situation into lease-lost (the explicit final check), keeping the value for diagnostics', async () => {
    const keyPrefix = freshPrefix('caveat2');
    const [port] = redisPorts();
    const tk = pod({ keyPrefix, ports: [port] });
    const raw = connect(port);
    const result = await runUnderSetLease(
      tk,
      ['pkg:x', 'pkg:y'],
      async (lease) => {
        await raw.del(`${keyPrefix}:pkg:x`, `${keyPrefix}:pkg:y`);
        await waitUntil('signal aborted', () => lease.signal.aborted, 5_000);
        return 'side effect done';
      },
      { owner: 'agent-1', task: 't', ttl: 600, autoExtendThreshold: 300 },
    );
    expect(result).toMatchObject({ status: 'lease-lost', value: 'side effect done' });
  });

  it('LockSignal is not an AbortSignal; the bridged signal is, and carries the library error as its reason', async () => {
    const keyPrefix = freshPrefix('bridge');
    const [port] = redisPorts();
    const tk = pod({ keyPrefix, ports: [port] });
    await tk.using('pkg:z', async (signal) => {
      expect(signal).not.toBeInstanceOf(AbortSignal);
    }, { ttl: 1_000, autoExtendThreshold: 500 });
    const raw = connect(port);
    const result = await runUnderSetLease(tk, ['pkg:z'], async (lease) => {
      expect(lease.signal).toBeInstanceOf(AbortSignal);
      await raw.del(`${keyPrefix}:pkg:z`);
      await waitUntil('aborted', () => lease.signal.aborted, 5_000);
      lease.checkpoint('irreversible'); // throws
      return 'unreachable';
    }, { owner: 'agent-1', task: 't', ttl: 600, autoExtendThreshold: 300 });
    expect(result.status).toBe('lease-lost');
    if (result.status !== 'lease-lost') return;
    expect(result.passed).toEqual([]);
    expect(result.error).toBeInstanceOf(Error);
    console.log(`[bridge] abort reason: ${(result.error as Error).constructor.name}: ${(result.error as Error).message}`);
  });
});

describe('set lease: rescheduling — busy vs degraded', () => {
  it('busy: the reschedule lists exactly the blocking packages with holder agent, task and remaining TTL (from getStatus)', async () => {
    const keyPrefix = freshPrefix('busy');
    const holder = pod({ keyPrefix });
    const other = pod({ keyPrefix });
    const lock = await holder.acquire(['pkg:auth', 'pkg:infra'], { identifier: 'agent-3:rotate-keys:0b1c', ttl: 10_000, retryCount: 0 });
    await landed(redisPorts()[0], keyPrefix, 'pkg:auth', lock.identifier);
    await landed(redisPorts()[0], keyPrefix, 'pkg:infra', lock.identifier);

    const result = await runUnderSetLease(other, ['pkg:ui', 'pkg:auth', 'pkg:billing'], async () => 'never', {
      owner: 'agent-9', task: 'login-page', ttl: 10_000, autoExtendThreshold: 5_000,
    });
    console.log(`[busy] ${JSON.stringify(result)}`);
    expect(result).toMatchObject({
      status: 'rescheduled',
      reason: 'busy',
      holders: [{ resource: 'pkg:auth', holder: 'agent-3:rotate-keys:0b1c', owner: 'agent-3', task: 'rotate-keys' }],
    });
    if (result.status !== 'rescheduled') return;
    expect(result.holders![0].ttlMs).toBeGreaterThan(0);
    await lock.release();
  });

  it('degraded: Redis down — the reschedule is blind (holders null), because getStatus fails too', async () => {
    const tk = pod({ keyPrefix: freshPrefix('down'), ports: [deadRedisPort()], circuitBreaker: { operationTimeout: 300 } });
    const result = await runUnderSetLease(tk, ['pkg:core'], async () => 'never', {
      owner: 'agent-1', task: 't', ttl: 1_000, autoExtendThreshold: 500,
    });
    expect(result).toMatchObject({ status: 'rescheduled', reason: 'degraded', holders: null });
    if (result.status !== 'rescheduled') return;
    expect(result.statusError).toBeInstanceOf(Error);
  });

  it('3 nodes with the FIRST node down: the lease still works on quorum, but getStatus (clients[0]) fails — a busy set is rescheduled blind', async () => {
    const keyPrefix = freshPrefix('first-down');
    const [, b, c] = redisPorts();
    const ports = [deadRedisPort(), b, c];
    const cb = { operationTimeout: 300 };
    const holder = pod({ keyPrefix, ports, circuitBreaker: cb });
    const other = pod({ keyPrefix, ports, circuitBreaker: cb });
    const held = await runUnderSetLease(
      holder,
      ['pkg:core'],
      async (lease) => {
        await landed(b, keyPrefix, 'pkg:core', lease.identifier);
        await landed(c, keyPrefix, 'pkg:core', lease.identifier);
        return runUnderSetLease(other, ['pkg:core', 'pkg:ui'], async () => 'never', {
          owner: 'agent-2', task: 't2', ttl: 2_000, autoExtendThreshold: 1_000,
        });
      },
      { owner: 'agent-1', task: 't1', ttl: 2_000, autoExtendThreshold: 1_000 },
    );
    console.log(`[first node down] holder ${held.status}; contender ${JSON.stringify(held.status === 'done' ? { ...held.value, statusError: undefined } : null)}`);
    expect(held.status).toBe('done');
    if (held.status !== 'done') return;
    expect(held.value).toMatchObject({ status: 'rescheduled', reason: 'busy', holders: null });
  });

  it('which error acquire() throws on an unhealthy Redis: ConsensusError for a dead or hung node, CircuitBreakerOpenError once every breaker is open — both inside the article’s catch filter, both classified degraded', async () => {
    const keyPrefix = freshPrefix('errs');
    const [port] = redisPorts();
    const seen: Record<string, unknown> = {};
    const dead = pod({ keyPrefix, ports: [deadRedisPort()], circuitBreaker: { operationTimeout: 300, failureThreshold: 100 } });
    seen.deadNode = await dead.acquire('pkg:a', { retryCount: 0 }).catch((e) => e);
    const { toolkit: hung, nodes } = flakyPod([port], { keyPrefix, circuitBreaker: { operationTimeout: 200, failureThreshold: 100 } });
    nodes[0].set('hang');
    seen.hungNode = await hung.acquire('pkg:a', { retryCount: 0 }).catch((e) => e);
    const tripping = pod({ keyPrefix, ports: [deadRedisPort()], circuitBreaker: { operationTimeout: 300, failureThreshold: 2 } });
    for (let i = 0; i < 3; i++) seen.breakerOpen = await tripping.acquire('pkg:a', { retryCount: 0 }).catch((e) => e);
    console.log(`[degraded errors] ${Object.entries(seen).map(([k, e]) => `${k}: ${(e as Error).constructor.name}`).join(', ')}`);
    expect(seen.deadNode).toBeInstanceOf(ConsensusError);
    expect(seen.hungNode).toBeInstanceOf(ConsensusError);
    expect(seen.breakerOpen).toBeInstanceOf(CircuitBreakerOpenError);
    for (const e of Object.values(seen)) expect(await classify(e)).toBe('degraded');
  });
});

describe('set lease: why the identifier needs a random suffix', () => {
  it('two pods acquiring the same set with the SAME identifier both succeed — the library treats them as one owner — and one release frees the set for both', async () => {
    const keyPrefix = freshPrefix('same-id');
    const p1 = pod({ keyPrefix });
    const p2 = pod({ keyPrefix });
    const id = 'agent-1:task-1';
    const l1 = await p1.acquire(['pkg:a', 'pkg:b'], { identifier: id, ttl: 5_000, retryCount: 0 });
    const l2 = await p2.acquire(['pkg:a', 'pkg:b'], { identifier: id, ttl: 5_000, retryCount: 0 });
    expect(l1.identifier).toBe(l2.identifier);
    await l1.release();
    const third = pod({ keyPrefix });
    await waitUntil('free for a third owner', async () => {
      const lock = await third.acquire(['pkg:a', 'pkg:b'], { ttl: 5_000, retryCount: 0 }).catch(() => null);
      if (lock) await lock.release();
      return lock !== null;
    }, 2_000); // l2 still "holds" the set in its own process, yet anyone can take it now
  });
});
