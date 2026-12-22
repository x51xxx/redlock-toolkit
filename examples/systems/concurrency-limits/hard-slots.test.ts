/**
 * Hard limits: K mutex slots on three real Redis nodes in front of a bank that locks the certificate on LIMIT+1
 * concurrent sessions. Claims: the semaphore would lock the bank, slots never exceed SLOTS, degraded Redis means
 * no session at all, and the time left to close a session after losing Redis is ≈T (errors) or ≈T−O (silence).
 */
import { afterEach, describe, expect, it } from 'vitest';
import { ConsensusError, LockExpiredError, LockExtensionError, SemaphoreFullError } from '../../../src/index';
import { closeAll, connect, deadRedisPort, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { work } from './abort-bridge';
import { CertificateLockedError, FakeBank } from './fake-bank';
import { LockServiceUnavailableError, withSlot } from './hard-slots';
import { Gate, NodeFault, closeKits, kit, overAdmissionPlan, preload, type FaultMode } from './test-helpers';

afterEach(async () => {
  await closeKits();
  await closeAll();
});

const BANK_LIMIT = 3;
const SLOTS = BANK_LIMIT - 1;

describe('hard limit: K mutex slots (1.3.0)', () => {
  it('a semaphore with maxPermits = bank limit (3) on 3 healthy nodes opens a 4th session and locks the certificate when arrival order differs per node', async () => {
    const ports = redisPorts();
    const keyPrefix = freshPrefix('h2h-sem');
    await Promise.all(ports.map((p) => preload(connect(p))));
    const plan = overAdmissionPlan(3, BANK_LIMIT); // 4 holders
    const gate = new Gate();
    const pods = plan.map((_, h) =>
      kit(ports.map((p, node) => gate.client(connect(p), h, node)), { keyPrefix, circuitBreaker: { operationTimeout: 20_000 } }),
    );
    const settled = Promise.allSettled(pods.map((tk) => tk.acquireSemaphore('bank-x', { maxPermits: BANK_LIMIT, ttl: 60_000 })));
    await gate.waitFor(plan.length * 3);
    for (let node = 0; node < 3; node++) for (let h = 0; h < plan.length; h++) if (plan[h].includes(node)) await gate.pass(h, node);
    for (let node = 0; node < 3; node++) for (let h = 0; h < plan.length; h++) if (!plan[h].includes(node)) await gate.pass(h, node);
    const permits = (await settled).filter((r) => r.status === 'fulfilled');
    gate.open();

    const bank = new FakeBank(BANK_LIMIT);
    let release!: () => void;
    const hold = new Promise<void>((r) => (release = r));
    const sessions = permits.map(() => bank.session(() => hold).catch((e) => e));
    release();
    const outcomes = await Promise.all(sessions);
    console.log(`[h2h semaphore] permits granted ${permits.length} at maxPermits ${BANK_LIMIT}; bank peak ${bank.peak}, locked out: ${bank.lockedOut}`);
    expect(permits.length).toBe(4);
    expect(bank.lockedOut).toBe(true);
    expect(outcomes.some((o) => o instanceof CertificateLockedError)).toBe(true);
  });

  it(`slots: 40 workers from 10 jittered pods on 3 nodes never open more than SLOTS=${SLOTS} bank sessions at once (strict), and all finish before the deadline`, async () => {
    const keyPrefix = freshPrefix('h2h-slots');
    const bank = new FakeBank(BANK_LIMIT);
    const pods = Array.from({ length: 10 }, () => pod({ keyPrefix, jitterMs: 3 }));
    const started = Date.now();
    const deadlineMs = 30_000;
    const results = await Promise.allSettled(
      Array.from({ length: 40 }, (_, i) =>
        withSlot(
          pods[i % 10],
          'bank-x',
          SLOTS,
          (signal) => bank.session(() => work(30 + Math.random() * 30, signal), signal),
          { ttl: 2_000, autoExtendThreshold: 800, idleBackoffMs: [20, 60], deadlineMs },
        ),
      ),
    );
    const elapsed = Date.now() - started;
    console.log(`[h2h slots] 40 sessions, ${SLOTS} slots, limit ${BANK_LIMIT}: peak ${bank.peak}, completed ${bank.completed}, aborted ${bank.aborted}, ${elapsed} ms`);
    expect(results.filter((r) => r.status === 'rejected')).toEqual([]);
    expect(bank.lockedOut).toBe(false);
    expect(bank.peak).toBeLessThanOrEqual(SLOTS);
    expect(bank.peak).toBe(SLOTS);
    expect(bank.completed).toBe(40);
    expect(elapsed).toBeLessThan(deadlineMs);
  });

  it("the library's own slots: acquireSemaphore with mode: 'slots' and maxPermits = 3 on 3 jittered nodes never admits a 4th holder (strict), with 8 contenders per round", async () => {
    const ROUNDS = 100;
    const keyPrefix = freshPrefix('h2h-builtin');
    const pods = Array.from({ length: 8 }, () => pod({ keyPrefix, jitterMs: 3 }));
    const admitted: Record<number, number> = {};
    for (let r = 0; r < ROUNDS; r++) {
      const got = await Promise.allSettled(
        pods.map((tk) => tk.acquireSemaphore(`bank-${r}`, { maxPermits: BANK_LIMIT, ttl: 10_000, retryCount: 0, mode: 'slots' })),
      );
      const permits = got.flatMap((x) => (x.status === 'fulfilled' ? [x.value] : []));
      expect(permits.length).toBeLessThanOrEqual(BANK_LIMIT);
      for (const x of got) if (x.status === 'rejected') expect(x.reason).toBeInstanceOf(SemaphoreFullError);
      admitted[permits.length] = (admitted[permits.length] ?? 0) + 1;
      await Promise.all(permits.map((p) => p.release()));
    }
    console.log(`[built-in slots] ${ROUNDS} rounds, 8 contenders, maxPermits ${BANK_LIMIT}; rounds by number of holders: ${JSON.stringify(admitted)}`);
  });

  it("the library's own slots with 2 of 3 nodes dead: ConsensusError with kind 'unavailable', not SemaphoreFullError", async () => {
    const tk = pod({ ports: [redisPorts()[0], deadRedisPort(), deadRedisPort()], keyPrefix: freshPrefix('h2h-builtin-down'), circuitBreaker: { operationTimeout: 300 } });
    const err = await tk.acquireSemaphore('bank-x', { maxPermits: BANK_LIMIT, ttl: 2_000, retryCount: 0, mode: 'slots' }).catch((e) => e);
    expect(err).toBeInstanceOf(ConsensusError);
    expect(err.kind).toBe('unavailable');
  });

  /**
   * A "ghost": a pod that loses Redis mid-session and ignores its abort signal (a paused or misbehaving process),
   * keeping its bank session open after its slot expired. Healthy pods then fill every slot.
   */
  async function ghostScenario(slots: number) {
    const ports = redisPorts();
    const keyPrefix = freshPrefix(`h2h-ghost-${slots}`);
    const raw = connect(ports[0]);
    const bank = new FakeBank(BANK_LIMIT);
    const faults = ports.map(() => new NodeFault());
    const ghostTk = kit(ports.map((p, i) => faults[i].client(connect(p))), {
      keyPrefix, circuitBreaker: { operationTimeout: 200, failureThreshold: 100 },
    });
    let ghostInSession!: () => void;
    const inSession = new Promise<void>((r) => (ghostInSession = r));
    let endGhost!: () => void;
    const ghostEnd = new Promise<void>((r) => (endGhost = r));
    const ghost = withSlot(ghostTk, 'bank-x', slots, () =>
      bank.session(async () => {
        faults.forEach((f) => (f.mode = 'error')); // loses Redis…
        ghostInSession();
        await ghostEnd; // …and never looks at its signal
      }), { ttl: 600, autoExtendThreshold: 300, deadlineMs: 5_000 }).catch((e) => e);
    await inSession;

    const until = Date.now() + 5_000;
    while ((await raw.keys(`${keyPrefix}:bank-x:slot:*`)).length > 0) {
      expect(Date.now()).toBeLessThan(until);
      await sleep(20);
    }
    const healthy = pod({ keyPrefix });
    let endHealthy!: () => void;
    const healthyEnd = new Promise<void>((r) => (endHealthy = r));
    const workers = Array.from({ length: slots }, () =>
      withSlot(healthy, 'bank-x', slots, (signal) => bank.session(() => healthyEnd, signal), {
        ttl: 5_000, autoExtendThreshold: 2_000, idleBackoffMs: [10, 30], deadlineMs: 5_000,
      }).catch((e) => e),
    );
    while (bank.open < 1 + slots && !bank.lockedOut) {
      expect(Date.now()).toBeLessThan(until + 5_000);
      await sleep(10);
    }
    const result = { peak: bank.peak, lockedOut: bank.lockedOut };
    endHealthy();
    endGhost();
    faults.forEach((f) => f.heal());
    await Promise.all([ghost, ...workers]);
    return result;
  }

  it(`spare slot: with SLOTS = LIMIT − 1 a ghost session that outlives its expired slot brings the bank to exactly LIMIT, without lockout`, async () => {
    const r = await ghostScenario(SLOTS);
    console.log(`[h2h ghost] slots ${SLOTS}, limit ${BANK_LIMIT}: bank peak ${r.peak}, locked out: ${r.lockedOut}`);
    expect(r.peak).toBe(BANK_LIMIT);
    expect(r.lockedOut).toBe(false);
  });

  it('without the spare slot (SLOTS = LIMIT) the same single ghost locks the certificate', async () => {
    const r = await ghostScenario(BANK_LIMIT);
    console.log(`[h2h ghost] slots ${BANK_LIMIT}, limit ${BANK_LIMIT}: bank peak ${r.peak}, locked out: ${r.lockedOut}`);
    expect(r.lockedOut).toBe(true);
  });

  it('slots: with 2 of 3 Redis nodes dead, withSlot refuses with LockServiceUnavailableError and the bank sees zero sessions', async () => {
    const [a] = redisPorts();
    const dead = deadRedisPort();
    const bank = new FakeBank(BANK_LIMIT);
    const tk = pod({ ports: [a, dead, dead], keyPrefix: freshPrefix('h2h-degraded'), circuitBreaker: { operationTimeout: 300 } });
    const started = Date.now();
    const err = await withSlot(tk, 'bank-x', SLOTS, (signal) => bank.session(() => work(10, signal), signal), {
      ttl: 2_000, autoExtendThreshold: 800, deadlineMs: 10_000,
    }).catch((e) => e);
    const elapsed = Date.now() - started;
    console.log(`[h2h degraded] refused after ${elapsed} ms: ${String(err)}`);
    expect(err).toBeInstanceOf(LockServiceUnavailableError);
    expect(elapsed).toBeLessThan(2_000); // refused at once, not after the 10 s deadline
    expect(bank.opened).toBe(0);
  });

  it('slots: with 1 of 3 nodes dead the quorum still holds and sessions run', async () => {
    const [a, b] = redisPorts();
    const bank = new FakeBank(BANK_LIMIT);
    const tk = pod({ ports: [a, b, deadRedisPort()], keyPrefix: freshPrefix('h2h-one-dead'), circuitBreaker: { operationTimeout: 300 } });
    await Promise.all(
      Array.from({ length: 4 }, () =>
        withSlot(tk, 'bank-x', SLOTS, (signal) => bank.session(() => work(20, signal), signal), {
          ttl: 2_000, autoExtendThreshold: 800, idleBackoffMs: [20, 40], deadlineMs: 10_000,
        }),
      ),
    );
    expect(bank.completed).toBe(4);
    expect(bank.peak).toBeLessThanOrEqual(SLOTS);
  });

  it('withSlot rejects autoExtendThreshold >= ttl - 100 before taking a slot (Lock.using would throw only after acquiring, leaking the slot)', async () => {
    const keyPrefix = freshPrefix('h2h-config');
    const tk = pod({ keyPrefix });
    await expect(withSlot(tk, 'bank-x', SLOTS, async () => 1, { ttl: 1_000, autoExtendThreshold: 950 })).rejects.toThrow(/autoExtendThreshold/);
    const raw = connect(redisPorts()[0]);
    expect(await raw.keys(`${keyPrefix}:*`)).toEqual([]);
  });

  it('PINNED 1.3.0: Lock.using() validates autoExtendThreshold only after acquire, and the rejected lock stays held in Redis until its TTL', async () => {
    const keyPrefix = freshPrefix('h2h-leak');
    const tk = pod({ keyPrefix });
    const raw = connect(redisPorts()[0]);
    const lock = await tk.acquire('bank-x:slot:0', { ttl: 1_000, retryCount: 0 });
    await expect(lock.using(async () => 1, { ttl: 1_000, autoExtendThreshold: 950 })).rejects.toThrow(/autoExtendThreshold/);
    expect(await raw.pttl(`${keyPrefix}:bank-x:slot:0`)).toBeGreaterThan(500); // not released: the slot is lost for a TTL
    expect(lock.released).toBe(false);
  });

  describe('time left to close the session after losing Redis', () => {
    /**
     * Holds one slot, then breaks every node in `mode` and waits for the lease signal. At the abort, the remaining
     * PTTL of the slot key on the (untouched) nodes is the time before another pod can take the slot.
     */
    async function closeWindow(mode: FaultMode, ttl: number, threshold: number, opTimeout: number) {
      const ports = redisPorts();
      const keyPrefix = freshPrefix(`h2h-window-${mode}`);
      const faults = ports.map(() => new NodeFault());
      const tk = kit(
        ports.map((p, i) => faults[i].client(connect(p))),
        { keyPrefix, circuitBreaker: { operationTimeout: opTimeout, failureThreshold: 100, resetTimeout: 60_000 } },
      );
      const raws = ports.map((p) => connect(p));
      const bank = new FakeBank(BANK_LIMIT);
      let brokenAt = 0;
      let abortedAt = 0;
      let pttls: number[] = [];
      let reason: unknown;
      await withSlot(
        tk,
        'bank-x',
        1,
        (signal) =>
          bank.session(async () => {
            brokenAt = Date.now();
            faults.forEach((f) => (f.mode = mode));
            await new Promise<void>((resolve, reject) => {
              const t = setTimeout(() => reject(new Error('signal never aborted')), ttl + 2_000);
              signal.addEventListener('abort', () => {
                clearTimeout(t);
                resolve();
              });
            });
            abortedAt = Date.now();
            pttls = await Promise.all(raws.map((r) => r.pttl(`${keyPrefix}:bank-x:slot:0`)));
            reason = signal.reason;
            faults.forEach((f) => f.heal()); // so release does not wait out more timeouts
          }, signal),
        { ttl, autoExtendThreshold: threshold, deadlineMs: 5_000 },
      );
      const window = [...pttls].sort((x, y) => x - y)[1]; // a contender needs 2 of 3 nodes free
      return { window, pttls, abortAfter: abortedAt - brokenAt, reason };
    }

    it('Redis answering errors: the signal aborts ≈ autoExtendThreshold before the slot expires (T = 600 ms → window ≈ T)', async () => {
      const T = 600;
      const r = await closeWindow('error', 1_500, T, 250);
      console.log(`[close window] errors: T=${T} O=250 ttl=1500 → abort ${r.abortAfter} ms after the break, slot expires ${r.window} ms after the abort (PTTL ${r.pttls.join('/')}); ${String(r.reason)}`);
      expect(r.reason).toBeInstanceOf(LockExtensionError);
      expect(r.window).toBeLessThanOrEqual(T + 60); // firm: extension starts T (+drift) before expiry, never earlier
      expect(r.window).toBeGreaterThan(T - 200); // loose: CPU contention only shrinks it
    });

    it('Redis silent (blackhole): the extension waits operationTimeout first, so the window is ≈ T − O (600 − 250 ≈ 350 ms)', async () => {
      const T = 600;
      const O = 250;
      const r = await closeWindow('blackhole', 1_500, T, O);
      console.log(`[close window] blackhole: T=${T} O=${O} ttl=1500 → abort ${r.abortAfter} ms after the break, slot expires ${r.window} ms after the abort (PTTL ${r.pttls.join('/')}); ${String(r.reason)}`);
      expect(r.reason).toBeInstanceOf(LockExtensionError);
      expect(r.window).toBeLessThanOrEqual(T - O + 60);
      expect(r.window).toBeGreaterThan(T - O - 200);
    });

    it('threshold below operationTimeout (T = 200, O = 500): only the expiry watchdog fires, leaving just the drift margin before the slot is free', async () => {
      const r = await closeWindow('blackhole', 1_500, 200, 500);
      console.log(`[close window] blackhole, T=200 < O=500 → abort ${r.abortAfter} ms after the break, slot expires ${r.window} ms after the abort (PTTL ${r.pttls.join('/')}); ${String(r.reason)}`);
      expect(r.reason).toBeInstanceOf(LockExpiredError);
      expect(r.window).toBeLessThanOrEqual(60);
    });
  });
});
