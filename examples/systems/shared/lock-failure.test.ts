import { afterEach, describe, expect, it } from 'vitest';
import { LockTimeoutError } from '../../../src/index';
import { closeAll, deadRedisPort, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { acquireOrClassify, classify } from './lock-failure';

afterEach(closeAll);

/** Network spread for the post-acquire race below (harness `jitterMs`: random 0..N ms per evalsha/eval). */
const HOLDER_JITTER_MS = 3;
const CONTENDER_JITTER_MS = 0;

describe('classify: busy vs split vs degraded on real nodes (1.1.0 behaviour)', () => {
  it('a held resource on 3 nodes classifies as busy once the holder’s writes reached every node', async () => {
    const keyPrefix = freshPrefix('classify');
    const holder = pod({ keyPrefix });
    const other = pod({ keyPrefix });
    await holder.acquire('r', { retryCount: 0 });
    await sleep(100); // acquire() returns at quorum; the third node's write may still be in flight
    const err = await other.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(await classify(err)).toBe('busy');
  });

  it('right after a successful acquire the lagging node may still be free: a contender sees split, and the split retry turns it into busy', async () => {
    // Without network spread one process writes to every node in lockstep and the window never opens (0/200 with no
    // jitter). The holder's jitter is what leaves its third write in flight after acquire() returned at quorum.
    // Measured on warm pods: holder 0–3 ms, contender 0 ms → 47–62% of rounds; both 0–3 ms → 15–24%.
    // (Fresh pods per round — new connections — hit it far less: ~9% and ~0.5%.)
    const ROUNDS = 60;
    const keyPrefix = freshPrefix('classify');
    const holder = pod({ keyPrefix, jitterMs: HOLDER_JITTER_MS });
    const other = pod({ keyPrefix, jitterMs: CONTENDER_JITTER_MS });
    let splits = 0;
    for (let i = 0; i < ROUNDS; i++) {
      const resource = `r${i}`; // a fresh resource per round, the same two pods (connections) throughout
      await holder.acquire(resource, { retryCount: 0 });
      const err = await other.acquire(resource, { retryCount: 0 }).catch((e) => e);
      const first = await classify(err);
      expect(['busy', 'split']).toContain(first); // the contender never gets the lock (a Lock would classify degraded)
      if (first === 'split') splits++;
      expect(await acquireOrClassify(other, resource)).toBe('busy'); // never a second owner
    }
    console.log(`split right after acquire (holder jitter 0–${HOLDER_JITTER_MS} ms, contender 0–${CONTENDER_JITTER_MS} ms): ${splits}/${ROUNDS}`);
    // Missing the window in 60 rounds at the lowest observed rate (47%) is ~3e-17; even at 20% it is ~2e-6.
    // The safety assertions above are the strict part; this one proves the window exists.
    expect(splits).toBeGreaterThan(0);
  });

  it('library retries hide the cause: a held resource with retryCount 2 is LockTimeoutError → degraded', async () => {
    const keyPrefix = freshPrefix('classify');
    const holder = pod({ keyPrefix });
    const other = pod({ keyPrefix });
    await holder.acquire('r', { retryCount: 0 });
    const err = await other.acquire('r', { retryCount: 2, retryDelay: 10, retryJitter: 0 }).catch((e) => e);
    expect(err).toBeInstanceOf(LockTimeoutError);
    expect(await classify(err)).toBe('degraded');
  });

  it('a single unreachable node classifies as degraded', async () => {
    const tk = pod({ ports: [deadRedisPort()], keyPrefix: freshPrefix('classify'), circuitBreaker: { operationTimeout: 300 } });
    const err = await tk.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(await classify(err)).toBe('degraded');
  });

  it('two of three nodes unreachable classifies as degraded', async () => {
    const [a] = redisPorts();
    const tk = pod({ ports: [a, deadRedisPort(), deadRedisPort()], keyPrefix: freshPrefix('classify'), circuitBreaker: { operationTimeout: 300 } });
    const err = await tk.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(await classify(err)).toBe('degraded');
  });

  it('acquireOrClassify takes a free resource and reports busy for a held one', async () => {
    const keyPrefix = freshPrefix('classify');
    const a = pod({ keyPrefix });
    const b = pod({ keyPrefix });
    const lock = await acquireOrClassify(a, ['x', 'y']);
    expect(typeof lock).not.toBe('string');
    expect(await acquireOrClassify(b, ['y', 'z'])).toBe('busy');
  });
});
