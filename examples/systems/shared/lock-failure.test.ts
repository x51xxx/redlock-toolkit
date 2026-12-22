import { afterEach, describe, expect, it } from 'vitest';
import { ConsensusError, LockTimeoutError, ResourceLockedError, isResourceLocked } from '../../../src/index';
import { closeAll, deadRedisPort, freshPrefix, pod, redisPorts, sleep } from '../harness/redis';
import { acquireOrClassify, classify } from './lock-failure';

afterEach(closeAll);

/** Network spread for the post-acquire race below (harness `jitterMs`: random 0..N ms per evalsha/eval). */
const HOLDER_JITTER_MS = 3;
const CONTENDER_JITTER_MS = 0;

describe('classify: busy vs split vs degraded on real nodes', () => {
  it('a held resource on 3 nodes classifies as busy once the holder’s writes reached every node', async () => {
    const keyPrefix = freshPrefix('classify');
    const holder = pod({ keyPrefix });
    const other = pod({ keyPrefix });
    await holder.acquire('r', { retryCount: 0 });
    await sleep(100); // acquire() returns at quorum; the third node's write may still be in flight
    const err = await other.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(classify(err)).toBe('busy');
  });

  it('right after a successful acquire the lagging node may still be free: the contender wins that node, yet sees busy, because the other two name one and the same holder', async () => {
    // The holder's jitter leaves its third write in flight after acquire() returned at quorum. On 1.1.0 such a round
    // looked like a split vote (47–62% of rounds): the votes did not say who held the other nodes.
    const ROUNDS = 60;
    const keyPrefix = freshPrefix('classify');
    const holder = pod({ keyPrefix, jitterMs: HOLDER_JITTER_MS });
    const other = pod({ keyPrefix, jitterMs: CONTENDER_JITTER_MS });
    let wonANode = 0;
    for (let i = 0; i < ROUNDS; i++) {
      const resource = `r${i}`; // a fresh resource per round, the same two pods (connections) throughout
      await holder.acquire(resource, { retryCount: 0 });
      const err = await other.acquire(resource, { retryCount: 0, splitRetries: 0 }).catch((e) => e);
      expect(err).toBeInstanceOf(ResourceLockedError);
      expect(classify(err)).toBe('busy');
      if ((err as ResourceLockedError).nodes!.some((n) => n.outcome === 'acquired')) wonANode++;
    }
    console.log(`contender won the lagging node right after acquire (holder jitter 0–${HOLDER_JITTER_MS} ms, contender 0–${CONTENDER_JITTER_MS} ms): ${wonANode}/${ROUNDS}, all classified busy`);
    expect(wonANode).toBeGreaterThan(0); // the window really exists
  });

  it('library retries keep the cause: a held resource with retryCount 2 is LockTimeoutError with lastFailure busy', async () => {
    const keyPrefix = freshPrefix('classify');
    const holder = pod({ keyPrefix });
    const other = pod({ keyPrefix });
    await holder.acquire('r', { retryCount: 0 });
    await sleep(100);
    const err = await other.acquire('r', { retryCount: 2, retryDelay: 10, retryJitter: 0 }).catch((e) => e);
    expect(err).toBeInstanceOf(LockTimeoutError);
    expect(isResourceLocked(err)).toBe(true);
    expect(classify(err)).toBe('busy');
  });

  it('one of three nodes down and the live two split between contenders: classifies as degraded, not split (the dead node decided the round)', async () => {
    const [a, b] = redisPorts();
    const keyPrefix = freshPrefix('classify');
    await pod({ ports: [a], keyPrefix }).acquire('r', { retryCount: 0 }); // another contender got node a
    const tk = pod({ ports: [a, b, deadRedisPort()], keyPrefix, circuitBreaker: { operationTimeout: 300 } });
    const err = await tk.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(err).toBeInstanceOf(ConsensusError);
    expect(classify(err)).toBe('degraded');
  });

  it('a single unreachable node classifies as degraded', async () => {
    const tk = pod({ ports: [deadRedisPort()], keyPrefix: freshPrefix('classify'), circuitBreaker: { operationTimeout: 300 } });
    const err = await tk.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(classify(err)).toBe('degraded');
  });

  it('two of three nodes unreachable classifies as degraded', async () => {
    const [a] = redisPorts();
    const tk = pod({ ports: [a, deadRedisPort(), deadRedisPort()], keyPrefix: freshPrefix('classify'), circuitBreaker: { operationTimeout: 300 } });
    const err = await tk.acquire('r', { retryCount: 0 }).catch((e) => e);
    expect(classify(err)).toBe('degraded');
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
