/**
 * using(): an extension round that failed only for transport reasons is retried while the lock is still
 * valid; a round where any node said the token is gone aborts the signal at once (1.3.0).
 */

import { describe, it, expect, afterEach } from 'vitest';
import RedlockToolkit from '../src/index';
import { SCRIPTS } from '../src/utils/scripts';
import { LockExtensionError, ConsensusError, CircuitBreakerOpenError } from '../src/core/errors';
import { isTransientExtensionFailure } from '../src/core/lock';
import { createMockRedisClients, createTestRedlockToolkitConfig } from './setup';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('auto-extension retries', () => {
  let toolkit: RedlockToolkit | undefined;

  afterEach(async () => {
    await toolkit?.shutdown();
    toolkit = undefined;
  });

  // ttl 3000 with the default ratio: extension starts 600 ms before expiry, and retries may use the time
  // above autoExtendThreshold (100 ms)
  function setup(extendBehaviour: (call: number) => Promise<unknown>) {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, {
        defaultLockOptions: { ttl: 3000, autoExtendThreshold: 100, retryCount: 0 },
      }),
    );
    let round = 0;
    for (const client of clients) {
      client.evalsha.mockImplementation((hash: string) => {
        if (hash === SCRIPTS.extend.hash) return extendBehaviour(Math.floor(round++ / clients.length));
        return Promise.resolve(1);
      });
    }
    return { clients, extendRounds: () => Math.ceil(round / clients.length) };
  }

  it('retries a round that failed with connection errors and keeps the signal clean', async () => {
    const { extendRounds } = setup((r) =>
      r === 0 ? Promise.reject(new Error('connect ECONNRESET')) : Promise.resolve(1),
    );

    const seen = await toolkit!.using('transient', async (signal) => {
      await sleep(2700);
      return { aborted: signal.aborted, error: signal.error };
    });

    expect(seen).toEqual({ aborted: false, error: undefined });
    expect(extendRounds()).toBeGreaterThanOrEqual(2);
  });

  it('aborts at once when a node reports that it does not hold the token', async () => {
    const { extendRounds } = setup(() => Promise.resolve(0));

    const seen = await toolkit!.using('lost', async (signal) => {
      await sleep(2600);
      return { aborted: signal.aborted, error: signal.error };
    });

    expect(seen.aborted).toBe(true);
    expect(seen.error).toBeInstanceOf(LockExtensionError);
    expect(extendRounds()).toBe(1);
  });

  it('gives up at least autoExtendThreshold before expiry when failures persist', async () => {
    setup(() => Promise.reject(new Error('connect ETIMEDOUT')));

    const seen = await toolkit!.using('down', async (signal) => {
      const abortedAt = await new Promise<number>((resolve) =>
        signal.addEventListener('abort', () => resolve(Date.now())),
      );
      return { left: signal.expiration - abortedAt, error: signal.error };
    });

    // Aborted with the extension error, not by the expiry watchdog, and with >= 100 ms still to go
    expect(seen.error).toBeInstanceOf(LockExtensionError);
    expect(seen.left).toBeGreaterThanOrEqual(100);
  });
});

describe('auto-extension retry budget', () => {
  let toolkit: RedlockToolkit | undefined;
  afterEach(async () => {
    await toolkit?.shutdown();
    toolkit = undefined;
  });

  it('does not start a retry that a round as slow as the failed one would push past the threshold', async () => {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, {
        defaultLockOptions: { ttl: 3000, autoExtendThreshold: 100, retryCount: 0 },
      }),
    );
    let extendCalls = 0;
    for (const client of clients) {
      client.evalsha.mockImplementation((hash: string) => {
        if (hash !== SCRIPTS.extend.hash) return Promise.resolve(1);
        extendCalls++;
        // A node that answers slowly, then fails: each round takes ~250 ms
        return new Promise((_, reject) => setTimeout(() => reject(new Error('connect ETIMEDOUT')), 250));
      });
    }

    const seen = await toolkit.using('slow-down', async (signal) => {
      const abortedAt = await new Promise<number>((resolve) =>
        signal.addEventListener('abort', () => resolve(Date.now())),
      );
      return { left: signal.expiration - abortedAt, error: signal.error };
    });

    expect(seen.error).toBeInstanceOf(LockExtensionError);
    expect(seen.left).toBeGreaterThanOrEqual(100);
    expect(extendCalls).toBe(3); // one round on three nodes, no retry
  });
});

describe('isTransientExtensionFailure', () => {
  const stats = (against: Error[]) => ({
    votesAgainst: new Map(against.map((e, i) => [{ id: i } as never, e])),
  });
  const wrap = (against: Error[]) =>
    new LockExtensionError(['r'], 'id', 0, {
      originalError: new ConsensusError('no quorum', [], 2, 0, undefined, { stats: stats(against) as never }),
    });

  it('is true when every failed node threw a transport error', () => {
    expect(isTransientExtensionFailure(wrap([new Error('timeout'), new Error('connect')]))).toBe(true);
  });

  it('is false when any node said the token is gone', () => {
    expect(
      isTransientExtensionFailure(wrap([new Error('timeout'), new LockExtensionError(['r'], 'id', 0)])),
    ).toBe(false);
  });

  it('is false for errors without consensus stats', () => {
    expect(isTransientExtensionFailure(new Error('boom'))).toBe(false);
  });
});

describe('isTransientExtensionFailure: causes (1.3.0)', () => {
  const round = (against: Error[], achieved: number, quorum: number) =>
    new LockExtensionError(['r'], 'id', 0, {
      originalError: new ConsensusError('no quorum', [], quorum, achieved, undefined, {
        stats: {
          votesFor: new Set(Array.from({ length: achieved }, (_, i) => ({ ok: i }))),
          votesAgainst: new Map(against.map((e, i) => [{ id: i } as never, e])),
          quorumSize: quorum,
        } as never,
      }),
    });

  it('every breaker open (bare CircuitBreakerOpenError): transient', () => {
    const error = new LockExtensionError(['r'], 'id', 0, {
      originalError: new CircuitBreakerOpenError(Date.now(), 5),
    });
    expect(isTransientExtensionFailure(error)).toBe(true);
  });

  it('permanent replies are not retried', () => {
    for (const reply of ['NOPERM this user has no permissions', 'WRONGTYPE Operation against a key', "CROSSSLOT Keys in request don't hash"]) {
      expect(isTransientExtensionFailure(round([new Error(reply), new Error(reply)], 1, 2))).toBe(false);
    }
  });

  it('retried only while the transport failures could still make the quorum', () => {
    expect(isTransientExtensionFailure(round([new Error('NOPERM x'), new Error('connect ECONNRESET')], 1, 2))).toBe(true);
    expect(isTransientExtensionFailure(round([new Error('NOPERM x'), new Error('NOPERM x')], 1, 2))).toBe(false);
  });

  it('a node saying the token is gone wins over an open breaker', () => {
    expect(
      isTransientExtensionFailure(
        round([new CircuitBreakerOpenError(Date.now(), 5), new LockExtensionError(['r'], 'id', 0)], 0, 2),
      ),
    ).toBe(false);
  });
});

describe('auto-extension retries by cause (1.3.0)', () => {
  let toolkit: RedlockToolkit | undefined;
  afterEach(async () => {
    await toolkit?.shutdown();
    toolkit = undefined;
  });

  function setup(breaker: object, extend: (call: number) => Promise<unknown>) {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, {
        defaultLockOptions: { ttl: 3000, autoExtendThreshold: 100, retryCount: 0 },
        circuitBreaker: { failureThreshold: 5, resetTimeout: 60_000, maxRetries: 3, operationTimeout: 1000, ...breaker },
      }),
    );
    let calls = 0;
    for (const client of clients) {
      client.evalsha.mockImplementation((hash: string) =>
        hash === SCRIPTS.extend.hash ? extend(calls++) : Promise.resolve(1),
      );
    }
    return { calls: () => calls };
  }

  it('waits for open breakers to half-open and keeps the lock', async () => {
    // One failed round opens every breaker (threshold 1); they half-open after 150 ms and the retry succeeds
    setup({ failureThreshold: 1, resetTimeout: 150 }, (call) =>
      call < 3 ? Promise.reject(new Error('connect ECONNRESET')) : Promise.resolve(1),
    );
    const seen = await toolkit!.using('breakers', async (signal) => {
      await sleep(2900);
      return { aborted: signal.aborted, error: signal.error?.message };
    });
    expect(seen).toEqual({ aborted: false, error: undefined });
  });

  it('aborts after one round when the nodes answer NOPERM', async () => {
    const { calls } = setup({}, () => Promise.reject(new Error('NOPERM this user has no permissions to run the evalsha command')));
    const seen = await toolkit!.using('noperm', async (signal) => {
      await sleep(2700);
      return { aborted: signal.aborted };
    });
    expect(seen.aborted).toBe(true);
    expect(calls()).toBe(3);
  });
});
