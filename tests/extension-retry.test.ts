/**
 * using(): an extension round that failed only for transport reasons is retried while the lock is still
 * valid; a round where any node said the token is gone aborts the signal at once (1.3.0).
 */

import { describe, it, expect, afterEach } from 'vitest';
import RedlockToolkit from '../src/index';
import { SCRIPTS } from '../src/utils/scripts';
import { LockExtensionError, ConsensusError } from '../src/core/errors';
import { isTransientExtensionFailure } from '../src/core/lock';
import { createMockRedisClients, createTestRedlockToolkitConfig } from './setup';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('auto-extension retries', () => {
  let toolkit: RedlockToolkit | undefined;

  afterEach(async () => {
    await toolkit?.shutdown();
    toolkit = undefined;
  });

  function setup(extendBehaviour: (call: number) => Promise<unknown>) {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, {
        defaultLockOptions: { ttl: 1000, autoExtendThreshold: 500, retryCount: 0 },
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
      await sleep(900);
      return { aborted: signal.aborted, error: signal.error };
    });

    expect(seen).toEqual({ aborted: false, error: undefined });
    expect(extendRounds()).toBeGreaterThanOrEqual(2);
  });

  it('aborts at once when a node reports that it does not hold the token', async () => {
    const { extendRounds } = setup(() => Promise.resolve(0));

    const seen = await toolkit!.using('lost', async (signal) => {
      await sleep(700);
      return { aborted: signal.aborted, error: signal.error };
    });

    expect(seen.aborted).toBe(true);
    expect(seen.error).toBeInstanceOf(LockExtensionError);
    expect(extendRounds()).toBe(1);
  });

  it('still aborts when transient failures last until the lock expires', async () => {
    setup(() => Promise.reject(new Error('connect ETIMEDOUT')));

    const seen = await toolkit!.using('down', async (signal) => {
      await sleep(1100);
      return { aborted: signal.aborted, name: signal.error?.name };
    });

    expect(seen.aborted).toBe(true);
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
