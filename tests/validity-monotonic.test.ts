/**
 * Lock validity is measured from when the request was sent, on the monotonic clock, and a grant that
 * arrives after its validity is released at once and retried (1.3.0).
 */

import { describe, it, expect, afterEach, vi } from 'vitest';
import RedlockToolkit from '../src/index';
import { SCRIPTS } from '../src/utils/scripts';
import { LockTimeoutError } from '../src/core/errors';
import { createMockRedisClients, createTestRedlockToolkitConfig } from './setup';

const delayed = <T>(ms: number, value: T) =>
  new Promise<T>((resolve) => setTimeout(() => resolve(value), ms));

function scriptCalls(clients: ReturnType<typeof createMockRedisClients>, hash: string): number {
  return clients.reduce(
    (n, c) => n + c.evalsha.mock.calls.filter((call: unknown[]) => call[0] === hash).length,
    0,
  );
}

describe('lock validity (monotonic clock, late grants)', () => {
  let toolkit: RedlockToolkit | undefined;

  afterEach(async () => {
    vi.restoreAllMocks();
    await toolkit?.shutdown();
    toolkit = undefined;
  });

  it('releases a quorum that answered after the validity window and retries', async () => {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, {
        defaultLockOptions: {
          ttl: 60,
          retryCount: 1,
          retryDelay: 1,
          retryJitter: 0,
          autoExtendThreshold: 0,
        },
      }),
    );

    let acquireRound = 0;
    for (const client of clients) {
      client.evalsha.mockImplementation((hash: string) => {
        if (hash === SCRIPTS.acquire.hash) {
          // First round is slower than the TTL, the second one is fast
          return delayed(acquireRound < clients.length ? 80 : 0, 1).finally(() => acquireRound++);
        }
        return Promise.resolve(1);
      });
    }

    const lock = await toolkit.acquire('late-grant');

    expect(scriptCalls(clients, SCRIPTS.acquire.hash)).toBe(6);
    // Every node got a release for the late round before the retry
    expect(scriptCalls(clients, SCRIPTS.release.hash)).toBe(3);
    expect(lock.expiration).toBeGreaterThan(Date.now());
  });

  it('throws LockTimeoutError, after releasing, when no retries are left', async () => {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, { defaultLockOptions: { ttl: 30, retryCount: 0, autoExtendThreshold: 0 } }),
    );
    for (const client of clients) {
      client.evalsha.mockImplementation((hash: string) =>
        hash === SCRIPTS.acquire.hash ? delayed(50, 1) : Promise.resolve(1),
      );
    }

    const error = await toolkit.acquire('late-grant-final').catch((e: unknown) => e);

    expect(error).toBeInstanceOf(LockTimeoutError);
    expect((error as LockTimeoutError).context?.reason).toBe('Lock would be expired due to clock drift');
    expect(scriptCalls(clients, SCRIPTS.release.hash)).toBe(3);
  });

  it('a wall-clock jump during acquisition does not stretch validity', async () => {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(
      createTestRedlockToolkitConfig(clients, { defaultLockOptions: { ttl: 1000, retryCount: 0 } }),
    );
    const realNow = Date.now.bind(Date);
    let jump = 0;
    vi.spyOn(Date, 'now').mockImplementation(() => realNow() + jump);
    for (const client of clients) {
      client.evalsha.mockImplementation(async () => {
        jump = -60_000; // the wall clock steps back a minute while the request is in flight
        return 1;
      });
    }

    const lock = await toolkit.acquire('clock-step');

    // Validity is at most the TTL, counted from the (stepped) wall clock at the end
    expect(lock.expiration - Date.now()).toBeLessThanOrEqual(1000);
    expect(lock.expiration - Date.now()).toBeGreaterThan(900);
  });

  it('semaphore permits are valid from when the request was sent, not from the reply', async () => {
    const clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(createTestRedlockToolkitConfig(clients));
    for (const client of clients) {
      client.evalsha.mockImplementation((hash: string) =>
        hash === SCRIPTS.semaphoreAcquire.hash ? delayed(100, [1, 1]) : Promise.resolve(1),
      );
    }

    const sentAt = Date.now();
    const permit = await toolkit.acquireSemaphore('sem-validity', {
      maxPermits: 3,
      ttl: 1000,
      retryCount: 0,
    });

    // ttl - drift (12 ms) from the send, so roughly 100 ms of the round is already spent
    expect(permit.expiration - sentAt).toBeLessThanOrEqual(1000 - 12 + 5);
    expect(permit.expiration - Date.now()).toBeLessThan(1000 - 12 - 80);
  });
});
