/**
 * Auto-extension fires at the larger of `autoExtendThreshold` and `autoExtendRatio × ttl` (1.3.0).
 */

import { describe, it, expect, afterEach, vi } from 'vitest';
import {
  AutoExtensionManager,
  DEFAULT_AUTO_EXTEND_RATIO,
  effectiveAutoExtendThreshold,
} from '../src/utils/auto-extension-manager';
import RedlockToolkit from '../src/index';
import { ConfigurationError } from '../src/core/errors';
import { createMockRedisClients, createTestRedlockToolkitConfig } from './setup';

describe('effectiveAutoExtendThreshold', () => {
  it('takes the larger of the absolute and the proportional threshold', () => {
    expect(effectiveAutoExtendThreshold(500, 0.2, 30_000)).toBe(6_000);
    expect(effectiveAutoExtendThreshold(500, 0.2, 1_000)).toBe(500);
    expect(effectiveAutoExtendThreshold(10_000, 0.2, 30_000)).toBe(10_000);
  });

  it('ratio 0 keeps the 1.2.0 absolute threshold', () => {
    expect(effectiveAutoExtendThreshold(500, 0, 30_000)).toBe(500);
  });

  it('threshold 0 still disables auto-extension', () => {
    expect(effectiveAutoExtendThreshold(0, 0.2, 30_000)).toBe(0);
  });

  it('caps the proportional part at ttl - 100', () => {
    expect(effectiveAutoExtendThreshold(1, 0.9, 500)).toBe(400);
  });

  it('defaults to 20%', () => {
    expect(DEFAULT_AUTO_EXTEND_RATIO).toBe(0.2);
  });
});

describe('AutoExtensionManager timing', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  async function firstExtensionAt(config: { autoExtendThreshold: number; autoExtendRatio?: number }) {
    vi.useFakeTimers();
    const start = Date.now();
    let extendedAt = -1;
    const manager = new AutoExtensionManager({
      ttl: 30_000,
      expiration: start + 30_000,
      isValid: () => true,
      extend: async () => {
        extendedAt = Date.now() - start;
        return { success: true, expiration: Date.now() + 30_000 };
      },
      ...config,
    });
    manager.start();
    await vi.advanceTimersByTimeAsync(29_999);
    await manager.stop();
    return extendedAt;
  }

  it('extends after ~80% of the TTL by default', async () => {
    expect(await firstExtensionAt({ autoExtendThreshold: 500 })).toBe(24_000);
  });

  it('autoExtendRatio 0 extends 500 ms before expiration, as in 1.2.0', async () => {
    expect(await firstExtensionAt({ autoExtendThreshold: 500, autoExtendRatio: 0 })).toBe(29_500);
  });
});

describe('autoExtendRatio configuration', () => {
  it('rejects a ratio outside [0, 1)', () => {
    const clients = createMockRedisClients(1);
    expect(
      () =>
        new RedlockToolkit(
          createTestRedlockToolkitConfig(clients, { defaultLockOptions: { autoExtendRatio: 1 } }),
        ),
    ).toThrow(ConfigurationError);
  });
});

describe('autoExtendRatio per call (1.3.0)', () => {
  const bad = [Number.NaN, -0.1, 1, 20, Number.POSITIVE_INFINITY];

  it('effectiveAutoExtendThreshold rejects ratios outside [0, 1)', () => {
    for (const ratio of bad) {
      expect(() => effectiveAutoExtendThreshold(500, ratio, 30_000)).toThrow(ConfigurationError);
    }
  });

  it('acquire() and acquireSemaphore() reject a bad ratio before writing to Redis', async () => {
    const clients = createMockRedisClients(3);
    const toolkit = new RedlockToolkit(createTestRedlockToolkitConfig(clients));
    try {
      await expect(toolkit.acquire('r', { autoExtendRatio: Number.NaN })).rejects.toThrow(ConfigurationError);
      await expect(
        toolkit.acquireSemaphore('s', { maxPermits: 2, autoExtendRatio: 20 }),
      ).rejects.toThrow(ConfigurationError);
      for (const client of clients) expect(client.evalsha).not.toHaveBeenCalled();
    } finally {
      await toolkit.shutdown();
    }
  });

  it('lock.using() rejects a bad per-call ratio', async () => {
    const clients = createMockRedisClients(3);
    const toolkit = new RedlockToolkit(createTestRedlockToolkitConfig(clients));
    try {
      const lock = await toolkit.acquire('u');
      await expect(lock.using(async () => 'x', { autoExtendRatio: Number.NaN })).rejects.toThrow(ConfigurationError);
      await lock.release();
    } finally {
      await toolkit.shutdown();
    }
  });

  it('toolkit.using() releases the lock when lock.using() rejects its options', async () => {
    const clients = createMockRedisClients(3);
    const toolkit = new RedlockToolkit(createTestRedlockToolkitConfig(clients));
    try {
      // autoExtendThreshold must be at least 100 ms below the TTL; checked inside lock.using()
      await expect(
        toolkit.using('leak', async () => 'x', { ttl: 1000, autoExtendThreshold: 950 }),
      ).rejects.toThrow();
      expect(toolkit.getActiveLocks()).toHaveLength(0);
    } finally {
      await toolkit.shutdown();
    }
  });
});
