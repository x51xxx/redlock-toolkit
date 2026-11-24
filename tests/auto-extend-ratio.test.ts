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
