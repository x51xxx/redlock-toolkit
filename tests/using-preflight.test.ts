/**
 * toolkit.using() rejects options that lock.using() would reject before it acquires anything (1.3.0), and
 * resolves them exactly as acquire() does, so it never rejects what used to run.
 */
import { describe, it, expect, afterEach, vi } from 'vitest';
import RedlockToolkit from '../src/index';
import { createMockRedisClients, createTestRedlockToolkitConfig } from './setup';

describe('toolkit.using() option preflight', () => {
  let toolkit: RedlockToolkit | undefined;
  let clients: ReturnType<typeof createMockRedisClients>;

  const make = () => {
    clients = createMockRedisClients(3);
    toolkit = new RedlockToolkit(createTestRedlockToolkitConfig(clients)); // default autoExtendThreshold 500
    return { toolkit, acquire: vi.spyOn(toolkit, 'acquire') };
  };
  const scriptCalls = () => clients.reduce((n, c) => n + c.evalsha.mock.calls.length + c.eval.mock.calls.length, 0);

  afterEach(async () => {
    vi.restoreAllMocks();
    await toolkit?.shutdown();
    toolkit = undefined;
  });

  it('rejects autoExtendThreshold === ttl - 100 without ever calling acquire()', async () => {
    const { toolkit, acquire } = make();
    const before = scriptCalls();
    const routine = vi.fn(async () => 'ran');

    await expect(toolkit.using('edge', routine, { ttl: 1000, autoExtendThreshold: 900 })).rejects.toThrow(
      /autoExtendThreshold \(900ms\) must be at least 100ms less than TTL \(1000ms\)/,
    );
    expect(acquire).not.toHaveBeenCalled();
    expect(scriptCalls()).toBe(before);
    expect(routine).not.toHaveBeenCalled();
  });

  it('accepts autoExtendThreshold === ttl - 101', async () => {
    const { toolkit, acquire } = make();
    await expect(toolkit.using('edge-ok', async () => 'ran', { ttl: 1000, autoExtendThreshold: 899 })).resolves.toBe('ran');
    expect(acquire).toHaveBeenCalledTimes(1);
  });

  it('an explicit autoExtendThreshold: undefined runs as before (acquire() spreads it over the default)', async () => {
    const { toolkit } = make();
    await expect(
      toolkit.using('explicit-undefined', async () => 'ran', { ttl: 550, autoExtendThreshold: undefined }),
    ).resolves.toBe('ran');
  });

  it('autoExtendThreshold 0 (auto-extension off) is never rejected', async () => {
    const { toolkit } = make();
    await expect(toolkit.using('off', async () => 'ran', { ttl: 150, autoExtendThreshold: 0 })).resolves.toBe('ran');
  });
});
