/**
 * The deep imports `algorithms/redlock` and `algorithms/optimistic-redlock` still work in 1.x but warn once
 * (removed in 2.0.0). The package root must stay silent.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';

describe('deprecated deep imports', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.resetModules();
  });

  it('the package root does not warn', async () => {
    const spy = vi.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    await import('../src/index');
    expect(spy).not.toHaveBeenCalled();
  });

  it('algorithms/redlock warns once and still exports the classes', async () => {
    const spy = vi.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    const mod = await import('../src/deprecated/redlock');
    await import('../src/deprecated/redlock');
    expect(typeof mod.InternalRedlock).toBe('function');
    expect(mod.default).toBe(mod.InternalRedlock);
    expect(spy).toHaveBeenCalledTimes(1);
    expect(spy.mock.calls[0][1]).toMatchObject({
      type: 'DeprecationWarning',
      code: 'REDLOCK_TOOLKIT_DEEP_IMPORT',
    });
  });

  it('algorithms/optimistic-redlock warns and still exports the classes', async () => {
    const spy = vi.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    const mod = await import('../src/deprecated/optimistic-redlock');
    expect(typeof mod.OptimisticRedlock).toBe('function');
    expect(spy).toHaveBeenCalledTimes(1);
  });
});
