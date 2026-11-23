/**
 * Test-side fault injection: wraps an ioredis client so its Lua calls (evalsha / eval — every acquire, extend,
 * release and cleanup in the library) can be switched at runtime to fail fast or to hang. Everything else passes
 * through, including `options` (the circuit breaker identifies a node by host:port).
 *
 *  - 'reject': the node answers with an error at once (connection reset, OOM, READONLY…);
 *  - 'hang':   the node never answers (blackhole); the library's breaker operationTimeout turns it into an error.
 */
import type Redis from 'ioredis';

export type FaultMode = 'ok' | 'reject' | 'hang';

export interface FlakyClient {
  client: Redis;
  set(mode: FaultMode): void;
  readonly mode: FaultMode;
}

export function flaky(target: Redis): FlakyClient {
  let mode: FaultMode = 'ok';
  const client = new Proxy(target, {
    get(t, prop) {
      const v = Reflect.get(t, prop, t);
      if ((prop === 'evalsha' || prop === 'eval') && typeof v === 'function') {
        return (...args: unknown[]) => {
          if (mode === 'reject') return Promise.reject(new Error('injected fault: connection reset'));
          if (mode === 'hang') return new Promise(() => undefined);
          return (v as (...x: unknown[]) => unknown).apply(t, args);
        };
      }
      return typeof v === 'function' ? v.bind(t) : v;
    },
  });
  return {
    client,
    set(m: FaultMode) {
      mode = m;
    },
    get mode() {
      return mode;
    },
  };
}
