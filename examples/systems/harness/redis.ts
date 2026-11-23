/**
 * Test-only helpers: connections to the disposable Redis nodes, toolkit factories and a network-jitter model.
 * Application code in the systems never imports this file; it receives ready RedlockToolkit instances.
 */
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { inject } from 'vitest';
import RedlockToolkit from '../../../src/index';
import type { RedlockToolkitConfig } from '../../../src/core/types';

export const redisPorts = (): number[] => inject('redisPorts');
export const deadRedisPort = (): number => inject('deadRedisPort');

const opened = new Set<Redis>();
const toolkits = new Set<RedlockToolkit>();

/** One connection per call: separate "pods" must not share sockets, or their commands arrive in lockstep. */
export function connect(port: number): Redis {
  const c = new Redis({
    port,
    host: '127.0.0.1',
    maxRetriesPerRequest: 0,
    connectTimeout: 500,
    enableOfflineQueue: true,
    retryStrategy: () => null,
  });
  c.on('error', () => undefined);
  opened.add(c);
  return c;
}

/**
 * Delays every evalsha/eval by a random whole number of milliseconds in [0, maxMs]: a model of the latency
 * spread between pods and Redis nodes. Without it, one process on loopback sends commands in identical
 * order to every node and split votes never happen.
 */
export function jittered(c: Redis, maxMs: number): Redis {
  if (maxMs <= 0) return c;
  return new Proxy(c, {
    get(t, prop) {
      const v = Reflect.get(t, prop, t);
      if ((prop === 'evalsha' || prop === 'eval') && typeof v === 'function') {
        return async (...a: unknown[]) => {
          const d = Math.floor(Math.random() * (maxMs + 1));
          if (d) await new Promise((r) => setTimeout(r, d));
          return (v as (...x: unknown[]) => unknown).apply(t, a);
        };
      }
      return typeof v === 'function' ? v.bind(t) : v;
    },
  });
}

export interface PodOptions extends Omit<RedlockToolkitConfig, 'clients'> {
  ports?: number[];
  jitterMs?: number;
}

/** A toolkit as one pod would build it: its own connections to every node. */
export function pod(opts: PodOptions = {}): RedlockToolkit {
  const { ports = redisPorts(), jitterMs = 0, ...config } = opts;
  const tk = new RedlockToolkit({
    logger: false,
    enableMetrics: false,
    ...config,
    clients: ports.map((p) => jittered(connect(p), jitterMs)),
  });
  tk.on('error', () => undefined); // preload errors on a dead node are expected in failure tests
  toolkits.add(tk);
  return tk;
}

/** Unique key prefix per test, so tests never see each other's keys on the shared nodes. */
export const freshPrefix = (name: string): string => `ex:${name}:${randomUUID().slice(0, 8)}`;

export async function closeAll(): Promise<void> {
  await Promise.all([...toolkits].map((t) => t.shutdown().catch(() => undefined)));
  toolkits.clear();
  for (const c of opened) c.disconnect();
  opened.clear();
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
