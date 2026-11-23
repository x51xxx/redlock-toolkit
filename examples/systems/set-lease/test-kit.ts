/**
 * Test-only helpers for this directory: toolkits over fault-injectable clients, raw key inspection, polling.
 * (harness/redis.ts `pod()` builds its own clients, so a toolkit over flaky clients is assembled here.)
 */
import RedlockToolkit from '../../../src/index';
import type { RedlockToolkitConfig } from '../../../src/core/types';
import { connect, sleep } from '../harness/redis';
import { flaky, type FlakyClient } from './flaky-client';

const flakyToolkits = new Set<RedlockToolkit>();

export function flakyPod(
  ports: number[],
  config: Omit<RedlockToolkitConfig, 'clients'> = {},
): { toolkit: RedlockToolkit; nodes: FlakyClient[] } {
  const nodes = ports.map((p) => flaky(connect(p)));
  const toolkit = new RedlockToolkit({
    logger: false,
    enableMetrics: false,
    ...config,
    clients: nodes.map((n) => n.client),
  });
  toolkit.on('error', () => undefined);
  flakyToolkits.add(toolkit);
  return { toolkit, nodes };
}

/** Call in afterEach BEFORE closeAll(): heal is not needed, shutdown errors are ignored. */
export async function shutdownFlaky(): Promise<void> {
  await Promise.all([...flakyToolkits].map((t) => t.shutdown().catch(() => undefined)));
  flakyToolkits.clear();
}

/** Every key under `prefix:` on one node → its value (lock keys hold the owner's identifier). */
export async function keysOn(port: number, prefix: string): Promise<Map<string, string>> {
  const c = connect(port);
  try {
    const keys = await c.keys(`${prefix}:*`);
    const values = keys.length ? await c.mget(...keys) : [];
    return new Map(keys.map((k, i) => [k, values[i] ?? ''] as const));
  } finally {
    c.disconnect();
  }
}

export async function waitUntil(what: string, cond: () => boolean | Promise<boolean>, timeoutMs = 10_000): Promise<number> {
  const started = Date.now();
  while (!(await cond())) {
    if (Date.now() - started > timeoutMs) throw new Error(`timed out waiting for: ${what}`);
    await sleep(5);
  }
  return Date.now() - started;
}

export interface Deferred {
  promise: Promise<void>;
  resolve: () => void;
}

export function deferred(): Deferred {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  return { promise, resolve };
}

/** Deterministic PRNG for task sets (mulberry32). */
export function prng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
