/**
 * Test-only network shaping for this directory (the harness's `jittered` only delays requests, randomly).
 * Application code never imports this file.
 *
 *  - instrument(client, …): fixed or random delay before a script call reaches the node (request leg) and after
 *    its answer arrives (response leg), plus before/after hooks keyed by script name. Separate legs matter: which
 *    node "answers first" and in which order calls reach a node are independent in a real network.
 *  - toolkitOn(clients, config): a RedlockToolkit over already-built (possibly instrumented) clients.
 *  - deletePrefixOn(port, prefix): drops only this test's keys on one node (a node that lost its data),
 *    never FLUSHALL/FLUSHDB on the shared nodes.
 */
import { createHash } from 'node:crypto';
import type Redis from 'ioredis';
import RedlockToolkit from '../../../src/index';
import type { RedlockToolkitConfig } from '../../../src/core/types';
import { SCRIPTS } from '../../../src/utils/scripts';
import { connect } from '../harness/redis';

type Delay = number | (() => number);
const resolveDelay = (d: Delay | undefined): number => (typeof d === 'function' ? d() : (d ?? 0));
const wait = (ms: number): Promise<void> => (ms > 0 ? new Promise((r) => setTimeout(r, ms)) : Promise.resolve());

const scriptNames = new Map<string, string>(
  Object.entries(SCRIPTS).map(([name, s]) => [(s as { hash: string }).hash, name]),
);
/** Name of a library script ('latchCountDown', 'latchStatus', 'acquire', …) from an evalsha/eval call. */
function scriptName(prop: string, firstArg: unknown): string {
  const sha = prop === 'evalsha' ? String(firstArg) : createHash('sha1').update(String(firstArg)).digest('hex');
  return scriptNames.get(sha) ?? sha;
}

export interface Shaping {
  request?: Delay;
  response?: Delay;
  /** Apply the delays only to these scripts (default: every script call). Hooks always run. */
  only?: string[];
  /** May throw (a failed call on this node) or await (hold the call). */
  before?: (script: string) => void | Promise<void>;
  after?: (script: string, result: unknown) => void | Promise<void>;
}

export function instrument(client: Redis, s: Shaping): Redis {
  return new Proxy(client, {
    get(t, prop) {
      const v = Reflect.get(t, prop, t);
      if ((prop === 'evalsha' || prop === 'eval') && typeof v === 'function') {
        return async (...a: unknown[]) => {
          const name = scriptName(prop, a[0]);
          const shaped = !s.only || s.only.includes(name);
          if (shaped) await wait(resolveDelay(s.request));
          await s.before?.(name);
          const result = await (v as (...x: unknown[]) => Promise<unknown>).apply(t, a);
          await s.after?.(name, result);
          if (shaped) await wait(resolveDelay(s.response));
          return result;
        };
      }
      return typeof v === 'function' ? v.bind(t) : v;
    },
  });
}

/**
 * Loads every library script on every node up front, so no call takes the NOSCRIPT → EVAL fallback path
 * (that path would run instrument() hooks twice for one logical call).
 */
export async function preloadScripts(ports: number[]): Promise<void> {
  await Promise.all(
    ports.map(async (p) => {
      const c = connect(p);
      for (const s of Object.values(SCRIPTS)) await c.script('LOAD', (s as { source: string }).source);
    }),
  );
}

const toolkits = new Set<RedlockToolkit>();

export function toolkitOn(clients: Redis[], config: Omit<RedlockToolkitConfig, 'clients'>): RedlockToolkit {
  const tk = new RedlockToolkit({ logger: false, enableMetrics: false, ...config, clients });
  tk.on('error', () => undefined);
  toolkits.add(tk);
  return tk;
}

export async function closeToolkits(): Promise<void> {
  await Promise.all([...toolkits].map((t) => t.shutdown().catch(() => undefined)));
  toolkits.clear();
}

/** Deletes every key of this test's prefix on ONE node: models a node that restarted without persistence. */
export async function deletePrefixOn(port: number, prefix: string): Promise<number> {
  const c = connect(port);
  let cursor = '0';
  let deleted = 0;
  do {
    const [next, keys] = await c.scan(cursor, 'MATCH', `${prefix}:*`, 'COUNT', 500);
    cursor = next;
    if (keys.length) deleted += await c.del(...keys);
  } while (cursor !== '0');
  return deleted;
}

/** Raw latch counter on one node (null if the key is missing there). */
export async function latchCountOn(port: number, prefix: string, name: string): Promise<number | null> {
  const v = await connect(port).get(`${prefix}:latch:${name}`);
  return v === null ? null : Number(v);
}

export const randomDelay = (maxMs: number) => (): number => Math.floor(Math.random() * (maxMs + 1));

/** Poll until `probe` is true or the deadline passes; returns whether it became true. */
export async function eventually(probe: () => Promise<boolean>, timeoutMs = 5_000, everyMs = 20): Promise<boolean> {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    if (await probe()) return true;
    await wait(everyMs);
  }
  return probe();
}
