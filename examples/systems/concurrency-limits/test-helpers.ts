/**
 * Test-only helpers for this directory. The shared harness pod() cannot wrap clients in custom proxies, so the
 * scenarios that need exact arrival order (gates) or node faults build their toolkits here.
 */
import Redis from 'ioredis';
import RedlockToolkit from '../../../src/index';
import type { RedlockToolkitConfig } from '../../../src/core/types';
import { SCRIPTS } from '../../../src/utils/scripts';

const kits = new Set<RedlockToolkit>();
const extraConnections = new Set<Redis>();
const faults = new Set<NodeFault>();

/** A toolkit over the given (possibly proxied) clients, shut down by closeKits(). */
export function kit(clients: Redis[], config: Omit<RedlockToolkitConfig, 'clients'> = {}): RedlockToolkit {
  const tk = new RedlockToolkit({ logger: false, enableMetrics: false, ...config, clients });
  tk.on('error', () => undefined);
  kits.add(tk);
  return tk;
}

/** A connection to logical database `db` of a node: used to emulate more independent keyspaces than processes. */
export function connectDb(port: number, db: number): Redis {
  const c = new Redis({ port, host: '127.0.0.1', db, maxRetriesPerRequest: 0, connectTimeout: 500, retryStrategy: () => null });
  c.on('error', () => undefined);
  extraConnections.add(c);
  return c;
}

export async function closeKits(): Promise<void> {
  for (const f of faults) f.heal();
  faults.clear();
  await Promise.all([...kits].map((t) => t.shutdown().catch(() => undefined)));
  kits.clear();
  for (const c of extraConnections) c.disconnect();
  extraConnections.clear();
}

/** Loads every library script on a node, so the first evalsha never falls back to eval (gates rely on it). */
export async function preload(c: Redis): Promise<void> {
  for (const s of Object.values(SCRIPTS)) await c.script('LOAD', s.source);
}

const wrap = (c: Redis, intercept: (call: () => Promise<unknown>) => Promise<unknown>): Redis =>
  new Proxy(c, {
    get(t, prop) {
      const v = Reflect.get(t, prop, t);
      if ((prop === 'evalsha' || prop === 'eval') && typeof v === 'function') {
        return (...a: unknown[]) => intercept(() => (v as (...x: unknown[]) => Promise<unknown>).apply(t, a));
      }
      return typeof v === 'function' ? v.bind(t) : v;
    },
  });

// ───────────────────────── Gate: exact arrival order per node ─────────────────────────

interface Parked {
  holder: number;
  node: number;
  run: () => Promise<unknown>;
  resolve: (v: unknown) => void;
  reject: (e: unknown) => void;
}

/**
 * Holds every script call of holder h to node n until the test lets it through with pass(h, n), which sends it and
 * resolves with the node's reply. The test decides the order in which each node sees the holders — the same
 * thing network latency does, without sleeps.
 */
export class Gate {
  private parked: Parked[] = [];
  private opened = false;

  client(c: Redis, holder: number, node: number): Redis {
    return wrap(c, (run) =>
      this.opened
        ? run()
        : new Promise((resolve, reject) => {
            this.parked.push({ holder, node, run, resolve, reject });
          }),
    );
  }

  /** Lets every parked and future call through (so release/shutdown after the scenario do not hang). */
  open(): void {
    this.opened = true;
    for (const p of this.parked.splice(0)) p.run().then(p.resolve, p.reject);
  }

  get waiting(): number {
    return this.parked.length;
  }

  async pass(holder: number, node: number): Promise<unknown> {
    const i = this.parked.findIndex((p) => p.holder === holder && p.node === node);
    if (i < 0) throw new Error(`no parked call for holder ${holder} node ${node}`);
    const [p] = this.parked.splice(i, 1);
    try {
      const reply = await p.run();
      p.resolve(reply);
      return reply;
    } catch (err) {
      p.reject(err);
      throw err;
    }
  }

  async waitFor(count: number, timeoutMs = 10_000): Promise<void> {
    const until = Date.now() + timeoutMs;
    while (this.parked.length < count) {
      if (Date.now() > until) throw new Error(`gate: ${this.parked.length}/${count} calls parked`);
      await new Promise((r) => setTimeout(r, 5));
    }
  }
}

/**
 * Assigns ⌊N·K/Q⌋ holders to node sets of size Q so that every node gets at most K holders: walk the nodes
 * cyclically (0,1,…,N-1,0,1,…) K times and cut the sequence into groups of Q. Q ≤ N consecutive cyclic positions
 * are distinct nodes, so each group is a valid quorum.
 */
export function overAdmissionPlan(nodes: number, maxPermits: number): number[][] {
  const q = Math.floor(nodes / 2) + 1;
  const seq = Array.from({ length: nodes * maxPermits }, (_, i) => i % nodes);
  const holders = Math.floor(seq.length / q);
  return Array.from({ length: holders }, (_, h) => seq.slice(h * q, h * q + q));
}

// ───────────────────────── NodeFault: Redis that errors or goes silent ─────────────────────────

export type FaultMode = 'ok' | 'error' | 'blackhole';

/**
 * Switchable fault in front of one client. 'error' rejects every script call at once (connection reset);
 * 'blackhole' swallows it BEFORE it is sent and never answers, like a network partition: the command never
 * reaches Redis, so it cannot refresh the key behind our back.
 */
export class NodeFault {
  mode: FaultMode = 'ok';
  constructor() {
    faults.add(this);
  }
  heal(): void {
    this.mode = 'ok';
  }
  client(c: Redis): Redis {
    return wrap(c, (run) => {
      if (this.mode === 'error') return Promise.reject(new Error('injected: ECONNRESET'));
      if (this.mode === 'blackhole') return new Promise(() => undefined);
      return run();
    });
  }
}

/** Redis server time in ms, as the semaphore scripts compute it. */
export async function redisNow(c: Redis): Promise<number> {
  const [s, us] = await c.time();
  return Number(s) * 1000 + Math.floor(Number(us) / 1000);
}
