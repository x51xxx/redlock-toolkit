/**
 * Ported from redlock-universal (MIT, Copyright (c) 2025 Alex Potapenko,
 * https://github.com/alexpota/redlock-universal), tests/integration/locks/RedLock.cross-process.integration.test.ts.
 *
 * Real Node.js processes contend for one lock on three nodes (databases of the test Redis). Same scenarios,
 * hold times, TTLs and assertions; the worker runs our built package (dist/) with ioredis. Skipped when Redis
 * is unavailable, before `pnpm run build`, or in CI.
 */
import { describe, it, expect, afterAll } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { randomBytes } from 'node:crypto';
import Redis from 'ioredis';
import RedlockToolkit from '../../src/index';
import { isRedisAvailable } from '../real-redis-setup';

const DIST = join(__dirname, '..', '..', 'dist', 'index.js');
const NODE_DATABASES = [8, 9, 10] as const;
const host = process.env.REDLOCK_TEST_REDIS_HOST ?? 'localhost';
const port = Number(process.env.REDLOCK_TEST_REDIS_PORT) || 6379;

// Values from redlock-universal's tests/shared/constants.ts
const DEFAULT_TTL = 5000;
const SHORT_TTL = 1500;
const DEFAULT_RETRY_ATTEMPTS = 2;
const DEFAULT_RETRY_DELAY = 100;
const STANDARD_HOLD = 2000;
const BRIEF_HOLD = 500;

const PREFIX = `ported-xproc-${randomBytes(3).toString('hex')}`;
const generateTestKey = (name: string) => `${name}-${randomBytes(4).toString('hex')}`;

const available =
  existsSync(DIST) && process.env.CI !== 'true' && process.env.GITHUB_ACTIONS !== 'true' && (await isRedisAvailable());

interface WorkerEvent {
  workerId?: number;
  event: string;
  [field: string]: unknown;
}

/** A worker that runs one scenario against the built package and prints JSON events, one per line. */
function workerScript(testKey: string, workerId: number, operation: 'acquire' | 'compete' | 'crash'): string {
  return `
const Redis = require('ioredis');
const { RedlockToolkit } = require(${JSON.stringify(DIST)});
const log = (event, extra = {}) => console.log(JSON.stringify({ workerId: ${workerId}, event, ...extra }));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const clients = ${JSON.stringify(NODE_DATABASES)}.map((db) => new Redis({ host: ${JSON.stringify(host)}, port: ${port}, db }));
  const crash = ${JSON.stringify(operation)} === 'crash';
  const toolkit = new RedlockToolkit({
    clients,
    keyPrefix: ${JSON.stringify(PREFIX)},
    defaultLockOptions: {
      ttl: crash ? ${SHORT_TTL * 3} : ${DEFAULT_TTL},
      retryCount: crash ? 0 : ${DEFAULT_RETRY_ATTEMPTS},
      retryDelay: ${DEFAULT_RETRY_DELAY},
      retryJitter: 0,
    },
  });
  // Start barrier (ours): connect first, then wait for the parent's "go", so slow process start-up on a busy
  // machine does not stagger the contenders
  if (${JSON.stringify(operation)} !== 'crash') {
    await Promise.all(clients.map((c) => c.ping()));
    log('ready');
    await new Promise((resolve) => process.stdin.once('data', resolve));
  }
  try {
    if (${JSON.stringify(operation)} === 'acquire') {
      log('attempting_acquire');
      const lock = await toolkit.acquire(${JSON.stringify(testKey)});
      log('acquired', { id: lock.identifier });
      await sleep(${STANDARD_HOLD});
      await lock.release();
      log('released', { success: true });
    } else if (${JSON.stringify(operation)} === 'compete') {
      log('competing');
      try {
        const lock = await toolkit.acquire(${JSON.stringify(testKey)});
        log('won_competition', { id: lock.identifier });
        await sleep(${BRIEF_HOLD});
        await lock.release();
        log('released_after_competition');
      } catch (error) {
        log('lost_competition', { error: error.message });
      }
    } else {
      const lock = await toolkit.acquire(${JSON.stringify(testKey)});
      log('acquired', { id: lock.identifier });
      // Hold the lock for 1 second, then exit without releasing it (a crash)
      await sleep(1000);
      log('about_to_crash');
      process.exit(0);
    }
  } catch (error) {
    log('error', { error: error.message });
  } finally {
    await toolkit.shutdown();
    clients.forEach((c) => c.disconnect());
  }
}

main().catch((error) => { console.error(error); process.exit(1); });
`;
}

const children: ChildProcess[] = [];

interface Worker {
  ready: Promise<void>;
  go(): void;
  done: Promise<{ events: WorkerEvent[]; stderr: string; exitCode: number }>;
}

function startWorker(script: string): Worker {
  const child = spawn(process.execPath, ['-e', script], { stdio: 'pipe' });
  children.push(child);
  let markReady: () => void = () => undefined;
  const ready = new Promise<void>((resolve) => (markReady = resolve));
  child.stdout?.on('data', (data) => {
    if (data.toString().includes('"event":"ready"')) markReady();
  });
  const done = collect(child);
  // end(), not write(): an open stdin would keep the worker alive after its scenario
  return { ready, go: () => child.stdin?.end('go\n'), done };
}

/** Start every worker, wait until all are connected, then release them at once. */
async function runTogether(scripts: string[]) {
  const workers = scripts.map(startWorker);
  await Promise.all(workers.map((w) => w.ready));
  for (const w of workers) w.go();
  return Promise.all(workers.map((w) => w.done));
}

function runWorker(script: string): Promise<{ events: WorkerEvent[]; stderr: string; exitCode: number }> {
  const child = spawn(process.execPath, ['-e', script], { stdio: 'pipe' });
  children.push(child);
  return collect(child);
}

function collect(child: ChildProcess): Promise<{ events: WorkerEvent[]; stderr: string; exitCode: number }> {
  return new Promise((resolve, reject) => {
    let stdout = '';
    let stderr = '';
    child.stdout?.on('data', (data) => (stdout += data.toString()));
    child.stderr?.on('data', (data) => (stderr += data.toString()));
    child.on('error', reject);
    child.on('close', (code) => {
      const events = stdout
        .split('\n')
        .filter((line) => line.trim())
        .map((line) => {
          try {
            return JSON.parse(line) as WorkerEvent;
          } catch {
            return null;
          }
        })
        .filter((event): event is WorkerEvent => event !== null && event.event !== 'ready');
      resolve({ events, stderr, exitCode: code ?? 0 });
    });
  });
}

describe.skipIf(!available)('cross-process locking (3 nodes)', () => {
  const maxProcesses = 3;

  afterAll(() => {
    for (const child of children) if (!child.killed) child.kill('SIGTERM');
  });

  it('should prevent simultaneous lock acquisition across processes', async () => {
    const testKey = generateTestKey('cross-process');
    const results = await runTogether(
      Array.from({ length: maxProcesses }, (_, i) => workerScript(testKey, i, 'acquire')),
    );
    const events = results.flatMap((r) => r.events);

    // Only one worker should successfully acquire the lock: the others give up after their retries,
    // well within the winner's 2 s hold
    expect(events.filter((e) => e.event === 'acquired')).toHaveLength(1);
    expect(events.filter((e) => e.event === 'attempting_acquire')).toHaveLength(maxProcesses);
    for (const result of results) expect(result.stderr).toBe('');
  }, 15_000);

  it('should handle multiple competing processes', async () => {
    const testKey = generateTestKey('cross-process');
    const numCompetitors = 5;
    const results = await runTogether(
      Array.from({ length: numCompetitors }, (_, i) => workerScript(testKey, i, 'compete')),
    );
    const winners = results.filter((r) => r.events.some((e) => e.event === 'won_competition'));
    const losers = results.filter((r) => r.events.some((e) => e.event === 'lost_competition'));

    // Exactly one winner, rest should be losers
    expect(winners).toHaveLength(1);
    expect(losers).toHaveLength(numCompetitors - 1);
    expect(winners.flatMap((r) => r.events).filter((e) => e.event === 'released_after_competition')).toHaveLength(1);
  }, 15_000);

  it('should handle abrupt process termination', async () => {
    const testKey = generateTestKey('cross-process');
    const crashed = await runWorker(workerScript(testKey, 0, 'crash'));
    expect(crashed.events.find((e) => e.event === 'acquired')).toBeDefined();
    expect(crashed.events.find((e) => e.event === 'about_to_crash')).toBeDefined();

    // The lock outlives its holder until the TTL (4.5 s from acquisition) runs out
    const clients = NODE_DATABASES.map((db) => new Redis({ host, port, db }));
    const main = new RedlockToolkit({
      clients,
      keyPrefix: PREFIX,
      defaultLockOptions: { ttl: DEFAULT_TTL, retryCount: 1, retryDelay: DEFAULT_RETRY_DELAY, retryJitter: 0 },
    });
    try {
      await expect(main.acquire(testKey)).rejects.toThrow();

      // Wait for TTL to expire
      await new Promise((resolve) => setTimeout(resolve, 4000));

      // Main process should be able to acquire lock after TTL expiration
      const lock = await main.acquire(testKey);
      expect(lock).toBeDefined();
      await lock.release();
    } finally {
      await main.shutdown();
      clients.forEach((c) => c.disconnect());
    }
  }, 15_000);
});
