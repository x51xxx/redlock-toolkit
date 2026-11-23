/**
 * Starts disposable infrastructure for the example systems and tears it down afterwards:
 *  - three independent redis-server processes on free ports (no persistence, nothing else touches them);
 *  - one Postgres container (Docker) on a free port, removed on exit.
 *
 * Overrides: EXAMPLES_REDIS_PORTS=7001,7002,7003 uses already running disposable nodes;
 * EXAMPLES_PG_URL=postgres://… uses an existing disposable database. Never point these at shared data:
 * tests write lock keys and create/drop schemas.
 */
import { spawn, execFileSync, type ChildProcess } from 'node:child_process';
import { createServer } from 'node:net';
import Redis from 'ioredis';
import pg from 'pg';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    redisPorts: number[];
    deadRedisPort: number;
    pgUrl: string;
  }
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address() as { port: number };
      srv.close(() => resolve(port));
    });
  });
}

async function waitFor(what: string, probe: () => Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    if (await probe().catch(() => false)) return;
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error(`${what} did not become ready within ${timeoutMs} ms`);
}

async function redisUp(port: number): Promise<boolean> {
  const c = new Redis({ port, lazyConnect: true, maxRetriesPerRequest: 0, retryStrategy: () => null });
  c.on('error', () => undefined);
  try {
    await c.connect();
    return (await c.ping()) === 'PONG';
  } finally {
    c.disconnect();
  }
}

export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const cleanups: Array<() => void | Promise<void>> = [];

  // ── Redis ──
  let redisPorts: number[];
  if (process.env.EXAMPLES_REDIS_PORTS) {
    redisPorts = process.env.EXAMPLES_REDIS_PORTS.split(',').map(Number);
  } else {
    redisPorts = [await freePort(), await freePort(), await freePort()];
    const procs: ChildProcess[] = redisPorts.map((port) =>
      spawn('redis-server', ['--port', String(port), '--bind', '127.0.0.1', '--save', '', '--appendonly', 'no'], {
        stdio: 'ignore',
      }),
    );
    cleanups.push(() => procs.forEach((p) => p.kill('SIGKILL')));
  }
  await Promise.all(redisPorts.map((p) => waitFor(`redis :${p}`, () => redisUp(p))));

  // ── Postgres ──
  let pgUrl = process.env.EXAMPLES_PG_URL ?? '';
  if (!pgUrl) {
    const port = await freePort();
    const image = process.env.EXAMPLES_PG_IMAGE ?? 'postgres:18-alpine';
    const id = execFileSync('docker', [
      'run', '-d', '--rm', '-e', 'POSTGRES_PASSWORD=examples', '-p', `127.0.0.1:${port}:5432`, image,
      '-c', 'max_connections=300', '-c', 'fsync=off',
    ]).toString().trim();
    cleanups.push(() => {
      execFileSync('docker', ['rm', '-f', id], { stdio: 'ignore' });
    });
    pgUrl = `postgres://postgres:examples@127.0.0.1:${port}/postgres`;
  }
  await waitFor('postgres', async () => {
    const c = new pg.Client({ connectionString: pgUrl });
    try {
      await c.connect();
      await c.query('SELECT 1');
      return true;
    } finally {
      await c.end().catch(() => undefined);
    }
  }, 60_000);

  project.provide('redisPorts', redisPorts);
  project.provide('deadRedisPort', await freePort()); // nothing listens here
  project.provide('pgUrl', pgUrl);

  return async () => {
    for (const c of cleanups.reverse()) await c();
  };
}
