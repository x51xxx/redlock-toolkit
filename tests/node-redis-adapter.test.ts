/**
 * node-redis v4, v5 and v6 clients against a real Redis (skipped when unavailable). The broad behaviour runs
 * through the real-server suites with REDLOCK_TEST_CLIENT=redis|redis5|redis4; this file pins what is
 * specific to the adapter.
 */

import { describe, it, expect, afterEach, beforeAll, afterAll } from 'vitest';
import RedlockToolkit, { NodeRedisAdapter, isNodeRedisClient } from '../src/index';
import { ConfigurationError } from '../src/core/errors';
import Redis from 'ioredis';
import { isRedisAvailable, createRedisClient, sleep } from './real-redis-setup';
import { startIsolatedRedis } from './isolated-redis';

const HOST = process.env.REDLOCK_TEST_REDIS_HOST ?? 'localhost';
const PORT = Number(process.env.REDLOCK_TEST_REDIS_PORT) || 6379;
/** DB 3 is used by no other test file; keys carry a random prefix, so nothing is flushed */
const DB = 3;
const RUN = Math.random().toString(36).slice(2, 8);

interface NodeClient {
  connect(): Promise<unknown>;
  isOpen: boolean;
  on(event: 'error', fn: () => void): unknown;
  sendCommand(args: string[]): Promise<unknown>;
  quit?(): Promise<unknown>;
  close?(): Promise<unknown>;
}

const available = await isRedisAvailable();

describe.skipIf(!available).each(['redis', 'redis5', 'redis4'])('node-redis adapter (%s)', (pkg) => {
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const lib = require(pkg) as {
    createClient(o: object): NodeClient;
    createCluster(o: object): object;
  };
  const opened: NodeClient[] = [];
  const toolkits: RedlockToolkit[] = [];
  // Opened in beforeAll, not in the describe body, which runs even when the suite is skipped
  let raw: Redis;
  beforeAll(() => {
    raw = createRedisClient(DB);
  });
  afterAll(async () => {
    await raw?.quit().catch(() => raw.disconnect());
  });

  async function nodeClient(): Promise<NodeClient> {
    const c = lib.createClient({ socket: { host: HOST, port: PORT }, database: DB });
    c.on('error', () => {});
    await c.connect();
    opened.push(c);
    return c;
  }

  function toolkit(clients: NodeClient[], extra: object = {}): RedlockToolkit {
    const t = new RedlockToolkit({
      clients: clients as never,
      keyPrefix: `nr-${RUN}-${pkg}`,
      defaultLockOptions: { ttl: 2000, retryCount: 0 },
      ...extra,
    });
    toolkits.push(t);
    return t;
  }

  /** Connections on this file's db only: other test files run in parallel on other dbs. */
  async function connectionCount(): Promise<number> {
    const list = (await raw.client('LIST')) as string;
    return list.trim().split('\n').filter((line) => line.includes(` db=${DB} `)).length;
  }

  afterEach(async () => {
    await Promise.all(toolkits.splice(0).map((t) => t.shutdown()));
    await Promise.all(
      opened.splice(0).map((c) => (c.isOpen ? (c.close ?? c.quit)!.call(c) : undefined)),
    );
  });

  it('wraps node-redis clients and locks through them', async () => {
    const c = await nodeClient();
    expect(isNodeRedisClient(c)).toBe(true);
    expect(isNodeRedisClient(raw)).toBe(false);

    const t = toolkit([c]);
    expect(t.getClients()[0]).toBeInstanceOf(NodeRedisAdapter);
    expect(t.getClientId(t.getClients()[0])).toBe(`${HOST}:${PORT}`);

    const lock = await t.acquire('basic');
    expect(await raw.get(`nr-${RUN}-${pkg}:basic`)).toBe(lock.identifier);
    await expect(t.acquire('basic')).rejects.toMatchObject({ name: 'ResourceLockedError' });
    await lock.release();
    expect(await raw.get(`nr-${RUN}-${pkg}:basic`)).toBeNull();
  });

  it('falls back to EVAL after the script cache is flushed', async () => {
    // SCRIPT FLUSH is server-wide: run it on a redis-server of its own, not the shared test Redis
    const isolated = await startIsolatedRedis();
    if (!isolated) return;
    const c = lib.createClient({ socket: { host: isolated.host, port: isolated.port } });
    c.on('error', () => {});
    await c.connect();
    const own = new Redis({ host: isolated.host, port: isolated.port });
    try {
      const t = toolkit([c]);
      await (await t.acquire('flush')).release();
      await own.script('FLUSH');
      const lock = await t.acquire('flush');
      expect(await own.get(`nr-${RUN}-${pkg}:flush`)).toBe(lock.identifier);
      await lock.release();
      await t.shutdown();
      toolkits.splice(toolkits.indexOf(t), 1);
    } finally {
      if (c.isOpen) await (c.close ?? c.quit)!.call(c).catch(() => {});
      own.disconnect();
      await isolated.stop();
    }
  });

  it('pub/sub: a waiter is woken by the release, well before its retry delay', async () => {
    const t = toolkit([await nodeClient()], { pubSub: { enabled: true } });
    const holder = await t.acquire('wake');
    const started = Date.now();
    const waiter = t.acquire('wake', { retryCount: 3, retryDelay: 2000, retryJitter: 0 });
    await sleep(150);
    await holder.release();
    const lock = await waiter;
    expect(Date.now() - started).toBeLessThan(1500);
    await lock.release();
  });

  it('shutdown() closes the connections the adapter opened, never the user client', async () => {
    const c = await nodeClient();
    const before = await connectionCount();
    const t = toolkit([c], { pubSub: { enabled: true } });
    const holder = await t.acquire('own');
    const waiter = t.acquire('own', { retryCount: 1, retryDelay: 300, retryJitter: 0 }).catch(() => null);
    await sleep(100);
    expect(await connectionCount()).toBeGreaterThan(before);
    await holder.release();
    await (await waiter)?.release();

    await t.shutdown();
    toolkits.splice(toolkits.indexOf(t), 1);
    // The server drops a closed connection from CLIENT LIST asynchronously
    for (let i = 0; i < 40 && (await connectionCount()) !== before; i++) await sleep(50);
    expect(await connectionCount()).toBe(before);
    expect(c.isOpen).toBe(true);
    expect(await c.sendCommand(['PING'])).toBe('PONG');
  });

  it('survives a killed subscriber connection: no crash, and waiting works again', async () => {
    const t = toolkit([await nodeClient()], { pubSub: { enabled: true } });
    const first = await t.acquire('killed');
    const waiter = t.acquire('killed', { retryCount: 1, retryDelay: 300, retryJitter: 0 }).catch(() => null);
    await sleep(100);
    const list = (await raw.client('LIST')) as string;
    const subscribers = list
      .split('\n')
      .filter((line) => line.includes(` db=${DB} `) && / sub=[1-9]/.test(line))
      .map((line) => /\bid=(\d+)/.exec(line)![1]);
    expect(subscribers.length).toBeGreaterThan(0);
    for (const id of subscribers) await raw.client('KILL', 'ID', id);
    await first.release();
    await (await waiter)?.release();

    // node-redis reconnects and resubscribes; a later waiter is still woken by the release
    await sleep(500);
    const holder = await t.acquire('killed');
    const started = Date.now();
    const next = t.acquire('killed', { retryCount: 3, retryDelay: 2000, retryJitter: 0 });
    await sleep(150);
    await holder.release();
    await (await next).release();
    expect(Date.now() - started).toBeLessThan(1500);
  });

  it('delivers a message once when a channel is subscribed twice', async () => {
    const adapter = new NodeRedisAdapter((await nodeClient()) as never);
    const got: string[] = [];
    adapter.on('message', (_channel: string, message: string) => got.push(message));
    const channel = `nr-${RUN}-${pkg}:twice`;
    await adapter.subscribe(channel);
    await adapter.subscribe(channel);
    await raw.publish(channel, 'hello');
    await sleep(100);
    expect(got).toEqual(['hello']);
    await adapter.close();
  });

  it('shutdown() also closes what adapters for pubSub.subscriberClients opened', async () => {
    const main = await nodeClient();
    const subscriberClient = await nodeClient();
    const before = await connectionCount();
    const t = toolkit([main], { pubSub: { enabled: true, subscriberClients: [subscriberClient] } });
    const holder = await t.acquire('sub-own');
    const waiter = t.acquire('sub-own', { retryCount: 1, retryDelay: 300, retryJitter: 0 }).catch(() => null);
    await sleep(100);
    expect(await connectionCount()).toBeGreaterThan(before);
    await holder.release();
    await (await waiter)?.release();
    await t.shutdown();
    toolkits.splice(toolkits.indexOf(t), 1);
    for (let i = 0; i < 40 && (await connectionCount()) !== before; i++) await sleep(50);
    expect(await connectionCount()).toBe(before);
    expect(subscriberClient.isOpen).toBe(true);
  });

  it('runs semaphores and latches', async () => {
    const t = toolkit([await nodeClient()], { pubSub: { enabled: true } });
    const permit = await t.acquireSemaphore('sem', { maxPermits: 2 });
    expect((await t.getSemaphoreStatus('sem', 2)).activePermits).toBe(1);
    await permit.release();

    const latch = await t.createCountDownLatch('latch', { count: 2, ttl: 5000 });
    const done = latch.await(2000);
    await latch.countDown('a');
    await latch.countDown('b');
    expect(await done).toBe(true);
  });

  it('rejects node-redis cluster clients', () => {
    const cluster = lib.createCluster({ rootNodes: [{ url: `redis://${HOST}:7999` }] });
    expect(() => new RedlockToolkit({ clients: [cluster as never] })).toThrow(ConfigurationError);
  });
});
