/**
 * A semaphore permit whose quorum answered after the validity window is given back and not returned
 * (counter and slots modes), like a late lock grant. Real Redis through a reply-delay proxy; skipped when
 * Redis is unavailable.
 */
import { describe, it, expect, afterEach } from 'vitest';
import Redis from 'ioredis';
import { randomBytes } from 'node:crypto';
import RedlockToolkit, { LockTimeoutError } from '../src/index';
import { isRedisAvailable } from './real-redis-setup';
import { startReplyDelayProxy, type ReplyDelayProxy } from './ported/reply-delay-proxy';

const TTL = 300;
const LATE_REPLY_MS = 450;
const NODE_DATABASES = [8, 9, 10] as const;
const host = process.env.REDLOCK_TEST_REDIS_HOST ?? 'localhost';
const port = Number(process.env.REDLOCK_TEST_REDIS_PORT) || 6379;
const PREFIX = `sem-late-${randomBytes(3).toString('hex')}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const available = await isRedisAvailable();

describe.skipIf(!available).each(['counter', 'slots'] as const)('late semaphore grant (%s mode)', (mode) => {
  let proxy: ReplyDelayProxy | undefined;
  const clients: Redis[] = [];
  let toolkit: RedlockToolkit | undefined;

  afterEach(async () => {
    await toolkit?.shutdown();
    clients.splice(0).forEach((c) => c.disconnect());
    await proxy?.close();
  });

  it('rejects the permit, retries, and leaves no holder behind', async () => {
    proxy = await startReplyDelayProxy(host, port, 0);
    for (const db of NODE_DATABASES) clients.push(new Redis({ host: '127.0.0.1', port: proxy.port, db }));
    await Promise.all(clients.map((c) => c.ping()));
    toolkit = new RedlockToolkit({ clients, keyPrefix: PREFIX });
    await sleep(50); // let the script preloads land
    proxy.setReplyDelay(LATE_REPLY_MS);

    const resource = `pool-${randomBytes(3).toString('hex')}`;
    const error = await toolkit
      .acquireSemaphore(resource, { maxPermits: 2, ttl: TTL, retryCount: 1, retryDelay: 10, retryJitter: 0, mode })
      .catch((e: unknown) => e);

    expect(error).toBeInstanceOf(LockTimeoutError);
    const reason = (error as LockTimeoutError).context?.reason ?? (error as LockTimeoutError).cause;
    expect(JSON.stringify(reason ?? (error as Error).message)).toMatch(/clock drift|timed out/);

    // Nothing of ours is left on any node once the delayed releases have landed
    proxy.setReplyDelay(0);
    await sleep(LATE_REPLY_MS + 100);
    const status = await toolkit.getSemaphoreStatus(resource, 2, { mode });
    expect(status.activePermits).toBe(0);
  }, 15_000);
});
