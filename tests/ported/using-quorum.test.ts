/**
 * Ported from redlock-universal (MIT, Copyright (c) 2025 Alex Potapenko,
 * https://github.com/alexpota/redlock-universal), tests/integration/locks/RedLock.using.integration.test.ts
 * ("distributed auto-extension with quorum", "network partition simulation").
 *
 * Same scenarios and timings on three node-redis clients; ours: the toolkit, and the error check (our
 * LockExtensionError instead of their message text). Real Redis, skipped when unavailable.
 */
import { describe, it, expect, beforeAll, afterAll, afterEach } from 'vitest';
import { createClient } from 'redis';
import { randomBytes } from 'node:crypto';
import RedlockToolkit, { LockExtensionError } from '../../src/index';
import type { RedisClientInput } from '../../src/core/types';
import { isRedisAvailable } from '../real-redis-setup';

// Values from redlock-universal's tests/shared/constants.ts
const VERY_SHORT_TTL = 1000;
const MEDIUM_TTL = 3000;
const DELAY_ROUTINE = 1000;
const DELAY_MEDIUM_LARGE = 500;
const DELAY_LONG = 1500;

const NODE_DATABASES = [8, 9, 10] as const;
const host = process.env.REDLOCK_TEST_REDIS_HOST ?? 'localhost';
const port = Number(process.env.REDLOCK_TEST_REDIS_PORT) || 6379;
const PREFIX = `ported-using-${randomBytes(3).toString('hex')}`;

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const generateTestKey = (name: string) => `${name}-${randomBytes(4).toString('hex')}`;
const waitForExtensionAttempt = (baseDelay?: number) => delay((baseDelay ?? DELAY_ROUTINE) + DELAY_MEDIUM_LARGE);

type NodeClient = ReturnType<typeof createClient>;

const available = await isRedisAvailable();

describe.skipIf(!available)('using() with a quorum of three nodes', () => {
  let redisClients: NodeClient[] = [];
  const toolkits: RedlockToolkit[] = [];

  const toolkit = (ttl: number) => {
    const t = new RedlockToolkit({
      clients: redisClients as unknown as RedisClientInput[],
      keyPrefix: PREFIX,
      defaultLockOptions: { ttl, retryCount: 0 },
    });
    toolkits.push(t);
    return t;
  };

  beforeAll(async () => {
    redisClients = NODE_DATABASES.map((db) => createClient({ socket: { host, port }, database: db }));
    for (const client of redisClients) {
      client.on('error', () => {});
      await client.connect();
    }
  });

  afterEach(async () => {
    await Promise.all(toolkits.splice(0).map((t) => t.shutdown()));
  });

  afterAll(async () => {
    await Promise.all(redisClients.map((c) => (c.isOpen ? c.close() : undefined)));
  });

  it('should abort when distributed extension quorum fails', async () => {
    const testKey = generateTestKey('quorum-fail');
    let routineAborted = false;
    let capturedError: Error | undefined;

    const result = await toolkit(VERY_SHORT_TTL).using(testKey, async (signal) => {
      await delay(DELAY_ROUTINE);

      await redisClients[0].del(`${PREFIX}:${testKey}`);
      await redisClients[1].del(`${PREFIX}:${testKey}`);

      await waitForExtensionAttempt();

      if (signal.aborted) {
        routineAborted = true;
        capturedError = signal.error;
      }
      return 'should-abort';
    });

    expect(result).toBe('should-abort');
    expect(routineAborted).toBe(true);
    expect(capturedError).toBeInstanceOf(LockExtensionError);
    expect(capturedError?.message).toContain('quorum');
  });

  it('should continue when partial extension succeeds (meets quorum)', async () => {
    const testKey = generateTestKey('partial-extend');

    const result = await toolkit(VERY_SHORT_TTL).using(testKey, async (signal) => {
      await delay(DELAY_ROUTINE);
      await redisClients[2].del(`${PREFIX}:${testKey}`);
      await waitForExtensionAttempt();

      expect(signal.aborted).toBe(false);
      return 'partial-success';
    });

    expect(result).toBe('partial-success');
  });

  it('should abort when majority of instances are lost', async () => {
    const testKey = generateTestKey('majority-loss');
    let majorityLossDetected = false;
    let capturedError: Error | undefined;

    const result = await toolkit(MEDIUM_TTL).using(testKey, async (signal) => {
      await delay(DELAY_ROUTINE + 200);

      await redisClients[0].disconnect();
      await redisClients[1].disconnect();
      await waitForExtensionAttempt(DELAY_LONG);

      if (signal.aborted) {
        majorityLossDetected = true;
        capturedError = signal.error;
      }
      return 'majority-loss';
    });

    expect(result).toBe('majority-loss');
    expect(majorityLossDetected).toBe(true);
    expect(capturedError).toBeInstanceOf(LockExtensionError);

    await redisClients[0].connect();
    await redisClients[1].connect();
  });
});
