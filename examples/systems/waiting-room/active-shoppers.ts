/**
 * Admitted shoppers that are still around: a ZSET scored by "consider gone at" (heartbeat time + TTL).
 * Not the library semaphore: browsers that close the tab never release, and toolkit.shutdown() would drop every
 * permit of the pod (see the article). The clock is injected so expiry is testable without sleeping.
 */
import type Redis from 'ioredis';

export interface ActiveShoppersOptions {
  /** A shopper without a heartbeat for this long is gone. Default 60 000 ms. */
  ttlMs?: number;
  now?: () => number;
}

export class ActiveShoppers {
  private readonly ttlMs: number;
  private readonly now: () => number;

  constructor(
    private readonly redis: Redis,
    private readonly key: string,
    opts: ActiveShoppersOptions = {},
  ) {
    this.ttlMs = opts.ttlMs ?? 60_000;
    this.now = opts.now ?? Date.now;
  }

  async heartbeat(sessionId: string): Promise<void> {
    await this.redis.zadd(this.key, this.now() + this.ttlMs, sessionId);
  }

  async leave(sessionId: string): Promise<void> {
    await this.redis.zrem(this.key, sessionId);
  }

  async count(): Promise<number> {
    const [, [, n]] = (await this.redis
      .multi()
      .zremrangebyscore(this.key, '-inf', this.now())
      .zcard(this.key)
      .exec()) as [[Error | null, number], [Error | null, number]];
    return n;
  }
}
