import { afterEach, describe, expect, it } from 'vitest';
import { closeAll, connect, freshPrefix, redisPorts } from '../harness/redis';
import { ActiveShoppers } from './active-shoppers';

afterEach(closeAll);

describe('active shoppers (heartbeat ZSET)', () => {
  it('counts shoppers whose last heartbeat is younger than the TTL; silent ones drop out, a heartbeat keeps one in', async () => {
    let now = 1_000_000;
    const redis = connect(redisPorts()[0]);
    const shoppers = new ActiveShoppers(redis, `${freshPrefix('active')}:active`, { ttlMs: 60_000, now: () => now });

    await Promise.all(['a', 'b', 'c'].map((s) => shoppers.heartbeat(s)));
    expect(await shoppers.count()).toBe(3);

    now += 30_000;
    await shoppers.heartbeat('a'); // a is still on the page
    await shoppers.heartbeat('d'); // d just got admitted
    expect(await shoppers.count()).toBe(4);

    now += 30_000; // b and c silent for exactly 60 s: gone
    expect(await shoppers.count()).toBe(2);

    now += 29_999;
    expect(await shoppers.count()).toBe(2);
    now += 1; // a and d silent for 60 s
    expect(await shoppers.count()).toBe(0);
  });

  it('a heartbeat refreshes instead of duplicating; leave() frees the place at once', async () => {
    let now = 0;
    const redis = connect(redisPorts()[0]);
    const shoppers = new ActiveShoppers(redis, `${freshPrefix('active')}:active`, { ttlMs: 1_000, now: () => now });
    for (let i = 0; i < 10; i++) {
      await shoppers.heartbeat('same-tab');
      now += 500;
    }
    expect(await shoppers.count()).toBe(1);
    await shoppers.heartbeat('other');
    await shoppers.leave('same-tab');
    expect(await shoppers.count()).toBe(1);
  });
});
