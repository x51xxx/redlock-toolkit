/** Test-only helpers for this directory. */
import type Redis from 'ioredis';
import { connect, freshPrefix, redisPorts } from '../harness/redis';
import { WaitingRoom } from './waiting-room';

export const SECRET = 'test-secret-0123456789abcdef';

/** A room on its own connection, as one pod would have it. Same prefix + eventId = same queue. */
export function roomOn(port: number, prefix: string, eventId = 'E1'): { room: WaitingRoom; redis: Redis } {
  const redis = connect(port);
  return { room: new WaitingRoom(redis, { eventId, prefix, secret: SECRET }), redis };
}

export function freshRoom(name: string): { room: WaitingRoom; redis: Redis; prefix: string; port: number } {
  const prefix = freshPrefix(name);
  const port = redisPorts()[0];
  return { ...roomOn(port, prefix), prefix, port };
}

/** Polls until `probe` returns a truthy value or the deadline passes. */
export async function waitFor<T>(what: string, probe: () => T | Promise<T>, timeoutMs = 5_000, everyMs = 20): Promise<NonNullable<T>> {
  const until = Date.now() + timeoutMs;
  for (;;) {
    const v = await probe();
    if (v) return v as NonNullable<T>;
    if (Date.now() > until) throw new Error(`timed out waiting for: ${what}`);
    await new Promise((r) => setTimeout(r, everyMs));
  }
}

export async function redisSecond(redis: Redis): Promise<number> {
  const [sec] = await redis.time();
  return Number(sec);
}
