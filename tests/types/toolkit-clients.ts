/**
 * Type-level tests for the client accessors (1.3.0). Checked by `pnpm run test:types` (tsc, nothing runs).
 */
import Redis, { Cluster } from 'ioredis';
import { createClient as createClient6 } from 'redis';
import { createClient as createClient5 } from 'redis5';
import { createClient as createClient4 } from 'redis4';
import RedlockToolkit, { NodeRedisAdapter, type RedisClient, type RedisClientInput } from '../../src/index';

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const expectType = <A, B>(_check: Equal<A, B>) => undefined;

// ioredis: unchanged from 1.2.0
const io = new RedlockToolkit({ clients: [new Redis(), new Redis()] });
expectType<ReturnType<typeof io.getClientForRead>, RedisClient>(true);
expectType<(ReturnType<typeof io.getClients>)[number], RedisClient>(true);
void io.getClients()[0].ping();
void io.getClientForRead().pttl('k');
const bare: RedlockToolkit = io;
void bare;

const cluster = new RedlockToolkit({ clients: [new Cluster([])] });
expectType<ReturnType<typeof cluster.getClientForRead>, RedisClient>(true);

// Untyped (any) clients map to either kind
const mocked = new RedlockToolkit({ clients: [{} as any] });
expectType<ReturnType<typeof mocked.getClientForRead>, RedisClient | NodeRedisAdapter>(true);

// node-redis 6, 5 and 4: the adapter, which has no ioredis-only commands
for (const nr of [
  new RedlockToolkit({ clients: [createClient6()] }),
  new RedlockToolkit({ clients: [createClient5()] }),
  new RedlockToolkit({ clients: [createClient4()] }),
]) {
  expectType<ReturnType<typeof nr.getClientForRead>, NodeRedisAdapter>(true);
  expectType<(ReturnType<typeof nr.getClients>)[number], NodeRedisAdapter>(true);
  void nr.getClients()[0].client;
  // @ts-expect-error the adapter has no ping()
  void nr.getClients()[0].ping();
  // @ts-expect-error a node-redis toolkit is not an ioredis toolkit
  const asIoredis: RedlockToolkit = nr;
  void asIoredis;
  const either: RedlockToolkit<RedisClientInput> = nr;
  void either;
  void nr.getClientId(nr.getClientForRead());
}

// Mixed: either kind
const mixed = new RedlockToolkit({ clients: [new Redis(), createClient6()] });
expectType<ReturnType<typeof mixed.getClientForRead>, RedisClient | NodeRedisAdapter>(true);
