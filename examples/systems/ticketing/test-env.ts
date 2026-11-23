/**
 * Test-only wiring: a fresh Postgres schema per test plus "pods", each with its own toolkit (own Redis
 * connections), own pg pool and own Inventory/Payments, all sharing one fake PSP.
 */
import { inject } from 'vitest';
import type RedlockToolkit from '../../../src/index';
import { freshPrefix, pod, type PodOptions } from '../harness/redis';
import { FakePsp } from './fake-psp';
import { Inventory, type InventoryDeps } from './inventory';
import { createSchema, type TestSchema } from './migrate';
import { Payments, type PaymentsDeps } from './payments';
import { InFlightLimiter, SeatShield, SHIELD_TOOLKIT_CONFIG, type ShieldOptions } from './shield';
import type pg from 'pg';

export interface PodSpec extends PodOptions {
  /** false: no shield at all (straight to Postgres). */
  shield?: ShieldOptions | false;
  degradedLimit?: number;
  holdSeconds?: number;
  checkoutSeconds?: number;
  poolMax?: number;
  inventoryFaults?: InventoryDeps['faults'];
  paymentFaults?: PaymentsDeps['faults'];
}

export interface TicketPod {
  toolkit: RedlockToolkit;
  pool: pg.Pool;
  inventory: Inventory;
  payments: Payments;
}

export interface Env {
  schema: TestSchema;
  psp: FakePsp;
  keyPrefix: string;
  /** A pool outside every pod, for assertions. */
  admin: pg.Pool;
  pod(spec?: PodSpec): TicketPod;
  drop(): Promise<void>;
}

export async function createEnv(name: string): Promise<Env> {
  const schema = await createSchema(inject('pgUrl'));
  const psp = new FakePsp();
  const keyPrefix = freshPrefix(name);
  const admin = schema.pool(5);
  return {
    schema,
    psp,
    keyPrefix,
    admin,
    pod(spec = {}) {
      const { shield, degradedLimit, holdSeconds, checkoutSeconds, poolMax, inventoryFaults, paymentFaults, ...podOpts } = spec;
      const toolkit = pod({ ...SHIELD_TOOLKIT_CONFIG, keyPrefix, ...podOpts });
      const pool = schema.pool(poolMax ?? 5);
      const inventory = new Inventory({
        pool,
        psp,
        shield: shield === false ? undefined : new SeatShield(toolkit, shield ?? {}),
        degradedLimiter: degradedLimit ? new InFlightLimiter(degradedLimit) : undefined,
        holdSeconds,
        checkoutSeconds,
        faults: inventoryFaults,
      });
      const payments = new Payments({ pool, psp, faults: paymentFaults });
      return { toolkit, pool, inventory, payments };
    },
    drop: () => schema.drop(),
  };
}

/** Polls until fn() is truthy or the deadline passes. */
export async function until(what: string, fn: () => Promise<boolean> | boolean, timeoutMs = 10_000, everyMs = 25): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, everyMs));
  }
  throw new Error(`timed out waiting for: ${what}`);
}

/** Waits until the DB clock says every active/paying hold given has passed its expiry. */
export async function untilExpiredInDb(admin: pg.Pool, holdIds: string[], column: 'expires_at' | 'pay_deadline' = 'expires_at'): Promise<void> {
  await until(`holds past ${column}`, async () => {
    const { rows } = await admin.query(`SELECT count(*)::int AS n FROM holds WHERE id = ANY($1::uuid[]) AND ${column} >= now()`, [holdIds]);
    return rows[0].n === 0;
  });
}
