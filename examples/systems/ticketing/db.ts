/**
 * Small Postgres helpers shared by the ticketing modules.
 */
import type { Pool, PoolClient } from 'pg';

export interface TxOptions {
  /** SET LOCAL statement_timeout. Keeps a stuck statement from outliving the shield lock by much. */
  statementTimeoutMs?: number;
}

/** BEGIN … COMMIT around fn; ROLLBACK on any error (including one thrown by fn on purpose). */
export async function withTx<T>(pool: Pool, fn: (c: PoolClient) => Promise<T>, opts: TxOptions = {}): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    if (opts.statementTimeoutMs) await client.query(`SET LOCAL statement_timeout = ${Math.floor(opts.statementTimeoutMs)}`);
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}

/** Postgres SQLSTATE of an error, if it is one. */
export function pgCode(err: unknown): string | undefined {
  return typeof err === 'object' && err !== null && 'code' in err ? String((err as { code: unknown }).code) : undefined;
}

export const PG = {
  lockNotAvailable: '55P03', // FOR UPDATE NOWAIT hit a locked row
  queryCanceled: '57014', // statement_timeout
  uniqueViolation: '23505',
  checkViolation: '23514',
  deadlock: '40P01',
} as const;

/** Thrown inside a transaction to roll it back with a business reason. */
export class Rollback extends Error {
  constructor(readonly reason: string) {
    super(`rollback: ${reason}`);
  }
}
