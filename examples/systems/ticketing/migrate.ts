/**
 * Fresh schema per test: a unique schema name, schema.sql applied inside it, pools pinned to it via search_path.
 * drop() closes every pool it handed out and drops the schema.
 */
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import pg from 'pg';

const SCHEMA_SQL = readFileSync(join(__dirname, 'schema.sql'), 'utf8');

export interface TestSchema {
  name: string;
  /** A pool as one pod would own it. connectionTimeoutMillis keeps pool wait inside the shield budget. */
  pool(max?: number, connectionTimeoutMillis?: number): pg.Pool;
  drop(): Promise<void>;
}

export async function createSchema(pgUrl: string, prefix = 'tix'): Promise<TestSchema> {
  const name = `${prefix}_${randomBytes(5).toString('hex')}`;
  const admin = new pg.Client({ connectionString: pgUrl });
  await admin.connect();
  try {
    await admin.query(`CREATE SCHEMA ${name}`);
    await admin.query(`SET search_path TO ${name}`);
    await admin.query(SCHEMA_SQL);
  } finally {
    await admin.end();
  }

  const pools: pg.Pool[] = [];
  return {
    name,
    pool(max = 5, connectionTimeoutMillis = 2_000) {
      const p = new pg.Pool({ connectionString: pgUrl, max, connectionTimeoutMillis, options: `-c search_path=${name}` });
      p.on('error', () => undefined);
      pools.push(p);
      return p;
    },
    async drop() {
      await Promise.all(pools.map((p) => p.end().catch(() => undefined)));
      const c = new pg.Client({ connectionString: pgUrl });
      await c.connect();
      try {
        await c.query(`DROP SCHEMA IF EXISTS ${name} CASCADE`);
      } finally {
        await c.end();
      }
    },
  };
}
