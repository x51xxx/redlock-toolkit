/**
 * Admin-side setup: lay out a seat map and GA zones.
 */
import type { Pool } from 'pg';

export const seatId = (sector: string, row: number, seat: number): string => `${sector}-${row}-${seat}`;

export async function seedSeats(pool: Pool, eventId: string, sector: string, rows: number, seatsPerRow: number): Promise<void> {
  await pool.query(
    `INSERT INTO seats (event_id, seat_id, sector, row_no, seat_no)
     SELECT $1, $2 || '-' || r || '-' || s, $2, r, s FROM generate_series(1, $3::int) r, generate_series(1, $4::int) s`,
    [eventId, sector, rows, seatsPerRow],
  );
}

/** Splits capacity over `buckets` rows as evenly as possible (the first ones get the remainder). */
export async function seedGaZone(pool: Pool, zoneId: string, capacity: number, buckets: number): Promise<void> {
  await pool.query(
    `INSERT INTO ga_buckets (zone_id, bucket, capacity)
     SELECT $1, b, ($2::int / $3::int) + CASE WHEN b < ($2::int % $3::int) THEN 1 ELSE 0 END FROM generate_series(0, $3::int - 1) b`,
    [zoneId, capacity, buckets],
  );
}
