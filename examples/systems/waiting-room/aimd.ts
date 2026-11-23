/**
 * Admission rate control: additive increase while the backend is healthy, multiplicative decrease when it is not
 * (the TCP congestion-control idea). Defaults are the article's numbers.
 */

/** What the admitter reads every tick. Implementations are injected (see fakes.ts for the test one). */
export interface HealthReading {
  /** p95 of hold transactions, ms. */
  p95Ms: number;
  /** Share of failed hold requests, 0..1. */
  errorRate: number;
  /** Admitted shoppers that are still active (ActiveShoppers.count()). */
  activeShoppers: number;
  shopperCap: number;
  /** Seats nobody holds. */
  seatsAvailable: number;
  /** Seats in someone's cart (hold), may come back when the hold expires. */
  seatsHeld: number;
  /** Expected seats returning from expiring holds per second; caps the rate while everything is in carts. */
  expectedReturnsPerSec?: number;
}

export interface AimdPolicy {
  increase: number;
  decreaseFactor: number;
  minRate: number;
  maxRate: number;
  maxP95Ms: number;
  maxErrorRate: number;
}

export const DEFAULT_AIMD: AimdPolicy = {
  increase: 200,
  decreaseFactor: 0.7,
  minRate: 100,
  maxRate: 5_000,
  maxP95Ms: 250,
  maxErrorRate: 0.01,
};

export function isHealthy(h: HealthReading, p: AimdPolicy = DEFAULT_AIMD): boolean {
  return h.p95Ms < p.maxP95Ms && h.errorRate < p.maxErrorRate && h.activeShoppers < h.shopperCap;
}

export function nextRate(rate: number, h: HealthReading, p: AimdPolicy = DEFAULT_AIMD): number {
  return isHealthy(h, p)
    ? Math.min(rate + p.increase, p.maxRate)
    : Math.max(Math.floor(rate * p.decreaseFactor), p.minRate);
}
