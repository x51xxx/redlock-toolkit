/**
 * SOFT limit (a budget): exceeding it costs a refused request and a retry, not an outage.
 * Examples: concurrent NVENC sessions on a GPU pool, concurrent LLM calls per API key, concurrent model warm-ups
 * that saturate the link to object storage.
 *
 * The library semaphore fits this well:
 *  - permits live in a ZSET scored by REDIS time, so a pod with a skewed clock cannot keep a permit alive;
 *  - a crashed pod's permit frees itself once its TTL passes;
 *  - re-acquiring with a stable identifier refreshes the existing permit instead of taking a second one;
 *  - permit.using() extends the permit while the job runs and aborts the job's signal if it cannot.
 *
 * On several independent nodes the quorum semaphore can admit up to ⌊N·K/Q⌋ holders (see maxHolders), so either
 * run the budget on one node or choose K so that ⌊N·K/Q⌋ stays within the physical limit (safeMaxPermits).
 */
import type RedlockToolkit from '../../../src/index';
import { toAbortSignal } from './abort-bridge';

export interface BudgetOptions {
  /** K: permits per budget. */
  maxPermits: number;
  /** Use the SAME ttl for every holder of one budget: in 1.1.0 a short-ttl admission shortens the whole ZSET (R5). */
  ttl: number;
  /** Must be well below ttl; permit.using() does not validate it (Lock.using does). */
  autoExtendThreshold: number;
  retryCount: number;
  retryDelay: number;
  retryJitter: number;
}

export class SoftBudget {
  constructor(
    private readonly toolkit: RedlockToolkit,
    private readonly resource: string,
    private readonly options: BudgetOptions,
  ) {
    if (options.autoExtendThreshold >= options.ttl - 100) {
      throw new Error(`autoExtendThreshold (${options.autoExtendThreshold}) must be < ttl - 100 (${options.ttl})`);
    }
  }

  /**
   * Runs `job` under one permit. `identifier` should be stable per job (e.g. `${pod}:${jobId}`) so that a retry of
   * the same job refreshes its permit instead of taking another one. It is prefixed with the resource name.
   * The job gets a real AbortSignal that fires when the permit could not be extended.
   */
  async run<T>(job: (signal: AbortSignal) => Promise<T>, identifier?: string): Promise<T> {
    // 1.1.0 tracks a pod's permits by identifier alone: the same job id on two budgets would leave one permit
    // behind on shutdown(). Scoping it by resource makes the identifier unique per (resource, job).
    const scoped = identifier === undefined ? undefined : `${this.resource}:${identifier}`;
    const permit = await this.toolkit.acquireSemaphore(this.resource, { ...this.options, identifier: scoped });
    return permit.using((lease) => job(toAbortSignal(lease)), {
      ttl: this.options.ttl,
      autoExtendThreshold: this.options.autoExtendThreshold,
    });
  }
}

/** Majority quorum used by the library: ⌊N/2⌋ + 1. */
export const quorum = (nodes: number): number => Math.floor(nodes / 2) + 1;

/**
 * Worst-case concurrent holders of a K-permit semaphore on N independent nodes: every holder occupies a slot on at
 * least Q nodes and each node has K slots, so holders ≤ ⌊N·K/Q⌋. One node gives exactly K.
 */
export const maxHolders = (nodes: number, maxPermits: number): number =>
  Math.floor((nodes * maxPermits) / quorum(nodes));

/** Largest K whose worst case still fits the physical limit. */
export function safeMaxPermits(nodes: number, physicalLimit: number): number {
  let k = 0;
  while (maxHolders(nodes, k + 1) <= physicalLimit) k++;
  return k;
}
