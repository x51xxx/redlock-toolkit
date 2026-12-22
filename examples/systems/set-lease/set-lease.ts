/**
 * Lease on a SET of resources, for work whose correctness is guaranteed elsewhere (merge queue, etag, epoch).
 *
 * The lease only saves wasted work: it keeps two workers with intersecting sets from doing the same expensive job
 * at once. Correctness of the final write is the resource's job; this helper makes sure a worker that lost its lease
 * stops before the next irreversible step, and that a busy set comes back with "who holds what" for rescheduling.
 *
 *  - the whole set is taken by ONE acquire: the Lua script checks every key before writing any, so there is no
 *    AB/BA deadlock and no half-held set (sorting is not needed for that; it only makes keys and status stable);
 *  - the identifier is meaningful (`owner:task:uuid`): getStatus() shows WHICH worker holds a resource; the random
 *    suffix is mandatory, two acquires with the same identifier are one owner to the library;
 *  - LockSignal (not a real AbortSignal, still so in 1.3.0) is bridged to an AbortSignal for fetch / LLM SDKs;
 *  - `checkpoint()` before each irreversible step; and a final check after the work returns, because using()
 *    returns the routine's result even when the lease was lost midway;
 *  - busy vs degraded via shared `acquireOrClassify` (retryCount 0, split rounds retried by the library), then getStatus() for holders.
 */
import { randomUUID } from 'node:crypto';
import type RedlockToolkit from '../../../src/index';
import type { Lock, LockSignal } from '../../../src/index';
import { acquireOrClassify } from '../shared/lock-failure';

export interface SetLeaseOptions {
  /** Who works: agent id, pod name. Goes into the identifier. */
  owner: string;
  /** What is being done: task id. Goes into the identifier. */
  task: string;
  /** Lease TTL; auto-extended while the work runs. */
  ttl: number;
  /** Extension starts this long before expiry. Must be < ttl - 100 (checked by the library). */
  autoExtendThreshold: number;
  /** Extra attempts for split rounds only (several nodes). Default 2. */
  splitRetries?: number;
}

export interface LeaseContext {
  readonly identifier: string;
  readonly resources: readonly string[];
  /** Real AbortSignal: aborts when an extension fails or the validity window closes. */
  readonly signal: AbortSignal;
  /** Call right before a step that costs money or changes the outside world. Throws if the lease is gone. */
  checkpoint(step: string): void;
  /** Steps that passed their checkpoint, in order (for observability and tests). */
  readonly passed: readonly string[];
  /** The underlying lock (expiration, extension count). */
  readonly lock: Lock;
}

export interface Holder {
  resource: string;
  holder: string;
  owner: string;
  task: string;
  ttlMs?: number;
}

export type SetLeaseResult<T> =
  | { status: 'done'; value: T; identifier: string; extensions: number }
  /** The lease was lost while the work ran. `error` is why (extension failure, expiry, or what the work threw). */
  | { status: 'lease-lost'; identifier: string; error: unknown; passed: string[]; value?: T }
  /**
   * The set was not taken. `holders` lists locked resources as seen by getStatus() (clients[0] only);
   * `null` means "could not ask" (Redis down) — not the same as "nobody holds". After a final split round
   * `busy` may come with an empty list: the resource was released in between.
   */
  | { status: 'rescheduled'; reason: 'busy' | 'degraded'; holders: Holder[] | null; statusError?: unknown };

/** `owner:task:uuid` → parts. Owner and task must not contain ':' for the split to be unambiguous. */
export function parseIdentifier(identifier: string): { owner: string; task: string } {
  const parts = identifier.split(':');
  return { owner: parts[0] ?? '', task: parts.slice(1, -1).join(':') };
}

/** LockSignal → AbortSignal. Returns the signal and a detach function. */
export function toAbortSignal(lockSignal: LockSignal): { signal: AbortSignal; detach: () => void } {
  const controller = new AbortController();
  const onAbort = () => controller.abort(lockSignal.error ?? new Error('lease lost'));
  if (lockSignal.aborted) onAbort();
  else lockSignal.addEventListener('abort', onAbort);
  return { signal: controller.signal, detach: () => lockSignal.removeEventListener('abort', onAbort) };
}

/** Dedupe + sort. Sorting is cosmetic for deadlock-freedom (the script is atomic) but keeps keys and status stable. */
export function normalizeResources(resources: Iterable<string>): string[] {
  const list = [...new Set(resources)].sort();
  if (list.length === 0) throw new Error('empty resource set');
  return list;
}

export async function runUnderSetLease<T>(
  toolkit: RedlockToolkit,
  resources: Iterable<string>,
  work: (lease: LeaseContext) => Promise<T>,
  opts: SetLeaseOptions,
): Promise<SetLeaseResult<T>> {
  const set = normalizeResources(resources);
  const identifier = `${opts.owner}:${opts.task}:${randomUUID()}`;

  const lock = await acquireOrClassify(toolkit, set, {
    identifier,
    ttl: opts.ttl,
    autoExtendThreshold: opts.autoExtendThreshold,
    splitRetries: opts.splitRetries,
  });

  if (typeof lock === 'string') {
    try {
      const status = await toolkit.getStatus(set);
      const holders = status
        .filter((s) => s.locked && s.holder)
        .map((s) => ({ resource: s.resource, holder: s.holder!, ...parseIdentifier(s.holder!), ttlMs: s.ttl }));
      return { status: 'rescheduled', reason: lock, holders };
    } catch (statusError) {
      return { status: 'rescheduled', reason: lock, holders: null, statusError };
    }
  }

  const passed: string[] = [];
  let signal!: AbortSignal;
  try {
    const value = await lock.using(async (lockSignal) => {
      const bridge = toAbortSignal(lockSignal);
      signal = bridge.signal;
      try {
        return await work({
          identifier,
          resources: set,
          signal,
          lock,
          passed,
          checkpoint(step: string) {
            signal.throwIfAborted();
            passed.push(step);
          },
        });
      } finally {
        bridge.detach();
      }
    });
    // using() returned normally — that does NOT mean the lease survived.
    if (signal.aborted) return { status: 'lease-lost', identifier, error: signal.reason, passed, value };
    return { status: 'done', value, identifier, extensions: lock.extensions };
  } catch (error) {
    if (signal?.aborted) return { status: 'lease-lost', identifier, error: signal.reason ?? error, passed };
    throw error;
  }
}
