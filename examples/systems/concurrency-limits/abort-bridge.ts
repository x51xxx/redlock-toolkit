/**
 * In redlock-toolkit (up to 1.3.0) the signal passed to `using()` is a LockSignal: an EventEmitter with
 * `aborted` / `error` / `addEventListener('abort')`, not a real AbortSignal (audit R8). fetch, LLM SDKs and
 * child_process want a real one, so both modules in this directory pass their work a bridged signal.
 */
import type { LockSignal } from '../../../src/index';

export function toAbortSignal(signal: LockSignal): AbortSignal {
  const controller = new AbortController();
  const abort = () => controller.abort(signal.error ?? new Error('lease lost'));
  if (signal.aborted) abort();
  else signal.addEventListener('abort', abort);
  return controller.signal;
}

/** Resolves after `ms`, or rejects with the signal's reason as soon as it aborts: a stand-in for real work. */
export function work(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal!.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
