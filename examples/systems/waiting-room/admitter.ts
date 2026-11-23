/**
 * The admitter: the one process that opens the doors. Singleton by a redlock-toolkit lease (`using()`), rate by AIMD,
 * correctness by the ADVANCE script (at most one advance per Redis second, whoever calls it).
 *
 * The lease is an efficiency lock: it keeps the other pods idle. Two admitters at once (a paused pod that woke up,
 * a pod that kept its loop after `shutdown()`) are harmless because ADVANCE limits the frequency, not the caller.
 */
import type RedlockToolkit from '../../../src/index';
import type { LockSignal } from '../../../src/core/types';
import { classify } from '../shared/lock-failure';
import { DEFAULT_AIMD, nextRate, type AimdPolicy, type HealthReading } from './aimd';
import type { WaitingRoom } from './waiting-room';

export interface HealthSource {
  read(eventId: string): Promise<HealthReading>;
}

/** What the CDN serves as state.json. Browsers compute their position from it. */
export interface PublishedState {
  admitted: number;
  rate: number;
  soldOut: boolean;
  /** No free seats, but some are held in carts and may come back. */
  allInCarts: boolean;
}

export interface StatePublisher {
  publish(eventId: string, state: PublishedState): Promise<void>;
}

export interface AdmitterDeps {
  health: HealthSource;
  publisher: StatePublisher;
}

export interface AdmitterOptions {
  /** Lease TTL, ms (article: 10 000). */
  ttl?: number;
  /** Extend the lease this long before it expires (article: 4 000). Must be < ttl - 100. */
  autoExtendThreshold?: number;
  /** Pause between ticks, ms (article: 1 000). Faster ticks are safe: ADVANCE accepts one per Redis second. */
  tickMs?: number;
  initialRate?: number;
  aimd?: AimdPolicy;
  /** Graceful stop (pod shutdown). Stop the loop BEFORE toolkit.shutdown(): see README, "1.1.0". */
  stop?: AbortSignal;
  /** Called on entering (lease) and leaving (null) the leased routine. */
  onLease?: (lease: LockSignal | null) => void;
  /** Every ADVANCE result, including -1 (this second was already advanced by someone). */
  onTick?: (result: { next: number; rate: number; leaseAborted: boolean }) => void;
}

export type AdmitterExit = 'sold-out' | 'lease-lost' | 'stopped';

export const leaseResource = (eventId: string): string => `admitter:${eventId}`;

/** Sleep that wakes early when the lease is lost or the pod is stopping. */
function pause(ms: number, lease: LockSignal, stop?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = (): void => {
      clearTimeout(timer);
      lease.removeEventListener('abort', done);
      stop?.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    lease.addEventListener('abort', done);
    stop?.addEventListener('abort', done);
  });
}

/**
 * One leased admitter run. Throws whatever acquire() throws (ConsensusError when another pod holds the lease)
 * and whatever Redis throws mid-run (fail closed: the doors stay shut, the CDN keeps the last state.json).
 */
export async function runAdmitter(
  toolkit: RedlockToolkit,
  room: WaitingRoom,
  deps: AdmitterDeps,
  opts: AdmitterOptions = {},
): Promise<AdmitterExit> {
  const ttl = opts.ttl ?? 10_000;
  const autoExtendThreshold = opts.autoExtendThreshold ?? 4_000;
  // Lock.using() validates this only after acquire(), outside its try/finally: the lease would leak until TTL.
  if (autoExtendThreshold >= ttl - 100) throw new Error('autoExtendThreshold must be < ttl - 100');
  const tickMs = opts.tickMs ?? 1_000;
  const policy = opts.aimd ?? DEFAULT_AIMD;
  const { health, publisher } = deps;
  const eventId = room.eventId;

  return toolkit.using(
    leaseResource(eventId),
    async (lease) => {
      opts.onLease?.(lease);
      try {
        let rate = opts.initialRate ?? 500;
        while (!lease.aborted && !opts.stop?.aborted) {
          const h = await health.read(eventId); // a failed read throws: no advance, never "0 seats"
          if (h.seatsAvailable === 0 && h.seatsHeld === 0) {
            await room.close();
            const { admitted } = await room.snapshot();
            await publisher.publish(eventId, { admitted, rate: 0, soldOut: true, allInCarts: false });
            return 'sold-out';
          }
          const allInCarts = h.seatsAvailable === 0;
          const candidate = nextRate(rate, h, policy);
          // Everything is in carts: open the doors only as wide as holds are expected to come back.
          const effective = allInCarts ? Math.min(candidate, Math.max(0, Math.floor(h.expectedReturnsPerSec ?? 0))) : candidate;
          const next = await room.advance(effective);
          opts.onTick?.({ next, rate: effective, leaseAborted: lease.aborted });
          if (next >= 0) {
            // AIMD steps once per accepted advance, not once per loop iteration. While everything is in carts the
            // doors are capped anyway, so the state must not keep climbing to reopen at maxRate when seats return.
            rate = allInCarts ? Math.min(candidate, rate) : candidate;
            await publisher.publish(eventId, { admitted: next, rate: effective, soldOut: false, allInCarts });
          }
          await pause(tickMs, lease, opts.stop);
        }
        return opts.stop?.aborted ? 'stopped' : 'lease-lost';
      } finally {
        opts.onLease?.(null);
      }
    },
    { ttl, autoExtendThreshold, retryCount: 0 },
  );
}

export interface PodOptions extends AdmitterOptions {
  /** How often a pod without the lease tries again, ms. */
  retryEveryMs?: number;
  /** Infrastructure errors (not "busy"): surfaced, never swallowed. */
  onError?: (err: unknown) => void;
}

/**
 * The scheduler every pod runs: try the lease, run the admitter while holding it, otherwise retry later.
 * "Busy" (another pod holds the lease) is swallowed; everything else is reported through onError and stats.
 */
export class AdmitterPod {
  readonly stats = { leaseRuns: 0, busy: 0, exits: [] as AdmitterExit[], errors: [] as unknown[] };
  /** The lease signal while inside the routine, else null. */
  lease: LockSignal | null = null;
  private readonly ctl = new AbortController();
  private loop?: Promise<void>;

  constructor(
    private readonly toolkit: RedlockToolkit,
    private readonly room: WaitingRoom,
    private readonly deps: AdmitterDeps,
    private readonly opts: PodOptions = {},
  ) {}

  /** Holds a live lease right now (as far as this process can tell). */
  get holding(): boolean {
    return this.lease !== null && !this.lease.aborted;
  }

  get done(): Promise<void> {
    return this.loop ?? Promise.resolve();
  }

  start(): this {
    this.loop ??= this.run();
    return this;
  }

  /** Graceful: stops the loop (and the leased routine), then the caller may shut the toolkit down. */
  async stop(): Promise<void> {
    this.ctl.abort();
    await this.loop;
  }

  private async run(): Promise<void> {
    const stop = this.ctl.signal;
    const retryEveryMs = this.opts.retryEveryMs ?? 2_000;
    while (!stop.aborted) {
      try {
        const exit = await runAdmitter(this.toolkit, this.room, this.deps, {
          ...this.opts,
          stop,
          onLease: (l) => {
            if (l) this.stats.leaseRuns++;
            this.lease = l;
            this.opts.onLease?.(l);
          },
        });
        this.stats.exits.push(exit);
        if (exit === 'sold-out') return;
      } catch (err) {
        const kind = await classify(err);
        if (kind === 'busy' || kind === 'split') {
          this.stats.busy++;
        } else {
          this.stats.errors.push(err);
          this.opts.onError?.(err);
        }
      }
      await new Promise<void>((resolve) => {
        const done = (): void => {
          clearTimeout(t);
          stop.removeEventListener('abort', done);
          resolve();
        };
        const t = setTimeout(done, retryEveryMs);
        stop.addEventListener('abort', done);
      });
    }
  }
}
