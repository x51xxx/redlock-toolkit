/**
 * An at-least-once work queue (the SQS/Kafka-consumer semantics the fan-in has to survive), in memory:
 *
 *  - every sent message may be delivered several times (`duplicates`), and those copies can be picked up by
 *    different workers at the same moment;
 *  - a handler that throws (a crashed worker, a failed call) does not ack, so the delivery comes back later with
 *    `attempt + 1` (the visibility timeout expired), up to `maxAttempts`, then it is dead-lettered;
 *  - there is no ordering guarantee.
 *
 * `drain()` runs a set of worker loops until nothing is ready or in flight.
 */
import { randomUUID } from 'node:crypto';

export interface Delivery<T> {
  messageId: string;
  body: T;
  attempt: number;
}

export type Handler<T> = (body: T, delivery: Delivery<T>) => Promise<unknown>;

export interface QueueOptions<T> {
  /** Extra copies delivered for a message (0 = exactly one delivery). Called once per send. */
  duplicates?: (body: T) => number;
  /** Deliveries of one copy before it is dead-lettered. Default 5. */
  maxAttempts?: number;
  /** Shuffle the ready list on every send, so duplicates and messages interleave randomly. Default false. */
  shuffle?: boolean;
}

export interface DrainReport<T> {
  deliveries: number;
  failures: number;
  deadLettered: T[];
}

export class AtLeastOnceQueue<T> {
  private readonly ready: Array<Delivery<T>> = [];
  private readonly maxAttempts: number;

  constructor(private readonly opts: QueueOptions<T> = {}) {
    this.maxAttempts = opts.maxAttempts ?? 5;
  }

  send(body: T): void {
    const messageId = randomUUID();
    const copies = 1 + Math.max(0, this.opts.duplicates?.(body) ?? 0);
    for (let i = 0; i < copies; i++) this.ready.push({ messageId, body, attempt: 1 });
    if (this.opts.shuffle) {
      for (let i = this.ready.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [this.ready[i], this.ready[j]] = [this.ready[j], this.ready[i]];
      }
    }
  }

  get pending(): number {
    return this.ready.length;
  }

  /** Runs one loop per worker until the queue is empty and nothing is in flight. */
  async drain(workers: Array<Handler<T>>): Promise<DrainReport<T>> {
    const report: DrainReport<T> = { deliveries: 0, failures: 0, deadLettered: [] };
    let inFlight = 0;
    const loop = async (handler: Handler<T>): Promise<void> => {
      for (;;) {
        const d = this.ready.shift();
        if (!d) {
          if (inFlight === 0) return;
          await new Promise((r) => setTimeout(r, 2)); // a failing delivery may come back
          continue;
        }
        inFlight++;
        report.deliveries++;
        try {
          await handler(d.body, d);
        } catch {
          report.failures++;
          if (d.attempt < this.maxAttempts) this.ready.push({ ...d, attempt: d.attempt + 1 });
          else report.deadLettered.push(d.body);
        } finally {
          inFlight--;
        }
      }
    };
    await Promise.all(workers.map(loop));
    return report;
  }
}
