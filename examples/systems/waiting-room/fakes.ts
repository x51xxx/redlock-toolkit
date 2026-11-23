/**
 * Test implementations of the two non-Redis dependencies of the admitter:
 *  - RecordingPublisher stands in for the CDN: it keeps every state.json the admitter would upload;
 *  - MutableHealth stands in for backend metrics (p95, errors, seats): the test sets the current reading.
 */
import type { HealthReading } from './aimd';
import type { HealthSource, PublishedState, StatePublisher } from './admitter';

export class RecordingPublisher implements StatePublisher {
  readonly published: Array<PublishedState & { eventId: string; at: number }> = [];

  async publish(eventId: string, state: PublishedState): Promise<void> {
    this.published.push({ ...state, eventId, at: Date.now() });
  }

  get last(): (PublishedState & { eventId: string; at: number }) | undefined {
    return this.published[this.published.length - 1];
  }
}

export const HEALTHY: HealthReading = {
  p95Ms: 80,
  errorRate: 0,
  activeShoppers: 0,
  shopperCap: 10_000,
  seatsAvailable: 60_000,
  seatsHeld: 0,
};

export class MutableHealth implements HealthSource {
  reads = 0;
  failWith: Error | null = null;

  constructor(public current: HealthReading = HEALTHY) {}

  set(patch: Partial<HealthReading>): void {
    this.current = { ...this.current, ...patch };
  }

  async read(): Promise<HealthReading> {
    this.reads++;
    if (this.failWith) throw this.failWith;
    return { ...this.current };
  }
}
