/**
 * A GPU pool with a physical cap on concurrent hardware encoder (NVENC) sessions. Exceeding it is a SOFT failure:
 * the driver refuses the session, the job retries later. The pool counts refusals so tests can see the cost.
 */
import { work } from './abort-bridge';

export class EncoderBusyError extends Error {
  constructor() {
    super('no free NVENC session');
    this.name = 'EncoderBusyError';
  }
}

export class FakeNvencPool {
  active = 0;
  peak = 0;
  completed = 0;
  refused = 0;
  aborted = 0;

  constructor(readonly physicalSessions: number) {}

  async encode(ms: number, signal?: AbortSignal): Promise<void> {
    if (this.active >= this.physicalSessions) {
      this.refused++;
      throw new EncoderBusyError();
    }
    this.active++;
    this.peak = Math.max(this.peak, this.active);
    try {
      await work(ms, signal);
      this.completed++;
    } catch (err) {
      this.aborted++;
      throw err;
    } finally {
      this.active--;
    }
  }
}
