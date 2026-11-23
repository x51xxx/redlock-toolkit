/**
 * A host-to-host bank endpoint with a HARD session limit: when more than `limit` sessions are open at the same
 * time, the bank locks the client certificate and every later session fails until a human unlocks it.
 * This is the resource a hard limit protects; the counters let tests check the invariant directly.
 */
export class CertificateLockedError extends Error {
  constructor(openSessions: number, limit: number) {
    super(`certificate locked: ${openSessions} concurrent sessions, limit ${limit}`);
    this.name = 'CertificateLockedError';
  }
}

export class FakeBank {
  open = 0;
  peak = 0;
  opened = 0;
  completed = 0;
  /** Sessions closed early because the caller's signal aborted (lease lost). */
  aborted = 0;
  lockedOut = false;
  readonly violations: Array<{ at: number; open: number }> = [];

  constructor(readonly limit: number) {}

  /**
   * Opens a session, runs `fn` inside it, always closes it. Over the limit → lockout.
   * `signal` is the caller's lease: if it aborted, the session counts as closed early.
   */
  async session<T>(fn: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    if (this.lockedOut) throw new CertificateLockedError(this.open, this.limit);
    this.open++;
    this.opened++;
    this.peak = Math.max(this.peak, this.open);
    if (this.open > this.limit) {
      this.lockedOut = true;
      this.violations.push({ at: Date.now(), open: this.open });
      this.open--;
      throw new CertificateLockedError(this.open + 1, this.limit);
    }
    try {
      const result = await fn();
      this.completed++;
      return result;
    } catch (err) {
      if (signal?.aborted) this.aborted++;
      throw err;
    } finally {
      this.open--;
    }
  }
}
