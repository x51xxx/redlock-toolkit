/**
 * The fleet's scheduler: a central queue that worker pods pull tasks from. It does NOT check overlaps itself — the
 * lease is the arbiter. It reacts to outcomes:
 *  - busy      → retry later with jittered backoff, remembering who held what (from getStatus);
 *  - degraded  → retry later "blind" (Redis or the status read is down);
 *  - lease lost or merge rejected (stale base) → redo the task on a fresh base;
 *  - optional age priority (`agingMs`): a task that has been waiting longer than agingMs RESERVES its packages —
 *    younger tasks that intersect them are not dispatched until it runs. This is the cheap fix for starvation of
 *    wide tasks under all-or-nothing acquisition: the narrow tasks drain and the wide one finds its set free.
 */
import type RedlockToolkit from '../../../src/index';
import { runAgentTask, sleep, type AgentTask, type FleetDeps } from './agent-fleet';
import type { MergeResult } from './fake-git-remote';
import type { Holder, SetLeaseResult } from './set-lease';

export interface TaskState {
  task: AgentTask;
  submittedAt: number;
  notBefore: number;
  inFlight: boolean;
  attempts: number;
  busy: number;
  blind: number;
  leaseLost: number;
  conflicts: number;
  errors: number;
  lastHolders?: Holder[] | null;
  doneAt?: number;
}

export interface SchedulerOptions {
  /** Backoff range after a busy/degraded answer, ms. */
  backoffMs?: [number, number];
  /** Age priority: tasks older than this (and rescheduled at least once) reserve their packages. Off by default. */
  agingMs?: number;
}

export class FleetScheduler {
  readonly tasks: TaskState[] = [];
  private readonly backoff: [number, number];

  constructor(private readonly opts: SchedulerOptions = {}) {
    this.backoff = opts.backoffMs ?? [5, 25];
  }

  submit(task: AgentTask): TaskState {
    const now = Date.now();
    const st: TaskState = {
      task, submittedAt: now, notBefore: now, inFlight: false,
      attempts: 0, busy: 0, blind: 0, leaseLost: 0, conflicts: 0, errors: 0,
    };
    this.tasks.push(st);
    return st;
  }

  get pending(): TaskState[] {
    return this.tasks.filter((t) => t.doneAt === undefined);
  }

  allDone(): boolean {
    return this.tasks.every((t) => t.doneAt !== undefined);
  }

  private aged(st: TaskState, now: number): boolean {
    return this.opts.agingMs !== undefined && st.attempts > 0 && now - st.submittedAt >= this.opts.agingMs;
  }

  /** Oldest eligible task. Aged tasks reserve their packages against every younger task. */
  next(): TaskState | undefined {
    const now = Date.now();
    const reserved = new Set<string>();
    for (const st of this.pending) {
      // pending keeps submission order, so "older" = earlier in the list
      const blocked = st.task.packages.some((p) => reserved.has(p));
      const eligible = !st.inFlight && st.notBefore <= now && !blocked;
      if (this.aged(st, now)) st.task.packages.forEach((p) => reserved.add(p));
      if (eligible) return st;
    }
    return undefined;
  }

  report(st: TaskState, outcome: SetLeaseResult<MergeResult> | { status: 'error'; error: unknown }): void {
    const now = Date.now();
    switch (outcome.status) {
      case 'done':
        if (outcome.value.merged) st.doneAt = now;
        else st.conflicts++; // stale base: redo on fresh main
        break;
      case 'rescheduled':
        if (outcome.holders === null) st.blind++;
        else st.busy++;
        st.lastHolders = outcome.holders;
        st.notBefore = now + this.backoff[0] + Math.random() * (this.backoff[1] - this.backoff[0]);
        break;
      case 'lease-lost':
        st.leaseLost++;
        break;
      case 'error':
        st.errors++;
        st.notBefore = now + this.backoff[1];
        break;
    }
  }

  /** One worker loop: pull, run under the set lease, report, until `stop()` says so. */
  async runWorker(
    agentId: string,
    toolkit: RedlockToolkit,
    deps: FleetDeps,
    stop: () => boolean,
  ): Promise<void> {
    while (!stop()) {
      const st = this.next();
      if (!st) {
        await sleep(2);
        continue;
      }
      st.inFlight = true;
      st.attempts++;
      try {
        this.report(st, await runAgentTask(toolkit, deps, agentId, st.task));
      } catch (error) {
        this.report(st, { status: 'error', error });
      } finally {
        st.inFlight = false;
      }
    }
  }

  totals(): { busy: number; blind: number; leaseLost: number; conflicts: number; errors: number; attempts: number } {
    const sum = (k: 'busy' | 'blind' | 'leaseLost' | 'conflicts' | 'errors' | 'attempts') =>
      this.tasks.reduce((a, t) => a + t[k], 0);
    return {
      busy: sum('busy'), blind: sum('blind'), leaseLost: sum('leaseLost'),
      conflicts: sum('conflicts'), errors: sum('errors'), attempts: sum('attempts'),
    };
  }
}

export interface FleetWorker {
  agentId: string;
  toolkit: RedlockToolkit;
}

/** Run every worker until all submitted tasks are done or the deadline passes. */
export async function runFleet(
  scheduler: FleetScheduler,
  workers: FleetWorker[],
  deps: FleetDeps,
  { deadlineMs, stop }: { deadlineMs: number; stop?: () => boolean },
): Promise<{ elapsedMs: number; allDone: boolean }> {
  const started = Date.now();
  const until = started + deadlineMs;
  const shouldStop = stop ?? (() => scheduler.allDone());
  await Promise.all(
    workers.map((w) => scheduler.runWorker(w.agentId, w.toolkit, deps, () => shouldStop() || Date.now() > until)),
  );
  return { elapsedMs: Date.now() - started, allDone: scheduler.allDone() };
}
