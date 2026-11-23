/**
 * A fleet of coding agents on one monorepo. Each task touches a set of packages; the set is taken as one lease
 * (runUnderSetLease), the agent runs LLM steps (each step costs tokens — irreversible spend), pushes its branch and
 * enqueues it into the merge queue. The merge queue (FakeGitRemote.merge) fences a stale writer; the lease only
 * keeps two agents from burning tokens on the same package at once.
 */
import type RedlockToolkit from '../../../src/index';
import type { FakeGitRemote, MergeResult } from './fake-git-remote';
import { runUnderSetLease, type LeaseContext, type SetLeaseResult } from './set-lease';

export interface AgentTask {
  id: string;
  packages: string[];
  /** Number of LLM steps (tool calls) the agent makes. */
  steps: number;
}

export interface LlmRequest {
  agent: string;
  task: string;
  step: number;
}

export interface LlmCall extends LlmRequest {
  startedAt: number;
  endedAt?: number;
  abortedAt?: number;
}

/**
 * Fake LLM: a step costs tokens the moment it is sent, takes some time, and honours an AbortSignal (an in-flight
 * request is cancelled; tokens already sent are spent). `gate` lets a test hold a step until it says so.
 */
export class FakeLlm {
  readonly calls: LlmCall[] = [];
  tokensSpent = 0;

  constructor(
    private readonly opts: {
      stepMs?: (req: LlmRequest) => number;
      gate?: (req: LlmRequest) => Promise<void> | undefined;
      tokensPerStep?: number;
    } = {},
  ) {}

  async complete(req: LlmRequest, signal: AbortSignal): Promise<string> {
    signal.throwIfAborted();
    const call: LlmCall = { ...req, startedAt: Date.now() };
    this.calls.push(call);
    this.tokensSpent += this.opts.tokensPerStep ?? 1_000;
    const wait = this.opts.gate?.(req) ?? sleep(this.opts.stepMs?.(req) ?? 10);
    await new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        call.abortedAt = Date.now();
        reject(signal.reason);
      };
      if (signal.aborted) return onAbort();
      signal.addEventListener('abort', onAbort, { once: true });
      wait.then(() => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      }, reject);
    });
    call.endedAt = Date.now();
    return `${req.agent} ${req.task} step ${req.step}`;
  }

  callsBy(agent: string): LlmCall[] {
    return this.calls.filter((c) => c.agent === agent);
  }
}

/**
 * Instrumentation of the critical section: how many agents work on each package right now, and the maximum seen.
 * The lease is supposed to keep this at 1; when a lease is lost, it may not — and the merge queue has to cope.
 */
export class OccupancyProbe {
  private readonly current = new Map<string, Set<string>>();
  readonly max = new Map<string, number>();
  readonly overlaps: Array<{ pkg: string; holders: string[]; at: number }> = [];

  enter(packages: readonly string[], who: string): () => void {
    for (const p of packages) {
      const s = this.current.get(p) ?? new Set<string>();
      s.add(who);
      this.current.set(p, s);
      this.max.set(p, Math.max(this.max.get(p) ?? 0, s.size));
      if (s.size > 1) this.overlaps.push({ pkg: p, holders: [...s], at: Date.now() });
    }
    return () => packages.forEach((p) => this.current.get(p)?.delete(who));
  }

  maxOverall(): number {
    return Math.max(0, ...this.max.values());
  }
}

export interface FleetDeps {
  remote: FakeGitRemote;
  llm: FakeLlm;
  probe?: OccupancyProbe;
  /** Observability hook: called once the lease is held (tests use it to watch the signal). */
  onLease?: (agentId: string, lease: LeaseContext) => void;
  lease: { ttl: number; autoExtendThreshold: number; splitRetries?: number };
}

export interface AgentOptions {
  /**
   * false = a naive agent that ignores its lease after acquiring it (no checkpoints, LLM calls not cancelled).
   * It exists to show that the merge queue, not the lease, keeps main correct.
   */
  respectLease?: boolean;
}

let branchSeq = 0;

export async function runAgentTask(
  toolkit: RedlockToolkit,
  deps: FleetDeps,
  agentId: string,
  task: AgentTask,
  { respectLease = true }: AgentOptions = {},
): Promise<SetLeaseResult<MergeResult>> {
  const resources = task.packages.map((p) => `pkg:${p}`);
  return runUnderSetLease(
    toolkit,
    resources,
    async (lease) => {
      const checkpoint = respectLease ? lease.checkpoint : () => undefined;
      const llmSignal = respectLease ? lease.signal : new AbortController().signal;
      deps.onLease?.(agentId, lease);
      const leave = deps.probe?.enter(task.packages, lease.identifier);
      try {
        const branch = deps.remote.createBranch(`${agentId}/${task.id}/${++branchSeq}`, agentId, task.packages);
        for (let step = 0; step < task.steps; step++) {
          checkpoint(`llm:${step}`); // tokens are spent the moment the request is sent
          const line = await deps.llm.complete({ agent: agentId, task: task.id, step }, llmSignal);
          for (const pkg of task.packages) deps.remote.edit(branch, pkg, line);
        }
        checkpoint('push');
        deps.remote.push(branch);
        checkpoint('merge');
        return deps.remote.merge(branch.name); // the merge queue fences a stale base
      } finally {
        leave?.();
      }
    },
    { owner: agentId, task: task.id, ...deps.lease },
  );
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
