/**
 * SemaphoreStrategy - Implements distributed semaphore with consensus.
 */

import {
  ILockToolkit,
  LockStats,
  RedisClient,
  SemaphoreOptions,
  SemaphoreStatus,
} from "../core/types";
import {
  SemaphoreFullError,
  isRetryableError,
  getRetryDelay,
  LockTimeoutError,
  ConfigurationError,
  ConsensusError,
  NodeOutcome,
} from "../core/errors";
import { SCRIPTS } from "../utils/scripts";
import { remainingValidity, validUntil } from "../utils/validity";

/** The quorum answered after the grant's validity window closed. */
function lateGrantError(
  resource: string,
  ttl: number,
  attempts: number,
): LockTimeoutError {
  return new LockTimeoutError(ttl, attempts, {
    reason: "Lock would be expired due to clock drift",
    resources: [resource],
  });
}
import {
  DEFAULT_AUTO_EXTEND_RATIO,
  assertValidAutoExtendRatio,
} from "../utils/auto-extension-manager";
import { SemaphorePermit } from "../primitives/semaphore";

const DEFAULT_SEMAPHORE_OPTIONS = {
  ttl: 30000,
  retryCount: 0,
  retryDelay: 200,
  retryJitter: 100,
  driftFactor: 0.01,
  autoExtendThreshold: 500,
  autoExtendRatio: DEFAULT_AUTO_EXTEND_RATIO,
};

export class SemaphoreStrategy {
  constructor(private readonly toolkit: ILockToolkit) {}

  async acquire(
    resource: string,
    options: SemaphoreOptions,
  ): Promise<SemaphorePermit> {
    // Validate before anything is written to Redis
    assertValidAutoExtendRatio(options.autoExtendRatio);
    if (!options.maxPermits || options.maxPermits <= 0) {
      throw new ConfigurationError(
        "maxPermits",
        options.maxPermits,
        "Must be greater than 0",
      );
    }
    if (options.ttl !== undefined && options.ttl <= 0) {
      throw new ConfigurationError(
        "ttl",
        options.ttl,
        "Must be greater than 0",
      );
    }

    const opts = { ...DEFAULT_SEMAPHORE_OPTIONS, ...options };
    const identifier = opts.identifier || this.toolkit.generateIdentifier();
    if (opts.mode === "slots")
      return this.acquireSlot(resource, opts, identifier);
    const key = this.toolkit.generateLockKey(`sem:${resource}`);

    const startTime = Date.now();
    let lastError: Error | undefined;
    let attempts = 0;
    const maxAttempts = opts.retryCount === -1 ? Infinity : opts.retryCount + 1;

    let acquired = false;
    let attemptStartedAt = 0;
    while (attempts < maxAttempts && !acquired) {
      attempts++;
      attemptStartedAt = performance.now();

      let semaphoreFullResponse: number[] | null = null;
      try {
        await this.toolkit.executeWithConsensus(
          async (client: RedisClient) => {
            const response = (await this.toolkit.executeScript(
              client,
              SCRIPTS.semaphoreAcquire,
              [key],
              [identifier, opts.ttl, opts.maxPermits],
            )) as number[];

            if (response[0] === 0) {
              semaphoreFullResponse = response;
            }

            return response[0];
          },
          {
            keys: [key],
            identifier,
            script: SCRIPTS.semaphoreRelease,
            args: [identifier],
          },
        );

        // A quorum that answered after the validity window grants nothing usable: give the permit back on
        // every node and retry, as for locks
        if (
          remainingValidity(attemptStartedAt, opts.ttl, opts.driftFactor) <= 0
        ) {
          await Promise.all(
            this.toolkit
              .getClients()
              .map((client) =>
                this.toolkit
                  .executeScript(
                    client,
                    SCRIPTS.semaphoreRelease,
                    [key],
                    [identifier],
                  )
                  .catch(() => undefined),
              ),
          );
          throw lateGrantError(resource, opts.ttl, attempts);
        }
        acquired = true;
      } catch (error) {
        if (semaphoreFullResponse) {
          lastError = new SemaphoreFullError(
            resource,
            semaphoreFullResponse[1],
            semaphoreFullResponse[2],
          );
        } else {
          lastError = error as Error;
        }
        if (!isRetryableError(lastError)) break;
        if (attempts < maxAttempts) {
          const delay = getRetryDelay(
            lastError,
            opts.retryDelay,
            opts.retryJitter,
          );
          if (this.toolkit.pubSubWaiter) {
            const maxWait = opts.retryDelay + opts.retryJitter;
            await this.toolkit.pubSubWaiter.waitForRelease(
              "sem",
              resource,
              maxWait,
              delay,
            );
          } else {
            await new Promise((resolve) => setTimeout(resolve, delay));
          }
          this.toolkit.metrics.recordRetry(identifier, attempts);
        }
      }
    }

    if (!acquired) {
      this.toolkit.metrics.recordAcquisitionFailed(
        [resource],
        lastError || new Error("Unknown error"),
        attempts,
        Date.now() - startTime,
      );
      if (lastError) {
        throw lastError;
      }
      throw new LockTimeoutError(Date.now() - startTime, attempts);
    }

    // Valid from when the winning request was sent, not from when its reply arrived
    const expiration = validUntil(attemptStartedAt, opts.ttl, opts.driftFactor);

    const permit = new SemaphorePermit(
      resource,
      identifier,
      expiration,
      {
        extend: async (permit, ttl) => this.extend(permit, ttl),
        release: async (permit) => this.release(permit),
      },
      {
        ttl: opts.ttl,
        autoExtendThreshold: opts.autoExtendThreshold,
        autoExtendRatio: opts.autoExtendRatio,
      },
    );

    return permit;
  }

  async extend(
    permit: SemaphorePermit,
    ttl: number,
  ): Promise<{ success: boolean; expiration: number }> {
    if (permit.slot !== undefined) return this.extendSlot(permit, ttl);
    const key = this.toolkit.generateLockKey(`sem:${permit.resource}`);

    const result = await this.toolkit.executeWithConsensus(
      async (client: RedisClient) => {
        return this.toolkit.executeScript(
          client,
          SCRIPTS.semaphoreExtend,
          [key],
          [permit.identifier, ttl],
        );
      },
    );

    if (result.success) {
      return { success: true, expiration: Date.now() + ttl };
    }

    return { success: false, expiration: permit.expiration };
  }

  async release(
    permit: SemaphorePermit,
  ): Promise<{ success: boolean; remainingCount: number }> {
    if (permit.slot !== undefined) return this.releaseSlot(permit);
    const key = this.toolkit.generateLockKey(`sem:${permit.resource}`);

    let capturedRemaining = -1;
    let remainingCaptured = false;

    const result = await this.toolkit.executeWithConsensus(
      async (client: RedisClient) => {
        const response = (await this.toolkit.executeScript(
          client,
          SCRIPTS.semaphoreRelease,
          [key],
          [permit.identifier],
        )) as number[];

        if (!remainingCaptured) {
          capturedRemaining = response[1] ?? -1;
          remainingCaptured = true;
        }

        return response;
      },
      undefined,
      {
        evaluateResult: (res: unknown) => {
          const arr = res as number[];
          return Array.isArray(arr) && arr[0] >= 0;
        },
      },
    );

    return { success: result.success, remainingCount: capturedRemaining };
  }

  async getStatus(
    resource: string,
    maxPermits: number,
    mode: "counter" | "slots" = "counter",
  ): Promise<SemaphoreStatus> {
    if (mode === "slots") return this.getSlotStatus(resource, maxPermits);
    const key = this.toolkit.generateLockKey(`sem:${resource}`);

    // Query first client for status (not consensus-critical)
    const response = (await this.toolkit.executeScript(
      this.toolkit.getClientForRead(),
      SCRIPTS.semaphoreStatus,
      [key],
      [maxPermits],
    )) as (string | number)[];

    const activePermits = Number(response[0]);
    const holders: SemaphoreStatus["holders"] = [];
    for (let i = 2; i < response.length; i += 2) {
      holders.push({
        identifier: String(response[i]),
        expiresAt: Number(response[i + 1]),
      });
    }

    return {
      resource,
      activePermits,
      maxPermits,
      holders,
    };
  }

  // ── slots mode ────────────────────────────────────────────────────────────────────────────
  // K mutex slots `sem:<resource>:slot:<i>`. A permit is one slot held on a quorum of nodes, so two holders
  // of one slot would need two disjoint quorums: at most K holders, unlike per-node counting, which admits
  // up to ⌊N·K/(⌊N/2⌋+1)⌋.

  private slotKey(resource: string, slot: number): string {
    return this.toolkit.generateLockKey(`sem:${resource}:slot:${slot}`);
  }

  private releaseSlotOn(
    client: RedisClient,
    key: string,
    identifier: string,
  ): void {
    this.toolkit
      .executeScript(client, SCRIPTS.release, [key], [identifier])
      .catch(() => {
        // best effort: the slot expires with its TTL
      });
  }

  /**
   * One claim round. Every node gets the same candidate order (a rotation from a random start, so concurrent
   * callers spread out); nodes in the same state therefore claim the same slot. Resolves as soon as one slot
   * holds a quorum; claims of other slots, including late ones, are released.
   */
  private claimRound(
    resource: string,
    maxPermits: number,
    identifier: string,
    ttl: number,
  ) {
    const clients = this.toolkit.getClients();
    const quorum = Math.floor(clients.length / 2) + 1;
    const start = Math.floor(Math.random() * maxPermits);
    const order = Array.from(
      { length: maxPermits },
      (_, i) => (start + i) % maxPermits,
    );
    const candidates = order.map((slot) => this.slotKey(resource, slot));
    const tally = new Map<number, RedisClient[]>();
    const claims = new Map<RedisClient, number>();
    const full = new Set<RedisClient>();
    const errors = new Map<RedisClient, Error>();
    const startTime = Date.now();
    const startedAt = performance.now();
    let winner: number | undefined;

    return new Promise<{
      winner?: number;
      quorum: number;
      tally: Map<number, RedisClient[]>;
      claims: Map<RedisClient, number>;
      full: Set<RedisClient>;
      errors: Map<RedisClient, Error>;
      startTime: number;
      startedAt: number;
    }>((resolve) => {
      let settled = 0;
      const done = () =>
        resolve({
          winner,
          quorum,
          tally,
          claims,
          full,
          errors,
          startTime,
          startedAt,
        });
      for (const client of clients) {
        this.toolkit
          .executeScript(client, SCRIPTS.semaphoreSlotAcquire, candidates, [
            identifier,
            ttl,
          ])
          .then((res) => {
            const index = Number(res);
            if (!(index > 0)) {
              full.add(client);
              return;
            }
            const slot = order[index - 1];
            claims.set(client, slot);
            if (winner !== undefined) {
              if (slot !== winner)
                this.releaseSlotOn(
                  client,
                  this.slotKey(resource, slot),
                  identifier,
                );
              return;
            }
            const voters = [...(tally.get(slot) ?? []), client];
            tally.set(slot, voters);
            if (voters.length >= quorum) {
              winner = slot;
              done();
            }
          })
          .catch((err) => {
            errors.set(client, err as Error);
          })
          .finally(() => {
            settled++;
            if (settled === clients.length && winner === undefined) done();
          });
      }
    });
  }

  /** Whether a round sent at `startedAt` (performance.now()) answered after its validity window. */
  private isLate(
    startedAt: number,
    opts: { ttl: number; driftFactor: number },
  ): boolean {
    return remainingValidity(startedAt, opts.ttl, opts.driftFactor) <= 0;
  }

  /**
   * Give back everything a round took: every node's own claim, and the chosen slot on every node. Awaited,
   * because a retry reuses the identifier and a late release must not remove the retried claim.
   */
  private async releaseRound(
    resource: string,
    identifier: string,
    round: { claims: Map<RedisClient, number> },
    slot: number,
  ): Promise<void> {
    const release = (client: RedisClient, key: string) =>
      this.toolkit
        .executeScript(client, SCRIPTS.release, [key], [identifier])
        .catch(() => undefined);
    await Promise.all([
      ...[...round.claims].map(([client, claimed]) =>
        release(client, this.slotKey(resource, claimed)),
      ),
      ...this.toolkit
        .getClients()
        .map((client) => release(client, this.slotKey(resource, slot))),
    ]);
  }

  private async acquireSlot(
    resource: string,
    opts: typeof DEFAULT_SEMAPHORE_OPTIONS & SemaphoreOptions,
    identifier: string,
  ): Promise<SemaphorePermit> {
    const startTime = Date.now();
    const maxAttempts = opts.retryCount === -1 ? Infinity : opts.retryCount + 1;
    let splitRetriesLeft = 2;
    let attempts = 0;
    let lastError: Error | undefined;

    while (attempts < maxAttempts) {
      attempts++;
      const round = await this.claimRound(
        resource,
        opts.maxPermits,
        identifier,
        opts.ttl,
      );

      if (round.winner !== undefined && this.isLate(round.startedAt, opts)) {
        await this.releaseRound(resource, identifier, round, round.winner);
        lastError = lateGrantError(resource, opts.ttl, attempts);
        if (attempts >= maxAttempts) break;
        await new Promise((r) => setTimeout(r, opts.retryDelay));
        continue;
      }
      if (round.winner !== undefined) {
        const slot = round.winner;
        for (const [client, claimed] of round.claims) {
          if (claimed !== slot)
            this.releaseSlotOn(
              client,
              this.slotKey(resource, claimed),
              identifier,
            );
        }
        return new SemaphorePermit(
          resource,
          identifier,
          validUntil(round.startedAt, opts.ttl, opts.driftFactor),
          {
            extend: async (p, ttl) => this.extend(p, ttl),
            release: async (p) => this.release(p),
          },
          {
            ttl: opts.ttl,
            autoExtendThreshold: opts.autoExtendThreshold,
            autoExtendRatio: opts.autoExtendRatio,
            slot,
          },
        );
      }

      // Nodes in different states (one missed another permit) pick different slots. Reconcile: try to take the
      // slots claimed so far, most-voted first, on the nodes that picked something else.
      const reconciled = await this.reconcileRound(
        resource,
        identifier,
        opts.ttl,
        round,
      );
      if (reconciled !== undefined && this.isLate(round.startedAt, opts)) {
        await this.releaseRound(resource, identifier, round, reconciled);
        lastError = lateGrantError(resource, opts.ttl, attempts);
        if (attempts >= maxAttempts) break;
        await new Promise((r) => setTimeout(r, opts.retryDelay));
        continue;
      }
      if (reconciled !== undefined) {
        for (const [client, claimed] of round.claims) {
          if (claimed !== reconciled)
            this.releaseSlotOn(
              client,
              this.slotKey(resource, claimed),
              identifier,
            );
        }
        return new SemaphorePermit(
          resource,
          identifier,
          validUntil(round.startedAt, opts.ttl, opts.driftFactor),
          {
            extend: async (p, ttl) => this.extend(p, ttl),
            release: async (p) => this.release(p),
          },
          {
            ttl: opts.ttl,
            autoExtendThreshold: opts.autoExtendThreshold,
            autoExtendRatio: opts.autoExtendRatio,
            slot: reconciled,
          },
        );
      }

      // No slot reached a quorum: drop every claim of this round, then classify.
      for (const [client, claimed] of round.claims)
        this.releaseSlotOn(client, this.slotKey(resource, claimed), identifier);
      const best = Math.max(
        0,
        ...[...round.tally.values()].map((v) => v.length),
      );
      const nodes: NodeOutcome[] = this.toolkit.getClients().map((client) => {
        const node = this.toolkit.getClientId(client);
        if (round.claims.has(client))
          return { node, outcome: "acquired" as const };
        if (round.full.has(client)) return { node, outcome: "busy" as const };
        return {
          node,
          outcome: "error" as const,
          error: round.errors.get(client),
        };
      });

      if (round.errors.size > 0 && best + round.errors.size >= round.quorum) {
        const stats: LockStats = {
          totalClients: nodes.length,
          quorumSize: round.quorum,
          votesFor: new Set(),
          votesAgainst: round.errors,
          startTime: round.startTime,
          duration: Date.now() - round.startTime,
        };
        lastError = new ConsensusError(
          `Semaphore ${resource}: nodes unavailable (${round.errors.size}/${nodes.length})`,
          [Promise.resolve(stats)],
          round.quorum,
          best,
          undefined,
          { stats, kind: "unavailable", nodes },
        );
      } else if (round.claims.size > 0 && splitRetriesLeft > 0) {
        // Claims spread over different slots (simultaneous callers): retry at once from a new random start.
        splitRetriesLeft--;
        attempts--;
        await new Promise((r) => setTimeout(r, 5 + Math.random() * 20));
        continue;
      } else {
        lastError = new SemaphoreFullError(
          resource,
          opts.maxPermits,
          opts.maxPermits,
          { mode: "slots", nodes },
        );
      }

      if (!isRetryableError(lastError) || attempts >= maxAttempts) break;
      await new Promise((r) =>
        setTimeout(
          r,
          getRetryDelay(lastError!, opts.retryDelay, opts.retryJitter),
        ),
      );
      this.toolkit.metrics.recordRetry(identifier, attempts);
    }

    this.toolkit.metrics.recordAcquisitionFailed(
      [resource],
      lastError ?? new Error("Unknown error"),
      attempts,
      Date.now() - startTime,
    );
    if (attempts > 1 && lastError)
      throw new LockTimeoutError(
        Date.now() - startTime,
        attempts,
        undefined,
        lastError,
      );
    throw lastError ?? new LockTimeoutError(Date.now() - startTime, attempts);
  }

  /**
   * After a round without a quorum: for each claimed slot (most votes first) ask the nodes that did not claim
   * it to take exactly that slot. Returns the slot that reached a quorum, if any. Claims made here on losing
   * slots are released; the caller releases the round's own claims.
   */
  private async reconcileRound(
    resource: string,
    identifier: string,
    ttl: number,
    round: {
      quorum: number;
      tally: Map<number, RedisClient[]>;
      claims: Map<RedisClient, number>;
      errors: Map<RedisClient, Error>;
    },
  ): Promise<number | undefined> {
    const clients = this.toolkit.getClients();
    const bySupport = [...round.tally.entries()].sort(
      (a, b) => b[1].length - a[1].length,
    );
    for (const [slot, voters] of bySupport) {
      const key = this.slotKey(resource, slot);
      const asked = clients.filter(
        (c) => !voters.includes(c) && !round.errors.has(c),
      );
      if (voters.length + asked.length < round.quorum) continue;
      const results = await Promise.allSettled(
        asked.map((c) =>
          this.toolkit.executeScript(
            c,
            SCRIPTS.semaphoreSlotAcquire,
            [key],
            [identifier, ttl],
          ),
        ),
      );
      const gained = asked.filter(
        (_, i) =>
          results[i].status === "fulfilled" &&
          Number((results[i] as PromiseFulfilledResult<unknown>).value) > 0,
      );
      if (voters.length + gained.length >= round.quorum) {
        for (const c of gained) {
          const own = round.claims.get(c);
          if (own !== undefined && own !== slot)
            this.releaseSlotOn(c, this.slotKey(resource, own), identifier);
          round.claims.set(c, slot);
        }
        return slot;
      }
      for (const c of gained) this.releaseSlotOn(c, key, identifier);
    }
    return undefined;
  }

  private async extendSlot(
    permit: SemaphorePermit,
    ttl: number,
  ): Promise<{ success: boolean; expiration: number }> {
    const key = this.slotKey(permit.resource, permit.slot!);
    const startedAt = performance.now();
    try {
      await this.toolkit.executeWithConsensus(
        (client: RedisClient) =>
          this.toolkit.executeScript(
            client,
            SCRIPTS.extend,
            [key],
            [permit.identifier, ttl],
          ),
        undefined,
        { evaluateResult: (res: unknown) => Number(res) >= 1 },
      );
      return {
        success: true,
        expiration: validUntil(
          startedAt,
          ttl,
          DEFAULT_SEMAPHORE_OPTIONS.driftFactor,
        ),
      };
    } catch {
      return { success: false, expiration: permit.expiration };
    }
  }

  private async releaseSlot(
    permit: SemaphorePermit,
  ): Promise<{ success: boolean; remainingCount: number }> {
    const key = this.slotKey(permit.resource, permit.slot!);
    try {
      await this.toolkit.executeWithConsensus(
        (client: RedisClient) =>
          this.toolkit.executeScript(
            client,
            SCRIPTS.release,
            [key],
            [permit.identifier],
          ),
        undefined,
        { evaluateResult: (res: unknown) => Number(res) >= 1 },
      );
      return { success: true, remainingCount: -1 }; // slots mode does not count on release; see getStatus()
    } catch {
      return { success: false, remainingCount: -1 };
    }
  }

  /** A slot counts as held when the same holder owns it on a quorum of nodes (reads every node). */
  private async getSlotStatus(
    resource: string,
    maxPermits: number,
  ): Promise<SemaphoreStatus> {
    const clients = this.toolkit.getClients();
    const quorum = Math.floor(clients.length / 2) + 1;
    const keys = Array.from({ length: maxPermits }, (_, i) =>
      this.slotKey(resource, i),
    );
    const replies = await Promise.allSettled(
      clients.map(
        (c) =>
          this.toolkit.executeScript(
            c,
            SCRIPTS.semaphoreSlotStatus,
            keys,
            [],
          ) as Promise<(string | number)[]>,
      ),
    );
    const seen = new Map<string, { votes: number; pttl: number }>();
    for (const reply of replies) {
      if (reply.status !== "fulfilled") continue;
      const flat = reply.value;
      for (let i = 0; i < flat.length; i += 3) {
        const id = `${flat[i]}|${flat[i + 1]}`;
        const prev = seen.get(id);
        const pttl = Number(flat[i + 2]);
        seen.set(id, {
          votes: (prev?.votes ?? 0) + 1,
          pttl: Math.min(prev?.pttl ?? pttl, pttl),
        });
      }
    }
    const now = Date.now();
    const holders = [...seen.entries()]
      .filter(([, v]) => v.votes >= quorum)
      .map(([id, v]) => ({
        identifier: id.slice(id.indexOf("|") + 1),
        expiresAt: now + v.pttl,
      }));
    return { resource, activePermits: holders.length, maxPermits, holders };
  }
}
