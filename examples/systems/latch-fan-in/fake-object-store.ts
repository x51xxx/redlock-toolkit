/**
 * In-memory stand-ins for the two durable systems the fan-in relies on. They have exactly the semantics the design
 * needs and nothing else:
 *
 *  - FakeObjectStore: S3-like keys → bytes. `put` overwrites (chunk uploads are idempotent: same input, same bytes);
 *    `putIfAbsent` is a conditional create (S3 `If-None-Match: *`, GCS `ifGenerationMatch=0`): the second writer of
 *    the same key is rejected. That conditional create is the idempotency marker of the final step: the output object
 *    is the marker. Every call yields to the event loop (optionally after a random delay), so concurrent callers
 *    interleave like real network calls.
 *  - AliasRegistry: a search alias that points at one index version; `promoteIfNewer` is a compare-and-set on the
 *    version, so a stale coordinator can never move the alias backwards.
 */
const tick = (maxMs: number): Promise<void> =>
  new Promise((r) => setTimeout(r, maxMs > 0 ? Math.floor(Math.random() * (maxMs + 1)) : 0));

export class FakeObjectStore {
  private readonly objects = new Map<string, Buffer>();
  private readonly creates = new Map<string, number>();
  /** Writes rejected by putIfAbsent because the key already existed. */
  rejectedCreates = 0;

  constructor(private readonly latencyMs = 0) {}

  async put(key: string, body: Buffer): Promise<void> {
    await tick(this.latencyMs);
    this.objects.set(key, body);
  }

  /** Conditional create: true if this call created the object, false if it already existed. */
  async putIfAbsent(key: string, body: Buffer): Promise<boolean> {
    await tick(this.latencyMs);
    if (this.objects.has(key)) {
      this.rejectedCreates++;
      return false;
    }
    this.objects.set(key, body);
    this.creates.set(key, (this.creates.get(key) ?? 0) + 1);
    return true;
  }

  async get(key: string): Promise<Buffer | undefined> {
    await tick(this.latencyMs);
    return this.objects.get(key);
  }

  async exists(key: string): Promise<boolean> {
    await tick(this.latencyMs);
    return this.objects.has(key);
  }

  /** Keys under a prefix, sorted (like a ListObjectsV2 page). */
  async list(prefix: string): Promise<string[]> {
    await tick(this.latencyMs);
    return [...this.objects.keys()].filter((k) => k.startsWith(prefix)).sort();
  }

  /** Test probe: how many times putIfAbsent succeeded for a key (an exactly-once side effect must give 1). */
  createdCount(key: string): number {
    return this.creates.get(key) ?? 0;
  }
}

export class AliasRegistry {
  private readonly aliases = new Map<string, number>();
  readonly history: Array<{ alias: string; version: number }> = [];

  /** Atomically point `alias` at `version` if that is newer than the current one. */
  async promoteIfNewer(alias: string, version: number): Promise<boolean> {
    await tick(0);
    const current = this.aliases.get(alias) ?? 0;
    if (version <= current) return false;
    this.aliases.set(alias, version);
    this.history.push({ alias, version });
    return true;
  }

  current(alias: string): number | undefined {
    return this.aliases.get(alias);
  }
}
