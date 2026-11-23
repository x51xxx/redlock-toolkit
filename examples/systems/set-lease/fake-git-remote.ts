/**
 * A fake git remote with a merge queue — exactly the semantics the set-lease design relies on, nothing more.
 *
 *  - every package on main has a head revision; a branch records the revisions it was based on;
 *  - push() of an agent's own branch always succeeds: `--force-with-lease` protects THAT branch, and nobody else
 *    writes to it, so it does not fence a second agent working on the same package in another branch;
 *  - merge() is the fencing point: an atomic compare-and-bump. If any package the branch touched moved on main since
 *    the branch's base, the merge is rejected as a stale base (a real queue would rebase and CI would fail/conflict).
 *
 * In-memory on purpose: every "pod" in the tests lives in one process, and the remote is not what is being tested.
 * merge() runs synchronously, so it is atomic with respect to every other caller.
 */

export interface PackageHead {
  rev: number;
  /** Lines of content; each merged edit appends one line. */
  content: string[];
  lastAuthor?: string;
}

export interface Branch {
  readonly name: string;
  readonly author: string;
  readonly baseRevs: ReadonlyMap<string, number>;
  readonly edits: Map<string, string[]>;
  pushed: boolean;
}

export type MergeResult =
  | { merged: true; branch: string; revs: Record<string, number> }
  | { merged: false; branch: string; reason: 'stale-base'; stale: Array<{ pkg: string; base: number; head: number }> };

export type RemoteEvent =
  | { type: 'branch'; branch: string; author: string; at: number }
  | { type: 'push'; branch: string; author: string; at: number }
  | { type: 'merge'; branch: string; author: string; at: number; packages: string[] }
  | { type: 'reject'; branch: string; author: string; at: number; packages: string[] };

export class FakeGitRemote {
  private readonly heads = new Map<string, PackageHead>();
  private readonly branches = new Map<string, Branch>();
  readonly events: RemoteEvent[] = [];

  head(pkg: string): PackageHead {
    let h = this.heads.get(pkg);
    if (!h) {
      h = { rev: 0, content: [] };
      this.heads.set(pkg, h);
    }
    return h;
  }

  /** Branch off main for the given packages; records their current revisions as the base. */
  createBranch(name: string, author: string, packages: readonly string[]): Branch {
    if (this.branches.has(name)) throw new Error(`branch ${name} exists`);
    const baseRevs = new Map(packages.map((p) => [p, this.head(p).rev] as const));
    const branch: Branch = { name, author, baseRevs, edits: new Map(), pushed: false };
    this.branches.set(name, branch);
    this.events.push({ type: 'branch', branch: name, author, at: Date.now() });
    return branch;
  }

  edit(branch: Branch, pkg: string, line: string): void {
    if (!branch.baseRevs.has(pkg)) throw new Error(`${branch.name} did not branch ${pkg}`);
    const lines = branch.edits.get(pkg) ?? [];
    lines.push(line);
    branch.edits.set(pkg, lines);
  }

  /** Push the agent's own branch. Always accepted: nobody else writes to it. */
  push(branch: Branch): void {
    branch.pushed = true;
    this.events.push({ type: 'push', branch: branch.name, author: branch.author, at: Date.now() });
  }

  /** Merge queue: compare every touched package's base with main's head, then bump all of them — atomically. */
  merge(branchName: string): MergeResult {
    const branch = this.branches.get(branchName);
    if (!branch || !branch.pushed) throw new Error(`branch ${branchName} not pushed`);
    const touched = [...branch.edits.keys()];
    const stale = touched
      .map((pkg) => ({ pkg, base: branch.baseRevs.get(pkg)!, head: this.head(pkg).rev }))
      .filter((s) => s.base !== s.head);
    const at = Date.now();
    if (stale.length > 0) {
      this.events.push({ type: 'reject', branch: branchName, author: branch.author, at, packages: touched });
      return { merged: false, branch: branchName, reason: 'stale-base', stale };
    }
    const revs: Record<string, number> = {};
    for (const pkg of touched) {
      const h = this.head(pkg);
      h.rev += 1;
      h.content.push(...branch.edits.get(pkg)!);
      h.lastAuthor = branch.author;
      revs[pkg] = h.rev;
    }
    this.events.push({ type: 'merge', branch: branchName, author: branch.author, at, packages: touched });
    return { merged: true, branch: branchName, revs };
  }

  count(type: RemoteEvent['type']): number {
    return this.events.filter((e) => e.type === type).length;
  }
}
