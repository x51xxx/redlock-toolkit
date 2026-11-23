import { afterEach, describe, expect, it } from 'vitest';
import { closeAll, connect, deadRedisPort } from '../harness/redis';
import { InvalidTicketError, TicketSigner } from './tickets';
import { TicketRejectedError, WaitingRoom } from './waiting-room';
import { freshRoom, roomOn, SECRET, waitFor } from './test-helpers';

afterEach(closeAll);

/** Tamper with the JSON body of a signed token but keep its signature. */
function tamper(token: string, edit: (body: Record<string, unknown>) => void): string {
  const [body, sig] = token.split('.');
  const json = JSON.parse(Buffer.from(body, 'base64url').toString()) as Record<string, unknown>;
  edit(json);
  return `${Buffer.from(JSON.stringify(json)).toString('base64url')}.${sig}`;
}

async function openRoom(name: string) {
  const r = freshRoom(name);
  await r.room.startSale();
  return r;
}

describe('waiting room: tickets and admission', () => {
  it('a ticket with an altered number, a forged signature, a foreign secret or an access token in its place is rejected before Redis is touched', async () => {
    const { room } = await openRoom('forge');
    await room.enqueue('early-bird');
    const { ticket, n } = (await room.enqueue('alice')) as { ticket: string; n: number };
    expect(n).toBe(2);
    // A room on a port where nothing listens: if verification reached Redis we would get a connection error instead.
    const offline = new WaitingRoom(connect(deadRedisPort()), { eventId: 'E1', secret: SECRET });

    const lowered = tamper(ticket, (b) => (b.n = 1)); // jump the queue
    const forged = `${ticket.split('.')[0]}.${Buffer.alloc(32, 7).toString('base64url')}`;
    const shortSig = `${ticket.split('.')[0]}.abc`;
    const foreign = new TicketSigner('another-secret-0123456789').signTicket({ eventId: 'E1', n: 1, sessionId: 'alice' });
    const accessAsTicket = room.signer.signAccessToken({ eventId: 'E1', sessionId: 'alice', n: 1, exp: Date.now() + 1e6 });

    for (const bad of [tamper(ticket, (b) => (b.n = 1_000_000)), lowered, forged, shortSig, foreign, accessAsTicket, 'garbage']) {
      await expect(offline.admit(bad, 'alice')).rejects.toBeInstanceOf(InvalidTicketError);
      await expect(room.admit(bad, 'alice')).rejects.toBeInstanceOf(InvalidTicketError);
    }
  });

  it('a valid ticket presented by another session is rejected; the owner still gets in', async () => {
    const { room } = await openRoom('steal');
    const { ticket } = (await room.enqueue('alice')) as { ticket: string };
    await room.advance(10);

    await expect(room.admit(ticket, 'bot-farm')).rejects.toMatchObject({ reason: 'wrong-session' });
    const res = await room.admit(ticket, 'alice');
    expect(res.status).toBe('admitted');
    // After the owner exchanged it, the copy is still worthless.
    await expect(room.admit(ticket, 'bot-farm')).rejects.toBeInstanceOf(TicketRejectedError);
  });

  it('a number already exchanged by another session never yields a second token (defense in depth on SET NX)', async () => {
    const { room, redis } = await openRoom('reissue');
    const { ticket, n } = (await room.enqueue('alice')) as { ticket: string; n: number };
    await room.advance(10);
    // Model a reissued number (restored seq, rotated secret): the same n already belongs to someone else.
    await redis.set(room.keys.used(n), `mallory|${Date.now()}`);
    await expect(room.admit(ticket, 'alice')).rejects.toMatchObject({ reason: 'used-by-another-session' });
  });

  it('re-admitting the same session is idempotent: the same token, also under 20 concurrent requests', async () => {
    const { room } = await openRoom('idem');
    const { ticket, n } = (await room.enqueue('alice')) as { ticket: string; n: number };
    await room.advance(10);

    const results = await Promise.all(Array.from({ length: 20 }, () => room.admit(ticket, 'alice')));
    const tokens = new Set(results.map((r) => (r.status === 'admitted' ? r.token : r.status)));
    expect(tokens.size).toBe(1);
    const [token] = tokens;
    const again = await room.admit(ticket, 'alice');
    expect(again).toEqual({ status: 'admitted', token });
    const access = room.signer.verifyAccessToken(token);
    expect(access).toMatchObject({ eventId: 'E1', sessionId: 'alice', n });
    expect(access.exp - Date.now()).toBeGreaterThan(890_000); // ~15 min, fixed at the first exchange
  });

  it('article excerpt as printed: admit(ticket) without the presenting session hands a copied ticket a token (its "another session" branch is unreachable)', async () => {
    const { room, redis } = await openRoom('article-admit');
    const signer = new TicketSigner(SECRET);
    // Verbatim logic of the article's admit(ticket): the session comes from the ticket itself.
    const articleAdmit = async (ticket: string): Promise<string | 'wait'> => {
      const t = signer.verifyTicket(ticket);
      const admitted = Number(await redis.get(room.keys.admitted)) || 0;
      if (t.n > admitted) return 'wait';
      const first = await redis.set(room.keys.used(t.n), t.sessionId, 'EX', 3_600, 'NX');
      if (!first && (await redis.get(room.keys.used(t.n))) !== t.sessionId) {
        throw new Error('ticket already used by another session');
      }
      return signer.signAccessToken({ eventId: t.eventId, sessionId: t.sessionId, n: t.n, exp: Date.now() + 900_000 });
    };
    const { ticket } = (await room.enqueue('alice')) as { ticket: string };
    await room.advance(10);
    const owner = await articleAdmit(ticket);
    const copy = await articleAdmit(ticket); // the bot presents the leaked ticket from its own session
    expect(owner).not.toBe('wait');
    expect(copy).not.toBe('wait'); // no rejection: the check compares the ticket's session with itself
  });
});

describe('waiting room: admission order', () => {
  it('tickets with n > admitted wait; after each advance exactly those with n <= admitted get in', async () => {
    const { room } = await openRoom('order');
    const tickets: Array<{ s: string; n: number; ticket: string }> = [];
    for (let i = 0; i < 10; i++) {
      const r = (await room.enqueue(`s${i}`)) as { n: number; ticket: string };
      tickets.push({ s: `s${i}`, ...r });
    }
    expect(tickets.map((t) => t.n)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    for (const t of tickets) expect(await room.admit(t.ticket, t.s)).toMatchObject({ status: 'wait', ahead: t.n });

    const first = await room.advance(4);
    expect(first).toBe(4);
    for (const t of tickets) {
      const r = await room.admit(t.ticket, t.s);
      expect(r.status).toBe(t.n <= 4 ? 'admitted' : 'wait');
      if (r.status === 'wait') expect(r.ahead).toBe(t.n - 4);
    }

    const second = await waitFor('next Redis second', async () => {
      const v = await room.advance(4);
      return v >= 0 ? v : 0;
    });
    expect(second).toBeGreaterThanOrEqual(8); // 8, or capped 10 if a whole second was skipped (catch-up)
    for (const t of tickets) expect((await room.admit(t.ticket, t.s)).status).toBe(t.n <= second ? 'admitted' : 'wait');
  });
});

describe('waiting room: pre-queue lottery', () => {
  it('pre-queue entrants get numbers 1..M in random order, F5 does not re-roll, later arrivals continue from M+1', async () => {
    const { room, redis } = freshRoom('lottery');
    const M = 500;
    for (let i = 0; i < M; i++) expect(await room.enqueue(`early-${i}`)).toEqual({ status: 'pre-queued' });

    const scoreBefore = await redis.zscore(room.keys.pre, 'early-7');
    expect(await room.enqueue('early-7')).toEqual({ status: 'pre-queued' }); // F5
    expect(await redis.zscore(room.keys.pre, 'early-7')).toBe(scoreBefore);
    expect(await redis.zcard(room.keys.pre)).toBe(M);

    expect(await room.startSale()).toBe(M);
    expect(await room.startSale()).toBe(-1); // idempotent

    const numbers: number[] = [];
    for (let i = 0; i < M; i++) {
      const r = await room.enqueue(`early-${i}`);
      if (r.status !== 'queued') throw new Error(`early-${i}: ${r.status}`);
      expect(room.signer.verifyTicket(r.ticket)).toMatchObject({ n: r.n, sessionId: `early-${i}` });
      numbers.push(r.n);
    }
    // No duplicates, no gaps.
    expect([...numbers].sort((a, b) => a - b)).toEqual(Array.from({ length: M }, (_, i) => i + 1));

    // Spearman rank correlation between arrival order and number: ~0 for a fair draw (sd ≈ 1/sqrt(M-1) ≈ 0.045).
    const mean = (M + 1) / 2;
    let num = 0;
    let den = 0;
    numbers.forEach((n, i) => {
      num += (i + 1 - mean) * (n - mean);
      den += (i + 1 - mean) ** 2;
    });
    const rho = num / den;
    const inPlace = numbers.filter((n, i) => n === i + 1).length;
    const firstTenthInFirstTenth = numbers.slice(0, M / 10).filter((n) => n <= M / 10).length;
    console.log(`[lottery] M=${M} spearman=${rho.toFixed(3)} fixed points=${inPlace} first 10% of arrivals in first 10% of numbers=${firstTenthInFirstTenth} (expected ~${M / 100})`);
    expect(Math.abs(rho)).toBeLessThan(0.25); // > 5 sd: fails only if the draw follows arrival order
    expect(inPlace).toBeLessThan(10); // expected ~1 for a random permutation

    const late = [];
    for (let i = 0; i < 5; i++) late.push(((await room.enqueue(`late-${i}`)) as { n: number }).n);
    expect(late).toEqual([M + 1, M + 2, M + 3, M + 4, M + 5]);
  });

  it('enqueue racing with the start of the sale: every session gets exactly one number, 1..N without gaps', async () => {
    const { room, prefix, port } = freshRoom('lottery-race');
    const N = 300;
    // Three "pods" enqueue on their own connections; a fourth starts the sale once about half have been answered.
    const pods = [room, roomOn(port, prefix).room, roomOn(port, prefix).room];
    const starter = roomOn(port, prefix).room;
    let answered = 0;
    let started: Promise<number> | undefined;
    // Each pod sends its arrivals one after another, so the draw really lands between commands in flight.
    const perPod = await Promise.all(
      pods.map(async (p, k) => {
        const out: Array<Awaited<ReturnType<WaitingRoom['enqueue']>>> = [];
        for (let i = k; i < N; i += 3) {
          out.push(await p.enqueue(`s${i}`));
          if (++answered === N / 2) started = starter.startSale();
        }
        return out;
      }),
    );
    const first = perPod.flat();
    const M = await started!;
    const preQueued = first.filter((r) => r.status === 'pre-queued').length;
    console.log(`[lottery-race] pre-queued before the draw: ${M}, queued after: ${N - preQueued}`);
    expect(preQueued).toBe(M);

    const all = await Promise.all(Array.from({ length: N }, (_, i) => room.enqueue(`s${i}`)));
    const ns = all.map((r) => (r.status === 'queued' ? r.n : -1)).sort((a, b) => a - b);
    expect(ns).toEqual(Array.from({ length: N }, (_, i) => i + 1));
  });
});

describe('waiting room: fail closed', () => {
  it('queue Redis unreachable: enqueue and admit throw, no ticket and no token is issued', async () => {
    const live = freshRoom('fail-closed');
    await live.room.startSale();
    const { ticket } = (await live.room.enqueue('alice')) as { ticket: string };
    await live.room.advance(10);

    const dead = new WaitingRoom(connect(deadRedisPort()), { eventId: 'E1', prefix: live.prefix, secret: SECRET });
    await expect(dead.enqueue('bob')).rejects.toThrow();
    await expect(dead.admit(ticket, 'alice')).rejects.toThrow(); // valid, admitted ticket: still no token without Redis
  });

  it('queue Redis lost mid-sale: the next enqueue and admit throw instead of letting people through', async () => {
    const { room, redis } = freshRoom('fail-mid');
    await room.startSale();
    const { ticket } = (await room.enqueue('alice')) as { ticket: string };
    await room.advance(10);
    expect((await room.admit(ticket, 'alice')).status).toBe('admitted');
    redis.disconnect();
    await expect(room.enqueue('bob')).rejects.toThrow();
    await expect(room.admit(ticket, 'alice')).rejects.toThrow();
  });
});
