/**
 * Lua scripts of the waiting room. All of them run on the queue's own Redis (one node, not the lease nodes).
 */

/**
 * ADVANCE, exactly as in the article (04-waiting-room.md).
 * KEYS[1] admitted, KEYS[2] tick (Redis second of the last advance), KEYS[3] seq (tickets issued); ARGV[1] rate.
 * Moves `admitted` at most once per Redis-clock second, catches up at most 2 s of missed ticks, never beyond the
 * number of issued tickets. Returns the new `admitted`, or -1 if this second has already been advanced.
 * TIME before a write needs Redis 5+ (effects replication).
 */
export const ADVANCE = `
local now = tonumber(redis.call('TIME')[1])
local last = tonumber(redis.call('GET', KEYS[2]) or (now - 1))
if now <= last then return -1 end
local issued = tonumber(redis.call('GET', KEYS[3]) or '0')
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local target = math.min(current + tonumber(ARGV[1]) * math.min(now - last, 2), issued)
redis.call('SET', KEYS[1], target)
redis.call('SET', KEYS[2], now)
return target`;

/**
 * The approach the article rejects: compare-and-set against the value the admitter just read.
 * KEYS[1] admitted; ARGV[1] expected value ('' = key absent), ARGV[2] new value. Returns 1 if written.
 */
export const CAS_SET = `
local v = redis.call('GET', KEYS[1]) or ''
if v ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2])
return 1`;

/**
 * Enqueue, atomic with respect to the start of the sale (no session can slip into a pre-queue that was already drawn).
 * KEYS[1] seq, KEYS[2] started, KEYS[3] pre-queue ZSET, KEYS[4] session->number HASH, KEYS[5] closed;
 * ARGV[1] sessionId, ARGV[2] random score (generated in Node; Lua's math.random is not a source of randomness).
 * Returns the queue number (>0), 0 = placed in the pre-queue, -1 = queue closed (sold out).
 * The same session always gets the same number: F5 neither re-rolls the lottery nor buys a new place.
 */
export const ENQUEUE = `
local n = redis.call('HGET', KEYS[4], ARGV[1])
if n then return tonumber(n) end
if redis.call('EXISTS', KEYS[5]) == 1 then return -1 end
if redis.call('EXISTS', KEYS[2]) == 1 then
  n = redis.call('INCR', KEYS[1])
  redis.call('HSET', KEYS[4], ARGV[1], n)
  return n
end
redis.call('ZADD', KEYS[3], 'NX', ARGV[2], ARGV[1])
return 0`;

/**
 * Start of the sale: one pass over the pre-queue in random-score order assigns numbers 1..M, then plain INCR
 * continues from M+1. Idempotent: returns -1 if the sale has already started, else M.
 * KEYS as in ENQUEUE (seq, started, pre-queue, numbers).
 */
export const START_SALE = `
if redis.call('EXISTS', KEYS[2]) == 1 then return -1 end
local members = redis.call('ZRANGE', KEYS[3], 0, -1)
for i, m in ipairs(members) do redis.call('HSET', KEYS[4], m, i) end
redis.call('SET', KEYS[1], #members)
redis.call('SET', KEYS[2], '1')
return #members`;

/**
 * Exchange of an (already verified) ticket for an access-token grant.
 * KEYS[1] admitted, KEYS[2] used:<n>; ARGV[1] n, ARGV[2] sessionId, ARGV[3] issuedAt ms, ARGV[4] used-key TTL s.
 * Returns {0, admitted} = wait, {1, "<session>|<issuedAt>"} = the grant stored for this number (first one wins).
 */
export const ADMIT = `
local admitted = tonumber(redis.call('GET', KEYS[1]) or '0')
if tonumber(ARGV[1]) > admitted then return {0, tostring(admitted)} end
local mine = ARGV[2] .. '|' .. ARGV[3]
if redis.call('SET', KEYS[2], mine, 'NX', 'EX', ARGV[4]) then return {1, mine} end
return {1, redis.call('GET', KEYS[2])}`;
