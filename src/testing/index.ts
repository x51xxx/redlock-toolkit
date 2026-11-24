/**
 * In-memory Redis clients for unit tests of code that uses the toolkit, built on `ioredis-mock` (an optional
 * peer dependency: `npm i -D ioredis-mock`).
 *
 * ioredis-mock runs the toolkit's real Lua scripts in a Lua VM, so locks, semaphores, latches, optimistic
 * locking and Pub/Sub waiting behave as on Redis. The clients returned here fill the two gaps the toolkit
 * hits: `redis.sha1hex` (used for holder fingerprints) and `SCRIPT LOAD` / `EVALSHA` with a per-node script
 * cache, including `NOSCRIPT` for an unknown hash and `SCRIPT FLUSH`.
 *
 * It is a stand-in for unit tests, not a Redis. The mock's VM is Lua 5.3 with 32-bit integers; a shim gives
 * the scripts Lua 5.1 number semantics (doubles, `%.14g` formatting) as on Redis, but other 5.1/5.3
 * differences are not covered. There is no network, latency or failover, and key expiry follows the mock's
 * timers. Run integration tests against a real Redis or Valkey.
 *
 * ```ts
 * import RedlockToolkit from '@trishchuk/redlock-toolkit';
 * import { createMockClients } from '@trishchuk/redlock-toolkit/testing';
 *
 * const clients = createMockClients(3); // three independent nodes
 * const toolkit = new RedlockToolkit({ clients });
 * ```
 */

import { createHash } from "crypto";
import type { RedisClient } from "../core/types";

/**
 * Lua 5.1 number semantics on ioredis-mock's VM (fengari: Lua 5.3 with 32-bit integers). Redis runs Lua 5.1,
 * where every number is a double and `tostring` / command arguments use `%.14g`. Without this shim,
 * `seconds * 1000` overflows a 32-bit integer and `SET key 3` stores a number instead of "3".
 */
const LUA51_NUMBERS_SHIM = `if not __rtk_lua51 then __rtk_lua51 = true
local _tonumber, _tostring, _format, _unpack = tonumber, tostring, string.format, table.unpack
local function num51(v) return _format("%.14g", v) end
tonumber = function(v, base)
  local n
  if base then n = _tonumber(v, base) else n = _tonumber(v) end
  if n ~= nil and math.type(n) == "integer" then return n + 0.0 end
  return n
end
tostring = function(v) if type(v) == "number" then return num51(v) end return _tostring(v) end
local function args51(...)
  local n, a = select("#", ...), {...}
  for i = 1, n do if type(a[i]) == "number" then a[i] = num51(a[i]) end end
  return _unpack(a, 1, n)
end
local _call, _pcall = redis.call, redis.pcall
redis.call = function(...) return _call(args51(...)) end
redis.pcall = function(...) return _pcall(args51(...)) end
end
`;

/** Pure Lua SHA-1 (exact on 32-bit integers), installed as `redis.sha1hex` when the VM lacks it. */
const SHA1HEX_POLYFILL = `if not redis.sha1hex then redis.sha1hex = function(msg)
local M = 0xffffffff
local function rol(x, n) return ((x << n) | (x >> (32 - n))) & M end
local h0, h1, h2, h3, h4 = 0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0
local len = #msg
msg = msg .. "\\128" .. string.rep("\\0", (55 - len) % 64) .. string.pack(">I8", len * 8)
for chunk = 1, #msg, 64 do
  local w = {}
  for i = 0, 15 do w[i] = string.unpack(">I4", msg, chunk + i * 4) end
  for i = 16, 79 do w[i] = rol(w[i - 3] ~ w[i - 8] ~ w[i - 14] ~ w[i - 16], 1) end
  local a, b, c, d, e = h0, h1, h2, h3, h4
  for i = 0, 79 do
    local f, k
    if i < 20 then f = (b & c) | ((~b) & d); k = 0x5A827999
    elseif i < 40 then f = b ~ c ~ d; k = 0x6ED9EBA1
    elseif i < 60 then f = (b & c) | (b & d) | (c & d); k = 0x8F1BBCDC
    else f = b ~ c ~ d; k = 0xCA62C1D6 end
    local t = (rol(a, 5) + (f & M) + e + k + w[i]) & M
    e = d; d = c; c = rol(b, 30); b = a; a = t
  end
  h0 = (h0 + a) & M; h1 = (h1 + b) & M; h2 = (h2 + c) & M; h3 = (h3 + d) & M; h4 = (h4 + e) & M
end
return string.format("%08x%08x%08x%08x%08x", h0, h1, h2, h3, h4)
end end
`;

/**
 * ioredis-mock converts only a table's array part to a reply, so a table filled after construction
 * (`r[#r + 1] = x`, `table.insert`) comes back as `undefined`. Rebuilding every array reply with a table
 * constructor puts the elements in the array part. Status replies (`{err = …}`, `{ok = …}`) are left alone.
 */
const ARRAY_REPLY_HELPER = `local function __rtk_reply(v)
  if type(v) ~= "table" or v.err ~= nil or v.ok ~= nil then return v end
  local n, c = #v, {}
  for i = 1, n do c[i] = __rtk_reply(v[i]) end
  return {table.unpack(c, 1, n)}
end
`;

const PRELUDE = LUA51_NUMBERS_SHIM + SHA1HEX_POLYFILL + ARRAY_REPLY_HELPER;

/** The script as a function whose reply goes through __rtk_reply. */
const wrapScript = (source: string): string =>
  `${PRELUDE}return __rtk_reply((function()\n${source}\nend)())`;

const sha1 = (source: string): string =>
  createHash("sha1").update(source).digest("hex");

type Args = Array<string | number | Buffer>;

interface MockClient {
  eval(script: string, numKeys: number, ...rest: Args): Promise<unknown>;
  duplicate(): MockClient;
  [method: string]: unknown;
}

export interface MockClientsOptions {
  /**
   * First mock port; node i gets `basePort + i`. Clients on the same port share one store, so two calls with
   * the same base port see each other's data (default: a fresh range per call).
   */
  basePort?: number;
}

let nextBasePort = 40_000;

/** One script cache per mock node (port), shared by every client of that node, as on a real server */
const scriptCaches = new Map<number, Map<string, string>>();
function scriptCacheFor(port: number): Map<string, string> {
  let cache = scriptCaches.get(port);
  if (!cache) {
    cache = new Map();
    scriptCaches.set(port, cache);
  }
  return cache;
}

/**
 * Patch one ioredis-mock client so the toolkit's scripts run on it. `scripts` is the node's script cache,
 * shared with its duplicates like a real server's.
 */
function patch(client: MockClient, scripts: Map<string, string>): MockClient {
  const runEval = client.eval.bind(client);
  const evalScript = (source: string, numKeys: number, rest: Args) =>
    runEval(wrapScript(source), numKeys, ...rest);

  // Like Redis, EVAL caches a script that ran, so a later EVALSHA of the same source finds it
  client.eval = async (source: string, numKeys: number, ...rest: Args) => {
    const result = await evalScript(source, numKeys, rest);
    scripts.set(sha1(source), source);
    return result;
  };

  client.evalsha = (hash: string, numKeys: number, ...rest: Args) => {
    const source = scripts.get(String(hash).toLowerCase());
    if (source === undefined) {
      return Promise.reject(
        new Error("NOSCRIPT No matching script. Please use EVAL."),
      );
    }
    return evalScript(source, numKeys, rest);
  };

  client.script = async (subcommand: string, ...rest: Args) => {
    switch (String(subcommand).toUpperCase()) {
      case "LOAD": {
        const source = String(rest[0]);
        const hash = sha1(source);
        scripts.set(hash, source);
        return hash;
      }
      case "EXISTS":
        return rest.map((hash) =>
          scripts.has(String(hash).toLowerCase()) ? 1 : 0,
        );
      case "FLUSH":
        scripts.clear();
        return "OK";
      default:
        throw new Error(`ERR unknown SCRIPT subcommand '${subcommand}'`);
    }
  };

  const duplicate = client.duplicate.bind(client);
  client.duplicate = () => patch(duplicate(), scripts);
  return client;
}

/**
 * `count` independent in-memory nodes, as ioredis-compatible clients for `RedlockToolkit({ clients })`.
 * Requires the optional peer dependency `ioredis-mock`.
 */
export function createMockClients(
  count = 1,
  options: MockClientsOptions = {},
): RedisClient[] {
  let RedisMock: new (options: object) => MockClient;
  try {
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    RedisMock = require("ioredis-mock");
  } catch {
    throw new Error(
      "createMockClients() needs the optional peer dependency ioredis-mock: npm i -D ioredis-mock",
    );
  }
  const basePort = options.basePort ?? nextBasePort;
  if (options.basePort === undefined) nextBasePort += Math.max(count, 1);

  return Array.from(
    { length: count },
    (_, i) =>
      patch(
        new RedisMock({ host: "mock", port: basePort + i }),
        scriptCacheFor(basePort + i),
      ) as unknown as RedisClient,
  );
}
