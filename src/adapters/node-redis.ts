/**
 * node-redis (`redis` package, v4–v6) support.
 *
 * The toolkit talks to Redis through the small ioredis-shaped surface it needs: `eval`, `evalsha`,
 * `script('LOAD')`, `get`, `set`, `del`, `scan`, `publish`, `subscribe` / `unsubscribe` with a `message`
 * event, `duplicate`, `disconnect` and `options.host/port`. `NodeRedisAdapter` provides that surface over a
 * node-redis client by sending raw commands with `sendCommand()`, so replies are exactly what Redis returned
 * (RESP2), as with ioredis.
 *
 * Connections: the user's client is used as is and never closed by the toolkit. Subscriptions run on a
 * dedicated connection the adapter duplicates and opens on first use; `close()` (called by
 * `RedlockToolkit.shutdown()`) closes exactly the connections the adapter opened.
 */

import { EventEmitter } from "events";
import { ConfigurationError } from "../core/errors";

/** The parts of a node-redis v4–v6 standalone client the adapter uses. */
export interface NodeRedisClientLike {
  sendCommand(args: string[]): Promise<unknown>;
  evalSha: unknown;
  isOpen: boolean;
  connect(): Promise<unknown>;
  duplicate(): NodeRedisClientLike;
  subscribe(
    channel: string,
    listener: (message: string, channel: string) => void,
  ): Promise<unknown>;
  unsubscribe(channel?: string): Promise<unknown>;
  on(event: "error", listener: (error: Error) => void): unknown;
  options?: {
    url?: string;
    socket?: { host?: string; port?: number; path?: string };
  };
  /** v5/v6 */
  close?(): Promise<unknown>;
  /** v4 (deprecated alias in v5/v6) */
  quit?(): Promise<unknown>;
  destroy?(): void;
  disconnect?(): Promise<unknown>;
}

/** A node-redis standalone client: camel-case `evalSha`, `sendCommand` and a boolean `isOpen`, no ioredis `evalsha`. */
export function isNodeRedisClient(
  client: unknown,
): client is NodeRedisClientLike {
  if (!client || typeof client !== "object") return false;
  const c = client as Record<string, unknown>;
  return (
    typeof c.evalsha !== "function" &&
    typeof c.evalSha === "function" &&
    typeof c.sendCommand === "function" &&
    typeof c.isOpen === "boolean"
  );
}

/** A node-redis cluster client (`createCluster()`); not supported. */
export function isNodeRedisCluster(client: unknown): boolean {
  if (!client || typeof client !== "object") return false;
  const c = client as Record<string, unknown>;
  return (
    typeof c.evalsha !== "function" &&
    typeof c.getSlotMaster === "function" &&
    typeof c.sendCommand === "function"
  );
}

function hostAndPort(client: NodeRedisClientLike): {
  host: string;
  port: number;
} {
  const socket = client.options?.socket;
  if (socket?.host || socket?.port) {
    return { host: socket.host ?? "localhost", port: socket.port ?? 6379 };
  }
  if (socket?.path) return { host: socket.path, port: 0 };
  if (client.options?.url) {
    try {
      const url = new URL(client.options.url);
      return {
        host: url.hostname || "localhost",
        port: Number(url.port) || 6379,
      };
    } catch {
      // fall through to the default
    }
  }
  return { host: "localhost", port: 6379 };
}

async function closeClient(client: NodeRedisClientLike): Promise<void> {
  if (!client.isOpen) return;
  if (typeof client.close === "function") await client.close();
  else if (typeof client.quit === "function") await client.quit();
  else if (typeof client.disconnect === "function") await client.disconnect();
  else client.destroy?.();
}

const args = (values: ReadonlyArray<string | number | Buffer>): string[] =>
  values.map((v) => (typeof v === "string" ? v : v.toString()));

/**
 * ioredis-shaped view of a node-redis client. Created automatically for node-redis clients passed in
 * `clients` or `pubSub.subscriberClients`; it can also be created explicitly.
 */
export class NodeRedisAdapter extends EventEmitter {
  /** Host and port, so every node gets its own circuit breaker and metrics id */
  readonly options: { host: string; port: number };
  readonly isCluster = false;

  private subscriberConnection: NodeRedisClientLike | null = null;
  private subscriberReady: Promise<NodeRedisClientLike> | null = null;
  /** Channels with a node-redis callback, so a repeated subscribe() does not deliver messages twice */
  private readonly channels = new Set<string>();

  /**
   * Socket errors on connections the adapter opened. node-redis reconnects on its own; without a listener an
   * `error` event would be thrown and could end the process. Forwarded as the adapter's `error` event when
   * someone listens for it.
   */
  private readonly onConnectionError = (error: Error): void => {
    if (this.listenerCount("error") > 0) this.emit("error", error);
  };

  /**
   * @param client a node-redis standalone client
   * @param owned true when the adapter created `client` itself (via `duplicate()`): it then opens it on first
   *   use and closes it in `close()`. A user's client is never opened or closed by the adapter.
   */
  constructor(
    readonly client: NodeRedisClientLike,
    private readonly owned = false,
  ) {
    super();
    if (isNodeRedisCluster(client)) {
      throw new ConfigurationError(
        "clients",
        "node-redis cluster",
        "node-redis cluster clients are not supported; use standalone node-redis clients or an ioredis Cluster",
      );
    }
    this.options = hostAndPort(client);
    if (owned) client.on("error", this.onConnectionError);
  }

  private async command<T = unknown>(
    values: ReadonlyArray<string | number | Buffer>,
  ): Promise<T> {
    if (this.owned && !this.client.isOpen) await this.client.connect();
    return this.client.sendCommand(args(values)) as Promise<T>;
  }

  eval(
    script: string,
    numKeys: number,
    ...keysAndArgs: Array<string | number>
  ): Promise<unknown> {
    return this.command(["EVAL", script, numKeys, ...keysAndArgs]);
  }

  evalsha(
    sha: string,
    numKeys: number,
    ...keysAndArgs: Array<string | number>
  ): Promise<unknown> {
    return this.command(["EVALSHA", sha, numKeys, ...keysAndArgs]);
  }

  script(
    subcommand: string,
    ...rest: Array<string | number>
  ): Promise<unknown> {
    return this.command(["SCRIPT", subcommand, ...rest]);
  }

  get(key: string): Promise<string | null> {
    return this.command(["GET", key]);
  }

  set(
    key: string,
    value: string,
    ...rest: Array<string | number>
  ): Promise<string | null> {
    return this.command(["SET", key, value, ...rest]);
  }

  del(...keys: string[]): Promise<number> {
    return this.command(["DEL", ...keys]);
  }

  scan(
    cursor: string | number,
    ...rest: Array<string | number>
  ): Promise<[string, string[]]> {
    return this.command(["SCAN", cursor, ...rest]);
  }

  publish(channel: string, message: string): Promise<number> {
    return this.command(["PUBLISH", channel, message]);
  }

  /** Subscribe on the adapter's dedicated subscriber connection; messages arrive as `message` events. */
  async subscribe(...channels: string[]): Promise<number> {
    const subscriber = await this.subscriberClient();
    for (const channel of channels) {
      if (this.channels.has(channel)) continue;
      this.channels.add(channel);
      try {
        await subscriber.subscribe(channel, (message, from) => {
          this.emit("message", from ?? channel, message);
        });
      } catch (error) {
        this.channels.delete(channel);
        throw error;
      }
    }
    return this.channels.size;
  }

  async unsubscribe(...channels: string[]): Promise<number> {
    const subscriber = this.subscriberConnection;
    if (channels.length === 0) this.channels.clear();
    for (const channel of channels) this.channels.delete(channel);
    if (!subscriber?.isOpen) return this.channels.size;
    if (channels.length === 0) await subscriber.unsubscribe();
    for (const channel of channels) await subscriber.unsubscribe(channel);
    return this.channels.size;
  }

  /** A new adapter over a duplicate connection; it opens on first use and `close()` closes it. */
  duplicate(): NodeRedisAdapter {
    return new NodeRedisAdapter(this.client.duplicate(), true);
  }

  /** Close the connections this adapter opened. The user's client stays open. */
  async close(): Promise<void> {
    const subscriber = this.subscriberConnection;
    this.subscriberConnection = null;
    this.subscriberReady = null;
    this.channels.clear();
    if (subscriber) await closeClient(subscriber).catch(() => undefined);
    if (this.owned) await closeClient(this.client).catch(() => undefined);
  }

  /** ioredis-style alias used by the pub/sub manager for connections it created. */
  disconnect(): Promise<void> {
    return this.close();
  }

  quit(): Promise<void> {
    return this.close();
  }

  private subscriberClient(): Promise<NodeRedisClientLike> {
    if (!this.subscriberReady) {
      const connection = this.client.duplicate();
      connection.on("error", this.onConnectionError);
      this.subscriberConnection = connection;
      this.subscriberReady = connection
        .connect()
        .then(() => connection)
        .catch((error) => {
          this.subscriberConnection = null;
          this.subscriberReady = null;
          throw error;
        });
    }
    return this.subscriberReady;
  }
}
