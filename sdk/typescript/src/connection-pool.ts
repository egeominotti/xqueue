/**
 * Health-aware pool of TCP connections for producer-side throughput.
 * Satisfies ConnectionLike so it can be dropped in for Queue / FlowProducer.
 */

import { EventEmitter } from 'node:events';
import { Connection } from './connection.js';
import type { Command, ConnectionLike, ConnectionOptions, Response } from './connection-types.js';
import { LIFECYCLE_EVENTS } from './observability.js';
import { resolveConnectionOptions, resolvePoolSize } from './validation.js';

type ForwardBinding = {
  conn: Connection;
  listeners: Array<{ event: string; handler: (payload: unknown) => void }>;
};

export class ConnectionPool extends EventEmitter implements ConnectionLike {
  private readonly connections: Connection[];
  private readonly bindings: ForwardBinding[] = [];
  private cursor = 0;

  constructor(size: number, options: ConnectionOptions = {}) {
    super();
    const n = resolvePoolSize('ConnectionPool: size', size);
    resolveConnectionOptions('ConnectionPool', options);
    this.connections = Array.from({ length: n }, () => {
      const conn = new Connection(options);
      const listeners: ForwardBinding['listeners'] = [];
      for (const event of LIFECYCLE_EVENTS) {
        const handler = (payload: unknown) => this.emitIsolated(event, payload);
        conn.on(event, handler);
        listeners.push({ event, handler });
      }
      this.bindings.push({ conn, listeners });
      return conn;
    });
  }

  private emitIsolated(event: string, payload: unknown): void {
    for (const listener of this.listeners(event)) {
      try {
        listener.call(this, payload);
      } catch {
        /* isolate throwing pool listener from transport and sibling listeners */
      }
    }
  }

  get size(): number {
    return this.connections.length;
  }

  private next(): Connection {
    const n = this.connections.length;
    let bestIdx = -1;
    let bestTier = 3;
    let bestLoad = Number.POSITIVE_INFINITY;

    for (let step = 0; step < n; step++) {
      const idx = (this.cursor + step) % n;
      const conn = this.connections[idx];
      let tier: number;
      if (conn.isConnected && !conn.isClosed) tier = 0;
      else if (!conn.isClosed && !conn.isBackedOff) tier = 1;
      else if (!conn.isClosed) tier = 2;
      else tier = 3;

      const load = conn.inFlightCount;
      if (tier < bestTier || (tier === bestTier && load < bestLoad)) {
        bestTier = tier;
        bestLoad = load;
        bestIdx = idx;
        if (tier === 0 && load === 0) break;
      }
    }

    const chosen = bestIdx >= 0 ? bestIdx : this.cursor;
    this.cursor = (chosen + 1) % n;
    return this.connections[chosen];
  }

  call<R = Response>(command: Command, timeoutMs?: number): Promise<R> {
    return this.next().call<R>(command, timeoutMs);
  }

  async ping(): Promise<boolean> {
    const ordered = [...this.connections].sort((a, b) => {
      const score = (c: Connection) =>
        c.isConnected && !c.isClosed ? 0 : !c.isClosed && !c.isBackedOff ? 1 : !c.isClosed ? 2 : 3;
      return score(a) - score(b);
    });
    for (const conn of ordered) {
      if (conn.isClosed) continue;
      if (await conn.ping()) return true;
    }
    return false;
  }

  async connect(): Promise<void> {
    const results = await Promise.allSettled(this.connections.map((conn) => conn.connect()));
    const failed = results.find((r): r is PromiseRejectedResult => r.status === 'rejected');
    if (failed) {
      for (const conn of this.connections) conn.disconnect();
      throw failed.reason;
    }
  }

  clone(): Connection {
    return this.connections[0].clone();
  }

  close(): void {
    for (const conn of this.connections) conn.close();
    for (const { conn, listeners } of this.bindings) {
      for (const { event, handler } of listeners) conn.off(event, handler);
    }
  }

  get isConnected(): boolean {
    return this.connections.some((conn) => conn.isConnected);
  }

  get generation(): number {
    return this.connections[0].generation;
  }
}
