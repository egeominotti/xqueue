/** Dedicated TCP live inbox stream and wire RelayError reconstruction. */

import { Connection } from './connection.js';
import type { ConnectionOptions } from './connection-types.js';
import { CommandError } from './errors.js';
import {
  RelayError,
  RelayErrorCode,
  type RelayLagInfo,
  type RelayLocalMessageEvent,
  type RelayStreamCallbacks,
} from './relay-types.js';

export function reconstructRelayError(err: unknown): Error {
  if (err instanceof RelayError) return err;
  if (
    err instanceof CommandError &&
    typeof err.relayErrorCode === 'number' &&
    Number.isSafeInteger(err.relayErrorCode) &&
    err.relayErrorCode <= -1 &&
    err.relayErrorCode >= -6
  ) {
    const code = err.relayErrorCode as RelayErrorCode;
    const marker = `(${code}): `;
    const idx = err.message.indexOf(marker);
    const detail = idx >= 0 ? err.message.slice(idx + marker.length) : err.message;
    return new RelayError(code, detail);
  }
  return err instanceof Error ? err : new Error(String(err));
}

export class TcpRelayStream {
  private client: Connection | null = null;
  private generation = 0;
  private lastDeliveredSeq = 0;
  private closed = false;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private retryAttempt = 0;

  constructor(private readonly connOpts: ConnectionOptions) {}

  async start(
    namespace: string,
    nodeId: string,
    afterSeq: number,
    lagThreshold: number,
    callbacks: RelayStreamCallbacks
  ): Promise<void> {
    if (this.closed) return;
    const startGen = ++this.generation;
    await this.stopInternal();
    if (this.closed || startGen !== this.generation) return;
    const gen = startGen;
    this.lastDeliveredSeq = Math.max(0, Math.floor(afterSeq));

    const client = new Connection(this.connOpts);
    this.client = client;

    client.on('relayMessage', (raw: unknown) => {
      const frame = raw as RelayLocalMessageEvent;
      if (gen !== this.generation || frame.namespace !== namespace || frame.nodeId !== nodeId) {
        return;
      }
      if (frame.seq > this.lastDeliveredSeq) this.lastDeliveredSeq = frame.seq;
      callbacks.onMessage(frame);
    });
    client.on('relayLag', (raw: unknown) => {
      const frame = raw as RelayLagInfo & { readonly namespace: string; readonly nodeId: string };
      if (gen !== this.generation || frame.namespace !== namespace || frame.nodeId !== nodeId) {
        return;
      }
      callbacks.onLag({
        backlog: frame.backlog,
        dropped: frame.dropped,
        threshold: frame.threshold,
      });
    });

    const subscribe = async (): Promise<void> => {
      if (gen !== this.generation) return;
      if (!client.isConnected) await client.connect();
      if (gen !== this.generation) return;
      try {
        await client.call({
          cmd: 'RelaySubscribe',
          namespace,
          nodeId,
          afterSeq: this.lastDeliveredSeq,
          lagThreshold,
        });
      } catch (err) {
        throw reconstructRelayError(err);
      }
    };

    let subscribedOnce = false;
    const clearRetry = (): void => {
      if (this.retryTimer !== null) {
        clearTimeout(this.retryTimer);
        this.retryTimer = null;
      }
    };
    const attemptReconnect = (): void => {
      if (!subscribedOnce || this.closed || gen !== this.generation) return;
      clearRetry();
      void subscribe()
        .then(() => {
          if (gen === this.generation) this.retryAttempt = 0;
        })
        .catch((err: unknown) => {
          if (this.closed || gen !== this.generation) return;
          const reconstructed = reconstructRelayError(err);
          if (
            reconstructed instanceof RelayError &&
            reconstructed.code === RelayErrorCode.NodeNotRegistered
          ) {
            callbacks.onNodeNotRegistered();
            return;
          }
          callbacks.onError(reconstructed);
          const delayMs = Math.min(100 * 2 ** this.retryAttempt, 5_000);
          this.retryAttempt++;
          this.retryTimer = setTimeout(() => {
            this.retryTimer = null;
            attemptReconnect();
          }, delayMs);
          if (typeof (this.retryTimer as { unref?: () => void }).unref === 'function') {
            (this.retryTimer as { unref: () => void }).unref();
          }
        });
    };
    client.on('disconnect', () => {
      attemptReconnect();
    });

    try {
      await subscribe();
      if (this.closed || gen !== this.generation) {
        client.close();
        return;
      }
      subscribedOnce = true;
    } catch (err) {
      if (gen === this.generation) await this.stop();
      else client.close();
      throw err;
    }
  }

  stop(): Promise<void> {
    this.generation++;
    return this.stopInternal();
  }

  close(): Promise<void> {
    this.closed = true;
    this.generation++;
    return this.stopInternal();
  }

  private async stopInternal(): Promise<void> {
    if (this.retryTimer !== null) {
      clearTimeout(this.retryTimer);
      this.retryTimer = null;
    }
    this.retryAttempt = 0;
    const client = this.client;
    this.client = null;
    if (!client) return;
    if (client.isConnected) {
      await client.call({ cmd: 'RelayUnsubscribe' }, 1_000).catch(() => undefined);
    }
    client.close();
  }
}
