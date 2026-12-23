/**
 * QueueEvents: live TCP queue event subscriber using SubscribeEvents/UnsubscribeEvents.
 */

import { EventEmitter } from 'node:events';
import { Connection } from './connection.js';
import type { ConnectionOptions } from './connection-types.js';
import { compact } from './frame.js';
import {
  dispatchQueueEvent,
  mapClientEventTypesToBroker,
  type QueueEventsListenerMap,
} from './queue-events-dispatch.js';
import type { BrokerEventType, JobEvent, QueueEventsOptions } from './queue-events-types.js';
import { type SafeTimer, safeTimeout } from './timing.js';

export type * from './queue-events-types.js';
export type { QueueEventsListenerMap } from './queue-events-dispatch.js';

function resolveEventsConnOpts(opts: QueueEventsOptions): ConnectionOptions {
  const c = opts.connection ?? {};
  return {
    host: c.host ?? opts.host,
    port: c.port ?? opts.port,
    socketPath: c.socketPath ?? opts.socketPath,
    token: c.token ?? opts.token,
    tls: c.tls,
    connectTimeoutMs: c.connectTimeoutMs ?? c.connectTimeout,
    commandTimeoutMs: c.commandTimeoutMs ?? c.commandTimeout,
    maxInFlight: c.maxInFlight,
    maxWriteQueueBytes: c.maxWriteQueueBytes,
    logger: c.logger,
    onTelemetry: c.onTelemetry,
  };
}

export class QueueEvents<R = unknown, P = unknown> extends EventEmitter {
  readonly name: string;
  readonly opts: QueueEventsOptions;
  private readonly prefixKey: string;
  private readonly queueKey: string;
  private readonly brokerEventTypes: readonly BrokerEventType[] | undefined;
  private readonly allowedTypes: ReadonlySet<string> | null;
  private client: Connection | null = null;
  private running = false;
  private closed = false;
  private ready = false;
  private subscribedBefore = false;
  private latestEventId: string | undefined;
  private generation = 0;
  private subPromise: Promise<void> | null = null;
  private retryTimer: SafeTimer | null = null;
  private retryDelayMs = 50;
  private _closing: Promise<void> | undefined;

  constructor(name: string, options: QueueEventsOptions = {}) {
    super();
    this.name = name;
    this.opts = options;
    this.prefixKey = options.prefixKey ?? (options.prefix ? `${options.prefix}:` : '');
    this.queueKey = this.prefixKey + name;
    this.brokerEventTypes = options.eventTypes?.length
      ? mapClientEventTypesToBroker(options.eventTypes)
      : undefined;
    this.allowedTypes = this.brokerEventTypes ? new Set<string>(this.brokerEventTypes) : null;
    if (options.autorun !== false) this.start();
  }

  get qualifiedName(): string {
    const prefix = this.prefixKey.replace(/:+$/, '');
    return `${prefix || 'xqueue'}:${this.name}`;
  }

  get closing(): Promise<void> | undefined {
    return this._closing;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  async run(): Promise<void> {
    if (this.closed) throw new Error('QueueEvents is closed');
    if (this.running) throw new Error('QueueEvents is already running');
    this.start();
    await this.waitUntilReady();
  }

  override on<K extends keyof QueueEventsListenerMap<R, P>>(
    event: K,
    listener: QueueEventsListenerMap<R, P>[K]
  ): this;
  override on(event: string | symbol, listener: (...args: any[]) => void): this;
  override on(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  override once<K extends keyof QueueEventsListenerMap<R, P>>(
    event: K,
    listener: QueueEventsListenerMap<R, P>[K]
  ): this;
  override once(event: string | symbol, listener: (...args: any[]) => void): this;
  override once(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  override off<K extends keyof QueueEventsListenerMap<R, P>>(
    event: K,
    listener: QueueEventsListenerMap<R, P>[K]
  ): this;
  override off(event: string | symbol, listener: (...args: any[]) => void): this;
  override off(event: string | symbol, listener: (...args: any[]) => void): this {
    return super.off(event, listener);
  }

  emitError(error: Error): void {
    this.emit('error', error);
  }

  async waitUntilReady(): Promise<void> {
    if (this.closed) throw new Error('QueueEvents is closed');
    if (!this.running) return;
    if (this.ready && this.client?.isConnected) {
      const ok = await this.client.ping();
      if (!ok) throw new Error('Queue event connection is not ready');
      return;
    }
    await this.ensureSubscribed();
    if (this.closed) throw new Error('QueueEvents is closed');
  }

  disconnect(): Promise<void> {
    this.close();
    return this._closing ?? Promise.resolve();
  }

  close(): void {
    this._closing ??= Promise.resolve();
    if (this.closed) return;
    this.closed = true;
    this.running = false;
    this.generation++;
    const wasReady = this.ready;
    this.ready = false;
    this.subPromise = null;
    this.clearRetryTimer();
    const client = this.client;
    this.client = null;
    if (client) {
      if (wasReady && client.isConnected) {
        void client.call({ cmd: 'UnsubscribeEvents' }, 1_000).catch(() => undefined);
      }
      client.close();
    }
    this.removeAllListeners();
  }

  private start(): void {
    if (this.running || this.closed) return;
    this.running = true;
    const client = new Connection(resolveEventsConnOpts(this.opts));
    this.client = client;

    client.on('queueEvent', (raw: unknown) => {
      if (this.closed || !raw || typeof raw !== 'object') return;
      const event = raw as JobEvent;
      if (event.queue !== this.queueKey) return;
      if (typeof event.eventId === 'string' && event.eventId.length > 0) {
        this.latestEventId = event.eventId;
      }
      if (this.allowedTypes && !this.allowedTypes.has(event.eventType)) return;
      try {
        dispatchQueueEvent(this, event);
      } catch (err) {
        this.emitTransportError(err instanceof Error ? err : new Error(String(err)));
      }
    });

    client.on('disconnect', () => {
      if (this.closed) return;
      this.generation++;
      this.ready = false;
      this.subPromise = null;
      this.scheduleRetry(this.generation);
    });

    void this.ensureSubscribed().catch(() => undefined);
  }

  private clearRetryTimer(): void {
    this.retryTimer?.clear();
    this.retryTimer = null;
  }

  private scheduleRetry(gen: number): void {
    if (this.closed || this.ready || gen !== this.generation || this.retryTimer) return;
    const delay = this.retryDelayMs;
    this.retryDelayMs = Math.min(this.retryDelayMs * 2, 5_000);
    this.retryTimer = safeTimeout(() => {
      this.retryTimer = null;
      if (this.closed || this.ready || gen !== this.generation) return;
      void this.ensureSubscribed().catch(() => undefined);
    }, delay).unref();
  }

  private ensureSubscribed(): Promise<void> {
    if (this.closed || !this.client) return Promise.reject(new Error('QueueEvents is closed'));
    if (this.ready && this.client.isConnected) return Promise.resolve();
    if (this.subPromise) return this.subPromise;

    const client = this.client;
    const gen = this.generation;
    const replayFrom = this.subscribedBefore ? this.latestEventId : this.opts.lastEventId;
    const op = (client.isConnected ? Promise.resolve() : client.connect())
      .then(() =>
        client.call(
          compact({
            cmd: 'SubscribeEvents',
            queue: this.queueKey,
            eventTypes: this.brokerEventTypes ? [...this.brokerEventTypes] : undefined,
            lastEventId: replayFrom,
          }) as { cmd: string }
        )
      )
      .then(() => {
        if (this.closed || gen !== this.generation) {
          throw new Error('Event subscription changed while connecting');
        }
        this.ready = true;
        this.subscribedBefore = true;
        this.retryDelayMs = 50;
        this.clearRetryTimer();
      });

    this.subPromise = op;
    void op.then(
      () => {
        if (this.subPromise === op) this.subPromise = null;
      },
      (err: unknown) => {
        if (this.subPromise === op) this.subPromise = null;
        if (!this.closed) {
          this.emitTransportError(err instanceof Error ? err : new Error(String(err)));
          this.scheduleRetry(gen);
        }
      }
    );
    return op;
  }

  private emitTransportError(error: Error): void {
    if (this.listenerCount('error') > 0) this.emit('error', error);
  }
}
