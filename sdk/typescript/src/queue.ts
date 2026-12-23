/**
 * Queue: producer and management API over the xqueue TCP protocol.
 * Composed from area modules merged onto Queue.prototype.
 */

import { Connection, type Response, type TlsOption } from './connection.js';
import { ConnectionPool } from './connection-pool.js';
import {
  type ConnectionInput,
  type ConnectionLike,
  type ConnectionOptions,
  isConnectionLike,
} from './connection-types.js';
import { CommandError, toPushError } from './errors.js';
import { compact } from './frame.js';
import { Job } from './job.js';
import type { Observability } from './observability.js';
import { adminMethods, type QueueAdminApi } from './queue-admin.js';
import { controlMethods, type ExtendLockEntry, type QueueControlApi } from './queue-control.js';
import { countMethods, type QueueCountsApi } from './queue-counts.js';
import { groupMethods, type QueueGroupsApi } from './queue-groups.js';
import { type QueueQueryApi, queryMethods } from './queue-query.js';
import { type JobOptions, jobPayload, wireJobOptions } from './types.js';
import { resolveConnectionTimings, resolvePoolSize } from './validation.js';

export type { ExtendLockEntry };

export interface QueueOptions extends Observability {
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  /** Shared Connection/ConnectionPool instance OR connection options object. */
  connection?: ConnectionInput;
  connectTimeoutMs?: number;
  commandTimeoutMs?: number;
  maxInFlight?: number;
  maxWriteQueueBytes?: number;
  poolSize?: number;
  prefix?: string;
  prefixKey?: string;
}

export interface BulkJobEntry<T = unknown> {
  name: string;
  data: T;
  opts?: JobOptions;
}

function buildQueueConnection(opts: QueueOptions): { conn: ConnectionLike; owned: boolean } {
  if (isConnectionLike(opts.connection)) {
    return { conn: opts.connection, owned: false };
  }
  const nested = (opts.connection ?? {}) as ConnectionOptions;
  const connectTimeoutMs =
    nested.connectTimeoutMs ?? nested.connectTimeout ?? opts.connectTimeoutMs;
  const commandTimeoutMs =
    nested.commandTimeoutMs ?? nested.commandTimeout ?? opts.commandTimeoutMs;
  const maxInFlight = nested.maxInFlight ?? opts.maxInFlight;
  const maxWriteQueueBytes = nested.maxWriteQueueBytes ?? opts.maxWriteQueueBytes;
  resolveConnectionTimings('Queue', { connectTimeoutMs, commandTimeoutMs, maxInFlight });
  const requested: unknown = opts.poolSize;
  const pooled = Boolean(requested) && (requested as number) > 1;
  const poolSize = pooled ? resolvePoolSize('Queue: poolSize', requested) : 1;
  const connOptions: ConnectionOptions = {
    host: nested.host ?? opts.host,
    port: nested.port ?? opts.port,
    socketPath: nested.socketPath ?? opts.socketPath,
    token: nested.token ?? opts.token,
    tls: nested.tls ?? opts.tls,
    connectTimeoutMs,
    commandTimeoutMs,
    maxInFlight,
    maxWriteQueueBytes,
    logger: nested.logger ?? opts.logger,
    onTelemetry: nested.onTelemetry ?? opts.onTelemetry,
  };
  return {
    conn: pooled ? new ConnectionPool(poolSize, connOptions) : new Connection(connOptions),
    owned: true,
  };
}

export class Queue<T = unknown> {
  readonly name: string;
  readonly connection: ConnectionLike;
  private readonly ownsConnection: boolean;

  constructor(name: string, opts: QueueOptions = {}) {
    const prefix = opts.prefixKey ?? (opts.prefix ? `${opts.prefix}:` : '');
    this.name = prefix + name;
    const { conn, owned } = buildQueueConnection(opts);
    this.connection = conn;
    this.ownsConnection = owned;
  }

  call<R = Response>(
    command: Record<string, unknown> & { cmd: string },
    timeoutMs?: number
  ): Promise<R> {
    return this.connection.call<R>(command, timeoutMs);
  }

  async add(name: string, data: T, opts?: JobOptions): Promise<Job<T>> {
    const payload = jobPayload(name, data);
    const wireOpts = wireJobOptions(opts);
    let response: Response;
    try {
      response = await this.call({
        cmd: 'PUSH',
        queue: this.name,
        ...payload,
        ...wireOpts,
      });
    } catch (err) {
      if (err instanceof CommandError) throw toPushError(err.message);
      throw err;
    }
    if (typeof response.id !== 'string' || response.id.length === 0) {
      throw new CommandError('Invalid PUSH response: missing job id');
    }
    const raw =
      wireOpts.weight !== undefined
        ? { id: response.id, queue: this.name, ...payload, weight: wireOpts.weight }
        : { id: response.id, queue: this.name, ...payload };
    return new Job<T>(raw, this.connection);
  }

  async addBulk(jobs: BulkJobEntry<T>[]): Promise<Job<T>[]> {
    if (jobs.length === 0) return [];
    const inputs: Array<Record<string, unknown>> = jobs.map((entry, index) => {
      const opts = wireJobOptions(entry.opts, `jobs[${index}]: `);
      if (opts.jobId !== undefined) {
        opts.customId = opts.jobId;
        delete opts.jobId;
      }
      return compact({ ...jobPayload(entry.name, entry.data), ...opts });
    });
    let response: Response;
    try {
      response = await this.call({ cmd: 'PUSHB', queue: this.name, jobs: inputs });
    } catch (err) {
      if (err instanceof CommandError) throw toPushError(err.message);
      throw err;
    }
    const ids = response.ids;
    if (
      !Array.isArray(ids) ||
      ids.length !== inputs.length ||
      !ids.every((id) => typeof id === 'string' && id.length > 0)
    ) {
      throw new CommandError(
        `Invalid PUSHB response: expected ${inputs.length} non-empty string job ids`
      );
    }
    return (ids as string[]).map(
      (id, i) =>
        new Job<T>(
          inputs[i].weight !== undefined
            ? {
                id,
                queue: this.name,
                name: inputs[i].name,
                data: jobs[i].data,
                weight: inputs[i].weight,
              }
            : { id, queue: this.name, name: inputs[i].name, data: jobs[i].data },
          this.connection
        )
    );
  }

  ping(): Promise<boolean> {
    return this.connection.ping();
  }

  async waitUntilReady(): Promise<void> {
    await this.connection.connect();
  }

  close(): void {
    if (this.ownsConnection) this.connection.close();
  }

  async disconnect(): Promise<void> {
    this.close();
  }
}

export interface Queue<T = unknown>
  extends QueueQueryApi, QueueCountsApi, QueueControlApi, QueueAdminApi, QueueGroupsApi {}
Object.assign(
  Queue.prototype,
  queryMethods,
  countMethods,
  controlMethods,
  adminMethods,
  groupMethods
);
