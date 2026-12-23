/**
 * Bounded transient retry helpers for Worker settlement commands
 * (ACK, ACKB, FAIL, MoveToWait, MoveToDelayed, MoveToWaitingChildren).
 */

import { randomBytes } from 'node:crypto';
import { Connection } from './connection.js';
import type { Command, Response } from './connection-types.js';
import { CommandError, CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { terminalOutcomeWasApplied } from './terminal-outcome.js';
import { safeTimeout } from './timing.js';
import { jitteredBackoff, safeHostname, type WorkerOptions } from './worker-types.js';

export const DEFAULT_SETTLEMENT_MAX_RETRIES = 5;
export const DEFAULT_SETTLEMENT_BASE_DELAY_MS = 50;
export const DEFAULT_SETTLEMENT_MAX_DELAY_MS = 500;

const TRANSIENT_COMMAND_PATTERNS = [
  'PostgreSQL operation queue is saturated',
  'PostgreSQL queue manager is shutting down',
  'Internal server error',
  'Storage unavailable',
  'Rate limit exceeded',
  'Write lock acquisition timed out',
] as const;

export interface SettlementRetryOptions {
  readonly maxRetries?: number;
  readonly baseDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly isAborted?: () => boolean;
  readonly signal?: AbortSignal;
}

export function isTransientSettlementError(err: unknown): boolean {
  if (err instanceof ConnectionClosedError) {
    return err.message !== 'connection closed by client';
  }
  if (err instanceof CommandTimeoutError) return true;
  if (err instanceof CommandError) {
    const msg = err.message;
    for (let i = 0; i < TRANSIENT_COMMAND_PATTERNS.length; i++) {
      if (msg.includes(TRANSIENT_COMMAND_PATTERNS[i])) return true;
    }
  }
  return false;
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted || ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const onAbort = () => {
      timer.clear();
      resolve();
    };
    const timer = safeTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms).unref();
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

export async function callWithTransientRetry<R = Response>(
  connection: { call: <T = Response>(command: Command) => Promise<T>; isClosed?: boolean },
  command: Command,
  opts: SettlementRetryOptions = {}
): Promise<R> {
  const maxRetries = opts.maxRetries ?? DEFAULT_SETTLEMENT_MAX_RETRIES;
  const baseDelayMs = opts.baseDelayMs ?? DEFAULT_SETTLEMENT_BASE_DELAY_MS;
  const maxDelayMs = opts.maxDelayMs ?? DEFAULT_SETTLEMENT_MAX_DELAY_MS;
  const isAborted = () =>
    opts.isAborted?.() === true || opts.signal?.aborted === true || connection.isClosed === true;
  let lastError: unknown;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await connection.call<R>(command);
    } catch (err) {
      lastError = err;
      if (attempt >= maxRetries || isAborted() || !isTransientSettlementError(err)) {
        throw err;
      }
      const delayMs = jitteredBackoff(Math.min(baseDelayMs * 2 ** attempt, maxDelayMs));
      await sleepAbortable(delayMs, opts.signal);
      if (isAborted()) throw lastError;
    }
  }
  throw lastError;
}

export async function dispatchWorkerCall(
  connection: { call: <T = Response>(command: Command) => Promise<T>; isClosed?: boolean },
  command: Command,
  outcome: (response: Response) => boolean,
  opts: {
    readonly retry: boolean;
    readonly isAborted: () => boolean;
    readonly signal: AbortSignal;
    readonly onError: (err: unknown) => void;
  }
): Promise<boolean> {
  try {
    const response = opts.retry
      ? await callWithTransientRetry(connection, command, {
          isAborted: opts.isAborted,
          signal: opts.signal,
        })
      : await connection.call(command);
    return outcome(response);
  } catch (err) {
    opts.onError(err);
    return false;
  }
}

export function createWorkerId(): string {
  return `ts-${safeHostname()}-${process.pid}-${randomBytes(4).toString('hex')}`;
}

export function createWorkerConnection(opts: WorkerOptions): Connection {
  const nested = opts.connection ?? {};
  return new Connection({
    host: nested.host ?? opts.host,
    port: nested.port ?? opts.port,
    socketPath: nested.socketPath ?? opts.socketPath,
    token: nested.token ?? opts.token,
    tls: nested.tls ?? opts.tls,
    connectTimeoutMs: nested.connectTimeoutMs ?? nested.connectTimeout ?? opts.connectTimeoutMs,
    commandTimeoutMs: nested.commandTimeoutMs ?? nested.commandTimeout ?? opts.commandTimeoutMs,
    maxInFlight: nested.maxInFlight ?? opts.maxInFlight,
    maxWriteQueueBytes: nested.maxWriteQueueBytes ?? opts.maxWriteQueueBytes,
    logger: nested.logger ?? opts.logger,
    onTelemetry: nested.onTelemetry ?? opts.onTelemetry,
  });
}

export { terminalOutcomeWasApplied };
