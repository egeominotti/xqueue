/** Connection option and message types. */

import type { Observability } from './observability.js';
import type { SafeTimer } from './timing.js';

export interface TlsConfig {
  ca?: string | Buffer;
  caFile?: string;
  cert?: string | Buffer;
  certFile?: string;
  key?: string | Buffer;
  keyFile?: string;
  passphrase?: string;
  servername?: string;
  rejectUnauthorized?: boolean;
  minVersion?: 'TLSv1.2' | 'TLSv1.3';
}

export type TlsOption = boolean | TlsConfig | undefined;

export interface ConnectionOptions extends Observability {
  host?: string;
  port?: number;
  /** Unix domain socket path; when set, connects via IPC instead of host/port. */
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  /** Connect timeout in ms (default 5000): finite, >= 1. */
  connectTimeoutMs?: number;
  /** Canonical alias for connectTimeoutMs. */
  connectTimeout?: number;
  /** Per-command timeout in ms (default 10000): >= 1, or Infinity for no deadline. */
  commandTimeoutMs?: number;
  /** Canonical alias for commandTimeoutMs. */
  commandTimeout?: number;
  /** Max in-flight commands before backpressure kicks in (0 or below = unbounded). */
  maxInFlight?: number;
  /** Hard cap on buffered outbound socket bytes (default 64 MiB + 4-byte frame header). */
  maxWriteQueueBytes?: number;
}

export type Command = Record<string, unknown> & { cmd: string };
export type Response = Record<string, unknown> & { ok: boolean };

/** Connection surface shared by Connection and ConnectionPool. */
export interface ConnectionLike {
  call<R = Response>(command: Command, timeoutMs?: number): Promise<R>;
  ping(): Promise<boolean>;
  connect(): Promise<void>;
  close(): void;
  readonly isConnected: boolean;
  readonly generation: number;
  on(event: string, listener: (...args: unknown[]) => void): this;
  off?(event: string, listener: (...args: unknown[]) => void): this;
  clone?(): ConnectionLike;
}

/** Either a live ConnectionLike instance or plain connection config fields. */
export type ConnectionInput = ConnectionLike | ConnectionOptions;

export function isConnectionLike(value: unknown): value is ConnectionLike {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as ConnectionLike).call === 'function' &&
    typeof (value as ConnectionLike).close === 'function'
  );
}

export interface Pending {
  resolve: (response: Response) => void;
  reject: (error: Error) => void;
  timer: SafeTimer;
  counted: boolean;
  bpEpoch: number;
}
