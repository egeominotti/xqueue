/** Native Relay domain types, error codes, and defaults. */

import type { ConnectionOptions } from './connection-types.js';

export enum RelayErrorCode {
  InvalidTopic = -1,
  InvalidPattern = -2,
  NodeNotRegistered = -3,
  DataTooLarge = -4,
  InvalidId = -5,
  IncompatibleLayout = -6,
}

const RELAY_ERROR_LABELS: Record<RelayErrorCode, string> = {
  [RelayErrorCode.InvalidTopic]: 'Invalid relay topic',
  [RelayErrorCode.InvalidPattern]: 'Invalid relay pattern',
  [RelayErrorCode.NodeNotRegistered]: 'Relay node not registered',
  [RelayErrorCode.DataTooLarge]: 'Relay message data exceeds maxMessageSize',
  [RelayErrorCode.InvalidId]: 'Invalid relay identifier',
  [RelayErrorCode.IncompatibleLayout]: 'Incompatible relay storage layout',
};

export class RelayError extends Error {
  readonly code: RelayErrorCode;

  constructor(code: RelayErrorCode, detail?: string) {
    const label = RELAY_ERROR_LABELS[code] ?? 'Relay error';
    super(detail ? `${label} (${code}): ${detail}` : `${label} (${code})`);
    this.name = 'RelayError';
    this.code = code;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export interface RelayMessage<T = unknown> {
  topic: string;
  data: T;
  mid: string;
  ts: number;
  retained: boolean;
}

export type RelayListener<T = unknown> = (message: RelayMessage<T>) => void | Promise<void>;

export interface RelayPublishOpts {
  /** Retention TTL in milliseconds (non-negative safe integer; 0 disables retention). */
  retain?: number;
}

export interface RelayPublishOptions {
  ts: number;
  retainMs: number;
  maxSize: number;
}

export interface RelayPublishResult {
  mid: string;
  nodes: number;
  endpoints: number;
}

export interface RelaySubscription {
  readonly pattern: string;
  unsubscribe(): Promise<void>;
}

export interface RelayNodeInfo {
  name?: string;
  host?: string;
  pid?: number;
  version?: string;
}

export interface RelayNodeState {
  id: string;
  info: RelayNodeInfo;
  registeredAt: number;
  leaseUntil: number;
  lastHeartbeat?: number;
  backlog: number;
  dropped: number;
  subscriptions: number;
}

export interface RelaySubscriptionState {
  nodeId: string;
  endpointId: string;
  pattern: string;
}

export type RelaySubscriptionFilter = { nodeId: string } | { pattern: string };

export interface RelayPatternState {
  pattern: string;
  subscriptions: number;
}

export interface RelayRetainedMessage {
  mid: string;
  ts: number;
  data: string;
}

export interface RelayRetainedState extends RelayRetainedMessage {
  topic: string;
  expiresAt: number;
}

export interface RelayNodeConnection {
  address: string;
  age: number;
  idle: number;
}

export interface RelayCounts {
  nodes: number;
  subscriptions: number;
  patterns: number;
  retained: number;
}

export interface RelayOptions<C = ConnectionOptions> {
  connection?: C;
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  namespace?: string;
  nodeId?: string;
  name?: string;
  leaseDuration?: number;
  heartbeatInterval?: number;
  sweepInterval?: number;
  maxMessageSize?: number;
  inboxMaxLength?: number;
  lagThreshold?: number;
  blockTimeout?: number;
}

export interface ResolvedRelayDefaults {
  namespace: string;
  leaseDuration: number;
  heartbeatInterval: number;
  sweepInterval: number;
  maxMessageSize: number;
  inboxMaxLength: number;
  lagThreshold: number;
  blockTimeout: number;
}

export const DEFAULT_RELAY_NAMESPACE = 'default';
export const DEFAULT_RELAY_LEASE_DURATION_MS = 30_000;
export const DEFAULT_RELAY_MAX_MESSAGE_SIZE = 512 * 1024;
export const DEFAULT_RELAY_INBOX_MAX_LENGTH = 10_000;
export const MAX_RELAY_INBOX_MAX_LENGTH = 2_147_483_647;
export const DEFAULT_RELAY_BLOCK_TIMEOUT_MS = 5_000;

export function resolveRelayDefaults<C = ConnectionOptions>(
  opts?: RelayOptions<C>
): ResolvedRelayDefaults {
  const leaseDuration = opts?.leaseDuration ?? DEFAULT_RELAY_LEASE_DURATION_MS;
  const inboxMaxLength = opts?.inboxMaxLength ?? DEFAULT_RELAY_INBOX_MAX_LENGTH;
  return {
    namespace: opts?.namespace ?? DEFAULT_RELAY_NAMESPACE,
    leaseDuration,
    heartbeatInterval: opts?.heartbeatInterval ?? Math.max(1, Math.floor(leaseDuration / 3)),
    sweepInterval: opts?.sweepInterval ?? leaseDuration,
    maxMessageSize: opts?.maxMessageSize ?? DEFAULT_RELAY_MAX_MESSAGE_SIZE,
    inboxMaxLength,
    lagThreshold: opts?.lagThreshold ?? Math.max(1, Math.floor(inboxMaxLength / 2)),
    blockTimeout: opts?.blockTimeout ?? DEFAULT_RELAY_BLOCK_TIMEOUT_MS,
  };
}

export interface RelayInboxEntry {
  seq: number;
  mid: string;
  topic: string;
  data: string;
  ts: number;
  endpointIds: string[];
}

export interface RelayHeartbeatResult {
  backlog: number;
  dropped: number;
  leaseUntil: number;
}

export interface RelayLagInfo {
  backlog: number;
  dropped: number;
  threshold: number;
}

export interface RelayLocalMessageEvent {
  readonly namespace: string;
  readonly nodeId: string;
  readonly seq: number;
  readonly endpointIds: readonly string[];
  readonly message: RelayMessage<string>;
  readonly backlog: number;
  readonly dropped: number;
  readonly lagging: boolean;
}

export interface RelayStreamCallbacks {
  readonly onMessage: (event: RelayLocalMessageEvent) => void;
  readonly onLag: (info: RelayLagInfo) => void;
  readonly onNodeNotRegistered: () => void;
  readonly onError: (error: Error) => void;
}
