/** QueueEvents types and broker JobEvent wire shapes. */

import type { ConnectionOptions } from './connection-types.js';

export type BrokerEventType =
  | 'pushed'
  | 'pulled'
  | 'completed'
  | 'failed'
  | 'progress'
  | 'stalled'
  | 'removed'
  | 'delayed'
  | 'duplicated'
  | 'retried'
  | 'waiting-children'
  | 'drained'
  | 'paused'
  | 'resumed'
  | 'groups:paused'
  | 'groups:resumed'
  | 'cleaned'
  | 'custom';

export interface JobEvent {
  eventType: BrokerEventType | string;
  queue: string;
  jobId: string;
  timestamp: number;
  eventId?: string;
  name?: string;
  data?: unknown;
  error?: string;
  progress?: number;
  groupId?: string;
  prev?: string;
  delay?: number;
  count?: number;
  terminal?: boolean;
  attemptsMade?: number;
  deduplicationId?: string;
  deduplicatedJobId?: string;
  customEventName?: string;
}

export type QueueEventType =
  | 'waiting'
  | 'added'
  | 'active'
  | 'completed'
  | 'failed'
  | 'progress'
  | 'stalled'
  | 'removed'
  | 'delayed'
  | 'duplicated'
  | 'deduplicated'
  | 'debounced'
  | 'retried'
  | 'retries-exhausted'
  | 'waiting-children'
  | 'drained'
  | 'cleaned'
  | 'paused'
  | 'resumed'
  | 'groups:paused'
  | 'groups:resumed'
  | 'custom';

export interface QueueEventsOptions {
  connection?: ConnectionOptions;
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  prefix?: string;
  prefixKey?: string;
  autorun?: boolean;
  eventTypes?: readonly QueueEventType[];
  lastEventId?: string;
}

export interface AddedEvent {
  jobId: string;
  name: string;
}

export interface CleanedEvent {
  count: string;
}

export interface DeduplicatedEvent {
  jobId: string;
  deduplicationId: string;
  deduplicatedJobId: string;
}

export interface RetriesExhaustedEvent {
  jobId: string;
  attemptsMade: string;
}

export interface WaitingEvent {
  jobId: string;
}

export interface ActiveEvent {
  jobId: string;
}

export interface CompletedEvent<R = unknown> {
  jobId: string;
  returnvalue: R;
}

export interface FailedEvent {
  jobId: string;
  failedReason: string;
  data?: unknown;
  terminal?: boolean;
}

export interface ProgressEvent<P = unknown> {
  jobId: string;
  data: P;
}

export interface StalledEvent {
  jobId: string;
}

export interface RemovedEvent {
  jobId: string;
  prev: string;
}

export interface DelayedEvent {
  jobId: string;
  delay: number;
}

export interface DuplicatedEvent {
  jobId: string;
}

export interface RetriedEvent {
  jobId: string;
  prev: string;
}

export interface WaitingChildrenEvent {
  jobId: string;
}

export interface DrainedEvent {
  id: string;
}

export interface GroupsPausedEvent {
  groupId: string;
}

export interface GroupsResumedEvent {
  groupId: string;
}
