/** QueueEvents listener map and broker JobEvent dispatcher. */

import type { EventEmitter } from 'node:events';
import type {
  ActiveEvent,
  AddedEvent,
  BrokerEventType,
  CleanedEvent,
  CompletedEvent,
  DeduplicatedEvent,
  DelayedEvent,
  DrainedEvent,
  DuplicatedEvent,
  FailedEvent,
  GroupsPausedEvent,
  GroupsResumedEvent,
  JobEvent,
  ProgressEvent,
  QueueEventType,
  RemovedEvent,
  RetriedEvent,
  RetriesExhaustedEvent,
  StalledEvent,
  WaitingChildrenEvent,
  WaitingEvent,
} from './queue-events-types.js';

export interface QueueEventsListenerMap<R, P> {
  waiting: (data: WaitingEvent, id?: string) => void;
  added: (data: AddedEvent, id?: string) => void;
  active: (data: ActiveEvent, id?: string) => void;
  completed: (data: CompletedEvent<R>, id?: string) => void;
  failed: (data: FailedEvent, id?: string) => void;
  progress: (data: ProgressEvent<P>, id?: string) => void;
  stalled: (data: StalledEvent, id?: string) => void;
  removed: (data: RemovedEvent, id?: string) => void;
  delayed: (data: DelayedEvent, id?: string) => void;
  duplicated: (data: DuplicatedEvent, id?: string) => void;
  deduplicated: (data: DeduplicatedEvent, id?: string) => void;
  retried: (data: RetriedEvent, id?: string) => void;
  'retries-exhausted': (data: RetriesExhaustedEvent, id?: string) => void;
  'waiting-children': (data: WaitingChildrenEvent, id?: string) => void;
  drained: (data: DrainedEvent, id?: string) => void;
  cleaned: (data: CleanedEvent, id?: string) => void;
  paused: (data: Record<string, never>, id?: string) => void;
  resumed: (data: Record<string, never>, id?: string) => void;
  'groups:paused': (data: GroupsPausedEvent, id?: string) => void;
  'groups:resumed': (data: GroupsResumedEvent, id?: string) => void;
  error: (error: Error, event?: JobEvent) => void;
}

export function mapClientEventTypesToBroker(types: readonly QueueEventType[]): BrokerEventType[] {
  const mapped = new Set<BrokerEventType>();
  for (const type of types) {
    switch (type) {
      case 'waiting':
      case 'added':
        mapped.add('pushed');
        break;
      case 'active':
        mapped.add('pulled');
        break;
      case 'deduplicated':
      case 'debounced':
      case 'duplicated':
        mapped.add('duplicated');
        break;
      case 'retries-exhausted':
      case 'failed':
        mapped.add('failed');
        break;
      default:
        mapped.add(type as BrokerEventType);
    }
  }
  return [...mapped];
}

function emitWithJobScope(
  emitter: EventEmitter,
  eventName: string,
  payload: Record<string, unknown>,
  eventId: string
): void {
  emitter.emit(eventName, payload, eventId);
  const jid = payload.jobId;
  if (typeof jid === 'string' && jid.length > 0) {
    emitter.emit(`${eventName}:${jid}`, payload, eventId);
  }
}

/** Dispatch one broker JobEvent to QueueEvents listeners (including `${event}:${jobId}`). */
export function dispatchQueueEvent(emitter: EventEmitter, event: JobEvent): void {
  const eventId = event.eventId ?? `${event.timestamp}-0`;
  switch (event.eventType) {
    case 'pushed':
      emitWithJobScope(emitter, 'waiting', { jobId: event.jobId }, eventId);
      emitWithJobScope(
        emitter,
        'added',
        { jobId: event.jobId, name: event.name ?? 'default' },
        eventId
      );
      break;
    case 'pulled':
      emitWithJobScope(emitter, 'active', { jobId: event.jobId }, eventId);
      break;
    case 'completed':
      emitWithJobScope(
        emitter,
        'completed',
        { jobId: event.jobId, returnvalue: event.data },
        eventId
      );
      break;
    case 'failed':
      emitWithJobScope(
        emitter,
        'failed',
        {
          jobId: event.jobId,
          failedReason: event.error ?? 'Job failed',
          data: event.data,
          terminal: event.terminal !== false,
        },
        eventId
      );
      if (event.terminal !== false && event.attemptsMade !== undefined) {
        emitWithJobScope(
          emitter,
          'retries-exhausted',
          { jobId: event.jobId, attemptsMade: String(event.attemptsMade) },
          eventId
        );
      }
      if (event.error && emitter.listenerCount('error') > 0) {
        emitter.emit('error', new Error(event.error), event);
      }
      break;
    case 'progress':
      emitWithJobScope(
        emitter,
        'progress',
        { jobId: event.jobId, data: event.progress ?? event.data },
        eventId
      );
      break;
    case 'stalled':
      emitWithJobScope(emitter, 'stalled', { jobId: event.jobId }, eventId);
      break;
    case 'removed':
      emitWithJobScope(
        emitter,
        'removed',
        { jobId: event.jobId, prev: event.prev ?? 'unknown' },
        eventId
      );
      break;
    case 'delayed':
      emitWithJobScope(
        emitter,
        'delayed',
        { jobId: event.jobId, delay: event.delay ?? 0 },
        eventId
      );
      break;
    case 'duplicated':
      emitWithJobScope(emitter, 'duplicated', { jobId: event.jobId }, eventId);
      emitWithJobScope(
        emitter,
        'deduplicated',
        {
          jobId: event.jobId,
          deduplicationId: event.deduplicationId ?? '',
          deduplicatedJobId: event.deduplicatedJobId ?? event.jobId,
        },
        eventId
      );
      break;
    case 'retried':
      emitWithJobScope(
        emitter,
        'retried',
        { jobId: event.jobId, prev: event.prev ?? 'failed' },
        eventId
      );
      break;
    case 'waiting-children':
      emitWithJobScope(emitter, 'waiting-children', { jobId: event.jobId }, eventId);
      break;
    case 'drained':
      emitter.emit('drained', { id: event.jobId }, eventId);
      break;
    case 'cleaned':
      emitter.emit('cleaned', { count: String(event.count ?? 0) }, eventId);
      break;
    case 'paused':
      emitter.emit('paused', {}, eventId);
      break;
    case 'resumed':
      emitter.emit('resumed', {}, eventId);
      break;
    case 'groups:paused':
      emitter.emit('groups:paused', { groupId: event.groupId ?? '' }, eventId);
      break;
    case 'groups:resumed':
      emitter.emit('groups:resumed', { groupId: event.groupId ?? '' }, eventId);
      break;
    case 'custom':
      if (event.customEventName) {
        const payload =
          event.data && typeof event.data === 'object' && !Array.isArray(event.data)
            ? (event.data as Record<string, unknown>)
            : { eventName: event.customEventName };
        emitWithJobScope(emitter, event.customEventName, payload, eventId);
      }
      break;
  }
}
