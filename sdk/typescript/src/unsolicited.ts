/**
 * Central dispatcher for unsolicited server frames received on a TCP Connection:
 * - Job stream frames (`stream`, `streamEnd`)
 * - Queue lifecycle event frames (`event`)
 * - Relay live inbox frames (`relayMessage`, `relayLag`)
 */

import type { EventEmitter } from 'node:events';
import { ConnectionClosedError } from './errors.js';
import type { JobStreamChunk, JobStreamEndEvent } from './job-stream.js';

function isJobStreamChunk(value: unknown): value is JobStreamChunk {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const chunk = value as Record<string, unknown>;
  return (
    typeof chunk.seq === 'number' &&
    Number.isSafeInteger(chunk.seq) &&
    chunk.seq >= 1 &&
    typeof chunk.event === 'string' &&
    typeof chunk.timestamp === 'number' &&
    Number.isFinite(chunk.timestamp)
  );
}

function parseJobStreamEndFrame(frame: Record<string, unknown>): JobStreamEndEvent | null {
  if (typeof frame.jobId !== 'string' || typeof frame.state !== 'string') return null;
  return {
    type: 'done',
    jobId: frame.jobId,
    state: frame.state,
    ...(frame.result !== undefined ? { result: frame.result } : {}),
    ...(typeof frame.error === 'string' ? { error: frame.error } : {}),
    ...(frame.truncated === true ? { truncated: true } : {}),
  };
}

function safeEmit(emitter: EventEmitter, event: string, payload: unknown): void {
  for (const listener of emitter.listeners(event)) {
    try {
      listener.call(emitter, payload);
    } catch {
      /* isolate throwing stream/event listeners from socket frame dispatch */
    }
  }
}

/** Validate and route an unsolicited frame without a matching reqId. */
export function dispatchUnsolicitedFrame(emitter: EventEmitter, msg: unknown): void {
  if (typeof msg !== 'object' || msg === null || Array.isArray(msg)) return;
  const frame = msg as Record<string, unknown>;

  if (frame.type === 'stream') {
    if (typeof frame.jobId !== 'string' || !isJobStreamChunk(frame.chunk)) {
      throw new ConnectionClosedError('Invalid job stream frame');
    }
    safeEmit(emitter, 'jobStreamChunk', { jobId: frame.jobId, chunk: frame.chunk });
    return;
  }

  if (frame.type === 'streamEnd') {
    const endEvent = parseJobStreamEndFrame(frame);
    if (!endEvent) {
      throw new ConnectionClosedError('Invalid job stream end frame');
    }
    safeEmit(emitter, 'jobStreamEnd', endEvent);
    return;
  }

  if (frame.type === 'event') {
    if (frame.event && typeof frame.event === 'object' && !Array.isArray(frame.event)) {
      safeEmit(emitter, 'queueEvent', frame.event);
    }
    return;
  }

  if (frame.type === 'relayMessage') {
    safeEmit(emitter, 'relayMessage', frame);
    return;
  }

  if (frame.type === 'relayLag') {
    safeEmit(emitter, 'relayLag', frame);
  }
}
