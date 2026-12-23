/** Dedicated TCP subscription async iterable for per-job chunk streams. */

import type { ConnectionLike } from './connection-types.js';
import { ConnectionClosedError } from './errors.js';
import {
  type JobStreamChunk,
  type JobStreamEndEvent,
  type JobStreamEvent,
  normalizeAfterSeq,
  normalizeJobId,
  type StreamJobOptions,
} from './job-stream.js';

const UNSUBSCRIBE_TIMEOUT_MS = 1_000;

export interface JobStreamChunkFrame {
  readonly jobId: string;
  readonly chunk: JobStreamChunk;
}

/** Subscribe to a job's chunk stream on a dedicated TCP connection. */
export async function* streamJob(
  connection: ConnectionLike,
  jobId: string,
  opts?: StreamJobOptions
): AsyncGenerator<JobStreamEvent, void, void> {
  const validJobId = normalizeJobId(jobId);
  const afterSeq = normalizeAfterSeq(opts?.afterSeq);
  const signal = opts?.signal;
  if (signal?.aborted) return;
  if (typeof connection.clone !== 'function') {
    throw new Error('streamJob requires a Connection or ConnectionPool');
  }

  const client = connection.clone();
  const buffer: JobStreamEvent[] = [];
  let finished = false;
  let failure: Error | null = null;
  let notify: (() => void) | null = null;
  let lastSeenSeq = afterSeq;
  let subscribed = false;
  let doneReceived = false;

  const wake = () => {
    const fn = notify;
    notify = null;
    fn?.();
  };

  const pushEvent = (event: JobStreamEvent) => {
    if (finished) return;
    if (event.type === 'chunk') {
      if (event.seq <= lastSeenSeq) return;
      lastSeenSeq = event.seq;
      buffer.push(event);
      wake();
      return;
    }
    doneReceived = true;
    finished = true;
    buffer.push(event);
    wake();
  };

  const fail = (err: Error) => {
    if (finished) return;
    finished = true;
    failure = err;
    wake();
  };

  const onChunk = (payload: unknown) => {
    const frame = payload as JobStreamChunkFrame;
    if (frame?.jobId !== validJobId) return;
    pushEvent({ type: 'chunk', ...frame.chunk });
  };
  const onEnd = (payload: unknown) => {
    const end = payload as JobStreamEndEvent;
    if (end?.jobId !== validJobId) return;
    pushEvent(end);
  };
  const onDisconnect = () => {
    if (!finished && !signal?.aborted) {
      fail(new ConnectionClosedError('Job stream connection lost'));
    }
  };
  const onAbort = () => {
    finished = true;
    wake();
    if (!subscribed) client.close();
  };

  client.on('jobStreamChunk', onChunk);
  client.on('jobStreamEnd', onEnd);
  client.on('disconnect', onDisconnect);
  signal?.addEventListener('abort', onAbort, { once: true });

  try {
    try {
      await client.connect();
      if (finished || signal?.aborted) return;
      await client.call({ cmd: 'SubscribeJobStream', id: validJobId, afterSeq: lastSeenSeq });
      subscribed = true;
    } catch (err) {
      if (signal?.aborted) return;
      throw err;
    }

    while (true) {
      if (signal?.aborted) return;
      if (buffer.length > 0) {
        const next = buffer.shift()!;
        yield next;
        if (next.type === 'done') return;
        continue;
      }
      if (failure) throw failure;
      if (finished) return;
      await new Promise<void>((resolve) => {
        notify = resolve;
      });
    }
  } finally {
    signal?.removeEventListener('abort', onAbort);
    client.off?.('jobStreamChunk', onChunk);
    client.off?.('jobStreamEnd', onEnd);
    client.off?.('disconnect', onDisconnect);
    try {
      if (subscribed && !doneReceived && client.isConnected) {
        await client
          .call({ cmd: 'UnsubscribeJobStream', id: validJobId }, UNSUBSCRIBE_TIMEOUT_MS)
          .catch(() => undefined);
      }
    } finally {
      client.close();
    }
  }
}
