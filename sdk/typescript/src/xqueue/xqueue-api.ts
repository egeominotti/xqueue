/** XQueue Simple Mode delegation API surface merged onto XQueue.prototype. */

import type { Job } from '../job.js';
import type {
  GetJobStreamOptions,
  JobStreamEvent,
  JobStreamResult,
  StreamJobOptions,
} from '../job-stream.js';
import { legacyDelay } from '../legacy-coercion.js';
import type { JobOptions } from '../types.js';
import type { DlqFilter, DlqStats } from './dlq-rate-limit.js';
import type { CircuitState, TriggerRule } from './types.js';
import type { XQueue } from './xqueue.js';

type Raw = Record<string, unknown>;
type Ctx = XQueue<unknown, unknown>;

export const xqueueApi = {
  async cron(
    this: Ctx,
    id: string,
    pattern: string,
    data?: unknown,
    opts?: { timezone?: string; limit?: number; jobOpts?: JobOptions }
  ): Promise<Raw | null> {
    const upserted = await this.queue.upsertJobScheduler(
      id,
      { pattern, tz: opts?.timezone, limit: opts?.limit },
      { name: id, data, opts: opts?.jobOpts }
    );
    return upserted ?? this.queue.getJobScheduler(id);
  },

  async every(
    this: Ctx,
    id: string,
    intervalMs: number,
    data?: unknown,
    opts?: { limit?: number; jobOpts?: JobOptions }
  ): Promise<Raw | null> {
    const upserted = await this.queue.upsertJobScheduler(
      id,
      { every: intervalMs, limit: opts?.limit },
      { name: id, data, opts: opts?.jobOpts }
    );
    return upserted ?? this.queue.getJobScheduler(id);
  },

  removeCron(this: Ctx, id: string): Promise<void> {
    return this.queue.removeJobScheduler(id);
  },
  listCrons(this: Ctx): Promise<Raw[]> {
    return this.queue.getJobSchedulers();
  },

  cancel(this: Ctx, jobId: string, gracePeriodMs?: number): void {
    const grace = legacyDelay(gracePeriodMs ?? 0, 'XQueue: cancel() gracePeriodMs');
    this.cancellation.cancel(jobId, grace);
  },
  isCancelled(this: Ctx, jobId: string): boolean {
    return this.cancellation.isCancelled(jobId);
  },
  getSignal(this: Ctx, jobId: string): AbortSignal | null {
    return this.cancellation.getSignal(jobId);
  },

  getCircuitState(this: Ctx): CircuitState {
    return this.cb?.currentState ?? 'closed';
  },
  resetCircuit(this: Ctx): void {
    this.cb?.reset();
  },

  trigger(this: Ctx, rule: TriggerRule): Ctx {
    this.triggerMgr.add(rule);
    return this;
  },

  setDefaultTtl(this: Ctx, ttlMs: number): void {
    this.ttlChecker?.setDefaultTtl(ttlMs);
  },
  setNameTtl(this: Ctx, name: string, ttlMs: number): void {
    this.ttlChecker?.setNameTtl(name, ttlMs);
  },

  setDlqConfig(this: Ctx, config: Raw): Promise<void> {
    return this.dlqrl.setDlqConfig(config);
  },
  getDlqConfig(this: Ctx): Promise<Raw> {
    return this.dlqrl.getDlqConfig();
  },
  getDlq(this: Ctx, filter?: DlqFilter): Promise<Raw[]> {
    return this.dlqrl.getDlq(filter);
  },
  getDlqStats(this: Ctx): Promise<DlqStats> {
    return this.dlqrl.getDlqStats();
  },
  retryDlq(this: Ctx, id?: string): Promise<number> {
    return this.dlqrl.retryDlq(id);
  },
  purgeDlq(this: Ctx): Promise<number> {
    return this.dlqrl.purgeDlq();
  },

  setGlobalRateLimit(this: Ctx, max: number, duration?: number, ttl?: number): Promise<void> {
    return this.dlqrl.setGlobalRateLimit(max, duration, ttl);
  },
  removeGlobalRateLimit(this: Ctx): Promise<void> {
    return this.dlqrl.removeGlobalRateLimit();
  },

  on(this: Ctx, event: string, listener: (...args: never[]) => void): Ctx {
    this.worker.on(event, listener as (...args: unknown[]) => void);
    return this;
  },
  once(this: Ctx, event: string, listener: (...args: never[]) => void): Ctx {
    this.worker.once(event, listener as (...args: unknown[]) => void);
    return this;
  },
  off(this: Ctx, event: string, listener: (...args: never[]) => void): Ctx {
    this.worker.off(event, listener as (...args: unknown[]) => void);
    return this;
  },

  pause(this: Ctx): void {
    this.worker.pause();
    void this.queue.pause().catch((err: unknown) => {
      this.emitWorkerError(err);
    });
  },
  resume(this: Ctx): void {
    this.worker.resume();
    void this.queue.resume().catch((err: unknown) => {
      this.emitWorkerError(err);
    });
  },

  async close(this: Ctx, force = false): Promise<void> {
    this.ager?.destroy();
    if (force) {
      this.cb?.destroy();
      this.batchAcc?.destroy(true);
      this.rateGate?.destroy();
      this.cancellation.destroyAll();
    } else {
      this.batchAcc?.startDrain();
    }
    try {
      await this.worker.close(force);
    } finally {
      try {
        if (!force) {
          this.cb?.destroy();
          this.batchAcc?.destroy(false);
          this.rateGate?.destroy();
          this.cancellation.destroyAll();
          await this.triggerMgr.drain();
        }
      } finally {
        this.queue.close();
      }
    }
  },

  isRunning(this: Ctx): boolean {
    return this.worker.isRunning();
  },
  isPaused(this: Ctx): boolean {
    return this.worker.isPaused();
  },
  isClosed(this: Ctx): boolean {
    return this.worker.isClosed();
  },
  getJobStream(this: Ctx, jobId: string, opts?: GetJobStreamOptions): Promise<JobStreamResult> {
    return this.queue.getJobStream(jobId, opts);
  },
  streamJob(this: Ctx, jobId: string, opts?: StreamJobOptions): AsyncIterable<JobStreamEvent> {
    return this.queue.streamJob(jobId, opts);
  },
};

export interface XQueueApi<T = unknown, R = unknown> {
  cron(
    id: string,
    pattern: string,
    data?: T,
    opts?: { timezone?: string; limit?: number; jobOpts?: JobOptions }
  ): Promise<Raw | null>;
  every(
    id: string,
    intervalMs: number,
    data?: T,
    opts?: { limit?: number; jobOpts?: JobOptions }
  ): Promise<Raw | null>;
  removeCron(id: string): Promise<void>;
  listCrons(): Promise<Raw[]>;
  cancel(jobId: string, gracePeriodMs?: number): void;
  isCancelled(jobId: string): boolean;
  getSignal(jobId: string): AbortSignal | null;
  getCircuitState(): CircuitState;
  resetCircuit(): void;
  trigger(rule: TriggerRule<T>): XQueue<T, R>;
  setDefaultTtl(ttlMs: number): void;
  setNameTtl(name: string, ttlMs: number): void;
  setDlqConfig(config: Raw): Promise<void>;
  getDlqConfig(): Promise<Raw>;
  getDlq(filter?: DlqFilter): Promise<Raw[]>;
  getDlqStats(): Promise<DlqStats>;
  retryDlq(id?: string): Promise<number>;
  purgeDlq(): Promise<number>;
  setGlobalRateLimit(max: number, duration?: number, ttl?: number): Promise<void>;
  removeGlobalRateLimit(): Promise<void>;
  on(event: string, listener: (...args: never[]) => void): XQueue<T, R>;
  once(event: string, listener: (...args: never[]) => void): XQueue<T, R>;
  off(event: string, listener: (...args: never[]) => void): XQueue<T, R>;
  pause(): void;
  resume(): void;
  close(force?: boolean): Promise<void>;
  isRunning(): boolean;
  isPaused(): boolean;
  isClosed(): boolean;
  getJob(id: string): Promise<Job<T> | null>;
  getJobStream(jobId: string, opts?: GetJobStreamOptions): Promise<JobStreamResult>;
  streamJob(jobId: string, opts?: StreamJobOptions): AsyncIterable<JobStreamEvent>;
}
