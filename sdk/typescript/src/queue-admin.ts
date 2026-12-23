/**
 * Queue admin surface: DLQ, stall/DLQ configs, rate limits, schedulers,
 * monitoring, dashboard, and webhooks. Merged onto Queue.prototype by queue.ts.
 */

import { CommandError } from './errors.js';
import { compact, compactDeep } from './frame.js';
import type { Queue } from './queue.js';
import { monitoringMethods } from './queue-monitoring.js';
import { type JobOptions, wireJobOptions } from './types.js';

type Ctx = Queue<unknown>;
type Raw = Record<string, unknown>;

export interface SchedulerOptions {
  pattern?: string;
  every?: number;
  tz?: string;
  timezone?: string;
  immediately?: boolean;
  limit?: number;
  skipMissedOnRestart?: boolean;
  skipIfNoWorker?: boolean;
  preventOverlap?: boolean;
}

export const adminMethods = {
  async getDlq(this: Ctx, count?: number): Promise<Raw[]> {
    const response = await this.call(
      compact({ cmd: 'Dlq', queue: this.name, count }) as {
        cmd: string;
      }
    );
    return (response.jobs ?? response.data ?? []) as Raw[];
  },

  getDlqAsync(this: Ctx, count?: number): Promise<Raw[]> {
    return this.getDlq(count);
  },

  async retryDlq(this: Ctx, jobId?: string): Promise<number> {
    const response = await this.call(
      compact({ cmd: 'RetryDlq', queue: this.name, jobId }) as {
        cmd: string;
      }
    );
    return Number(response.count ?? 0);
  },

  retryDlqAsync(this: Ctx, jobId?: string): Promise<number> {
    return this.retryDlq(jobId);
  },

  async purgeDlq(this: Ctx): Promise<number> {
    const response = await this.call({ cmd: 'PurgeDlq', queue: this.name });
    return Number(response.count ?? 0);
  },

  async setDlqConfig(this: Ctx, config: Raw): Promise<void> {
    await this.call({ cmd: 'SetDlqConfig', queue: this.name, config: compactDeep(config) });
  },

  async getDlqConfig(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'GetDlqConfig', queue: this.name });
    return (response.config ?? response.data ?? {}) as Raw;
  },

  async setStallConfig(this: Ctx, config: Raw): Promise<void> {
    await this.call({ cmd: 'SetStallConfig', queue: this.name, config: compactDeep(config) });
  },

  async getStallConfig(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'GetStallConfig', queue: this.name });
    return (response.config ?? response.data ?? {}) as Raw;
  },

  async setGlobalRateLimit(this: Ctx, max: number, duration?: number, ttl?: number): Promise<void> {
    await this.call(
      compact({ cmd: 'RateLimit', queue: this.name, limit: max, duration, ttl }) as {
        cmd: string;
      }
    );
  },

  async removeGlobalRateLimit(this: Ctx): Promise<void> {
    await this.call({ cmd: 'RateLimitClear', queue: this.name });
  },

  async setGlobalConcurrency(this: Ctx, concurrency: number): Promise<void> {
    await this.call({ cmd: 'SetConcurrency', queue: this.name, limit: concurrency });
  },

  async removeGlobalConcurrency(this: Ctx): Promise<void> {
    await this.call({ cmd: 'ClearConcurrency', queue: this.name });
  },

  async upsertJobScheduler(
    this: Ctx,
    schedulerId: string,
    repeat: SchedulerOptions,
    template: { name?: string; data?: unknown; opts?: JobOptions } = {}
  ): Promise<Raw | null> {
    if (template.opts?.weight !== undefined) {
      throw new RangeError('scheduler template options do not support weight');
    }
    const dedup = template.opts?.deduplication;
    const response = await this.call(
      compact({
        cmd: 'Cron',
        name: schedulerId,
        jobName: template.name ?? schedulerId,
        queue: this.name,
        data: template.data !== undefined ? template.data : {},
        schedule: repeat.pattern,
        repeatEvery: repeat.every,
        priority: template.opts?.priority,
        timezone: repeat.timezone ?? repeat.tz,
        immediately: repeat.immediately,
        maxLimit: repeat.limit,
        uniqueKey: dedup?.id,
        dedup: dedup
          ? compact({ ttl: dedup.ttl, extend: dedup.extend, replace: dedup.replace })
          : undefined,
        skipMissedOnRestart: repeat.skipMissedOnRestart,
        skipIfNoWorker: repeat.skipIfNoWorker,
        preventOverlap: repeat.preventOverlap,
        jobOptions: template.opts ? wireJobOptions(template.opts) : undefined,
      }) as { cmd: string }
    );
    return (response.cron ?? response.data ?? null) as Raw | null;
  },

  async removeJobScheduler(this: Ctx, schedulerId: string): Promise<void> {
    await this.call({ cmd: 'CronDelete', name: schedulerId });
  },

  async getJobScheduler(this: Ctx, schedulerId: string): Promise<Raw | null> {
    try {
      const response = await this.call({ cmd: 'CronGet', name: schedulerId });
      return (response.cron ?? response.data ?? null) as Raw | null;
    } catch (err) {
      if (err instanceof CommandError && /not found/i.test(err.message)) return null;
      throw err;
    }
  },

  async getJobSchedulers(this: Ctx): Promise<Raw[]> {
    const response = await this.call({ cmd: 'CronList' });
    const crons = (response.crons ?? []) as Raw[];
    return crons.filter((cron) => cron.queue === this.name);
  },

  async getJobSchedulersCount(this: Ctx): Promise<number> {
    return (await this.getJobSchedulers()).length;
  },

  addCron(this: Ctx, name: string, schedule: string, data?: unknown, opts?: JobOptions) {
    return this.upsertJobScheduler(name, { pattern: schedule }, { name, data, opts });
  },

  every(this: Ctx, name: string, intervalMs: number, data?: unknown, opts?: JobOptions) {
    return this.upsertJobScheduler(name, { every: intervalMs }, { name, data, opts });
  },

  ...monitoringMethods,
};

export type QueueAdminApi = typeof adminMethods;
