/** XQueue Simple Mode constructor boundary option validation. */

import { resolveKeepJobsOption } from '../keep-jobs.js';
import { legacyDelay, numericString } from '../legacy-coercion.js';
import { clampPollTimeout } from '../sdk-clamps.js';
import { assertDuration, describeValue } from '../timing.js';
import type { WorkerOptions } from '../worker-types.js';
import { resolveWorkerSettings } from '../worker-validation.js';
import type { XQueueOptions } from './types.js';

type Fields = Readonly<Record<string, unknown>>;

export function validateXQueueOptions<T, R>(options: XQueueOptions<T, R>): void {
  if (options.retry) delay(options.retry as Fields, 'retry.delay');
  if (options.circuitBreaker)
    delay(options.circuitBreaker as Fields, 'circuitBreaker.resetTimeout');
  if (options.batch) delay(options.batch as unknown as Fields, 'batch.timeout');
  if (options.priorityAging) validatePriorityAging(options.priorityAging as Fields);
  if (options.rateLimit) validateRateLimit(options.rateLimit as unknown as Fields, 'rateLimit');
  else if (options.limiter) validateRateLimit(options.limiter as unknown as Fields, 'limiter');
  const poll = (options as Fields).pollTimeout;
  if (poll !== undefined && poll !== null) clampPollTimeout(poll, 'Worker: pollTimeout');
  resolveKeepJobsOption(options.removeOnComplete, 'removeOnComplete', 'XQueue: ');
  resolveKeepJobsOption(options.removeOnFail, 'removeOnFail', 'XQueue: ');
  resolveWorkerSettings(options.settings, 'XQueue: ');
}

export function buildXQueueWorkerOptions<T, R>(opts: XQueueOptions<T, R>): WorkerOptions {
  return {
    connection: opts.connection,
    concurrency: opts.concurrency,
    name: opts.workerName,
    autorun: opts.autorun,
    heartbeatInterval: opts.heartbeatInterval,
    batchSize: opts.batchSize,
    pollTimeoutMs: opts.pollTimeout,
    minWaitMs: opts.minWaitMs,
    minWaiting: opts.minWaiting,
    tags: opts.tags,
    removeOnComplete: opts.removeOnComplete,
    removeOnFail: opts.removeOnFail,
    settings: opts.settings,
  };
}

function delay(fields: Fields, option: string): void {
  const value = fields[field(option)];
  if (value === undefined || value === null) return;
  legacyDelay(value, `XQueue: ${option}`, option === 'circuitBreaker.resetTimeout');
}

function validatePriorityAging(aging: Fields): void {
  const interval = aging.interval;
  if (interval !== undefined && interval !== null) {
    assertDuration(numericString(interval), 'XQueue: priorityAging.interval', { min: 1 });
  }
  const boost = aging.boost;
  if (boost !== undefined && boost !== null && typeof boost !== 'number') {
    fail(boost, 'priorityAging.boost', 'a number', TypeError);
  }
  if (numericString(aging.maxScan) === Infinity) {
    fail(aging.maxScan, 'priorityAging.maxScan', 'a finite number of jobs', RangeError);
  }
}

function validateRateLimit(limiter: Fields, option: 'rateLimit' | 'limiter'): void {
  const max = numericString(limiter.max);
  if (!(typeof max === 'number' && max > 0)) {
    const ErrorType = typeof max === 'number' ? RangeError : TypeError;
    fail(limiter.max, `${option}.max`, 'a number of job starts > 0', ErrorType);
  }
  if (numericString(limiter.duration) === Infinity) {
    fail(limiter.duration, `${option}.duration`, 'a finite number of milliseconds', RangeError);
  }
}

function fail(
  value: unknown,
  option: string,
  expected: string,
  ErrorType: ErrorConstructor
): never {
  throw new ErrorType(`XQueue: ${option} must be ${expected} (got ${describeValue(value)})`);
}

function field(option: string): string {
  return option.slice(option.indexOf('.') + 1);
}
