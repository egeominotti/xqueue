/** XQueue Simple Mode type definitions (TCP-only). */

import type { TlsOption } from '../connection.js';
import type { Job } from '../job.js';
import type { KeepJobsPolicy } from '../keep-jobs.js';
import type { JobOptions } from '../types.js';
import type { AdvancedWorkerOptions, Processor } from '../worker-types.js';

export interface XQueueConnection {
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  connectTimeoutMs?: number;
  connectTimeout?: number;
  commandTimeoutMs?: number;
  commandTimeout?: number;
  maxInFlight?: number;
  maxWriteQueueBytes?: number;
}

export type XQueueMiddleware<T = unknown, R = unknown> = (
  job: Job<T>,
  next: () => Promise<R>
) => Promise<R>;

export type RetryStrategy = 'fixed' | 'exponential' | 'jitter' | 'fibonacci' | 'custom';

export interface RetryConfig {
  maxAttempts?: number;
  delay?: number;
  strategy?: RetryStrategy;
  customBackoff?: (attempt: number, error: Error) => number;
  retryIf?: (error: Error, attempt: number) => boolean;
}

export interface CircuitBreakerConfig {
  threshold?: number;
  resetTimeout?: number;
  onOpen?: (failures: number) => void;
  onClose?: () => void;
  onHalfOpen?: () => void;
}

export type CircuitState = 'closed' | 'open' | 'half-open';

export interface TriggerRule<T = unknown> {
  on: string;
  event?: 'completed' | 'failed';
  create: string;
  data: (result: unknown, job: Job<T>) => T;
  opts?: JobOptions;
  condition?: (result: unknown, job: Job<T>) => boolean;
}

export interface PriorityAgingConfig {
  interval?: number;
  minAge?: number;
  boost?: number;
  maxPriority?: number;
  maxScan?: number;
}

export type BatchProcessor<T = unknown, R = unknown> = (jobs: Array<Job<T>>) => Promise<R[]>;

export interface BatchConfig<T = unknown, R = unknown> {
  size: number;
  timeout?: number;
  processor: BatchProcessor<T, R>;
}

export interface JobTtlConfig {
  defaultTtl?: number;
  perName?: Record<string, number>;
}

export interface XQueueDeduplicationConfig {
  ttl?: number;
  extend?: boolean;
  replace?: boolean;
}

export interface XQueueDebounceConfig {
  ttl: number;
}

export interface XQueueDlqConfig {
  autoRetry?: boolean;
  autoRetryInterval?: number;
  maxAutoRetries?: number;
  maxAge?: number | null;
  maxEntries?: number;
}

export interface RateLimiterOptions {
  max: number;
  duration: number;
  groupKey?: string;
}

export interface XQueueOptions<T = unknown, R = unknown> {
  processor?: Processor<T, R>;
  routes?: Record<string, Processor<T, R>>;
  batch?: BatchConfig<T, R>;
  concurrency?: number;
  workerName?: string;
  connection?: XQueueConnection;
  defaultJobOptions?: JobOptions;
  autorun?: boolean;
  heartbeatInterval?: number;
  batchSize?: number;
  pollTimeout?: number;
  minWaitMs?: number;
  minWaiting?: number;
  tags?: readonly string[];
  limiter?: RateLimiterOptions;
  removeOnComplete?: KeepJobsPolicy;
  removeOnFail?: KeepJobsPolicy;
  retry?: RetryConfig;
  circuitBreaker?: CircuitBreakerConfig;
  ttl?: JobTtlConfig;
  priorityAging?: PriorityAgingConfig;
  deduplication?: XQueueDeduplicationConfig;
  debounce?: XQueueDebounceConfig;
  rateLimit?: RateLimiterOptions;
  dlq?: XQueueDlqConfig;
  prefixKey?: string;
  settings?: AdvancedWorkerOptions;
}
