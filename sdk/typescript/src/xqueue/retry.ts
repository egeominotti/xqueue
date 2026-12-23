/** XQueue Simple Mode advanced in-process retry with backoff strategies. */

import { isUnrecoverableError } from '../errors.js';
import { legacyDelay } from '../legacy-coercion.js';
import { type SafeTimer, safeTimeout } from '../timing.js';
import type { RetryConfig, RetryStrategy } from './types.js';

export const MAX_RETRY_DELAY_MS = Number.MAX_SAFE_INTEGER;
const CUSTOM_RESULT = 'XQueue: the delay returned by retry.customBackoff';

function scaled(base: number, factor: number): number {
  if (base === 0) return 0;
  const delay = base * factor;
  return delay < MAX_RETRY_DELAY_MS ? delay : MAX_RETRY_DELAY_MS;
}

function fibonacciFactor(attempt: number, base: number): number {
  let a = 1;
  let b = 1;
  for (let i = 1; i < attempt && base * b < MAX_RETRY_DELAY_MS; i++) {
    const next = a + b;
    a = b;
    b = next;
  }
  return b;
}

function customDelay(
  customBackoff: NonNullable<RetryConfig['customBackoff']>,
  attempt: number,
  error: Error
): number {
  const delay: unknown = customBackoff(attempt, error);
  try {
    return legacyDelay(delay ?? 0, CUSTOM_RESULT);
  } catch (invalid) {
    (invalid as Error).cause = error;
    throw invalid;
  }
}

export function calculateBackoff(
  strategy: RetryStrategy,
  attempt: number,
  baseDelay: number,
  error: Error,
  config: RetryConfig
): number {
  switch (strategy) {
    case 'fixed':
      return baseDelay;
    case 'exponential':
      return scaled(baseDelay, 2 ** (attempt - 1));
    case 'jitter': {
      const jittered = Math.floor(scaled(baseDelay, 2 ** (attempt - 1)) * (0.5 + Math.random()));
      return jittered < MAX_RETRY_DELAY_MS ? jittered : MAX_RETRY_DELAY_MS;
    }
    case 'fibonacci':
      return baseDelay === 0 ? 0 : scaled(baseDelay, fibonacciFactor(attempt, baseDelay));
    case 'custom':
      if (config.customBackoff) {
        return customDelay(config.customBackoff, attempt, error);
      }
      return baseDelay;
    default:
      return baseDelay;
  }
}

function cancellationError(): Error {
  return new Error('Job cancelled');
}

function waitForRetry<R>(delay: number, next: () => Promise<R>, signal?: AbortSignal): Promise<R> {
  return new Promise<R>((resolve, reject) => {
    if (signal?.aborted) {
      reject(cancellationError());
      return;
    }

    let timer: SafeTimer | null = null;
    const onAbort = () => {
      timer?.clear();
      timer = null;
      signal?.removeEventListener('abort', onAbort);
      reject(cancellationError());
    };
    timer = safeTimeout(() => {
      timer = null;
      signal?.removeEventListener('abort', onAbort);
      if (signal?.aborted) {
        reject(cancellationError());
        return;
      }
      resolve(next());
    }, delay);
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) onAbort();
  });
}

export function executeWithRetry<R>(
  fn: () => Promise<R>,
  config: RetryConfig,
  signal?: AbortSignal
): Promise<R> {
  const maxAttempts = config.maxAttempts ?? 3;
  const strategy = config.strategy ?? 'exponential';
  let baseDelay: number;
  try {
    baseDelay = legacyDelay(config.delay ?? 1000, 'XQueue: retry.delay');
  } catch (invalid) {
    return Promise.reject(invalid);
  }

  const attempt = (n: number): Promise<R> => {
    if (signal?.aborted) return Promise.reject(cancellationError());
    let execution: Promise<R>;
    try {
      execution = fn();
    } catch (error) {
      execution = Promise.reject(error);
    }
    return execution.catch((err: unknown) => {
      const error = err instanceof Error ? err : new Error(String(err));
      if (signal?.aborted) throw cancellationError();
      if (isUnrecoverableError(err)) throw err;
      if (n >= maxAttempts) throw error;
      if (config.retryIf && !config.retryIf(error, n)) throw error;

      const delay = calculateBackoff(strategy, n, baseDelay, error, config);
      return waitForRetry(delay, () => attempt(n + 1), signal);
    });
  };

  return attempt(1);
}
