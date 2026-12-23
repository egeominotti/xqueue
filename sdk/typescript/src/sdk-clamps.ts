/** Protocol option clamps applied at the SDK boundary. */

import { numericString } from './legacy-coercion.js';
import { describeValue } from './timing.js';
import { MAX_POLL_TIMEOUT_MS } from './worker-types.js';

/** The broker rejects a PULLB count above 1000. */
const MAX_BATCH_SIZE = 1000;
/** The broker holds a WaitJob for at most 600000 ms. */
const MAX_WAIT_JOB_MS = 600_000;

const DEFAULT_BATCH_SIZE = 10;
const DEFAULT_POLL_TIMEOUT_MS = 5000;
const DEFAULT_WAIT_JOB_MS = 30_000;

/** Heartbeat interval in seconds: finite number > 0, else 0 (disabled). */
export function heartbeatSeconds(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : 0;
}

/** PULLB batch size: clamped to [1, 1000]; non-finite or non-number uses 10. */
export function clampBatchSize(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) return DEFAULT_BATCH_SIZE;
  return Math.min(Math.max(1, value), MAX_BATCH_SIZE);
}

/** PULLB long-poll timeout: clamped to [0, 30000]; NaN uses default 5000. */
export function clampPollTimeout(value: unknown, name = 'Worker: pollTimeoutMs'): number {
  const timeout = requireNumber(numericString(value), name, 'a number', value);
  if (Number.isNaN(timeout)) return DEFAULT_POLL_TIMEOUT_MS;
  return Math.min(Math.max(0, timeout), MAX_POLL_TIMEOUT_MS);
}

/** Single WaitJob hold timeout clamped to [0, 600000]. */
export function waitJobTtl(ttlMs: number | null | undefined): number {
  if (ttlMs === undefined) return DEFAULT_WAIT_JOB_MS;
  if (ttlMs === null) return 0;
  const name = 'Queue: waitForJob() ttlMs';
  const ttl = requireNumber(numericString(ttlMs), name, 'a number of milliseconds', ttlMs);
  if (Number.isNaN(ttl)) return DEFAULT_WAIT_JOB_MS;
  return Math.min(Math.max(ttl, 0), MAX_WAIT_JOB_MS);
}

export function requireNumber(
  value: unknown,
  name: string,
  expected: string,
  shown: unknown = value
): number {
  if (typeof value === 'number') return value;
  throw new TypeError(`${name} must be ${expected} (got ${describeValue(shown)})`);
}
