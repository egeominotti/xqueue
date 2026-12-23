/** Shared timer and duration validation re-exports. */

import { safeTimeout } from './timers.js';

export {
  assertDuration,
  assertInteger,
  describeValue,
  type DurationOptions,
  type IntegerOptions,
} from './durations.js';
export { CoalescedTimeoutPool } from './deadline-timer.js';
export {
  clampTimerDelay,
  MAX_TIMER_DELAY_MS,
  safeDeadline,
  safeInterval,
  safeTimeout,
  type SafeTimer,
} from './timers.js';

/** Resolve after `ms` (any validated delay, even beyond the native timer limit). */
export function safeSleep(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    safeTimeout(resolve, ms);
  });
}
