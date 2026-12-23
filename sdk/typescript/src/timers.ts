/**
 * Timers for any delay: wraps native setTimeout/setInterval to handle delays
 * beyond 2^31 - 1 ms cleanly without TimeoutOverflowWarning.
 */

export const MAX_TIMER_DELAY_MS = 2_147_483_647;

export interface SafeTimer {
  clear(): void;
  ref(): SafeTimer;
  unref(): SafeTimer;
}

type NativeHandle = ReturnType<typeof setTimeout>;

interface Refable {
  ref?(): unknown;
  unref?(): unknown;
}

class NativeTimeout implements SafeTimer {
  protected readonly handle: NativeHandle;

  constructor(handle: NativeHandle) {
    this.handle = handle;
  }

  clear(): void {
    clearTimeout(this.handle);
  }

  ref(): SafeTimer {
    (this.handle as unknown as Refable).ref?.();
    return this;
  }

  unref(): SafeTimer {
    (this.handle as unknown as Refable).unref?.();
    return this;
  }
}

class NativeInterval extends NativeTimeout {
  override clear(): void {
    clearInterval(this.handle);
  }
}

const NEVER: SafeTimer = Object.freeze({
  clear(): void {},
  ref: (): SafeTimer => NEVER,
  unref: (): SafeTimer => NEVER,
});

const monotonicNow = (): number => performance.now();
const wallNow = (): number => Date.now();

class ChunkedTimer implements SafeTimer {
  private handle: NativeHandle | undefined;
  private refed = true;
  private done = false;
  private deadline: number;
  private readonly fn: () => void;
  private readonly now: () => number;
  private readonly chunkMs: number;
  private readonly periodMs: number;

  constructor(fn: () => void, deadline: number, now: () => number, chunkMs: number, periodMs = 0) {
    if (typeof fn !== 'function') throw new TypeError('Timer callback must be a function');
    this.fn = fn;
    this.deadline = deadline;
    this.now = now;
    this.chunkMs = chunkMs;
    this.periodMs = periodMs;
    this.arm(now());
  }

  clear(): void {
    this.done = true;
    if (this.handle !== undefined) clearTimeout(this.handle);
    this.handle = undefined;
  }

  ref(): SafeTimer {
    this.refed = true;
    if (this.handle !== undefined) (this.handle as unknown as Refable).ref?.();
    return this;
  }

  unref(): SafeTimer {
    this.refed = false;
    if (this.handle !== undefined) (this.handle as unknown as Refable).unref?.();
    return this;
  }

  private arm(now: number): void {
    const remaining = Math.ceil(this.deadline - now);
    const delay = remaining > this.chunkMs ? this.chunkMs : remaining > 0 ? remaining : 0;
    const handle = setTimeout(this.tick, delay);
    if (!this.refed) (handle as unknown as Refable).unref?.();
    this.handle = handle;
  }

  private readonly tick = (): void => {
    this.handle = undefined;
    if (this.done) return;
    const now = this.now();
    if (this.deadline - now > 0) {
      this.arm(now);
      return;
    }
    if (this.periodMs > 0) {
      this.deadline += this.periodMs;
      if (this.deadline <= now) this.deadline = now + this.periodMs;
      this.arm(now);
    } else {
      this.done = true;
    }
    this.fn();
  };
}

function invalidDelay(what: string, value: unknown): TypeError {
  return new TypeError(`${what} must be a number of milliseconds (got ${String(value)})`);
}

function timerChunk(chunkMs: number): number {
  if (!(chunkMs >= 1 && chunkMs <= MAX_TIMER_DELAY_MS)) {
    throw new RangeError(`Timer chunk must be 1..${MAX_TIMER_DELAY_MS} ms (got ${chunkMs})`);
  }
  return chunkMs;
}

export function safeTimeout(
  fn: () => void,
  delayMs: number,
  chunkMs: number = MAX_TIMER_DELAY_MS
): SafeTimer {
  if (
    typeof delayMs === 'number' &&
    delayMs >= 0 &&
    delayMs <= chunkMs &&
    chunkMs <= MAX_TIMER_DELAY_MS
  ) {
    return new NativeTimeout(setTimeout(fn, delayMs));
  }
  if (typeof delayMs !== 'number' || delayMs !== delayMs) {
    throw invalidDelay('safeTimeout delay', delayMs);
  }
  const limit = timerChunk(chunkMs);
  if (delayMs <= 0) return new NativeTimeout(setTimeout(fn, 0));
  if (delayMs === Infinity) return NEVER;
  return new ChunkedTimer(fn, monotonicNow() + delayMs, monotonicNow, limit);
}

export function safeInterval(
  fn: () => void,
  periodMs: number,
  chunkMs: number = MAX_TIMER_DELAY_MS
): SafeTimer {
  if (
    typeof periodMs === 'number' &&
    periodMs > 0 &&
    periodMs <= chunkMs &&
    chunkMs <= MAX_TIMER_DELAY_MS
  ) {
    return new NativeInterval(setInterval(fn, periodMs));
  }
  if (typeof periodMs !== 'number' || periodMs !== periodMs) {
    throw invalidDelay('safeInterval period', periodMs);
  }
  if (periodMs <= 0) {
    throw new RangeError(`safeInterval period must be greater than 0 ms (got ${periodMs})`);
  }
  const limit = timerChunk(chunkMs);
  if (periodMs === Infinity) return NEVER;
  return new ChunkedTimer(fn, monotonicNow() + periodMs, monotonicNow, limit, periodMs);
}

export function safeDeadline(
  fn: () => void,
  deadlineEpochMs: number,
  chunkMs: number = MAX_TIMER_DELAY_MS
): SafeTimer {
  if (typeof deadlineEpochMs !== 'number' || deadlineEpochMs !== deadlineEpochMs) {
    throw invalidDelay('safeDeadline deadline', deadlineEpochMs);
  }
  const limit = timerChunk(chunkMs);
  if (deadlineEpochMs === Infinity) return NEVER;
  return new ChunkedTimer(fn, deadlineEpochMs, wallNow, limit);
}

export function clampTimerDelay(ms: number): number {
  if (typeof ms !== 'number' || ms !== ms) throw invalidDelay('Timer delay', ms);
  return ms > 0 ? (ms <= MAX_TIMER_DELAY_MS ? ms : MAX_TIMER_DELAY_MS) : 0;
}
