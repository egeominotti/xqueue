/** Boundary validation for durations (milliseconds) and safe integers. */

export interface DurationOptions {
  min?: number;
  max?: number;
  allowInfinity?: boolean;
  integer?: boolean;
}

export interface IntegerOptions {
  min?: number;
  max?: number;
  allowInfinity?: boolean;
  unit?: string;
}

export function assertDuration(value: unknown, name: string, opts: DurationOptions = {}): number {
  if (typeof value !== 'number') {
    throw new TypeError(`${name} must be ${expected(opts)} (got ${describeValue(value)})`);
  }
  if (value === Infinity && opts.allowInfinity) return value;
  const min = opts.min ?? 0;
  const max = opts.max ?? Infinity;
  if (
    !Number.isFinite(value) ||
    value < min ||
    value > max ||
    (opts.integer === true && !Number.isInteger(value))
  ) {
    throw new RangeError(`${name} must be ${expected(opts)} (got ${describeValue(value)})`);
  }
  return value;
}

export function assertInteger(value: unknown, name: string, opts: IntegerOptions = {}): number {
  if (typeof value !== 'number') {
    throw new TypeError(`${name} must be ${expectedInteger(opts)} (got ${describeValue(value)})`);
  }
  if (value === Infinity && opts.allowInfinity) return value;
  if (
    !Number.isSafeInteger(value) ||
    (opts.min !== undefined && value < opts.min) ||
    (opts.max !== undefined && value > opts.max)
  ) {
    const unsafe = Number.isInteger(value) && !Number.isSafeInteger(value);
    const shown = `${describeValue(value)}${unsafe ? ', not a safe integer' : ''}`;
    throw new RangeError(`${name} must be ${expectedInteger(opts)} (got ${shown})`);
  }
  return value;
}

function range(min: number, max: number | undefined): string {
  return max === undefined || max === Infinity ? `>= ${min}` : `between ${min} and ${max}`;
}

function expected(opts: DurationOptions): string {
  const kind = opts.integer === true ? 'a whole number' : 'a finite number';
  const infinity = opts.allowInfinity === true ? ' or Infinity' : '';
  return `${kind} of milliseconds ${range(opts.min ?? 0, opts.max)}${infinity}`;
}

function expectedInteger(opts: IntegerOptions): string {
  const { min, max } = opts;
  const bound =
    min !== undefined && max !== undefined
      ? ` between ${min} and ${max}`
      : min !== undefined
        ? ` >= ${min}`
        : max !== undefined
          ? ` <= ${max}`
          : '';
  const unit = opts.unit === undefined ? '' : ` of ${opts.unit}`;
  return `a whole number${unit}${bound}${opts.allowInfinity === true ? ' or Infinity' : ''}`;
}

export function describeValue(value: unknown): string {
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'bigint') return `${value}n`;
  if (typeof value === 'number' && Object.is(value, -0)) return '-0';
  if (typeof value === 'function') return 'a function';
  if (value === null || typeof value !== 'object') return String(value);
  return Array.isArray(value) ? 'an array' : 'an object';
}
