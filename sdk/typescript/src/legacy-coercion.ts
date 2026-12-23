/** Numeric string and legacy one-shot delay coercion helpers. */

import { describeValue } from './timing.js';

export function numericString(value: unknown): unknown {
  if (typeof value !== 'string') return value;
  const number = Number(value);
  return Number.isNaN(number) ? value : number;
}

export function legacyDelay(value: unknown, name: string, allowInfinity = false): number {
  const delay = numericString(value);
  if (typeof delay !== 'number') {
    throw new TypeError(`${name} must be a number of milliseconds (got ${describeValue(value)})`);
  }
  if (delay !== delay || delay <= 0) return 0;
  if (delay === Infinity && !allowInfinity) {
    throw new RangeError(`${name} must be a finite number of milliseconds (got Infinity)`);
  }
  return delay;
}
