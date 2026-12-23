/**
 * Error hierarchy for xqueue-client.
 *
 * Explicit string literal `.name` assignments guarantee stable error names
 * across bundlers and realms.
 */

/** Shared cross-entry / cross-realm brand for UnrecoverableError detection. */
export const UNRECOVERABLE_ERROR_BRAND = Symbol.for('xqueue.unrecoverable');

/** Shared cross-entry / cross-realm brand for GroupMaxSizeExceededError detection. */
export const GROUP_MAX_SIZE_ERROR_BRAND = Symbol.for('xqueue.groupMaxSizeExceeded');
const GROUP_MAX_SIZE_MESSAGE = /^Group [\s\S]+ has reached its maximum size of \d+$/;

/** Numeric error codes matching BullMQ v6 error semantics. */
export enum ErrorCode {
  JobNotExist = -1,
  JobLockNotExist = -2,
  JobNotInState = -3,
  JobPendingChildren = -4,
  ParentJobNotExist = -5,
  JobLockMismatch = -6,
  ParentJobCannotBeReplaced = -7,
  JobBelongsToJobScheduler = -8,
  JobHasFailedChildren = -9,
  SchedulerJobIdCollision = -10,
  SchedulerJobSlotsBusy = -11,
}

/** Options accepted by `XQueueError` and its subclasses. */
export interface XQueueErrorOptions extends ErrorOptions {
  code?: ErrorCode;
  relayErrorCode?: number;
}

/** Base error class for xqueue domain, client, and transport errors. */
export class XQueueError extends Error {
  readonly code?: ErrorCode;

  constructor(message?: string, options?: XQueueErrorOptions, code?: ErrorCode) {
    super(message, options);
    this.name = 'XQueueError';
    const resolvedCode = code ?? options?.code;
    if (resolvedCode !== undefined) {
      this.code = resolvedCode;
    }
  }
}

/** Thrown when adding a job would exceed the group's configured `maxSize`. */
export class GroupMaxSizeExceededError extends XQueueError {
  readonly [GROUP_MAX_SIZE_ERROR_BRAND] = true;

  constructor(
    message = 'Group has reached its maximum size',
    options?: XQueueErrorOptions,
    code?: ErrorCode
  ) {
    super(message, options, code);
    this.name = 'GroupMaxSizeExceededError';
  }
}

/** The TCP connection is closed or was lost mid-command. */
export class ConnectionClosedError extends XQueueError {
  constructor(message: string, options?: XQueueErrorOptions) {
    super(message, options);
    this.name = 'ConnectionClosedError';
  }
}

/** No response received for a command within the timeout. */
export class CommandTimeoutError extends XQueueError {
  constructor(message: string, options?: XQueueErrorOptions) {
    super(message, options);
    this.name = 'CommandTimeoutError';
  }
}

/** The server answered ok=false; message carries the server error. */
export class CommandError extends XQueueError {
  readonly relayErrorCode?: number;

  constructor(message: string, options?: XQueueErrorOptions) {
    super(message, options);
    this.name = 'CommandError';
    if (options?.relayErrorCode !== undefined) {
      this.relayErrorCode = options.relayErrorCode;
    }
  }
}

/** A command cannot be encoded within the protocol's wire constraints. */
export class SerializationError extends XQueueError {
  constructor(message: string, options?: XQueueErrorOptions) {
    super(message, options);
    this.name = 'SerializationError';
  }
}

/** Authentication with the server failed. */
export class AuthError extends XQueueError {
  constructor(message: string, options?: XQueueErrorOptions) {
    super(message, options);
    this.name = 'AuthError';
  }
}

/**
 * Throw this error in a processor to skip all retries.
 * The job moves directly to failed/DLQ regardless of the attempts setting.
 */
export class UnrecoverableError extends XQueueError {
  readonly [UNRECOVERABLE_ERROR_BRAND] = true;

  constructor(message?: string, options?: XQueueErrorOptions) {
    super(message, options);
    this.name = 'UnrecoverableError';
  }
}

/**
 * Throw this error in a processor to move the job back to delayed state.
 * The job does not count as failed; it is re-delayed for later processing.
 */
export class DelayedError extends Error {
  constructor(message?: string) {
    super(message);
    this.name = 'DelayedError';
  }
}

/** Marker thrown after a processor rate-limits and wants the job moved back to wait. */
export class RateLimitError extends Error {
  constructor(message = 'Group rate limited') {
    super(message);
    this.name = 'RateLimitError';
  }
}

/**
 * Throw this error in a processor to move an active job back to waiting state
 * without counting it as a failed attempt.
 */
export class WaitingError extends Error {
  constructor(message = 'xqueue:movedToWait') {
    super(message);
    this.name = 'WaitingError';
  }
}

/**
 * Throw this error in a processor after moving an active job to waiting-children
 * (or to keep it parked on pending children) without failing the job.
 */
export class WaitingChildrenError extends Error {
  constructor(message = 'xqueue:movedToWaitingChildren') {
    super(message);
    this.name = 'WaitingChildrenError';
  }
}

/** Recognize an UnrecoverableError across entries, bundles, and realms. */
export function isUnrecoverableError(error: unknown): error is Error {
  if (error instanceof UnrecoverableError) return true;
  if (typeof error !== 'object' || error === null) return false;
  const branded = (error as Record<symbol, unknown>)[UNRECOVERABLE_ERROR_BRAND];
  if (branded !== undefined) return branded === true;
  const isErrorLike =
    error instanceof Error || Object.prototype.toString.call(error) === '[object Error]';
  return isErrorLike && (error as { name?: unknown }).name === 'UnrecoverableError';
}

/** Recognize a GroupMaxSizeExceededError across bundles and realms. */
export function isGroupMaxSizeExceededError(error: unknown): error is GroupMaxSizeExceededError {
  if (error instanceof GroupMaxSizeExceededError) return true;
  if (typeof error !== 'object' || error === null) return false;
  const branded = (error as Record<symbol, unknown>)[GROUP_MAX_SIZE_ERROR_BRAND];
  if (branded !== undefined) return branded === true;
  const isErrorLike =
    error instanceof Error || Object.prototype.toString.call(error) === '[object Error]';
  return isErrorLike && (error as { name?: unknown }).name === 'GroupMaxSizeExceededError';
}

/** Rehydrate a TCP push/flow error response into a typed client error when applicable. */
export function toPushError(message: string): Error {
  return GROUP_MAX_SIZE_MESSAGE.test(message)
    ? new GroupMaxSizeExceededError(message)
    : new CommandError(message);
}

/** Normalize any thrown value into an Error while preserving cross-realm name/message/stack. */
export function normalizeThrownError(error: unknown): Error {
  if (error instanceof Error) return error;
  if (
    typeof error === 'object' &&
    error !== null &&
    (Object.prototype.toString.call(error) === '[object Error]' ||
      typeof (error as { name?: unknown }).name === 'string')
  ) {
    const rec = error as { name?: unknown; message?: unknown; stack?: unknown };
    const wrapped = new Error(typeof rec.message === 'string' ? rec.message : String(error));
    if (typeof rec.name === 'string' && rec.name.length > 0) wrapped.name = rec.name;
    if (typeof rec.stack === 'string') wrapped.stack = rec.stack;
    return wrapped;
  }
  return new Error(String(error));
}
