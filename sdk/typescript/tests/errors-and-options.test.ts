import { describe, expect, test } from 'bun:test';
import {
  AuthError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  DelayedError,
  ErrorCode,
  GroupMaxSizeExceededError,
  isGroupMaxSizeExceededError,
  isUnrecoverableError,
  matchRelayTopic,
  RateLimitError,
  RelayError,
  RelayErrorCode,
  SerializationError,
  toPushError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
  XQueueError,
} from '../src/index.js';
import { planBulkThen, planChain } from '../src/flow-plan-legacy.js';
import { planFlows } from '../src/flow-plan.js';
import { clampBatchSize, clampPollTimeout, heartbeatSeconds, waitJobTtl } from '../src/sdk-clamps.js';
import { wireJobOptions } from '../src/types.js';
import { resolveWorkerOptions } from '../src/worker-validation.js';

describe('Error hierarchy', () => {
  test('inheritance, names, codes, and cross-realm brands', () => {
    const base = new XQueueError('base', { code: ErrorCode.JobNotExist });
    expect(base).toBeInstanceOf(Error);
    expect(base).toBeInstanceOf(XQueueError);
    expect(base.name).toBe('XQueueError');
    expect(base.code).toBe(ErrorCode.JobNotExist);

    expect(new AuthError('bad token')).toBeInstanceOf(XQueueError);
    expect(new CommandTimeoutError('timed out')).toBeInstanceOf(XQueueError);
    expect(new ConnectionClosedError('closed')).toBeInstanceOf(XQueueError);
    expect(new SerializationError('bad')).toBeInstanceOf(XQueueError);

    const cmdErr = new CommandError('missing node', { relayErrorCode: RelayErrorCode.NodeNotRegistered });
    expect(cmdErr).toBeInstanceOf(XQueueError);
    expect(cmdErr.relayErrorCode).toBe(RelayErrorCode.NodeNotRegistered);

    const unrec = new UnrecoverableError('fatal');
    expect(unrec).toBeInstanceOf(XQueueError);
    expect(unrec[UNRECOVERABLE_ERROR_BRAND]).toBe(true);
    expect(isUnrecoverableError(unrec)).toBe(true);
    expect(isUnrecoverableError({ [UNRECOVERABLE_ERROR_BRAND]: true })).toBe(true);
    expect(isUnrecoverableError(new Error('normal'))).toBe(false);

    expect(new DelayedError().name).toBe('DelayedError');
    expect(new WaitingError().name).toBe('WaitingError');
    expect(new WaitingChildrenError().name).toBe('WaitingChildrenError');
    expect(new RateLimitError().name).toBe('RateLimitError');

    const grpErr = toPushError('Group g1 has reached its maximum size of 10');
    expect(grpErr).toBeInstanceOf(GroupMaxSizeExceededError);
    expect(isGroupMaxSizeExceededError(grpErr)).toBe(true);

    const relayErr = new RelayError(RelayErrorCode.InvalidTopic, 'bad');
    expect(relayErr.code).toBe(RelayErrorCode.InvalidTopic);
    expect(relayErr.name).toBe('RelayError');
  });
});

describe('SDK clamps and option validation', () => {
  test('clamps WaitJob TTL, PULLB batchSize, pollTimeout, and heartbeat', () => {
    expect(waitJobTtl(undefined)).toBe(30_000);
    expect(waitJobTtl(null)).toBe(0);
    expect(waitJobTtl(700_000)).toBe(600_000);
    expect(waitJobTtl(-5)).toBe(0);

    expect(clampBatchSize(5000)).toBe(1000);
    expect(clampBatchSize(0)).toBe(1);
    expect(clampBatchSize(Number.NaN)).toBe(10);

    expect(clampPollTimeout(60_000)).toBe(30_000);
    expect(clampPollTimeout(-1)).toBe(0);

    expect(heartbeatSeconds(0)).toBe(0);
    expect(heartbeatSeconds(-5)).toBe(0);
    expect(heartbeatSeconds(0.32)).toBeCloseTo(0.32);
  });

  test('resolves WorkerOptions canonical and legacy aliases', () => {
    const resolved = resolveWorkerOptions({
      name: '  worker-alpha  ',
      concurrency: 2,
      batchSize: 5000,
      pollTimeout: 300,
      lockDuration: 120,
      heartbeatInterval: 320,
      minWaitMs: 250,
      minWaiting: 3,
      tags: ['gpu:h100', 'gpu:h100', 'region:eu'],
      removeOnComplete: { count: 2 },
      removeOnFail: 0,
      settings: { backoffStrategy: () => 150 },
    });
    expect(resolved.name).toBe('worker-alpha');
    expect(resolved.batchSize).toBe(1000);
    expect(resolved.pollTimeoutMs).toBe(300);
    expect(resolved.lockTtlMs).toBe(120);
    expect(resolved.heartbeatIntervalS).toBeCloseTo(0.32);
    expect(resolved.minWaitMs).toBe(250);
    expect(resolved.minWaiting).toBe(3);
    expect(resolved.tags).toEqual(['gpu:h100', 'region:eu']);
    expect(resolved.removeOnComplete).toEqual({ count: 2 });
    expect(resolved.removeOnFail).toBe(0);
    expect(typeof resolved.backoffStrategy).toBe('function');

    expect(() => resolveWorkerOptions({ name: '   ' })).toThrow(RangeError);
    expect(() => resolveWorkerOptions({ name: 'bad\0name' })).toThrow(RangeError);
  });

  test('wireJobOptions maps fields and validates jitter/weight/KeepJobs', () => {
    const mapped = wireJobOptions({
      attempts: 4,
      jobId: 'custom-1',
      weight: 500,
      backoff: { type: 'fixed', delay: 200, jitter: 0 },
      removeOnComplete: { age: 10, count: 5, limit: 100 },
    });
    expect(mapped.maxAttempts).toBe(4);
    expect(mapped.jobId).toBe('custom-1');
    expect(mapped.weight).toBe(500);
    expect(mapped.backoff).toEqual({ type: 'fixed', delay: 200, jitter: 0 });
    expect(mapped.removeOnComplete).toEqual({ age: 10, count: 5, limit: 100 });

    // Default weight 1 omitted on wire
    expect(wireJobOptions({ weight: 1 }).weight).toBeUndefined();
    expect(() => wireJobOptions({ weight: 0 })).toThrow(RangeError);
    expect(() => wireJobOptions({ backoff: { type: 'fixed', jitter: 1.5 } })).toThrow(RangeError);
    expect(() => wireJobOptions({ backoff: { type: 'fixed', jitter: -0.1 } })).toThrow(RangeError);
  });
});

describe('Flow planners and Relay topic matcher', () => {
  test('planFlows maps jobId to customId and validates topology invariants', () => {
    const plan = planFlows([
      {
        name: 'parent',
        queueName: 'q',
        data: { x: 1 },
        opts: { jobId: 'p1' },
        children: [{ name: 'child', queueName: 'q', data: { y: 2 }, opts: { jobId: 'c1' } }],
      },
    ]);
    expect(plan.jobs.length).toBe(2);
    const parentJob = plan.jobs.find((j) => j.id === 'p1')!;
    const childJob = plan.jobs.find((j) => j.id === 'c1')!;
    expect(parentJob.input.customId).toBe('p1');
    expect(parentJob.input.jobId).toBeUndefined();
    expect(parentJob.input.childrenIds).toEqual(['c1']);
    expect(parentJob.input.dependsOn).toEqual(['c1']);
    expect(childJob.input.parentId).toBe('p1');

    expect(() =>
      planFlows([{ name: 'p', queueName: 'q', data: { __reserved: 1 } }])
    ).toThrow(/reserved/);
    expect(() =>
      planFlows([{ name: 'p', queueName: 'q', opts: { repeat: { every: 1000 } } }])
    ).toThrow(/repeat/);
  });

  test('planChain and planBulkThen build deterministic DAGs', () => {
    const chain = planChain([
      { name: 's1', queueName: 'q', opts: { jobId: 'a' } },
      { name: 's2', queueName: 'q', opts: { jobId: 'b' } },
    ]);
    expect(chain.ids).toEqual(['a', 'b']);
    expect(chain.jobs[1].input.dependsOn).toEqual(['a']);

    const fanIn = planBulkThen(
      [
        { name: 'p1', queueName: 'q', opts: { jobId: 'x1' } },
        { name: 'p2', queueName: 'q', opts: { jobId: 'x2' } },
      ],
      { name: 'final', queueName: 'q', opts: { jobId: 'fin' } }
    );
    expect(fanIn.parallelIds).toEqual(['x1', 'x2']);
    expect(fanIn.finalId).toBe('fin');
    expect(fanIn.jobs[2].input.dependsOn).toEqual(['x1', 'x2']);
  });

  test('matchRelayTopic handles concrete, single-segment *, and trailing > wildcards', () => {
    expect(matchRelayTopic('orders.created', 'orders.created')).toBe(true);
    expect(matchRelayTopic('orders.*', 'orders.created')).toBe(true);
    expect(matchRelayTopic('orders.*', 'orders.us.created')).toBe(false);
    expect(matchRelayTopic('orders.>', 'orders.created')).toBe(true);
    expect(matchRelayTopic('orders.>', 'orders.us.created')).toBe(true);
    expect(matchRelayTopic('orders.>', 'orders')).toBe(false);
  });
});
