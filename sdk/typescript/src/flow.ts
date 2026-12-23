/** FlowProducer: atomic parent/children trees, chains, and fan-in flows. */

import { Connection } from './connection.js';
import {
  type ConnectionLike,
  type ConnectionOptions,
  isConnectionLike,
} from './connection-types.js';
import { CommandError } from './errors.js';
import { commitFlow } from './flow-commit.js';
import { type PlannedFlowNode, planFlows } from './flow-plan.js';
import { planBulkThen, planChain } from './flow-plan-legacy.js';
import type {
  FlowJob,
  FlowOptions,
  FlowProducerOptions,
  FlowStep,
  GetFlowOptions,
  JobNode,
} from './flow-types.js';
import { Job } from './job.js';
import type { JobResponse } from './responses.js';

function normalizeFlowLimit(value: number | undefined): number | undefined {
  if (value === undefined || value === Number.POSITIVE_INFINITY) return undefined;
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return 0;
  return Math.floor(value);
}

function resolveFlowConnection(opts: FlowProducerOptions): { conn: ConnectionLike; owned: boolean } {
  if (isConnectionLike(opts.connection)) {
    return { conn: opts.connection, owned: false };
  }
  const nested = (opts.connection ?? {}) as ConnectionOptions;
  return {
    conn: new Connection({
      host: nested.host ?? opts.host,
      port: nested.port ?? opts.port,
      socketPath: nested.socketPath ?? opts.socketPath,
      token: nested.token ?? opts.token,
      tls: nested.tls ?? opts.tls,
      connectTimeoutMs: nested.connectTimeoutMs ?? nested.connectTimeout ?? opts.connectTimeoutMs,
      commandTimeoutMs: nested.commandTimeoutMs ?? nested.commandTimeout ?? opts.commandTimeoutMs,
      maxInFlight: nested.maxInFlight ?? opts.maxInFlight,
      maxWriteQueueBytes: nested.maxWriteQueueBytes ?? opts.maxWriteQueueBytes,
      logger: nested.logger ?? opts.logger,
      onTelemetry: nested.onTelemetry ?? opts.onTelemetry,
    }),
    owned: true,
  };
}

export class FlowProducer {
  readonly connection: ConnectionLike;
  private readonly ownsConnection: boolean;

  constructor(opts: FlowProducerOptions = {}) {
    const { conn, owned } = resolveFlowConnection(opts);
    this.connection = conn;
    this.ownsConnection = owned;
  }

  async add<T = unknown>(flow: FlowJob<T>, options?: FlowOptions): Promise<JobNode<T>> {
    const plan = planFlows([flow], options);
    const snapshots = await commitFlow(this.connection, plan.jobs);
    return this.buildNode(plan.roots[0], snapshots);
  }

  async addBulk<T = unknown>(flows: FlowJob<T>[]): Promise<JobNode<T>[]> {
    const plan = planFlows(flows);
    const snapshots = await commitFlow(this.connection, plan.jobs);
    return plan.roots.map((root) => this.buildNode(root, snapshots));
  }

  getFlow<T = unknown>(opts: GetFlowOptions): Promise<JobNode<T> | null> {
    const depth = normalizeFlowLimit(opts.depth) ?? Number.POSITIVE_INFINITY;
    const maxChildren = normalizeFlowLimit(opts.maxChildren);
    return this.fetchNode<T>(opts.id, depth, maxChildren, new Set(), opts.queueName);
  }

  async addChain<T = unknown>(steps: FlowStep<T>[]): Promise<{ jobIds: string[] }> {
    if (steps.length === 0) return { jobIds: [] };
    const plan = planChain(steps);
    await commitFlow(this.connection, plan.jobs);
    return { jobIds: plan.ids };
  }

  async addBulkThen<T = unknown>(
    parallel: FlowStep<T>[],
    final: FlowStep<T>
  ): Promise<{ parallelIds: string[]; finalId: string }> {
    const plan = planBulkThen(parallel, final);
    await commitFlow(this.connection, plan.jobs);
    return { parallelIds: plan.parallelIds, finalId: plan.finalId };
  }

  close(): void {
    if (this.ownsConnection) this.connection.close();
  }

  async disconnect(): Promise<void> {
    this.close();
  }

  private buildNode<T>(
    node: PlannedFlowNode<T>,
    snapshots: ReadonlyMap<string, Record<string, unknown>>
  ): JobNode<T> {
    const snapshot = snapshots.get(node.id);
    if (!snapshot) throw new Error(`Committed flow snapshot missing for ${node.id}`);
    const children = node.children?.map((child) => this.buildNode(child, snapshots));
    return {
      job: new Job<T>(snapshot, this.connection),
      children: children && children.length > 0 ? children : undefined,
    };
  }

  private async fetchNode<T>(
    id: string,
    depth: number,
    maxChildren: number | undefined,
    visited: Set<string>,
    expectedQueue?: string
  ): Promise<JobNode<T> | null> {
    if (visited.has(id)) return null;
    visited.add(id);
    try {
      let response: JobResponse;
      try {
        response = await this.connection.call<JobResponse>({ cmd: 'GetJob', id });
      } catch (err) {
        if (err instanceof CommandError && /not found/i.test(err.message)) return null;
        throw err;
      }
      const raw = response.job;
      if (!raw) return null;
      const job = new Job<T>(raw, this.connection);
      if (expectedQueue !== undefined && job.queue !== expectedQueue) return null;
      if (!(depth > 0) || maxChildren === 0 || job.childrenIds.length === 0) return { job };

      const limit = maxChildren ?? job.childrenIds.length;
      const children: JobNode<T>[] = [];
      for (const childId of job.childrenIds.slice(0, limit)) {
        const child = await this.fetchNode<T>(childId, depth - 1, maxChildren, visited);
        if (child) children.push(child);
      }
      return { job, children: children.length > 0 ? children : undefined };
    } finally {
      visited.delete(id);
    }
  }
}
