/**
 * Queue Job Groups surface: pause/resume, concurrency, rate limits, and counts
 * for FIFO job groups. Merged onto Queue.prototype by queue.ts.
 */

import { compact } from './frame.js';
import { Job } from './job.js';
import type { Queue } from './queue.js';
import type { JobsResponse } from './responses.js';

type Ctx = Queue<unknown>;
type Raw = Record<string, unknown>;

export type GroupStatusName = 'waiting' | 'limited' | 'maxed' | 'paused';

export interface GroupStatusEntry {
  id: string;
  status: GroupStatusName;
}

export interface GroupStatusCountEntry {
  id: string;
  count: number;
}

export interface GroupsCountByStatus {
  limited: number;
  maxed: number;
  paused: number;
  waiting: number;
}

export const groupMethods = {
  async pauseGroup(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'PauseGroup', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.changed ?? response.changed ?? false);
  },

  async resumeGroup(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'ResumeGroup', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.changed ?? response.changed ?? false);
  },

  async isGroupPaused(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'IsGroupPaused', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.paused ?? response.paused ?? false);
  },

  async setGroupConcurrency(this: Ctx, groupId: string, concurrency: number): Promise<void> {
    await this.call({ cmd: 'SetGroupConcurrency', queue: this.name, groupId, concurrency });
  },

  async removeGroupConcurrency(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveGroupConcurrency', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async getGroupConcurrency(this: Ctx, groupId: string): Promise<number | null> {
    const response = await this.call({ cmd: 'GetGroupConcurrency', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    const value = data.concurrency ?? response.concurrency;
    return value === undefined || value === null ? null : Number(value);
  },

  async setGroupRateLimit(
    this: Ctx,
    groupId: string,
    max: number,
    duration: number
  ): Promise<void> {
    await this.call({ cmd: 'SetGroupRateLimit', queue: this.name, groupId, max, duration });
  },

  async removeGroupRateLimit(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveGroupRateLimit', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async getGroupRateLimit(this: Ctx, groupId: string): Promise<Raw | null> {
    const response = await this.call({ cmd: 'GetGroupRateLimit', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    const value = data.limit ?? response.limit;
    return value === undefined || value === null ? null : (value as Raw);
  },

  async getGroupRateLimitTtl(this: Ctx, groupId: string, maxJobs?: number): Promise<number> {
    const response = await this.call(
      compact({ cmd: 'GetGroupRateLimitTtl', queue: this.name, groupId, maxJobs }) as {
        cmd: string;
      }
    );
    const data = (response.data ?? {}) as Raw;
    return Number(data.ttl ?? response.ttl ?? -2);
  },

  async rateLimitGroup(this: Ctx, groupId: string, duration: number): Promise<void> {
    await this.call({ cmd: 'RateLimitGroup', queue: this.name, groupId, duration });
  },

  async getGroupActiveCount(this: Ctx, groupId: string): Promise<number> {
    const response = await this.call({ cmd: 'GetGroupActiveCount', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async getGroupJobsCount(this: Ctx, groupId: string): Promise<number> {
    const response = await this.call({ cmd: 'GetGroupJobsCount', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async getGroupsJobsCount(this: Ctx, maxCount?: number): Promise<number> {
    const response = await this.call(
      compact({ cmd: 'GetGroupsJobsCount', queue: this.name, maxCount }) as { cmd: string }
    );
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async getGroups(this: Ctx, start = 0, end = -1): Promise<GroupStatusEntry[]> {
    const response = await this.call({ cmd: 'GetGroups', queue: this.name, start, end });
    const data = (response.data ?? {}) as Raw;
    return (data.groups ?? response.groups ?? []) as GroupStatusEntry[];
  },

  async getGroupsByStatus(
    this: Ctx,
    status: GroupStatusName,
    start = 0,
    end = -1
  ): Promise<GroupStatusCountEntry[]> {
    const response = await this.call({
      cmd: 'GetGroupsByStatus',
      queue: this.name,
      status,
      start,
      end,
    });
    const data = (response.data ?? {}) as Raw;
    return (data.groups ?? response.groups ?? []) as GroupStatusCountEntry[];
  },

  async getGroupsCount(this: Ctx): Promise<number> {
    const response = await this.call({ cmd: 'GetGroupsCount', queue: this.name });
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async getGroupsCountByStatus(this: Ctx): Promise<GroupsCountByStatus> {
    const response = await this.call({ cmd: 'GetGroupsCountByStatus', queue: this.name });
    const data = (response.data ?? {}) as Raw;
    return (data.counts ?? response.counts ?? {
      limited: 0,
      maxed: 0,
      paused: 0,
      waiting: 0,
    }) as GroupsCountByStatus;
  },

  async getGroupStatus(this: Ctx, groupId: string): Promise<GroupStatusName | null> {
    const response = await this.call({ cmd: 'GetGroupStatus', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    const status = data.status ?? response.status;
    return status === undefined || status === null ? null : (String(status) as GroupStatusName);
  },

  async getGroupJobs<T = unknown>(
    this: Ctx,
    groupId: string,
    start = 0,
    end = -1
  ): Promise<Job<T>[]> {
    const response = await this.call<JobsResponse>({
      cmd: 'GetGroupJobs',
      queue: this.name,
      groupId,
      start,
      end,
    });
    return (response.jobs ?? []).map((raw) => new Job<T>(raw, this.connection));
  },

  async getCountsPerPriorityForGroup(
    this: Ctx,
    groupId: string,
    priorities?: number[]
  ): Promise<Record<string, number>> {
    const response = await this.call(
      compact({
        cmd: 'GetCountsPerPriorityForGroup',
        queue: this.name,
        groupId,
        priorities,
      }) as { cmd: string }
    );
    const data = (response.data ?? {}) as Raw;
    return (data.counts ?? response.counts ?? {}) as Record<string, number>;
  },

  async deleteGroup(this: Ctx, groupId: string): Promise<void> {
    await this.call({ cmd: 'DeleteGroup', queue: this.name, groupId });
  },

  async deleteGroups(this: Ctx): Promise<void> {
    await this.call({ cmd: 'DeleteGroups', queue: this.name });
  },

  async getGroupMeta(this: Ctx, groupId: string): Promise<Raw | null> {
    const response = await this.call({ cmd: 'GetGroupMeta', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    const meta = data.meta ?? response.meta;
    return meta === undefined || meta === null ? null : (meta as Raw);
  },

  async removeGroupMeta(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveGroupMeta', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async removeOrphanedJobs(this: Ctx, count?: number, limit?: number): Promise<number> {
    const response = await this.call(
      compact({ cmd: 'RemoveOrphanedJobs', queue: this.name, count, limit }) as { cmd: string }
    );
    const data = (response.data ?? {}) as Raw;
    return Number(data.removed ?? response.removed ?? 0);
  },

  async repairMaxedGroup(this: Ctx, groupId: string, concurrency?: number): Promise<void> {
    await this.call(
      compact({ cmd: 'RepairMaxedGroup', queue: this.name, groupId, concurrency }) as {
        cmd: string;
      }
    );
  },

  async repairStalledKey(this: Ctx): Promise<void> {
    await this.call({ cmd: 'RepairStalledKey', queue: this.name });
  },
};

export type QueueGroupsApi = typeof groupMethods;
