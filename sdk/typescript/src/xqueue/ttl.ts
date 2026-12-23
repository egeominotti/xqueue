/** XQueue Simple Mode job TTL checker. Resolution: perName -> defaultTtl -> 0. */

import type { JobTtlConfig } from './types.js';

export class TtlChecker {
  private readonly config: JobTtlConfig;

  constructor(config: JobTtlConfig) {
    this.config = {
      defaultTtl: config.defaultTtl,
      perName: config.perName
        ? Object.assign(Object.create(null) as Record<string, number>, config.perName)
        : undefined,
    };
  }

  getTtl(jobName: string): number {
    return this.config.perName?.[jobName] ?? this.config.defaultTtl ?? 0;
  }

  isExpired(jobName: string, jobTimestamp: number): boolean {
    const ttl = this.getTtl(jobName);
    if (ttl <= 0) return false;
    return Date.now() - jobTimestamp > ttl;
  }

  setDefaultTtl(ttlMs: number): void {
    this.config.defaultTtl = ttlMs;
  }

  setNameTtl(jobName: string, ttlMs: number): void {
    this.config.perName ??= Object.create(null) as Record<string, number>;
    this.config.perName[jobName] = ttlMs;
  }
}
