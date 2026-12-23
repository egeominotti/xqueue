/** Typed server-response shapes for Protocol v3 commands. */

import type { JobRaw } from './job.js';
import type { JobCounts, JobStateName } from './types.js';

interface Ok {
  ok: true;
  reqId?: string;
  [key: string]: unknown;
}

export interface OkResponse extends Ok {
  id?: string;
}

export interface BatchResponse extends Ok {
  ids: string[];
}

export interface JobResponse extends Ok {
  job: JobRaw | null;
}

export interface PulledJobResponse extends Ok {
  job: JobRaw | null;
  token: string | null;
}

export interface PulledJobsResponse extends Ok {
  jobs: JobRaw[];
  tokens: string[];
}

export interface JobsResponse extends Ok {
  jobs: JobRaw[];
}

export interface StateResponse extends Ok {
  id: string;
  state: JobStateName;
}

export interface ResultResponse<R = unknown> extends Ok {
  result: R;
}

export interface WaitJobResponse<R = unknown> extends Ok {
  completed: boolean;
  result?: R;
}

export interface JobCountsResponse extends Ok {
  counts: JobCounts;
}

export interface ProgressResponse extends Ok {
  progress: number;
  message: string | null;
}

export interface PausedResponse extends Ok {
  paused: boolean;
}

export interface CountResponse extends Ok {
  count: number;
  ids?: string[];
}

export interface DataResponse<T = unknown> extends Ok {
  data: T;
}
