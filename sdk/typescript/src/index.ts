/**
 * xqueue-client: zero-dependency cross-runtime TypeScript SDK for xqueue (TCP Protocol v3).
 * Works on Node.js >= 20, Bun, Deno >= 2, and Cloudflare Workers.
 */

export { XQueue } from './xqueue/xqueue.js';
export type { DlqFilter, DlqStats } from './xqueue/dlq-rate-limit.js';
export type {
  BatchConfig,
  BatchProcessor,
  CircuitBreakerConfig,
  CircuitState,
  JobTtlConfig,
  PriorityAgingConfig,
  RateLimiterOptions,
  RetryConfig,
  RetryStrategy,
  TriggerRule,
  XQueueConnection,
  XQueueDebounceConfig,
  XQueueDeduplicationConfig,
  XQueueDlqConfig,
  XQueueMiddleware,
  XQueueOptions,
} from './xqueue/types.js';
export { BrokerAdmin } from './admin.js';
export type {
  AddCronDedup,
  AddCronInput,
  AddCronJobOptions,
  AddWebhookInput,
  BrokerAdminConnectionConfig,
  BrokerAdminOptions,
  BrokerMetrics,
  BrokerQueueMetrics,
  BrokerStats,
  CronInfo,
  DashboardDlqPreview,
  DashboardJobSummary,
  DashboardOverview,
  DashboardQueueDetail,
  DashboardQueuesSnapshot,
  DashboardQueueSummary,
  HelloInfo,
  JobLogsResult,
  JobProgress,
  JobSnapshot,
  QueueLimitsInfo,
  StorageStatus,
  WebhookCreated,
  WebhookEventName,
  WebhookInfo,
  WebhooksListResult,
  WebhookStats,
  WorkerInfo,
  WorkersListResult,
  WorkersStats,
} from './admin-types.js';
export type {
  Command,
  ConnectionInput,
  ConnectionLike,
  ConnectionOptions,
  Response,
  TlsConfig,
  TlsOption,
} from './connection.js';
export { Connection } from './connection.js';
export { ConnectionPool } from './connection-pool.js';
export {
  AuthError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  DelayedError,
  ErrorCode,
  GROUP_MAX_SIZE_ERROR_BRAND,
  GroupMaxSizeExceededError,
  isGroupMaxSizeExceededError,
  isUnrecoverableError,
  normalizeThrownError,
  RateLimitError,
  SerializationError,
  toPushError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
  XQueueError,
} from './errors.js';
export type { XQueueErrorOptions } from './errors.js';
export { FlowProducer } from './flow.js';
export type {
  FlowJob,
  FlowOptions,
  FlowProducerOptions,
  FlowStep,
  GetFlowOptions,
  JobNode,
} from './flow-types.js';
export { FrameParser, MAX_FRAME_SIZE, PROTOCOL_VERSION, decodeFrame, frame } from './frame.js';
export { decodeMessagePackFrame } from './msgpack-decode.js';
export { encodeMessagePack, encodeWithReservedHeader } from './msgpack-encode.js';
export { validateMessagePackFrame } from './msgpack-validate.js';
export type { JobRaw } from './job.js';
export { Job } from './job.js';
export type {
  GetJobStreamOptions,
  JobStreamChunk,
  JobStreamEndEvent,
  JobStreamEvent,
  JobStreamReceipt,
  JobStreamResult,
  StreamChunkOptions,
  StreamJobOptions,
} from './job-stream.js';
export type {
  Logger,
  LogLevel,
  Observability,
  TelemetryErrorOperation,
  TelemetryEvent,
  TelemetryHandler,
} from './observability.js';
export { consoleLogger, noopLogger } from './observability.js';
export type { BulkJobEntry, ExtendLockEntry, QueueOptions } from './queue.js';
export { Queue } from './queue.js';
export type { SchedulerOptions } from './queue-admin.js';
export type {
  GroupStatusCountEntry,
  GroupStatusEntry,
  GroupStatusName,
  GroupsCountByStatus,
  QueueGroupsApi,
} from './queue-groups.js';
export { QueueEvents } from './queue-events.js';
export type {
  ActiveEvent,
  AddedEvent,
  BrokerEventType,
  CleanedEvent,
  CompletedEvent,
  DeduplicatedEvent,
  DelayedEvent,
  DrainedEvent,
  DuplicatedEvent,
  FailedEvent,
  GroupsPausedEvent,
  GroupsResumedEvent,
  JobEvent,
  ProgressEvent,
  QueueEventsListenerMap,
  QueueEventsOptions,
  QueueEventType,
  RemovedEvent,
  RetriedEvent,
  RetriesExhaustedEvent,
  StalledEvent,
  WaitingChildrenEvent,
  WaitingEvent,
} from './queue-events.js';
export {
  Relay,
  RelayClient,
  RelayError,
  RelayErrorCode,
  matchRelayTopic,
  resolveRelayDefaults,
} from './relay.js';
export type {
  RelayCounts,
  RelayEventMap,
  RelayHeartbeatResult,
  RelayInboxEntry,
  RelayLagInfo,
  RelayListener,
  RelayLocalMessageEvent,
  RelayMessage,
  RelayNodeConnection,
  RelayNodeInfo,
  RelayNodeState,
  RelayOptions,
  RelayPatternState,
  RelayPublishOptions,
  RelayPublishOpts,
  RelayPublishResult,
  RelayRetainedMessage,
  RelayRetainedState,
  RelaySubscription,
  RelaySubscriptionFilter,
  RelaySubscriptionState,
  ResolvedRelayDefaults,
} from './relay.js';
export type {
  BatchResponse,
  CountResponse,
  DataResponse,
  JobCountsResponse,
  JobResponse,
  JobsResponse,
  OkResponse,
  PausedResponse,
  ProgressResponse,
  PulledJobResponse,
  PulledJobsResponse,
  ResultResponse,
  StateResponse,
  WaitJobResponse,
} from './responses.js';
export type {
  BackoffOptions,
  DeduplicationOptions,
  JobCounts,
  JobOptions,
  JobStateName,
  KeepJobs,
  KeepJobsPolicy,
  RepeatOptions,
} from './types.js';
export { Worker } from './worker.js';
export type {
  AckBatchOptions,
  AdvancedWorkerOptions,
  BackoffStrategy,
  Processor,
  WorkerEventMap,
  WorkerGroupOptions,
  WorkerOptions,
} from './worker-types.js';

export const __version__ = '0.1.6';
