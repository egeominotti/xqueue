# Wire Protocols & APIs

Back to [AGENTS.md](../AGENTS.md).

## TCP / TLS / Unix Protocol v3

- **Default port:** `6789` (`TCP_PORT`), optional Unix socket (`TCP_SOCKET_PATH`), optional hot-reloadable TLS (`TLS_CERT_FILE`, `TLS_KEY_FILE`, `SIGHUP`).
- **Framing:** 4-byte big-endian unsigned length prefix followed by MessagePack map payload with `cmd` and optional `reqId` (capped at 256 chars).
- **Handshake:** `Hello` negotiates `protocolVersion: 3` and capabilities `["pipelining", "separate-job-name"]`.
- **Command surface (146 commands):**
  - Core lifecycle: `PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL`, `WaitJob`, `JobHeartbeat`, `JobHeartbeatB`, `ExtendLock`, `ExtendLocks`.
  - Queries & mutations: `GetJob`, `GetJobs`, `GetState`, `GetResult`, `GetJobByCustomId`, `GetJobCounts`, `GetCountsPerPriority`, `GetChildrenValues`, `Count`, `Progress`, `GetProgress`, `Update`, `UpdateResult`, `UpdateParent`, `ChangePriority`, `ChangeDelay`, `MoveToDelayed`, `MoveToWait`, `MoveToWaitingChildren`, `Promote`, `Discard`, `Cancel`.
  - Queue, group & policy controls: `Pause`, `Resume`, `IsPaused`, `Drain`, `Clean`, `Obliterate`, `ListQueues`, `SetRateLimit`, `ClearRateLimit`, `SetConcurrency`, `ClearConcurrency`, `GetStallConfig`, `SetStallConfig`, `GetDlqConfig`, `SetDlqConfig`, `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `PauseGroup`, `ResumeGroup`, `GetGroups`, `GetGroupsByStatus`, `GetGroupCounts`, `GetGroupJobs`, `SetGroupConcurrency`, `SetGroupRateLimit`.
  - Observability, cron, workers, webhooks & streams: `Stats`, `Metrics`, `DashboardOverview`, `DashboardQueues`, `DashboardQueue`, `AddLog`, `GetLogs`, `ClearLogs`, `StreamChunk`, `GetJobStream`, `PublishEvent`, `TrimEvents`, `Cron`, `CronList`, `CronGet`, `CronDelete`, `RegisterWorker`, `Heartbeat`, `ListWorkers`, `UnregisterWorker`, `AddWebhook`, `ListWebhooks`, `SetWebhookEnabled`, `RemoveWebhook`.
  - Native Relay: `RelayRegisterNode`, `RelayHeartbeat`, `RelayUnregisterNode`, `RelaySweepNodes`, `RelayAddSubscription`, `RelayRemoveSubscription`, `RelayPublish`, `RelayReadInbox`, `RelayAck`, `RelayDeleteRetained`, `RelayGetCounts`, `RelayGetNodes`, `RelayGetSubscriptions`, `RelayGetPatterns`, `RelayGetRetained`, `RelayGetNamespaces`, `RelayGetNodeConnections`.
  - Live transport subscriptions (strict ACK-before-unsolicited ordering): `Auth`, `SubscribeEvents`, `UnsubscribeEvents`, `SubscribeJobStream`, `UnsubscribeJobStream`, `RelaySubscribe`, `RelayUnsubscribe`.

## HTTP / REST / SSE / WebSocket (`:6790`)

- **90 HTTP routes** covering jobs, batch/flows, queue controls, DLQ, crons, workers, webhooks, stats, metrics, flat `/dashboard*` views, `/queues/summary`, `/health`, `/healthz`, `/live`, `/ready` (`GET` and `HEAD`), `/gc`, `/heapstats`, and `/prometheus`.
- **SSE:** `/events`, `/events/queues/:queue` (`retry: 3000`, integer `Last-Event-ID` replay, periodic snapshot broadcasts, `:heartbeat` keepalive), and `/jobs/:id/stream` (SSE or `?mode=json`).
- **WebSocket:** `/ws` and `/ws/queues/:queue` with `Subscribe` / `Unsubscribe` wildcard patterns and subscription-gated broadcasts.
- **Security:** `Authorization: Bearer <token>` (trimmed, no query-string tokens), sliding-window rate limiter (`RATE_LIMIT_MAX_REQUESTS`, `RATE_LIMIT_WINDOW_MS`, settlement bypasses), normalized CORS origins, `Sec-Fetch-Site: cross-site` guard, `415` CSRF Content-Type guard, and 16 MiB body cap.
- **Prometheus (`/prometheus`):** Grouped metric families with `# HELP` and `# TYPE` headers on every family.
- **CloudAgent:** Zstd-compressed `application/x-msgpack` `CloudSnapshot` ingest with optional HMAC signatures (`X-Signature`, `X-Signature-V2`), field redaction, circuit breaker, shutdown snapshot, and zstd+msgpack WebSocket remote commands (`/api/v1/commands`).
