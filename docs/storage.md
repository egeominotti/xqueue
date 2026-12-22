# Storage Backends

Back to [AGENTS.md](../AGENTS.md).

`xqueue` supports three storage drivers configured via `BUNQUEUE_STORAGE_DRIVER` (`memory`, `sqlite`, `postgres`, or `auto`).

## 1. Sharded In-Memory Engine (`xqueue-engine`)

- 64 independent queue shards keyed by queue name hash, with separate processing lock maps and lock-independent `RelayManager`, `EventsManager`, `JobStreamManager`, and `WaiterManager`.
- `JobSlab` stores hot fields inline (`<= 144` bytes per `JobRecord`) and spills optional cold metadata into `Box<JobExtras>`.
- `IndexedQuadHeap` provides `O(log4 n)` push, pop, and arbitrary `O(log4 n)` removal with zero tombstones; `IntrusiveTemporalList` tracks delayed/TTL order.
- `GroupScheduler` implements round-robin grouped dispatch with ascending intra-group priority, per-group concurrency, per-group rate limits, pause/resume, and contiguous batch readiness.

## 2. SQLite WAL (`xqueue-storage/src/sqlite`, schema v41)

- Exact schema v41 compatibility with `bunqueue` (`jobs`, `flow_failures`, `dependency_completions`, `completed_job_counts` + triggers, `job_results`, `dlq`, `cron_jobs`, `queue_state`, `group_state`, `queue_event_counts`, `queue_metrics_meta`, `queue_metric_buckets`, `relay_nodes`, `relay_subscriptions`, `relay_retained`, `relay_inbox`, `migrations`).
- Double-buffered `WriteBuffer` batches routine writes (`10ms` / `100` jobs) with row-level conflict isolation and exponential retry backoff.
- Immediate ACID transactions for `durable: true`, atomic `PUSHF` DAGs, `commitFailedJob`, terminal ID retirement, and `RelayPublish`.
- **5-phase startup recovery:** restores metadata/DLQ/queue/group state, reconciles in-flight active jobs with backoff, restores pending/waiting-children jobs, hydrates completed cache + crons + Native Relay tables, and replays the `flow_failures` outbox.
- **S3 Backup (`xqueue-storage/src/s3_backup`):** `VACUUM INTO` consistent snapshot, gzip compression, SHA-256 verification, AWS SigV4 uploads with metadata-first ordering, retention pruning, and validated restore.

## 3. PostgreSQL 17-19 HA (`xqueue-storage/src/postgres`, schema v31)

- Active-active multi-broker HA backend using `deadpool-postgres` + `tokio-postgres`.
- Advisory-locked schema initialization with expand-and-contract `min_compatible_version` checks.
- Authoritative `FOR UPDATE SKIP LOCKED` claims supporting FIFO/LIFO, grouped round-robin (`bunqueue_group_state`), weighted TPM, `tags` (`@>` GIN index), `minWaitMs`, `minWaiting`, TTL expiry, unmet dependencies, and `deferredFailure`.
- Database-time fenced leases (`lease_broker_id`, `lease_broker_session_id`, `lease_token`, `lease_until`) with broker session heartbeat (`bunqueue_brokers`) and expired lease recovery.
- Atomic single-transaction `PUSHF` DAGs with full cycle/edge/policy validation, all 4 child-failure policies, `KeepJobs` retention pruning, DB-atomic `JobStream` with `LISTEN bunqueue_job_streams`, background advisory-locked `Cron` scheduler, and multi-broker PG Native Relay (`LISTEN bunqueue_relay_changed`).
