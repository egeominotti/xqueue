# xqueue Rust Implementation Plan

**Goal:** Build `xqueue`, a complete, wire-compatible Rust remake of `egeominotti/bunqueue` v2.10.2 with 100% functional parity, 3x–5x lower RAM footprint, and superior multi-core throughput and tail latency.

**Architecture:** 8-crate Cargo workspace (`xqueue-core`, `xqueue-engine`, `xqueue-storage`, `xqueue-server`, `xqueue-client`, `xqueue-workflow`, `xqueue-mcp`, `xqueue-cli`) using generational arena slabs, interned symbols, zero-copy `Bytes` MessagePack pass-through, indexed 4-ary heaps, O(1) intrusive temporal lists, `parking_lot` sharded locks, `mimalloc`, `rusqlite` WAL + `tokio-postgres` PG 17–19 HA, `tokio` + `axum` + `rustls` with `ArcSwap` SIGHUP TLS reload, and `ratatui` TUI.

**Tech Stack:** Rust 1.98 (Edition 2024, MSRV 1.85+), `tokio`, `parking_lot`, `mimalloc`, `bytes`, `rmp`/`rmpv`, `rusqlite` (bundled), `tokio-postgres`/`deadpool-postgres`, `axum`, `tokio-rustls`, `arc-swap`, `reqwest`, `flate2`, `zstd`, `chrono`/`chrono-tz`, `clap`, `ratatui`/`crossterm`, `dashmap`, `ahash`, `smallvec`, `proptest`.

**Spec:** `docs/architecture.md`

## Global Constraints
- 100% wire parity with bunqueue TCP v3 (146 commands, 64 MiB frame cap, 16 KiB pre-auth cap, ext-0 tolerance, int64->float64 JS-safe encoding, exact wrapped vs top-level response shapes).
- Zero mocks in tests: real SQLite WAL, real TCP/HTTP/SSE/WS sockets, real Postgres via Docker, real local S3 HTTP endpoint.
- No `await` while holding synchronous shard locks; strict lock order `job_index -> completed -> shards[N] (asc) -> processing_shards[N]`.
- Persistence-before-RAM for durable ops, `PUSHF`, ID retirement, `commitFailedJob`, and `RelayPublish`.
- Zero clippy warnings (`cargo clippy --workspace --all-targets`) and clean `cargo test --workspace`.

## Review Focus (Critical Edge Cases to Pin With Tests)
1. **Int64 / Ext-0 / Surrogate / Frame-Cap Wire Safety**: Large timestamps (> i32::MAX) encoded as f64, ext-0 decoded as Nil, >64 MiB frames rejected pre-alloc, >16 KiB pre-auth rejected, depth >128 rejected.
2. **Lease Generation Fencing & Retired ACK**: Late `ACK`/`ACKB`/`FAIL` after broker timeout or stall-retry returns `{ applied: false, reason: "already-finalized" }` (`ignoredIndices` positionally in `ACKB`) without overwriting terminal state or double-completing.
3. **Deduplication Precedence & Group Head-of-Line**: `keepLastIfActive > replace > reschedule > extend > reject`; in FIFO groups, a non-matching head (`tags` or `minWaitMs`) blocks later jobs in the same group while other groups proceed round-robin.
4. **Atomic `PUSHF` & 4 Child-Failure Policies**: Partial graph never visible; failure precedence `fail > continue > ignore > remove`; crash recovery replays `flow_failures` before accepting workers.
5. **SQLite WAL Crash Recovery & PG `SKIP LOCKED` Concurrency**: `SIGKILL` recovery preserves durable jobs, increments stall+attempt counts, discards `preventOverlap` cron active jobs; PG concurrent brokers claim each job strictly once.

---

## Execution Phases

- [ ] **Phase 1: Workspace & `xqueue-core`** — Cargo workspace, domain types, `CompactJobId`, interner, `JobSlab` + `JobExtras`, `IndexedQuadHeap` (4-ary, zero tombstones), intrusive temporal list, `GroupScheduler` (+ batching), weighted TPM `RateLimiter`/`ConcurrencyLimiter`, `UniqueKeyManager`, `DlqShard`, `RelayStore` + topic matcher (`*`/`>`), Protocol v3 MessagePack codec (zero-copy raw pass-through, JS-safe int64 guard, ext-0, all 146 Command/Response types). Unit + `proptest` tests.
- [ ] **Phase 2: `xqueue-engine`** — `BrokerEngine` trait, `ShardedMemoryEngine` (all core, query, management, queue-control, DLQ, limits, 28 group admin, flow, worker, log, stream, cron, webhook, monitoring, dashboard ops), `RelayManager`, `CronScheduler` (5/6-field + TZ/DST), `EventsManager` (`lastEventId` ring), `JobStreamManager`, `WebhookManager` (IP-pinned SSRF + HMAC), background tasks (timeout wheel, stall/lock, DLQ, cleanup), Prometheus exposition. Unit + concurrency + property tests.
- [ ] **Phase 3: `xqueue-storage`** — `SqliteStore` (schema v41, PRAGMAs, double-buffered `WriteBuffer`, pre-compiled multi-row batch inserts, immediate ACID txns, 5-phase startup recovery, relay persistence), `S3BackupManager` (SigV4, `VACUUM INTO`, integrity check, gzip+SHA-256, meta-first commit, bounded restore), `PostgresStore` + `PostgresEngine` (schema v31, `SKIP LOCKED` FIFO/LIFO/grouped/weighted claims, DB-clock leases, advisory locks, commit-ordered outbox + `LISTEN/NOTIFY`, `PostgresRelayHub`, `PostgresOperationGate`). Real SQLite + Docker Postgres tests.
- [ ] **Phase 4: `xqueue-server`** — Config resolver (`SETTINGS`, env/file/CLI precedence, `ConfigError`), TCP v3 server (all 146 commands, auth, pre-auth security, pipelining, TLS + `ArcSwap` SIGHUP reload, Unix socket, `SubscribeEvents`/`SubscribeJobStream`/`RelaySubscribe`, degraded shedding, graceful drain), HTTP/REST/SSE/WS server (`axum`, all routes, CORS/CSRF/Origin, settlement rate-limit exemption, `LazyBroadcastTimers`), `CloudAgent` (HTTP zstd+msgpack+HMAC ingest + WS remote commands), `bootServer` + shutdown coordinator. Full TCP/HTTP/SSE/WS/TLS/SIGHUP integration tests.
- [ ] **Phase 5: `xqueue-client`, `xqueue-workflow` & Agent Journal** — Unified Rust SDK (`Queue`, `Worker` with `AckBatcher` & `JobHeartbeatB`, `FlowProducer`, `JobScheduler`, `QueueEvents`, `Relay`, `Forwarder`, `SimpleQueue`, `ConcurrencyPool`, `LockManager`), Durable Workflow/Saga engine (all 12 nodes, `definitionHash`, journaling, reverse compensation, SQLite v3 + PG v2 stores), independent `AgentJournal` (`0x4251414a`, OS-level header/WAL validation, turn/effect CAS). Real end-to-end tests.
- [ ] **Phase 6: `xqueue-mcp` & `xqueue-cli`** — Native MCP server (`stdio` + Streamable HTTP, 79 primary + 3 workflow + 3 dynamic tools, 5 resources, 2 templates, 3 prompts, `agent` profile, toolsets, confirmation guards, `--doctor`), CLI binary (`mimalloc`, all network & local verbs, `--json`, `doctor --deep`, `backup`, `healthcheck`, `top` live `ratatui` TUI with 8 tabs & 4 themes). End-to-end CLI/MCP/TUI tests.
- [ ] **Phase 7: Full Verification, Conformance (`C01–C26`) & Head-to-Head Benchmarks** — `cargo clippy`, full `cargo test --workspace`, run `bunqueue`'s official `sdk/conformance` (`C01–C26`) with TypeScript AND Rust SDK drivers against `xqueue` (both SQLite and PostgreSQL!), and run head-to-head RSS (1M jobs) + throughput + latency benchmarks comparing `xqueue` vs `bunqueue`.
