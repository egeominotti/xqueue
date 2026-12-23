# Linux Thread-per-Core `io_uring` TCP Transport Design

## Intent

Maximize Linux TCP throughput and tail latency on multi-core servers (especially concurrent single-queue `PUSH`, bulk `PUSHB`, and multi-worker `PULLB+ACKB`) by adding a native Linux thread-per-core `io_uring` TCP transport with `SO_REUSEPORT`, batched kernel `read`/`write` submission, zero-allocation MessagePack replies, and inline shard-batched fast-path execution.

All 146 Protocol v3 commands, 90 HTTP routes, SQLite WAL, PostgreSQL 17-19 HA, MCP, Workflow/Saga, and Clean Architecture boundaries remain 100% identical in observable behavior.

## Goals, Non-Goals, and Anti-Goals

### Goals
- Spawn one OS worker thread per core on Linux, pinned via `sched_setaffinity`, each owning a dedicated `SO_REUSEPORT` TCP listener and a dedicated `io_uring` ring (`io-uring` pure-Rust crate, zero `liburing` C dependency).
- Batch socket `accept`, `recv`, and coalesced `send` operations directly through kernel SQEs/CQEs using reusable per-connection `BytesMut` buffers.
- Eliminate `tokio::spawn`, `Semaphore`, `serde_json::Value`, and `async_trait` `Box::pin` overhead on hot non-blocking commands (`PUSH`, `PUSHB`, `ACK`, `GetState`, `Ping`), plus micro-batch consecutive pipelined `PUSH` frames targeting the same queue within one CQE drain into a single shard lock acquisition.
- Hand off blocking or subscription commands (`PULL`/`PULLB`, `WaitJob`, `SubscribeEvents`, `SubscribeJobStream`, `RelaySubscribe`, and PostgreSQL backend calls) to Tokio asynchronously and wake the owning `io_uring` core via `eventfd` when replies or unsolicited frames are ready.
- Fall back automatically and transparently to the Tokio TCP server on macOS, Windows, TLS, Unix domain sockets, or Linux containers/kernels where `io_uring_setup` is denied by seccomp/permissions.

### Non-Goals
- Rewriting `ShardedMemoryEngine` into a `!Send` Seastar shared-nothing engine.
- Duplicating business logic for the 146 Protocol v3 commands.
- Modifying HTTP/SSE/WS (`axum`) or PostgreSQL protocol semantics.

### Anti-Goals
- Introducing `liburing` C FFI or breaking static `x86_64-unknown-linux-musl` / `aarch64-unknown-linux-musl` release builds.
- Exceeding the strict `<= 300` lines/file cap in `crates/`.
- Regressing any conformance check (`C01-C26`), differential parity check, or disconnect job-release guarantee.

## Approaches Considered

### Approach A (Selected): Linux Thread-per-Core `io_uring` TCP Transport + Optional Sync Fast-Path on `CoreBackend`
- Keeps a single `ShardedMemoryEngine` and single `tcp_dispatch` implementation for all 146 commands.
- Adds a Linux-only `crates/xqueue-server/src/tcp/uring/` transport (`SO_REUSEPORT` + `io_uring` per core + `eventfd` async completion bridge) plus optional default sync fast-path methods on `CoreBackend` (`try_push_sync`, `try_push_batch_sync`, `try_ack_sync`, `try_get_state_sync`) that bypass `Box::pin` and enable single-lock micro-batching on `ShardedMemoryEngine`.
- Compiles cleanly on Linux glibc/musl, macOS, and Windows with automatic runtime fallback.

### Approach B (Rejected): Full Shared-Nothing Engine Rewrite (`!Send` per-core `RefCell` + `N x N` SPSC mesh)
- Requires rewriting ~10k+ lines of `xqueue-engine` into a second Linux-only engine with cross-core routing for `PUSHF`, `GetJob`, `reverse_deps`, recovery, and HTTP/WS access.
- High maintenance cost and regression risk across two divergent engines.

## Concrete Architecture

### 1. Configuration & Runtime Selection
- Add `TcpIoEngine` enum (`Auto`, `IoUring`, `Tokio`) to `crates/xqueue-server/src/config/types.rs` and `XQUEUE_TCP_IO_ENGINE` / `XQUEUE_TCP_WORKERS` to `env.rs`.
- `Auto` (default): on `#[cfg(target_os = "linux")]` with plaintext TCP (no TLS, no Unix socket), probe `IoUring::new(64)`. If supported, start the thread-per-core `io_uring` server; otherwise fall back to Tokio without error.
- `IoUring`: require `io_uring` on Linux TCP (return clear error if unsupported).
- `Tokio`: force portable Tokio TCP server (used for fallback testing and parity comparisons).
- Startup banner logs the active transport (e.g. `io=io_uring(32)` or `io=tokio`).

### 2. Clean Architecture Fast-Path on `CoreBackend` & Linearizable Pull
- Add optional default methods to `CoreBackend` (`crates/xqueue-engine/src/backend/core_port.rs`) returning `None` by default (so `PostgresEngine` and any custom backend need zero changes):
  - `fn try_push_sync(&self, queue: &str, input: JobInput) -> Option<XResult<CompactJobId>>`
  - `fn try_push_batch_sync(&self, queue: &str, inputs: Vec<JobInput>) -> Option<XResult<Vec<CompactJobId>>>`
  - `fn try_ack_sync(&self, id: &CompactJobId, result: Option<Box<[u8]>>, token: Option<&str>, roc: Option<KeepJobsPolicy>) -> Option<XResult<TransitionOutcome>>`
  - `fn try_get_state_sync(&self, id: &CompactJobId) -> Option<JobState>`
- **Engineering call (SQLite WAL inline policy):** On `ShardedMemoryEngine`, these sync fast paths run inline for both `Memory` and `Sqlite` (matching current Tokio behavior and keeping SQLite `PUSH` / `4-Worker Drain` on the fast path), delegating to the async handler only when `durable: true` is set on `PUSH` (requires synchronous WAL commit barrier). For `try_ack_sync`, `repeat` and `keepLastIfActive` follow-up enqueues invoke the synchronous `push_sync` path directly so there is no TOCTOU window.
- **Engineering call (linearizable `pull_select`):** Move `processing_shards[pidx]` insertion and `job_index` `JobLocation::processing` publication inside `try_claim_batch_sync` while holding `shards[sidx].write()` (strictly preserving `shards -> processing_shards` lock order), while keeping `expired_records` DLQ persistence outside the shard lock via a helper in `pull_batch.rs`. This closes the 32-core race for `GetState`, `GetJob`, `Update`, and `keepLastIfActive` simultaneously.

### 3. Direct MessagePack Reply Fast-Path (All Platforms)
- In `crates/xqueue-server/src/tcp_dispatch/reply.rs`, encode `json_ok` and `json_ok_id` directly with `rmp::encode` into `DispatchReply::MsgPack` (avoiding `serde_json::Value` -> `rmpv::Value` -> bytes allocations on every `PUSH` and `ACK`).
- Add `crates/xqueue-server/src/tcp_dispatch/fast_path.rs` (`<= 220` lines) handling direct synchronous dispatch for `Ping`, `GetState`, `PUSH`, `PUSHB`, and `ACK` (returning `None` for any command that needs async execution, validation fallback, or PostgreSQL).

### 4. Linux `io_uring` Thread-per-Core Modules (`crates/xqueue-server/src/tcp/uring/`, all `<= 280` lines)
- `mod.rs`:
  - **Engineering call (kernel floor & fallback):** Target Linux `5.10+` LTS using single-shot `Accept`, single-shot `Recv`, single-shot `Read(eventfd)`, and per-connection compact `8 KiB` reusable `BytesMut` buffers (growing on demand for large frames and shrinking back to `8 KiB` afterward to preserve ~25 MiB idle RSS).
  - Pre-create all `N` worker `IoUring` rings (`1024` SQ entries each; probe `setup_single_issuer()` + `setup_coop_taskrun()` with fallback to plain `IoUring::new(1024)`) BEFORE committing to `io_uring` mode. If ANY ring fails (`EPERM`/`ENOSYS`/`ENOMEM`), drop all rings and seamlessly fall back to Tokio in `Auto` mode.
  - Create `N` `SO_REUSEPORT` non-blocking `TcpListener` sockets (`socket2`) bound to `host:port` (when `port == 0`, bind first listener, discover ephemeral `local_addr`, bind remaining `N - 1` listeners to the same `local_addr` with `SO_REUSEPORT`).
  - Spawn `N` OS threads pinned to core `i % num_cpus` (`libc::sched_setaffinity`), holding `tokio::runtime::Handle::current()` for async handoff.
- `worker.rs`:
  - Per-core `IoUring` event loop with a single-shot `Read` SQE on its `eventfd` (re-armed on completion) so async replies, unsolicited subscription frames, and shutdown immediately wake `submit_and_wait(1)`.
  - Manages active connections in a local `Slab<UringConn>` (`0` cross-thread locks for socket state), enforcing global `max_connections` via shared `AtomicUsize`, auth timeout checks, and 64 MiB outbound byte cap per connection.
  - Coalesces all replies produced during a single `Recv` CQE into one contiguous `BytesMut` write buffer and submits a single `Send` SQE per connection (double-buffered active send slice pinned in `UringConn` until `Send` CQE completes, so buffers are never moved or freed while owned by the kernel).
- `conn.rs`:
  - Exact Protocol v3 state machine matching `tcp/connection.rs`: 4-byte BE length prefix, 16 KiB pre-auth / 64 MiB post-auth cap, `Auth` inline with 5-attempt disconnect, rate-limit before auth with settlement bypass, `TCP_AUTH_TIMEOUT_MS`.
  - **Engineering call (plain-only `PUSH` micro-batching):** When a `Recv` CQE delivers multiple complete pipelined frames, contiguous plain `PUSH` frames (`!durable`, no `custom_id`, `unique_key`, `debounce_id`, `depends_on`, `parent_id`, or `group_max_size`, pre-validated, chunked `<= MAX_BATCH_COMMAND_ITEMS`) targeting the same queue are grouped and committed via `try_push_batch_sync` under a single shard lock. Any option-bearing, invalid, or rate-limited `PUSH` flushes the pending micro-batch and executes individually for exact per-frame error isolation.
  - **Engineering call (subscription serialization & backpressure):** The 4 synchronous subscription commands (`SubscribeEvents`, `UnsubscribeEvents`, `UnsubscribeJobStream`, `RelayUnsubscribe`) run inline on the core thread (queuing their ACK before spawning forwarding onto Tokio). When one of the 2 async subscription commands (`SubscribeJobStream`, `RelaySubscribe`) is received, or when `conn.in_flight >= MAX_IN_FLIGHT_PER_CONN (50)`, `UringConn` pauses draining `read_buf` and withholds `Recv` re-arming until the typed `BridgeEvent` (`SubDone` / `Reply` decrementing `in_flight`) arrives via `eventfd`, guaranteeing 100% read-loop ordering and backpressure parity.
- `bridge.rs`:
  - Bridges async commands and subscription streams on the Tokio runtime back to a per-worker `Mutex<VecDeque<BridgeEvent>>` + `eventfd` kick.
  - **Engineering call (async `TcpServerHandle::stop` & zero `current_thread` deadlock):** Change `TcpServerHandle::stop(self)` to `pub async fn stop(self)` (updating the single caller in `bootstrap.rs:77` and any test call sites). On shutdown, `stop()` sets the stop atomic, kicks all `eventfd`s, joins worker threads via `tokio::task::spawn_blocking` (never blocking a `current_thread` Tokio test runtime!), and awaits any spawned `release_client_jobs` teardown futures cleanly before `flush_persistence()` and `backend.shutdown()`. Worker threads never call `Handle::block_on`; on disconnect/shutdown they cancel/drain kernel SQEs, signal `conn_closed` (`watch::Sender<bool>`), abort subscriptions, unregister relay connections, and spawn `release_client_jobs` onto Tokio.

### 5. `TcpServerHandle` Unification
- `TcpServerHandle` in `crates/xqueue-server/src/tcp/server.rs` wraps an enum (`Tokio` or `#[cfg(target_os = "linux")] IoUring`) with `pub async fn stop(self)`, keeping `bootstrap.rs` free of platform conditionals.

## Verification Criteria
1. All `.rs` files under `crates/` remain strictly `<= 300` lines.
2. `cargo clippy --workspace --all-targets -- -D warnings` passes on macOS and Linux (including musl target check).
3. Full `cargo test --workspace` + real PG 19 passes on fresh 32-core / 32 GiB Debian 13 Proxmox KVM VM.
4. Official `C01-C26` passes `26/26` on SQLite WAL and PG 19 under `io_uring`, plus `xqueue-client` `26/26` on SQLite WAL and PG 19, plus `43/43` live differential oracle checks, plus fallback smoke test with `XQUEUE_TCP_IO_ENGINE=tokio`.
5. Head-to-head Linux KVM benchmarks verify substantial throughput and p99 gains on `Concurrent PUSH x48`, `Serial PUSH`, `Bulk PUSHB`, and `4-Worker Drain` with 0 swap and identical compact RAM footprint.
