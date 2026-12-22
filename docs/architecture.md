# xqueue Architecture & Design Specification

`xqueue` is a complete, wire-compatible Rust remake of `egeominotti/bunqueue` (v2.10.2), engineered from first principles for **dramatically lower RAM footprint (3x–5x less RSS at 1M jobs)**, **higher multi-core throughput**, **tighter tail latency (p99)**, and **cleaner layered architecture** while preserving **100% functional and protocol parity**.

## 1. Goals, Non-Goals & Architectural Principles

- **Clean Architecture & Strict File Size Budget (`<= 300` LOC/file)**: Every single `.rs` source and test file across all 8 crates (336 files total) is strictly `<= 300` lines, organized by Clean Architecture layers and Interface Segregation:
  - **Domain (`xqueue-core`)**: Pure domain types, generational slab, quad-heap, group scheduler, limiters, dedup, Relay store, and zero-copy MessagePack v3 codec — zero I/O or async dependencies.
  - **Application / Ports (`xqueue-engine`)**: Segregated backend ports (`CoreBackend`, `OpsBackend`, `RelayBackend` composed into `BrokerBackend`), `PersistenceSink` port, application services, and bounded in-memory use-case modules.
  - **Persistence Adapters (`xqueue-storage`)**: `SqliteStore` (schema v41), `S3BackupManager`, and `PostgresEngine` (PG 17-19 HA schema v31 + PG Relay) implementing the application ports.
  - **Delivery Adapters (`xqueue-server`, `xqueue-mcp`, `xqueue-cli`)**: Protocol v3 TCP/TLS/Unix, HTTP/REST/SSE/WS, CloudAgent, native MCP (`stdio` + Streamable HTTP), and CLI/`top` TUI — all calling exclusively through `Arc<dyn BrokerBackend>` or `ClientTransport`.
  - **SDK & Workflow (`xqueue-client`, `xqueue-workflow`)**: Unified Embedded/TCP SDK, 12-node durable Workflow/Saga engine, and fail-closed independent `AgentJournal` (`0x4251414a`).
- **Wire & Behavioral Parity**: 100% compatibility with bunqueue TCP Protocol v3 (all 146 commands, MessagePack framing, 64 MiB cap, int64->float64 JS-safe rules, ext-0 tolerance, unsolicited `event`/`stream`/`streamEnd`/`relayMessage`/`relayLag` envelopes), HTTP/REST/SSE/WS API (`:6790`), SQLite WAL schema v41, PostgreSQL 17–19 HA multi-broker schema v31, Native Relay (`*`/`>`), Workflow/Saga engine, Agent Journal (`0x4251414a`), CLI + `top` TUI + `doctor --deep`, MCP server (79 primary + 3 workflow + 3 dynamic tools), S3 backups, Webhooks (SSRF-safe + HMAC), CloudAgent, and `C01–C26` official SDK conformance.
- **Memory & Performance First**:
  1. **Generational Arena Storage (`JobSlab`)**: Every live job lives once in a flat `JobRecord` (~112 bytes inline) addressed by an 8-byte `SlotKey(u32 idx, u32 gen)`. Rare/cold fields (`depends_on`, `children_ids`, `repeat`, `stacktrace`, `timeline`, `telemetry`, `checkpoint_result`, `dedup_next`, `dlq_retry_state`, `deferred_failure`) live in `Option<Box<JobExtras>>` (8 bytes when absent).
  2. **Zero Heap Allocations for Generated IDs & Repeated Symbols**: `CompactJobId::UuidV7(u128)` stores UUIDv7 inline (16 bytes vs ~64–80 byte JS strings). Queue names, job names, capability tags, group IDs, and worker names are interned into compact `u32` IDs.
  3. **Zero-Copy Raw MessagePack Pass-Through**: `PUSH`/`PUSHB` validates raw payload slices in-place without decoding into a dynamic AST and retains refcounted `bytes::Bytes` slices straight from TCP buffers. `PULL`/`GetJob` writes payload bytes verbatim into `BytesMut` output frames.
  4. **Indexed 4-ary Heap (`IndexedQuadHeap`)**: Stores `heap_pos: u32` directly in `JobRecord` for O(log n) true delete/reprioritize/reschedule with **zero lazy tombstones** (eliminating bunqueue's 20% tombstone RAM bloat).
  5. **Intrusive O(1) Temporal Links**: `prev_temporal` / `next_temporal` slot links on `JobRecord` give O(1) dequeue removal vs bunqueue's O(128) linear chunk scans and array shifts.
  6. **Zero-Clone Group Scheduler & O(1) Tag Filtering**: Groups reference `SlotKey` with native `u64` FIFO ordinals (zero `CompactJob` cloning, zero `BigInt` heap allocations). Per-tag counters and inverted indexes provide O(1) `minWaiting` checks and prevent heap pop/re-push thrashing during filtered pulls.
  7. **True Multi-Core Execution & Zero GC**: `parking_lot::RwLock` per shard (`N = next_pow2(cpus).clamp(4, 64)`), synchronous critical sections with zero `await` under locks, `mimalloc` global allocator for minimal fragmentation, and Tokio multi-threaded I/O.
  8. **Atomic TLS Reload (`ArcSwap<TlsAcceptor>`)**: `SIGHUP` validates PEM + X.509 expiry and atomically swaps `ArcSwap` acceptors for both TCP and HTTP without dropping active connections or rebinding ports.

## 2. Cargo Workspace Layout

```text
xqueue/
├── Cargo.toml                  # Workspace root (Edition 2024, MSRV 1.85+)
├── crates/
│   ├── xqueue-core/            # Domain types, CompactJob/JobSlab, IndexedQuadHeap,
│   │                           # GroupScheduler, Rate/Concurrency/TPM limiters,
│   │                           # Relay domain & topic matcher, MessagePack v3 codec,
│   │                           # All 146 Command & Response definitions, ErrorCode
│   ├── xqueue-engine/          # BrokerEngine trait, Sharded MemoryEngine,
│   │                           # stateless ops (push/pull/ack/fail/flow/group/dedup),
│   │                           # RelayManager, CronScheduler, EventsManager,
│   │                           # JobStreamManager, WorkerManager, WebhookManager (SSRF),
│   │                           # Background tasks, Prometheus exporter, Dashboard views
│   ├── xqueue-storage/         # SqliteStore (schema v41, double-buffered WriteBuffer,
│   │                           # ACID immediate txns, 5-phase recovery), S3BackupManager,
│   │                           # PostgresStore + PostgresEngine (PG 17-19 schema v31,
│   │                           # SKIP LOCKED, fenced leases, outbox, PostgresRelayHub)
│   ├── xqueue-server/          # Config resolver, TCP v3 server (TLS/SIGHUP/Unix/pipelining),
│   │                           # HTTP/REST/SSE/WS server (Axum), CloudAgent, bootstrap/drain
│   ├── xqueue-client/          # Unified Rust SDK (Embedded + TCP/TLS/Unix): Queue, Worker,
│   │                           # FlowProducer, JobScheduler, QueueEvents, Relay, Forwarder,
│   │                           # SimpleQueue, ConcurrencyPool, LockManager, Telemetry
│   ├── xqueue-workflow/        # Durable Workflow/Saga engine (12 DSL nodes, SQLite v3 + PG v2,
│   │                           # definitionHash, decision journaling, reverse compensation)
│   │                           # + Independent AgentJournal (SQLite 0x4251414a)
│   ├── xqueue-mcp/             # Native MCP server (stdio + Streamable HTTP, 79+3+3 tools,
│   │                           # 5 resources, 2 templates, 3 prompts, profiles, confirm guards)
│   └── xqueue-cli/             # `xqueue` & `xqueue-mcp` binaries (mimalloc), all CLI verbs,
│                               # `doctor --deep`, `top` live ratatui TUI (8 tabs, 4 themes)
└── benches/                    # Head-to-head RSS & throughput benchmarks vs bunqueue
```

## 3. Lock Hierarchy & Concurrency Invariants

Strict lock order (never inverted, never `await` while holding a sync shard lock):

```text
1. job_index (DashMap) -> 2. completed_ring -> 3. queue_shards[N] (sorted ascending for PUSHF) -> 4. processing_shards[N]
```

- `RelayManager` is completely decoupled and never acquires queue or processing shard locks.
- Persistence-before-RAM boundary: durable writes, `PUSHF`, terminal custom-ID retirements, `commitFailedJob`, and `RelayPublish` commit to storage before publishing in-memory state.
- Lease generation fencing: `is_lease_from_earlier_generation` (`job.started_at > lock.created_at`) + retired timeout/stall token maps prevent stale workers from double-completing jobs.

## 4. Verification Strategy

- **Zero-mock testing**: Every test exercises real engines, real SQLite WAL files, real TCP/HTTP/WS/SSE sockets, real S3 mock-free local HTTP server, and real PostgreSQL 18/19 Docker container.
- **Property & Fuzz testing**: `proptest` state-machine testing across job lifecycle, dedup, flows, groups, Relay topic matching, and malformed MessagePack fuzzing.
- **Official Conformance Gate**: Run `bunqueue`'s official `sdk/conformance` suite (`C01–C26`) with both TypeScript and Rust SDK drivers directly against `xqueue`.
- **Head-to-Head Benchmarks**: Measure 1M-job RSS (idle & backlog), bulk add, concurrent add, serial add, worker drain, pickup p50/p99 latency, delayed accuracy, retries, and SQLite WAL durable throughput against `bunqueue` on the same host.
