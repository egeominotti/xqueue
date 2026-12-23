# xqueue Architecture

Back to [AGENTS.md](../AGENTS.md).

`xqueue` is a high-performance Rust job queue, workflow engine, and pub/sub relay designed for minimal RAM footprint, predictable tail latency, multi-core scalability, and strict Clean Architecture modularity.

## 1. Architectural Principles

- **Clean Architecture and strict file-size budget (`<= 300` LOC/file):** Every `.rs` source and test file across all 8 crates is strictly `<= 300` lines, organized around Clean Architecture layers and segregated backend ports:
  - **Domain (`xqueue-core`):** Pure domain models, generational slab, quad-heap, group scheduler, limiters, dedup, Relay store, and zero-copy MessagePack v3 codec with zero I/O or async dependencies.
  - **Application / Ports (`xqueue-engine`):** Segregated backend ports (`CoreBackend`, `OpsBackend`, `RelayBackend` composed into `BrokerBackend`), `PersistenceSink` port, application services, and sharded in-memory engine modules.
  - **Persistence Adapters (`xqueue-storage`):** `SqliteStore` (schema v41), `S3BackupManager`, and `PostgresEngine` (PostgreSQL 17-19 HA schema v31 + PG Relay).
  - **Delivery Adapters (`xqueue-server`, `xqueue-mcp`, `xqueue-cli`):** Protocol v3 TCP/TLS/Unix, HTTP/REST/SSE/WS, CloudAgent, native MCP (`stdio` and Streamable HTTP), and CLI/`top` TUI calling exclusively through `Arc<dyn BrokerBackend>` or `ClientTransport`.
  - **SDK & Workflows (`xqueue-client`, `xqueue-workflow`, `sdk/typescript`):** Rust SDK (Embedded + TCP/TLS/Unix), zero-dependency TypeScript SDK (`xqueue-client`), 12-node durable Workflow/Saga engine, and independent `AgentJournal`.
- **Memory and hot-path design:**
  1. **Generational Arena Storage (`JobSlab`):** Every live job lives once in a flat `JobRecord` (`<= 144` bytes inline) addressed by an 8-byte `SlotKey(u32 idx, u32 gen)`. Cold optional fields (`depends_on`, `children_ids`, `repeat`, `stacktrace`, `timeline`, `telemetry`, `checkpoint_result`, `dedup_next`, `dlq_retry_state`, `deferred_failure`) spill into `Option<Box<JobExtras>>`.
  2. **Inline IDs and Interned Symbols:** `CompactJobId::UuidV7([u8; 16])` stores RFC 9562 UUIDv7 inline with 6-bit shard affinity in byte 15, direct 16-byte hashing, and zero heap allocation. Queue names, job names, capability tags, group IDs, and worker names are interned into compact `u32` IDs.
  3. **Zero-Copy Raw MessagePack Pass-Through:** Single-pass `FastFrame` scanner validates raw payload slices in-place without building `rmpv::Value` ASTs and preserves raw MessagePack bytes directly into output frames.
  4. **Indexed 4-ary Heap (`IndexedQuadHeap`):** Tracks `heap_pos: u32` directly on `JobRecord` for `O(log4 n)` deletion, reprioritization, and rescheduling with zero stale tombstones.
  5. **Intrusive O(1) Temporal Links:** `prev_temporal` / `next_temporal` slot links on `JobRecord` give O(1) removal and ordered traversal.
  6. **Thread-per-Core Linux `io_uring` & Adaptive Shared-Nothing Mesh:** On Linux 5.10+, plain TCP uses pinned `SO_REUSEPORT` `io_uring` workers (pure Rust `io-uring`, zero C deps), multishot `RecvMulti` with single-`mmap` `IORING_REGISTER_PBUF_RING` on Linux 5.19+, and an adaptive lock-free `N x N` SPSC cross-core mesh that routes multi-connection bursts (`> 4` connections) to each queue's exclusive owner core while executing low-concurrency connections locally without cross-core `eventfd` hops. macOS, Windows, TLS, Unix sockets, and older kernels automatically fall back to Tokio (`XQUEUE_TCP_IO_ENGINE=auto|io_uring|tokio`).
  7. **Sharded Multi-Core Engine:** `parking_lot::RwLock` per shard (`N = next_pow2(cpus).clamp(4, 64)`), synchronous critical sections with zero `await` under locks, lazy `SseHub` + 32-sharded `EventsManager`, and `mimalloc` global allocator.
  8. **Hot-Reloadable TLS (`ArcSwap<TlsAcceptor>`):** `SIGHUP` validates PEM certificates and atomically swaps TLS acceptors for TCP and HTTP without dropping active connections.

## 2. Workspace Layout

```text
xqueue/
├── Cargo.toml                  # Workspace root (Edition 2024, MSRV 1.85+)
├── crates/
│   ├── xqueue-core/            # Domain models, JobSlab, IndexedQuadHeap, GroupScheduler,
│   │                           # limiters, DLQ, dedup, RelayStore, MessagePack v3 codec
│   ├── xqueue-engine/          # ISP backend ports, ShardedMemoryEngine, recovery, events,
│   │                           # JobStreamManager, waiters, workers, webhooks, cron,
│   │                           # RelayManager, Prometheus exporter, background loops
│   ├── xqueue-storage/         # SqliteStore (v41 + WriteBuffer), S3BackupManager,
│   │                           # PostgresEngine (PG 17-19 HA v31 + PG Relay)
│   ├── xqueue-server/          # Config resolver, auth/CORS/rate-limit/TLS, TCP/TLS/Unix
│   │                           # Protocol v3 server, HTTP/REST/SSE/WS server, CloudAgent
│   ├── xqueue-client/          # Rust SDK (Embedded + TCP/TLS/Unix)
│   ├── xqueue-workflow/        # 12-node Workflow/Saga engine + SQLite/PG stores + AgentJournal
│   ├── xqueue-mcp/             # Native MCP JSON-RPC 2.0 server (stdio + Streamable HTTP)
│   └── xqueue-cli/             # xqueue & xqueue-mcp binaries (mimalloc), CLI, doctor, top TUI
├── sdk/typescript/             # Zero-dependency TypeScript SDK (xqueue-client)
├── docs/                       # Architecture, protocol, storage, workflows/MCP, testing docs
├── install.sh / install.ps1    # Cross-platform installers (macOS, Linux + systemd, Windows)
└── .github/workflows/          # CI and cross-platform release pipelines
```

## 3. Lock Hierarchy and Concurrency Invariants

Strict lock ordering (never inverted, never `await` while holding a sync shard lock):

```text
1. job_index (DashMap) -> 2. completed_ring -> 3. queue_shards[N] (sorted ascending for PUSHF) -> 4. processing_shards[N]
```

- `RelayManager` is completely decoupled and never acquires queue or processing shard locks.
- Persistence-before-RAM boundary: durable writes, `PUSHF`, terminal custom-ID retirements, `commitFailedJob`, and `RelayPublish` commit to storage before exposing in-memory state.
- Lease generation fencing (`started_at > lock.created_at` plus retired timeout/stall token maps) prevents stale workers from double-completing jobs.
