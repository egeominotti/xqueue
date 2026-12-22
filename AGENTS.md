# AGENTS.md

Engineering rules and documentation map for `xqueue`.

## Core Invariants

1. **Oracle parity with `bunqueue` v2.10.2:** Every wire command, HTTP endpoint, storage invariant, workflow rule, and MCP tool must match `bunqueue` behavior identically. Always verify against the real implementation before changing contracts.
2. **Strict file-size limit (`<= 300` lines):** Every `.rs` file under `crates/` (both `src/` and `tests/`) must remain strictly `<= 300` lines (`wc -l <= 300`). Split cohesive helper modules before approaching the cap.
3. **Clean Architecture & segregated ports:** Keep transport/adapters (`xqueue-server`, `xqueue-cli`, `xqueue-mcp`) decoupled from engines (`xqueue-engine`, `xqueue-storage`) through `CoreBackend`, `OpsBackend`, and `RelayBackend`. Never leak storage internals into transport handlers.
4. **Low RAM & hot-path discipline:** Preserve compact inline `JobRecord` slab layout (`<= 144` bytes with cold `Box<JobExtras>` spill), inline 24-byte `CompactJobId`, `mimalloc` global allocator, and zero-copy MessagePack paths.
5. **Zero mocks for core verification:** Integration tests run against real engines, real SQLite WAL databases, real TCP/HTTP/TLS sockets, and real PostgreSQL 19 instances.
6. **Clean verification before claiming done:**
   - LOC gate: `find crates -name '*.rs' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300'` (must be empty)
   - Lint gate: `cargo clippy --workspace --all-targets -- -D warnings`
   - Test gate: `cargo test --workspace` (with `BUNQUEUE_TEST_POSTGRES_URL` set on Linux/CI/Proxmox)
   - End-to-end Proxmox VM gate: `./scripts/proxmox-verify.sh`

## Project Documentation Map

- [docs/architecture.md](./docs/architecture.md): 8-crate workspace layout, Clean Architecture boundaries, slab/heap/group internals, and lock ordering.
- [docs/protocol.md](./docs/protocol.md): TCP Protocol v3 (146 commands), HTTP REST (90 routes), SSE/WS subscriptions, Prometheus exposition, security guards, and CloudAgent.
- [docs/storage.md](./docs/storage.md): SQLite WAL schema v41, WriteBuffer, 5-phase crash recovery, S3 backup/restore, and PostgreSQL 17-19 active-active HA schema v31.
- [docs/workflows-mcp.md](./docs/workflows-mcp.md): 12-node Workflow/Saga engine, `AgentJournal` binary format, and native MCP server (`stdio` and Streamable HTTP, 85 tools).
- [docs/testing-and-release.md](./docs/testing-and-release.md): Proxmox Debian 13 verification pipeline, `C01-C26` conformance, `O01-O22` live differential oracle, comparative benchmarks, and release packaging.

## Repository Layout

- `crates/xqueue-core`: Domain models, `JobSlab`, `IndexedQuadHeap`, `GroupScheduler`, limiters, DLQ, dedup, `RelayStore`, MessagePack v3 codec.
- `crates/xqueue-engine`: ISP backend ports (`CoreBackend`, `OpsBackend`, `RelayBackend`), `ShardedMemoryEngine`, recovery, events, job streams, waiters, workers, webhooks, cron, relay manager, Prometheus.
- `crates/xqueue-storage`: `SqliteStore` (v41), `S3BackupManager`, `PostgresEngine` (v31).
- `crates/xqueue-server`: Config resolution, auth/CORS/rate-limit/hot-TLS, TCP/TLS/Unix server, HTTP/SSE/WS server, `CloudAgent`.
- `crates/xqueue-client`: Rust SDK (`Embedded` + multiplexed `Tcp`/TLS/Unix, `Queue`, `FlowProducer`, `Worker`, `QueueEvents`, `RelayClient`, edge SQLite `Forwarder`).
- `crates/xqueue-workflow`: Workflow/Saga DSL + SQLite/PostgreSQL stores + independent `AgentJournal`.
- `crates/xqueue-mcp`: Native MCP JSON-RPC 2.0 server (`stdio` + Streamable HTTP).
- `crates/xqueue-cli`: `xqueue` and `xqueue-mcp` binaries, CLI verbs, `doctor --deep`, `ratatui` `top` TUI.
- `benches/`: Live differential oracle (`oracle_diff.ts`, `oracle_diff_extra.ts`) and head-to-head benchmarks (`head_to_head.ts`).
- `scripts/`: Automated Proxmox Debian 13 KVM verification runner (`proxmox-verify.sh`).
- `install.sh` / `install.ps1`: Cross-platform installers (macOS, Linux glibc/musl + systemd, Windows PowerShell).
