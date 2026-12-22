<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/xqueue-logo.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/xqueue-logo-light.svg" />
    <img alt="xqueue — High-throughput job and message queue in Rust" src="./assets/xqueue-logo-light.svg" width="840" />
  </picture>
</p>

<p align="center">
  <strong>High-performance, low-memory job queue, workflow engine, and relay broker written in Rust.</strong><br/>
  Wire-compatible drop-in implementation of <code>bunqueue</code> Protocol v3 with Clean Architecture and strict <code>&lt;= 300</code> LOC/file modularity.
</p>

---

## Highlights

- **Ultra-Compact Slab & Sharded Engine**: 64-shard `ShardedMemoryEngine`, `<= 144`-byte inline `JobRecord` slab (`Box<JobExtras>` cold spill), 24-byte inline `CompactJobId` (UUIDv7), `IndexedQuadHeap`, intrusive temporal lists, and `mimalloc` global allocator.
- **Full Wire & API Parity**:
  - **TCP / TLS / Unix Protocol v3**: all **146 commands** (`Hello`, pipelined `reqId`, `PUSH`/`PUSHB`/`PUSHF`, `PULL`/`PULLB`, `ACK`/`ACKB`, `FAIL`, locks, heartbeats, `KeepJobs`, backoff/jitter, groups, weighted TPM, capability tags, `JobStream`, `Cron`, `DLQ`, `Workers`, `Webhooks`, `Native Relay`, live subscriptions).
  - **HTTP / REST / SSE / WebSocket (`:6790`)**: all **90 routes**, Prometheus `/prometheus`, health/readiness probes, `Dashboard`, `SSE` replay, `WS` wildcard `Subscribe`/`Unsubscribe`, CORS/CSRF/rate-limit security, hot-reload TLS (`SIGHUP`), and `CloudAgent` (`zstd` + MessagePack + HMAC + remote WS commands).
- **Dual Storage Backends**:
  - **SQLite WAL (schema v41)**: double-buffered `WriteBuffer`, immediate ACID path (`durable: true`, `PUSHF`, `RelayPublish`), 5-phase crash recovery, and automated SigV4 S3 backup/restore (`VACUUM INTO` + gzip + SHA-256).
  - **PostgreSQL 17–19 HA (schema v31)**: active-active multi-broker `FOR UPDATE SKIP LOCKED`, fenced leases, `LISTEN/NOTIFY` cross-broker wakeup, `PUSHF` DAGs + all 4 child-failure policies, atomic DB `JobStream`, background `Cron`, and PG Native Relay.
- **Workflow / Saga Engine & `AgentJournal`**: 12-node deterministic DSL (`step`, `parallel`, `branch`, `waitFor`, `sleep`, `sleepUntil`, `map`, `forEach`, `doUntil`, `doWhile`, `subWorkflow`, `pivot`), reverse & recursive sub-workflow compensation, plus binary-compatible SQLite `AgentJournal` (`0x4251414a`, `O_NOFOLLOW`, CAS effects).
- **Native MCP Server (`xqueue-mcp`)**: `stdio` and Streamable HTTP (`127.0.0.1:6791/mcp`), all **85 tools** with full JSON Schemas, 5 resources + 2 URI templates, live-backed prompts, `agent` profile (`dynamic` + exact-target `destructive` confirm guard), SSRF-safe HTTP handlers, and `--doctor`.
- **CLI & Live TUI**: single `xqueue` binary with full admin/client commands, `doctor --deep`, and `ratatui` live `top` dashboard (8 tabs, 4 themes).

---

## Clean Architecture Workspace

Every `.rs` file across all 8 crates (`src/` and `tests/`) is strictly **`<= 300` lines**, organized around segregated domain ports (`CoreBackend`, `OpsBackend`, `RelayBackend`):

| Crate | Responsibility |
| :--- | :--- |
| `crates/xqueue-core` | Domain types, `JobSlab`, `CompactJobId`, `IndexedQuadHeap`, `GroupScheduler`, limiters, DLQ, dedup, `RelayStore`, zero-copy MessagePack v3 codec |
| `crates/xqueue-engine` | ISP backend ports, `ShardedMemoryEngine`, 5-phase recovery, events, job streams, waiters, workers, SSRF-safe webhooks, cron, relay manager, Prometheus |
| `crates/xqueue-storage` | SQLite WAL v41 store, SigV4 S3 backup/restore, PostgreSQL 17–19 active-active HA v31 engine |
| `crates/xqueue-server` | Layered config, auth/CORS/rate-limit/hot-TLS, TCP/TLS/Unix Protocol v3 server, `axum` HTTP/REST/SSE/WS server, `CloudAgent` |
| `crates/xqueue-client` | Rust SDK (`Embedded` + multiplexed `Tcp`/TLS/Unix, `Queue`, `FlowProducer`, `Worker`, `QueueEvents`, `RelayClient`, edge SQLite `Forwarder`) |
| `crates/xqueue-workflow` | 12-node Workflow/Saga DSL + SQLite/PG persistence + independent `AgentJournal` (`0x4251414a`) |
| `crates/xqueue-mcp` | Native JSON-RPC 2.0 MCP server (`stdio` + Streamable HTTP, 85 tools, resources, prompts) |
| `crates/xqueue-cli` | `xqueue` & `xqueue-mcp` binaries (`mimalloc`), CLI verbs, `doctor --deep`, `ratatui` `top` TUI |

See [docs/architecture.md](./docs/architecture.md) for detailed module boundaries and concurrency invariants.

---

## Quick Start

### Build from source

```bash
cargo build --release --bin xqueue --bin xqueue-mcp
```

### Start the broker

```bash
# In-memory mode
BUNQUEUE_STORAGE_DRIVER=memory ./target/release/xqueue

# Durable SQLite WAL mode
BUNQUEUE_STORAGE_DRIVER=sqlite BUNQUEUE_DATA_PATH=./data/xqueue.db ./target/release/xqueue

# PostgreSQL 17-19 HA mode
BUNQUEUE_STORAGE_DRIVER=postgres \
  BUNQUEUE_POSTGRES_URL="postgres://bunqueue:bunqueue@127.0.0.1:5432/bunqueue" \
  ./target/release/xqueue
```

### CLI, Diagnostics & Live TUI

```bash
./target/release/xqueue push emails '{"to":"user@example.com"}' --name welcome
./target/release/xqueue doctor --deep
./target/release/xqueue top
./target/release/xqueue-mcp --doctor
```

---

## Verification & Benchmarks

Automated end-to-end verification runs on a fresh Debian 13 Linux KVM VM via [`scripts/proxmox-verify.sh`](./scripts/proxmox-verify.sh):

1. Strict `<= 300` LOC/file gate & `cargo clippy --workspace --all-targets -- -D warnings`
2. Full `cargo test --workspace` including real PostgreSQL 19 multi-broker HA tests
3. Official `bunqueue` Protocol v3 SDK conformance suite (`C01–C26`) on SQLite WAL & PostgreSQL 19
4. Live differential oracle suite ([`benches/oracle_diff.ts`](./benches/oracle_diff.ts), `O01–O22`) running `bunqueue` v2.10.2 and `xqueue` side-by-side
5. Head-to-head RAM (`VmRSS` + `VmSwap` at idle, 200k, and 1M jobs), throughput, and latency benchmarks ([`benches/head_to_head.ts`](./benches/head_to_head.ts))

*(Verified Linux KVM benchmark tables will be added directly below once the current Proxmox verification run completes.)*

---

## Status

Pre-release development (`v0.0.0`). MIT License.
