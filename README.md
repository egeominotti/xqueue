<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/xqueue-logo.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/xqueue-logo-light.svg" />
    <img alt="xqueue" src="./assets/xqueue-logo-light.svg" width="820" />
  </picture>
</p>

<p align="center">
  Fast, low-memory job queue, workflow engine, and pub/sub relay written in Rust.
</p>

## Features

- **Low memory and high throughput:** Written in Rust with minimal RAM usage, Linux `io_uring` support, and predictable latency.
- **Multi-protocol transport:** TCP, TLS, Unix sockets, HTTP REST, SSE, WebSockets, and Prometheus metrics.
- **Flexible storage:** Run in memory, with SQLite WAL (plus S3 backups), or with multi-broker PostgreSQL HA.
- **Complete queue primitives:** Priorities, delays, retries with backoff and jitter, DLQ, rate limits, concurrency, groups, flows, crons, webhooks, and live job streaming.
- **Workflows and relay:** Deterministic saga workflows with compensation and NATS-style wildcard pub/sub relay.
- **SDKs, MCP, and CLI built in:** Rust and TypeScript SDKs (`xqueue-client`), native MCP server (`stdio` and HTTP), CLI tools, diagnostics (`doctor`), and live terminal monitor (`top`).

## Benchmarks

Measured on Linux KVM (Debian 13, 32 vCPU, `x86-64-v3` + PGO `v0.1.2` release binary):

| Benchmark | Result |
| :--- | :--- |
| Idle RAM | 26.67 MiB (`io_uring`), 18.84 MiB (`tokio`) |
| Serial push (10k) | 21,174 jobs/s (p50 0.044 ms, p99 0.067 ms) |
| Pipelined push x48 (50k) | 309,909 jobs/s (p50 0.133 ms, p99 0.884 ms) |
| Multi-connection push 32x16 (64k) | 336,244 jobs/s (`tokio`), 258,476 jobs/s (`io_uring`) |
| Bulk push x100 (100k) | 1,229,022 jobs/s |
| Bulk enqueue (1M jobs) | 3,241,641 jobs/s (`io_uring`); 410.48 MiB RSS (~411 B/job on `tokio`) |
| Full drain 4 workers (50k) | 356,110 jobs/s |
| HTTP REST push x16 (10k) | 136,163 req/s (p50 0.102 ms, p99 0.253 ms) |
| Native Relay pub/sub (20k live fan-out) | 118,664 msgs/s (20,000/20,000 lossless) |
| Durable SQLite WAL (2k) | 11,566 jobs/s (`io_uring`, 45.63 MiB), 10,260 jobs/s (`tokio`, 38.01 MiB) |
| PostgreSQL 19 HA bulk x100 / drain 4w | 33,348 jobs/s bulk, 13,227 jobs/s drain (29.61 MiB idle RSS) |

## Install

```bash
# macOS / Linux
curl -fsSL https://raw.githubusercontent.com/egeominotti/xqueue/main/install.sh | sh

# Linux systemd service
curl -fsSL https://raw.githubusercontent.com/egeominotti/xqueue/main/install.sh | sudo sh -s -- --systemd
```

```powershell
# Windows (PowerShell)
irm https://raw.githubusercontent.com/egeominotti/xqueue/main/install.ps1 | iex
```

## Quick Start

```bash
# Build
cargo build --release --bin xqueue --bin xqueue-mcp

# Run in memory
XQUEUE_STORAGE_DRIVER=memory ./target/release/xqueue

# Run with SQLite
XQUEUE_STORAGE_DRIVER=sqlite XQUEUE_DATA_PATH=./data/xqueue.db ./target/release/xqueue

# Run with PostgreSQL
XQUEUE_STORAGE_DRIVER=postgres \
  XQUEUE_POSTGRES_URL="postgres://user:pass@127.0.0.1:5432/xqueue" \
  ./target/release/xqueue
```

### CLI

```bash
./target/release/xqueue push emails '{"to":"user@example.com"}' --name welcome
./target/release/xqueue top
./target/release/xqueue doctor --deep
```

## Docs

- [AGENTS.md](./AGENTS.md)
- [Architecture](./docs/architecture.md)
- [Protocols & APIs](./docs/protocol.md)
- [Storage Backends](./docs/storage.md)
- [Workflows & MCP](./docs/workflows-mcp.md)
- [Testing & Releases](./docs/testing-and-release.md)
- [TypeScript SDK](./sdk/typescript/README.md)

## Status

`v0.1.2`, MIT License.
