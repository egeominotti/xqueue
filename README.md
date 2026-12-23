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

Measured on Linux KVM (Debian 13, 32 vCPU, `x86-64-v3` + PGO release build):

| Benchmark | Result |
| :--- | :--- |
| Idle RAM | 31.85 MiB |
| Serial push (10k) | 20,962 jobs/s (p50 0.046 ms, p99 0.063 ms) |
| Pipelined push x48 (50k) | 309,270 jobs/s (p50 0.130 ms, p99 0.996 ms) |
| Multi-connection push 32x16 (64k) | 270,615 jobs/s |
| Bulk push x100 (100k) | 1,022,217 jobs/s |
| Bulk enqueue (1M jobs) | 2,039,569 jobs/s (426.57 MiB RSS, ~414 B/job) |
| Full drain 4 workers (50k) | 340,268 jobs/s |
| Durable SQLite WAL (2k) | 8,114 jobs/s (55.80 MiB RSS) |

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

Pre-release (`v0.0.0`), MIT License.
