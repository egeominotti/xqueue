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

Measured on Linux KVM (Debian 13, 32 vCPU, `x86-64-v3`, `v0.1.6` Wave 5 profiling suite):

| Benchmark | Result |
| :--- | :--- |
| Release archive size | 5.0–5.4 MB (`darwin`), 5.5–6.1 MB (`linux`); `xqueue-mcp` 2.5–2.8 MB |
| Idle RAM | 24.3 MiB (`tokio`), 35.3 MiB (`io_uring`) |
| Pipelined push x48 (100k) | 283,604 jobs/s (p50 0.140 ms, p99 0.920 ms) |
| Multi-connection push 32x16 (100k) | 347,781 jobs/s (`io_uring`, 0.49 allocs/op), 353,152 jobs/s (`tokio` 8q) |
| Bulk push x100 (200k) | 724,044 jobs/s (wire), 651,490 jobs/s (`xqueue-client` `Queue.addBulk`) |
| Bulk enqueue (1M jobs) | 2,654,403 jobs/s (`io_uring`); 300.2 MiB RSS (~290 B/job on `tokio`) |
| Full drain 4 workers (100k) | 304,304 jobs/s (wire), 277,466 jobs/s (groups + tags), 188,073 jobs/s (TS SDK `Worker`) |
| HTTP REST | 90,314 jobs/s single push, 408,196 ops/s batch drain (`1.48 allocs/op`) |
| Relay pub/sub fanout (30k) | 156,382 msg/s wildcard, 147,601 msg/s exact (`4.1 allocs/op`) |
| SQLite WAL | 58,497 ops/s buffered drain (p99 13.9 ms), 19,144 jobs/s durable x16 (ACID group commit) |
| PostgreSQL 19 HA | 8,999 ops/s concurrent push + drain (p99 3.26 ms) |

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

`v0.1.8`, MIT License.
