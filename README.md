<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/xqueue-logo.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/xqueue-logo-light.svg" />
    <img alt="xqueue" src="./assets/xqueue-logo-light.svg" width="820" />
  </picture>
</p>

<p align="center">
  Fast, low-memory job queue, workflow engine, and pub/sub relay written in Rust.<br/>
  Drop-in wire-compatible with <code>bunqueue</code>.
</p>

## Features

- **Low memory and high throughput:** Written in Rust for minimal RAM usage and predictable latency.
- **Full protocol compatibility:** TCP, TLS, Unix sockets, HTTP REST, SSE, WebSockets, and Prometheus metrics.
- **Flexible storage:** Run in memory, with SQLite WAL (plus S3 backups), or with multi-broker PostgreSQL HA.
- **Complete queue primitives:** Priorities, delays, retries with backoff and jitter, DLQ, rate limits, concurrency, groups, flows, crons, webhooks, and live job streaming.
- **Workflows and relay:** Deterministic saga workflows with compensation and NATS-style wildcard pub/sub relay.
- **MCP and CLI built in:** Native MCP server (`stdio` and HTTP), CLI tools, diagnostics (`doctor`), and live terminal monitor (`top`).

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
BUNQUEUE_STORAGE_DRIVER=memory ./target/release/xqueue

# Run with SQLite
BUNQUEUE_STORAGE_DRIVER=sqlite BUNQUEUE_DATA_PATH=./data/xqueue.db ./target/release/xqueue

# Run with PostgreSQL
BUNQUEUE_STORAGE_DRIVER=postgres \
  BUNQUEUE_POSTGRES_URL="postgres://user:pass@127.0.0.1:5432/xqueue" \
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

## Status

Pre-release (`v0.0.0`), MIT License.
