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

---

## Features

- **Low memory, high throughput** — built in Rust for predictable latency and minimal RAM footprint.
- **Full protocol parity** — TCP, TLS, Unix sockets, HTTP REST, SSE, WebSockets, and Prometheus metrics.
- **Flexible storage** — run in-memory, durable SQLite WAL (with S3 backups), or multi-broker PostgreSQL HA.
- **Advanced queueing** — priorities, delays, retries with backoff/jitter, DLQ, rate limits, concurrency, groups, flows/DAGs, crons, webhooks, and live job streaming.
- **Workflows & Relay** — deterministic saga workflows with compensation and NATS-style wildcard pub/sub relay.
- **MCP & CLI included** — built-in MCP server (`stdio` and HTTP), CLI tools, diagnostics (`doctor`), and live terminal dashboard (`top`).

## Quick Start

```bash
# Build
cargo build --release --bin xqueue --bin xqueue-mcp

# Run in-memory
BUNQUEUE_STORAGE_DRIVER=memory ./target/release/xqueue

# Run with SQLite
BUNQUEUE_STORAGE_DRIVER=sqlite BUNQUEUE_DATA_PATH=./data/xqueue.db ./target/release/xqueue

# Run with PostgreSQL
BUNQUEUE_STORAGE_DRIVER=postgres \
  BUNQUEUE_POSTGRES_URL="postgres://user:pass@127.0.0.1:5432/xqueue" \
  ./target/release/xqueue
```

### CLI & Dashboard

```bash
./target/release/xqueue push emails '{"to":"user@example.com"}' --name welcome
./target/release/xqueue top
./target/release/xqueue doctor --deep
```

## Documentation

- Architecture & internals: [docs/architecture.md](./docs/architecture.md)

## Status

Pre-release (`v0.0.0`) · MIT License
