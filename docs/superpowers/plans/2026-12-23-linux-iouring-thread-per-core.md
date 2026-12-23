# Linux Thread-per-Core `io_uring` TCP Transport Implementation Plan

**Goal:** Add a Linux-only thread-per-core `io_uring` TCP transport (`SO_REUSEPORT` + pure-Rust `io-uring` + `eventfd` async bridge) paired with optional synchronous fast paths on `CoreBackend`, zero-allocation direct MessagePack replies, plain `PUSH` micro-batching, and linearizable 32-core `pull_select` publication.

**Architecture:** `ShardedMemoryEngine` exposes optional default sync fast-path methods on `CoreBackend` (bypassing `async_trait` `Box::pin`), `tcp_dispatch/reply.rs` encodes hot replies directly via `rmp::encode`, `tcp/connection.rs` uses inline fast-path dispatch for portable transports, and `tcp/uring/{mod,worker,conn,bridge}.rs` runs one pinned `io_uring` ring per Linux core with automatic Tokio fallback on non-Linux, TLS, Unix sockets, or restricted kernels.

**Tech Stack:** Rust 1.85+, `io-uring` 0.7 (Linux-only pure-Rust raw syscalls, zero `liburing` C deps), `socket2`, `libc`, `bytes`, `rmp`, `rmpv`, `tokio`.

**Spec:** `docs/superpowers/specs/2026-12-23-linux-iouring-thread-per-core-design.md`

## Global Constraints
- Strict file-size cap: every `.rs` file under `crates/` must remain `<= 300` lines.
- Clean Architecture: zero storage leakage into `xqueue-server`; optional default sync methods live on `CoreBackend`.
- Zero C `liburing` FFI; must compile cleanly for macOS, Windows, Linux glibc, and Linux static `musl`.
- Zero clippy warnings (`cargo clippy --workspace --all-targets -- -D warnings`) and 100% pass across all workspace tests, `C01-C26` SQLite/PG19 conformance, and `O01-O22` live differential oracle.

## Review Focus
- `io_uring` buffer ownership soundness: every `Recv` and `Send` SQE uses a dedicated pinned buffer inside `UringConn` (`recv_buf` / `send_inflight`) that is never reallocated or dropped until its CQE returns or the ring is drained on shutdown.
- Pipelined subscription ordering & `MAX_IN_FLIGHT_PER_CONN = 50`: sync subscriptions run inline; async subscriptions (`SubscribeJobStream`, `RelaySubscribe`) and `in_flight >= 50` pause per-connection parsing and re-arm `Recv` on `BridgeEvent` wakeup via `eventfd`.
- Partial error isolation during pipelined `PUSH`: only contiguous plain `PUSH` frames (`!durable`, no `custom_id`/`unique_key`/`debounce_id`/`depends_on`/`parent_id`/`group_max_size`, rate-limit allowed) merge into `try_push_batch_sync`; any non-plain or failing frame flushes the batch and runs individually.
- Zero `current_thread` Tokio deadlock on shutdown: `TcpServerHandle::stop(self)` is `async fn stop(self)` joining worker threads inside `spawn_blocking` and awaiting spawned `release_client_jobs` tasks cleanly.
- Linearizable `Queue -> Processing` on 32 cores: `processing_shards[pidx]` insertion and `job_index` update occur inside `shards[sidx].write()` before releasing the queue shard lock.

---

### Task 1: Linearizable `pull_select` & Optional Sync Fast-Path on `CoreBackend`
**Files:**
- Modify: `crates/xqueue-engine/src/backend/core_port.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/core_backend_impl.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/push_single.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/push_batch.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/ack_ops.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/ack_batch_ops.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/retention_ops.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/pull_select.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/pull_batch.rs`

- [ ] Add `try_push_sync`, `try_push_batch_sync`, `try_ack_sync`, `try_ack_batch_sync`, and `try_get_state_sync` default methods returning `None` on `CoreBackend`.
- [ ] Expose synchronous `push_sync`, `push_batch_sync`, `ack_sync`, `ack_batch_sync` on `ShardedMemoryEngine` (sync `schedule_repeat_successor_sync`), wiring `CoreBackend` impls (`durable: true` returns `None` from `try_push_sync` so WAL sync stays off hot path if needed; all non-durable Memory+SQLite run inline).
- [ ] Move `processing_shards` + `job_index` publication inside `try_claim_batch_sync` under `shards[sidx].write()` via helper `publish_claimed_under_shard_lock` in `pull_batch.rs`, keeping expired DLQ persistence outside shard lock.
- [ ] Verify LOC `<= 300`, `cargo clippy`, and `cargo test -p xqueue-engine`.

### Task 2: Direct `rmp::encode` Replies, Fast-Path Dispatcher & Config
**Files:**
- Modify: `crates/xqueue-server/Cargo.toml` (add `[target.'cfg(target_os = "linux")'.dependencies] io-uring = "0.7"`)
- Modify: `crates/xqueue-server/src/config/types.rs` (`TcpIoEngine` + `tcp_io_engine` + `tcp_workers`)
- Modify: `crates/xqueue-server/src/config/env.rs` (`XQUEUE_TCP_IO_ENGINE`, `XQUEUE_TCP_WORKERS`)
- Modify: `crates/xqueue-server/src/tcp_dispatch/reply.rs` (direct `rmp::encode` for `json_ok` and `json_ok_id`, plus `encode_ok_ids_reply`)
- Create: `crates/xqueue-server/src/tcp_dispatch/fast_path.rs` (`try_dispatch_sync` + `try_parse_plain_push` for zero-spawn inline execution & plain `PUSH` micro-batching)
- Modify: `crates/xqueue-server/src/tcp_dispatch/mod.rs` (export `fast_path`)
- Modify: `crates/xqueue-server/src/tcp/connection.rs` (use `try_dispatch_sync` inline before spawning Tokio tasks, accelerating macOS/Windows/TLS/Unix too)

- [ ] Implement direct MessagePack `json_ok`, `json_ok_id`, and `encode_ok_ids_reply`.
- [ ] Implement `fast_path.rs` (`<= 240` lines) handling `Ping`, `GetState`, `PUSH`, `PUSHB`, `ACK`, `ACKB` synchronously when supported by `CoreBackend`.
- [ ] Wire inline fast path in `tcp/connection.rs` and add `TcpIoEngine` config parsing.
- [ ] Verify LOC `<= 300`, `cargo clippy`, and `cargo test -p xqueue-server`.

### Task 3: Linux Thread-per-Core `io_uring` TCP Transport & Async `stop()`
**Files:**
- Create: `crates/xqueue-server/src/tcp/uring/mod.rs`
- Create: `crates/xqueue-server/src/tcp/uring/worker.rs`
- Create: `crates/xqueue-server/src/tcp/uring/conn.rs`
- Create: `crates/xqueue-server/src/tcp/uring/bridge.rs`
- Modify: `crates/xqueue-server/src/tcp/mod.rs`
- Modify: `crates/xqueue-server/src/tcp/server.rs` (async `TcpServerHandle::stop(self)`, Linux `Auto`/`IoUring` dispatch with seamless Tokio fallback)
- Modify: `crates/xqueue-server/src/bootstrap.rs` (`self.tcp.stop().await`, pass `tcp_io_engine`/`tcp_workers`, log active TCP I/O engine)

- [ ] Build `uring/bridge.rs`: `BridgeEvent`, `EventFdNotifier`, Tokio async command dispatch & subscription helpers, `MAX_IN_FLIGHT_PER_CONN` tracking, disconnect teardown spawning `release_client_jobs`.
- [ ] Build `uring/conn.rs`: Protocol v3 frame decoder on reusable `8 KiB` `BytesMut`, auth/rate-limit gates, contiguous plain `PUSH` micro-batching via `try_push_batch_sync`, inline fast-path execution, paused parsing for async subs / `in_flight >= 50`, coalesced outbound `BytesMut`.
- [ ] Build `uring/worker.rs`: per-core `IoUring` (`1024` SQEs), pinned `recv_buf`/`send_inflight` slots, `eventfd` wakeup, `Accept`/`Recv`/`Send`/`Close` SQE/CQE loop, graceful SQE cancel & drain on stop.
- [ ] Build `uring/mod.rs`: `SO_REUSEPORT` listeners, all-or-nothing ring pre-allocation for safe `Auto` fallback, `sched_setaffinity` worker spawning, `async fn stop()`.
- [ ] Verify LOC `<= 300`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`.

### Task 4: 32-Core Proxmox Verification (io_uring + Tokio fallback + Benchmarks)
- [ ] Run fresh 32-core / 32 GiB Debian 13 Proxmox KVM verification (`proxmox-verify.sh`), confirming:
  - `io=io_uring(32)` active on Linux,
  - `26/26 CONFORMANT` on SQLite WAL & PG 19 for both official driver and `xqueue-client`,
  - `43/43` live differential oracle parity (`O01-O22`),
  - `XQUEUE_TCP_IO_ENGINE=tokio` fallback smoke test passes,
  - Head-to-head benchmarks on 32-core KVM (capture final throughput & RAM numbers).

### Task 5: Full Standalone De-Branding Sweep & Final Proxmox Verification + Push
- [x] Complete standalone branding cleanup across `crates/`, `.github/`, `scripts/`, `benches/`, `docs/`.
- [ ] Run final standalone 32-core / 32 GiB Proxmox Debian 13 KVM verification on de-branded `xqueue` + `xqueue-client`.
- [ ] Verify `qm list` on Proxmox shows 0 disposable VMs remaining.
- [ ] Update `README.md` with concise, zero-em-dash verified benchmark table, commit & push cleanly to `origin main` (version `0.0.0`, no tags/releases).
