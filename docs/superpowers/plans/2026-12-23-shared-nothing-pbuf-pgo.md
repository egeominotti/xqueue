# Shared-Nothing Queue-Affinity, io_uring RecvMulti, and PGO Implementation Plan

> **For agentic workers:** Implementing inline per user approval under `/goal`. Steps use checkbox (`- [ ]`) syntax.

**Goal:** Deliver `x86-64-v3` + PGO builds, Linux `io_uring` `RecvMulti` + `IORING_REGISTER_PBUF_RING`, and Dragonfly-style Shared-Nothing Queue-Affinity with lock-free `N x N` SPSC cross-core routing and UUIDv7 shard co-location.

**Architecture:** Three independent, composable layers strictly preserving Clean Architecture, `<= 300` LOC per `.rs` file, and 100% protocol/storage parity (`26/26 x 4` conformance + `43/43` oracle).

**Tech Stack:** Rust 2024, `io-uring` 0.7 (`RecvMulti`, `register_buf_ring_with_flags`, `BufRingEntry`), `libc`, `llvm-tools` (`llvm-profdata`), Linux 6.12 KVM.

**Spec:** `docs/superpowers/specs/2026-12-23-shared-nothing-pbuf-pgo-design.md`

## Global Constraints

- Every `.rs` file under `crates/` strictly `<= 300` lines (`wc -l <= 300`).
- Zero new C dependencies (`musl` compatible).
- All Rust compilation, clippy, tests, profiling, and benchmarks run on fresh disposable 32-core / 32 GiB Debian 13 Proxmox KVM VMs (destroyed on exit).
- Graceful runtime fallback on Linux 5.10-5.18 (non-`pbuf_ring` kernels) and macOS/Windows (`tokio`).

## Review Focus

- `RecvMulti` buffer exhaustion (`-ENOBUFS`) must recycle and cleanly re-arm without dropping connections or leaking `bid`s.
- Disconnected socket while `PullBatch` is in-flight across SPSC must check `conn_dead` before claiming so zero active leases leak (`C23`/`C25`).
- Full SPSC ring (`1024` entries) must overflow locally instead of spinning or deadlocking two workers mutually pushing to each other.
- `BufRing` `mmap` memory must only be unmapped AFTER `unregister_buf_ring` and `drop(ring)` complete.
- UUIDv7 shard affinity bits must preserve RFC 9562 version (`7`), variant (`2`), and strict timestamp+counter monotonicity.

---

### Task 1: RFC 9562 UUIDv7 Shard Co-Location (`xqueue-core` + `xqueue-engine`)

**Files:**
- Modify: `crates/xqueue-core/src/id/job_id.rs`
- Modify: `crates/xqueue-core/src/id/mod.rs`
- Modify: `crates/xqueue-core/src/lib.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/push_plain.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/push_single.rs`
- Modify: `crates/xqueue-engine/src/memory_engine/push_batch.rs`

- [ ] **Step 1:** Add `generate_job_id_for_shard(shard: usize) -> CompactJobId` in `job_id.rs` embedding `shard & 0x3f` in byte 15 low 6 bits (leaving version/variant/counter intact) and update `CompactJobId::shard_for(n)` to read `b[15] as usize & (n - 1)` for `UuidV7` (power-of-2 `n`).
- [ ] **Step 2:** Wire `generate_job_id_for_shard(sidx)` in `push_plain.rs`, `push_single.rs`, and `push_batch.rs` so `shards[sidx]` and `processing_shards[pidx]` always co-locate on the same owner core.

### Task 2: Linux `io_uring` Registered Buffer Ring + `RecvMulti` (`xqueue-server`)

**Files:**
- Create: `crates/xqueue-server/src/tcp/uring/buf_ring.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/mod.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/worker.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/worker_io.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/conn.rs`

- [ ] **Step 1:** Implement `ProvidedBufRing` in `buf_ring.rs` (`128` entries x `8 KiB`, page-aligned `mmap`, `register_buf_ring_with_flags`, `slice(bid)`, `recycle(bid)`, `unregister_and_drop`).
- [ ] **Step 2:** Update `WorkerState` to store `buf_ring: Option<ProvidedBufRing>`, pass CQE `flags` into `on_recv`, arm `opcode::RecvMulti` when `buf_ring.is_some()`, handle `cqueue::more(flags)`, `cqueue::buffer_select(flags)`, and `-ENOBUFS` re-arm cleanly.
- [ ] **Step 3:** Unregister `buf_ring` before `drop(ring)` on shutdown and log `io=io_uring(N,pbuf)` when active.

### Task 3: Lock-Free SPSC Cross-Core Mesh & Shared-Nothing Queue-Affinity (`xqueue-server`)

**Files:**
- Create: `crates/xqueue-server/src/tcp/uring/spsc.rs`
- Create: `crates/xqueue-server/src/tcp/uring/mesh.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/mod.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/conn.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/conn_fast.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/conn_frames.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/worker.rs`
- Modify: `crates/xqueue-server/src/tcp/uring/worker_io.rs`

- [ ] **Step 1:** Implement cache-padded wait-free `SpscQueue<T>` (`1024` slots, `Acquire`/`Release` atomics, `Drop` cleanup) in `spsc.rs`.
- [ ] **Step 2:** Implement `CoreMesh` and `CoreMsg` (`PushMicroBatch`, `PushPlainBatch`, `PullBatch`, `AckBatch`, `ReplyFrame`) with `owner_core(queue)` / `owner_core_for_id(id)` routing and `conn_dead: Arc<AtomicBool>` lease-leak guard in `mesh.rs`.
- [ ] **Step 3:** Wire SPSC cross-core dispatch in `conn_fast.rs` (local core inline 0-hop; remote core 1 lock-free SPSC hop with local overflow fallback) and drain incoming SPSC requests/replies in `worker.rs` / `worker_io.rs`.

### Task 4: Reproducible `x86-64-v3` + 2-Stage PGO Build (`scripts/build-pgo.sh`) + Verification on 32-Core KVM

**Files:**
- Create: `scripts/build-pgo.sh`
- Modify: `scripts/proxmox-verify.sh` (test PGO + `x86-64-v3` build + `pbuf` + SPSC active + full parity + head-to-head + multi-conn benchmark)

- [ ] **Step 1:** Create `scripts/build-pgo.sh` (2-stage `profile-generate` -> fast TCP/HTTP workload training -> `llvm-profdata merge` -> `target-cpu=x86-64-v3` + `profile-use`).
- [ ] **Step 2:** Verify on fresh 32-core / 32 GiB Debian 13 Proxmox KVM VM: LOC `<= 300`, `clippy -D warnings`, `cargo test --workspace` + PG 19, PGO `x86-64-v3` release build, `26/26 x 4 CONFORMANT`, `43/43 ORACLE PASS`, head-to-head + 7-workload profile report.
