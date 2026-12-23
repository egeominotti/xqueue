# Linux Shared-Nothing Queue-Affinity, io_uring RecvMulti Buffer Ring, and x86-64-v3 PGO Design

## Intent & Goals

Push `xqueue` Linux throughput and cache locality to systems-level limits without altering any business logic, wire protocol, or Clean Architecture boundary:

1. **Build `x86-64-v3` (AVX2/BMI2) + 2-Stage Profile-Guided Optimization (PGO):** reproducible script `scripts/build-pgo.sh` + Proxmox release/benchmark integration delivering +5-15% free CPU efficiency via LLVM branch/I-cache layout tuned on real `PUSH`/`PUSHB`/`PULLB`/`ACKB` traces.
2. **Linux `io_uring` Multishot Receive (`RecvMulti`) + Registered Provided Buffer Ring (`IORING_REGISTER_PBUF_RING`):** eliminates per-packet `Recv` SQE re-arming on active sockets with automatic runtime probe and graceful fallback to single-shot `Recv` on Linux 5.10-5.18.
3. **Shared-Nothing Queue-Affinity Engine (Dragonfly-style Approach A):** lock-free cache-aligned `N x N` SPSC cross-core mesh + `eventfd` wakeup routing hot queue operations (`PlainPush`, `PlainPushBatch`, `FastPullBatch`, `PlainAckBatch`) to the exclusive owner core (`owner = shard % N`), paired with RFC 9562 UUIDv7 shard-affinity bits so `shards[sidx]`, `processing_shards[pidx]`, and `events.rings[ridx]` stay co-located on one CPU core.

## Non-Goals & Anti-Goals

- Never break Clean Architecture (`xqueue-server` stays decoupled from `xqueue-engine` via `CoreBackend`/`OpsBackend`/`RelayBackend`).
- Never break macOS/Windows/TLS/Unix/PostgreSQL/SQLite/MCP/Workflow parity (`26/26 x 4` conformance and `43/43` differential oracle must remain 100% green).
- Never exceed 300 lines per `.rs` file under `crates/`.
- Never add external C dependencies (stay 100% pure Rust + `libc` + `io-uring` 0.7).

## Approaches Considered

- **Approach A (Selected): Shared-Nothing Queue-Affinity + SPSC Lock-Free Mesh on Hot Path.**
  - Keeps `ShardedMemoryEngine` compatible with all 146 TCP commands, 90 HTTP routes, 85 MCP tools, `PUSHF`, global `customId`, SQLite WAL, and PostgreSQL HA.
  - Routes hot queue/ack operations to the queue's exclusive owner `io_uring` core via lock-free SPSC rings (`N x N`) with zero cross-core `RwLock` contention on hot paths.
  - Embeds 6-bit shard affinity inside random bits of RFC 9562 UUIDv7 so `ACK`/`ACKB` also hits the exact owner core in O(1) without querying `job_index`.
- **Approach B (Rejected): Full `!Send` Seastar Actor Rewrite across all ~40 `xqueue-engine` files.**
  - Same hot-path performance as Approach A, but introduces massive complexity and regression risk on cross-queue atomic `PUSHF`, global `customId`, HTTP `/dashboard`, background maintenance, and SQLite recovery.

## Architectural Details

### 1. Provided Buffer Ring (`tcp/uring/buf_ring.rs`, `<= 160` lines)
- Page-aligned `mmap` ring (`128` entries x `16 B` = 1 page) + contiguous `128 x 8 KiB = 1 MiB` backing storage per worker (`8 MiB` total for 8 workers).
- Registers with `ring.submitter().register_buf_ring_with_flags(ring_ptr, 128, BGID, 0)` on worker startup; falls back to `Option::None` (single-shot `Recv`) if kernel returns `EINVAL`/`ENOSYS`.
- `arm_recv` submits `opcode::RecvMulti::new(Fd(fd), BGID)` once per connection; `on_recv` inspects `cqueue::more(flags)` and `cqueue::buffer_select(flags)`, appends bytes to `conn.read_buf`, and immediately recycles `bid` via atomic `Release` tail bump.
- On worker shutdown, unregisters `BGID` before dropping `IoUring` and `munmap`s ring after `drop(ring)`.

### 2. Lock-Free SPSC Cross-Core Mesh (`tcp/uring/spsc.rs` + `tcp/uring/mesh.rs`)
- Cache-line padded (`#[repr(align(64))]`) bounded power-of-2 (`1024`-slot) `SpscQueue<T>` using `Acquire`/`Release` atomics and `UnsafeCell<MaybeUninit<T>>`.
- `CoreMesh` holds an `N x N` matrix of `SpscQueue<CoreMsg>` plus per-core `Arc<EventFdNotifier>`.
- Every `UringConn` keeps an `Arc<AtomicBool>` `dead` flag checked by remote workers before claiming jobs in `PullBatch` so disconnected sockets never leak active leases.
- `owner_core(queue) = xqueue_core::shard_index(queue, 64) % N`. Local core executes inline (0 hops); remote core pushes to `spsc[self_id][owner]` (overflowing locally if ring is full so deadlock is impossible) and wakes `owner` via coalesced `eventfd`.
- Owner core executes the command on its L1/L2-hot shard, encodes the framed MessagePack reply, pushes `CoreMsg::ReplyFrame` to `spsc[owner][from]`, and wakes `from`.

### 3. UUIDv7 Shard Affinity (`xqueue-core/src/id/job_id.rs`)
- `generate_job_id_for_shard(shard: u8)` sets the lowest 6 bits of UUIDv7 `rand_b` byte 15 (`bytes[15] = (bytes[15] & 0xc0) | (shard & 0x3f)`), preserving RFC 9562 version (`0x70`) and variant (`0x80`) bits and strict monotonicity.
- `CompactJobId::shard_for(n)` uses `bytes[15] & (n - 1)` for `UuidV7` IDs, co-locating `shards[sidx]` and `processing_shards[pidx]` on the exact same `owner_core`.

### 4. `x86-64-v3` + 2-Stage PGO Build (`scripts/build-pgo.sh`)
- Detects `llvm-profdata` from the active Rust toolchain (`llvm-tools` component).
- Stage 1: `RUSTFLAGS="-C target-cpu=x86-64-v3 -C profile-generate=/tmp/xq-pgo"` builds `xqueue`.
- Training: runs a fast representative TCP/HTTP training burst (`PUSH`, `PUSHB`, `PULLB`, `ACKB`, `Ping`, HTTP `POST /jobs`) against the instrumented binary and stops cleanly with `SIGTERM`.
- Stage 2: merges `.profraw` -> `merged.profdata` and compiles final release binary with `RUSTFLAGS="-C target-cpu=x86-64-v3 -C profile-use=... -C llvm-args=-pgo-warn-missing-function"`.
