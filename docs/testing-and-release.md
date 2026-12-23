# Testing, Conformance, Benchmarks & Releases

Back to [AGENTS.md](../AGENTS.md).

## Local Checks

```bash
# Enforce <= 300 lines per Rust file
find crates -name '*.rs' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300'

# Strict lint gate
cargo clippy --workspace --all-targets -- -D warnings

# Workspace unit and integration tests
cargo test --workspace
```

Set `XQUEUE_TEST_POSTGRES_URL="postgres://xqueue:xqueue@127.0.0.1:5432/xqueue"` to execute the PostgreSQL 19 test suites (`postgres_tests` and `postgres_parity_tests`).

## Proxmox Debian 13 End-to-End Verification

Run [`scripts/proxmox-verify.sh`](../scripts/proxmox-verify.sh) to provision a disposable Debian 13 KVM VM with Rust and PostgreSQL 19, run all verification gates, and automatically destroy and purge the VM on exit:

1. `<= 300` LOC/file gate (Rust & TypeScript SDK) & `cargo clippy --workspace --all-targets -- -D warnings`
2. Full `cargo test --workspace` with real PostgreSQL 19 (`XQUEUE_TEST_POSTGRES_URL`)
3. Two-stage PGO + `x86-64-v3` release build ([`scripts/build-pgo.sh`](../scripts/build-pgo.sh))
4. CLI & MCP smoke checks (`version`, `io_uring` `pbuf,spsc` active, `tokio` fallback, `doctor --deep`, `top --once`, `xqueue-mcp --doctor`)
5. TypeScript SDK (`xqueue-client`) typecheck, build, and E2E test suite against the release binary
6. Standalone RAM, throughput, and latency benchmarks on Linux KVM ([`benches/bench.ts`](../benches/bench.ts))

## Linux Profiling Suite

Run [`scripts/proxmox-profile.sh`](../scripts/proxmox-profile.sh) to profile 7 isolated workloads (`perf stat`, `perf record -F 999 -g`, and opt-in `--features prof-alloc` allocation tracking) on a disposable Debian 13 KVM VM and generate a local report in `profiling-out/profiling-report.md`.

## Release Packaging & Installers

- CI workflow: [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)
- Release workflow (triggered on `v*` tags): [`.github/workflows/release.yml`](../.github/workflows/release.yml)
- Release assets produced per tag:
  - `xqueue-{linux-x64,linux-x64-musl,linux-x64-v3-musl,linux-arm64,linux-arm64-musl,darwin-arm64,darwin-x64}.tar.gz`
  - `xqueue-{windows-x64,windows-arm64}.zip`
  - Matching `xqueue-mcp-*` archives
  - `install.sh`, `install.ps1`, `SHA256SUMS`, and GitHub Sigstore build provenance attestations
