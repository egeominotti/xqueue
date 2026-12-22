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

1. `<= 300` LOC/file gate & `cargo clippy --workspace --all-targets -- -D warnings`
2. Full `cargo test --workspace` with real PostgreSQL 19
3. Release build (`xqueue` and `xqueue-mcp` with `mimalloc` and thin LTO)
4. CLI & MCP smoke checks (`version`, `doctor --deep`, `top --once`, `xqueue-mcp --doctor`)
5. End-to-end Protocol v3 conformance suite (`C01-C26`) on SQLite WAL and PostgreSQL 19 using `xqueue-client`
6. RAM, throughput, and latency benchmarks on Linux KVM

## Release Packaging & Installers

- CI workflow: [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)
- Release workflow (triggered on `v*` tags): [`.github/workflows/release.yml`](../.github/workflows/release.yml)
- Release assets produced per tag:
  - `xqueue-{linux-x64,linux-x64-musl,linux-arm64,linux-arm64-musl,darwin-arm64,darwin-x64}.tar.gz`
  - `xqueue-{windows-x64,windows-arm64}.zip`
  - Matching `xqueue-mcp-*` archives
  - `install.sh`, `install.ps1`, `SHA256SUMS`, and GitHub Sigstore build provenance attestations
