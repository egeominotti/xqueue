#!/usr/bin/env bash
# Two-stage Profile-Guided Optimization (PGO) + x86-64-v3 (AVX2/BMI2) release build for `xqueue`.
# Trains LLVM branch/I-cache profiles on real PUSH/PUSHB/PULLB/ACKB/HTTP workloads.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
TARGET_CPU="${XQUEUE_TARGET_CPU:-x86-64-v3}"
PGO_DIR="${XQUEUE_PGO_DIR:-/tmp/xqueue-pgo-data}"
OUT_BIN="${XQUEUE_PGO_OUT:-$REPO_DIR/target/release/xqueue}"

cd "$REPO_DIR"
rm -rf "$PGO_DIR"
mkdir -p "$PGO_DIR"

# Locate llvm-profdata from rustup llvm-tools component
SYSROOT="$(rustc --print sysroot)"
LLVM_PROFDATA="$(find "$SYSROOT" -name llvm-profdata -type f 2>/dev/null | head -n 1 || true)"
if [ -z "$LLVM_PROFDATA" ]; then
  echo ">>> Installing rustup component llvm-tools..."
  rustup component add llvm-tools >/dev/null 2>&1 || rustup component add llvm-tools-preview >/dev/null
  LLVM_PROFDATA="$(find "$SYSROOT" -name llvm-profdata -type f 2>/dev/null | head -n 1 || true)"
fi
if [ -z "$LLVM_PROFDATA" ]; then
  echo "ERROR: llvm-profdata not found in rustc sysroot" >&2
  exit 1
fi

echo ">>> [PGO 1/3] Building instrumented xqueue (-C target-cpu=$TARGET_CPU -C profile-generate)..."
RUSTFLAGS="-C target-cpu=$TARGET_CPU -C profile-generate=$PGO_DIR" \
  cargo build --release --bin xqueue

echo ">>> [PGO 2/3] Running representative TCP/HTTP training workloads..."
TCP_PORT=16989
HTTP_PORT=16990
HOST=127.0.0.1 TCP_PORT=$TCP_PORT HTTP_PORT=$HTTP_PORT \
  RATE_LIMIT_MAX_REQUESTS=10000000 \
  XQUEUE_STORAGE_DRIVER=memory \
  "$REPO_DIR/target/release/xqueue" 2>"$PGO_DIR/train.log" &
SPID=$!

for _ in $(seq 1 50); do
  if curl -sf "http://127.0.0.1:$HTTP_PORT/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

for W in w1_serial_push w2_pipelined_1conn_x48 w3_multiconn_32x16 w4_bulk_pushb_x100 w5_pull_ack_drain w6_http_rest_push; do
  bun "$REPO_DIR/benches/profile_workloads.ts" \
    --workload "$W" \
    --tcp-port "$TCP_PORT" \
    --http-port "$HTTP_PORT" \
    --pid "$SPID" >/dev/null
done

kill -TERM "$SPID" 2>/dev/null || true
wait "$SPID" 2>/dev/null || true

echo ">>> [PGO 3/3] Merging profile data and compiling final PGO + $TARGET_CPU release binary..."
"$LLVM_PROFDATA" merge -o "$PGO_DIR/merged.profdata" "$PGO_DIR"/*.profraw
RUSTFLAGS="-C target-cpu=$TARGET_CPU -C profile-use=$PGO_DIR/merged.profdata" \
  cargo build --release --bin xqueue --bin xqueue-mcp

echo ">>> PGO + $TARGET_CPU build complete: $OUT_BIN"
ls -lh "$OUT_BIN" "$REPO_DIR/target/release/xqueue-mcp"
rm -rf "$PGO_DIR"
