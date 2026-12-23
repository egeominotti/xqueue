#!/usr/bin/env bash
# End-to-end zero-business-logic profiling runner for `xqueue` on a fresh disposable
# 32-core / 32 GiB Debian 13 Proxmox KVM VM.
# Measures: `perf stat` HW/SW counters, `perf record -F 999 -g` symbol hotspots,
# and `prof-alloc` allocation counts/bytes per op across 7 isolated workloads.
# Always destroys and purges the disposable VM on exit.
set -euo pipefail

PROXMOX_HOST="${PROXMOX_HOST:-root@100.101.56.81}"
STORAGE="${PROXMOX_STORAGE:-local-zfs}"
BRIDGE="${PROXMOX_BRIDGE:-vmbr0}"
IMAGE="${PROXMOX_IMAGE:-/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2}"
PUBKEY="${PROXMOX_PUBKEY:-$HOME/.ssh/id_ed25519.pub}"
CORES="${PROXMOX_CORES:-32}"
MEM_MB="${PROXMOX_MEM_MB:-32768}"
DISK_GB="${PROXMOX_DISK_GB:-30}"
START_VMID="${PROXMOX_START_VMID:-248}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
OUT_DIR="${PROFILE_OUT_DIR:-$REPO_DIR/profiling-out}"
mkdir -p "$OUT_DIR"
CLEANUP_LOG="$OUT_DIR/proxmox-cleanup.log"

# shellcheck source=/dev/null
source "$SCRIPT_DIR/proxmox-vm.sh"

VMID=""
VM_IP=""

cleanup() {
  local rc=$?
  if [ -n "$VMID" ]; then
    echo ">>> Destroying and purging disposable profiling VM $VMID..."
    local codes
    codes=$(destroy_debian_vm "$PROXMOX_HOST" "$VMID" "$CLEANUP_LOG" || true)
    echo ">>> VM $VMID destroy codes: ${codes:-done}"
  fi
  exit "$rc"
}
trap cleanup EXIT

VMID=$(allocate_vmid "$PROXMOX_HOST" "$START_VMID")
echo ">>> Allocated fresh profiling VMID=$VMID (cores=$CORES, mem=${MEM_MB}MiB)"
create_debian_vm "$PROXMOX_HOST" "$VMID" "xqueue-prof-$VMID" "$IMAGE" "$STORAGE" "$BRIDGE" "$CORES" "$MEM_MB" "$DISK_GB" "$PUBKEY"

VM_IP=$(discover_vm_ip "$PROXMOX_HOST" "$VMID" "$BRIDGE" 180)
echo ">>> VM $VMID online at IP $VM_IP"

for i in $(seq 1 60); do
  if guest_ssh "$PROXMOX_HOST" "$VM_IP" "true" >/dev/null 2>&1; then
    break
  fi
  sleep 3
done

echo ">>> Provisioning Debian 13 profiling guest (linux-perf, Rust, Bun, Python 3)..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
sudo cloud-init status --wait >/dev/null 2>&1 || true
sudo apt-get -o DPkg::Lock::Timeout=180 update -qq
sudo apt-get -o DPkg::Lock::Timeout=180 install -y -qq build-essential pkg-config libssl-dev curl git jq unzip ca-certificates python3 linux-perf >/dev/null
# Allow unprivileged perf sampling of user + kernel symbols inside disposable VM
sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0 >/dev/null

curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable >/dev/null
curl -fsSL https://bun.sh/install | bash >/dev/null
mkdir -p ~/xqueue /tmp/prof-raw
EOF

echo ">>> Syncing xqueue workspace to VM $VM_IP..."
SSH_OPTS="$(guest_ssh_opts "$PROXMOX_HOST")"
COPYFILE_DISABLE=1 tar --exclude='target' --exclude='.git' --exclude='node_modules' --exclude='dist' --exclude='profiling-out' --exclude='._*' -C "$REPO_DIR" -czf - . \
  | ssh $SSH_OPTS "xqueue@$VM_IP" "tar --warning=no-unknown-keyword -C ~/xqueue -xzf -"

echo ">>> Building profiling binary (release + debuginfo + frame-pointers + prof-alloc) and running 7 isolated workloads..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
source "$HOME/.cargo/env"
export PATH="$HOME/.bun/bin:$PATH"
cd ~/xqueue

RUSTFLAGS="-C force-frame-pointers=yes" \
  cargo build --profile profiling --features xqueue-cli/prof-alloc --bin xqueue

BIN="$HOME/xqueue/target/profiling/xqueue"
WORKLOADS=(
  w1_serial_push
  w2_pipelined_1conn_x48
  w3_multiconn_32x16
  w4_bulk_pushb_x100
  w5_pull_ack_drain
  w6_http_rest_push
  w7_sqlite_durable
)

for W in "${WORKLOADS[@]}"; do
  echo "=== Profiling $W ==="
  WDIR="/tmp/prof-raw/$W"
  mkdir -p "$WDIR"
  TCP_PORT=16889
  HTTP_PORT=16890

  if [ "$W" = "w7_sqlite_durable" ]; then
    DRIVER="sqlite"
    DB_PATH="$WDIR/prof.db"
  else
    DRIVER="memory"
    DB_PATH=""
  fi

  HOST=127.0.0.1 TCP_PORT=$TCP_PORT HTTP_PORT=$HTTP_PORT \
    RATE_LIMIT_MAX_REQUESTS=10000000 \
    XQUEUE_STORAGE_DRIVER="$DRIVER" \
    XQUEUE_DATA_PATH="$DB_PATH" \
    XQUEUE_PROF_ALLOC_FILE="$WDIR/alloc.json" \
    "$BIN" >"$WDIR/server.log" 2>&1 &
  SPID=$!

  for _ in $(seq 1 50); do
    if curl -sf "http://127.0.0.1:$HTTP_PORT/health" >/dev/null 2>&1; then
      break
    fi
    sleep 0.1
  done

  # Auto-pick hardware cycles if KVM PMU is exposed, else software cpu-clock
  PERF_EV="cycles"
  if ! perf stat -e cycles -- true >/dev/null 2>&1; then
    PERF_EV="cpu-clock"
  fi

  # Start perf record + perf stat attached to server PID during the exact workload window
  perf record -e "$PERF_EV" -F 999 -g --call-graph fp -p "$SPID" -o "$WDIR/perf.data" >/dev/null 2>&1 &
  REC_PID=$!
  perf stat -x, -e cycles,instructions,cache-references,cache-misses,context-switches,cpu-migrations,page-faults \
    -p "$SPID" -o "$WDIR/perf-stat.csv" >/dev/null 2>&1 &
  STAT_PID=$!

  bun benches/profile_workloads.ts \
    --workload "$W" \
    --tcp-port "$TCP_PORT" \
    --http-port "$HTTP_PORT" \
    --pid "$SPID" \
    --out "$WDIR/workload.json"

  kill -INT "$REC_PID" "$STAT_PID" 2>/dev/null || true
  wait "$REC_PID" "$STAT_PID" 2>/dev/null || true

  # Graceful SIGTERM flushes XQUEUE_PROF_ALLOC_FILE
  kill -TERM "$SPID" 2>/dev/null || true
  wait "$SPID" 2>/dev/null || true

  perf report --stdio --no-children --demangle --percent-limit=0.3 -i "$WDIR/perf.data" >"$WDIR/perf-report.txt" 2>/dev/null || true
  rm -f "$WDIR/perf.data" "$WDIR/prof.db"*
done

python3 scripts/parse-profile.py /tmp/prof-raw /tmp/prof-raw/profiling-report.md
cat /tmp/prof-raw/profiling-report.md
EOF

echo ">>> Pulling profiling artifacts back to $OUT_DIR..."
ssh $SSH_OPTS "xqueue@$VM_IP" "tar -C /tmp/prof-raw -czf - ." | tar -C "$OUT_DIR" -xzf -
echo ">>> Done! Report saved at $OUT_DIR/profiling-report.md"
