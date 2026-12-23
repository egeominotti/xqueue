#!/usr/bin/env bash
# Standalone end-to-end verification, PostgreSQL 19 HA, PGO release build, TypeScript SDK,
# and Linux KVM benchmark runner for `xqueue` on a fresh disposable Debian 13 Proxmox KVM VM.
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
START_VMID="${PROXMOX_START_VMID:-244}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# shellcheck source=/dev/null
source "$SCRIPT_DIR/proxmox-vm.sh"

LOG_DIR="${LOG_DIR:-/tmp/xqueue-proxmox-logs}"
mkdir -p "$LOG_DIR"
CLEANUP_LOG="$LOG_DIR/proxmox-cleanup.log"

VMID=""
VM_IP=""

cleanup() {
  local rc=$?
  if [ -n "$VMID" ]; then
    echo ">>> Destroying and purging disposable Proxmox VM $VMID..."
    local codes
    codes=$(destroy_debian_vm "$PROXMOX_HOST" "$VMID" "$CLEANUP_LOG" || true)
    echo ">>> VM $VMID destroy codes: ${codes:-done}"
  fi
  exit "$rc"
}
trap cleanup EXIT

VMID=$(allocate_vmid "$PROXMOX_HOST" "$START_VMID")
echo ">>> Allocated fresh disposable Proxmox VMID=$VMID (cores=$CORES, mem=${MEM_MB}MiB, disk=${DISK_GB}G)"
create_debian_vm "$PROXMOX_HOST" "$VMID" "xqueue-verify-$VMID" "$IMAGE" "$STORAGE" "$BRIDGE" "$CORES" "$MEM_MB" "$DISK_GB" "$PUBKEY"

echo ">>> Waiting for VM $VMID IP address on $BRIDGE..."
VM_IP=$(discover_vm_ip "$PROXMOX_HOST" "$VMID" "$BRIDGE" 180)
echo ">>> VM $VMID online at IP $VM_IP"

echo ">>> Waiting for SSH on xqueue@$VM_IP..."
for _ in $(seq 1 60); do
  if guest_ssh "$PROXMOX_HOST" "$VM_IP" "true" >/dev/null 2>&1; then
    break
  fi
  sleep 3
done

echo ">>> Provisioning Debian 13 guest (swap, toolchain, Rust, Bun, Docker + PostgreSQL 19)..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile >/dev/null
sudo swapon /swapfile

export DEBIAN_FRONTEND=noninteractive
sudo cloud-init status --wait >/dev/null 2>&1 || true
sudo apt-get -o DPkg::Lock::Timeout=180 update -qq
sudo apt-get -o DPkg::Lock::Timeout=180 install -y -qq build-essential pkg-config libssl-dev curl git jq unzip ca-certificates python3 docker.io >/dev/null
sudo systemctl enable --now docker
sudo usermod -aG docker xqueue

curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable --component clippy >/dev/null
source "$HOME/.cargo/env"
rustc --version
cargo --version

curl -fsSL https://bun.sh/install | bash >/dev/null
export PATH="$HOME/.bun/bin:$PATH"
bun --version

sudo docker run -d --name pg19 \
  -e POSTGRES_USER=xqueue \
  -e POSTGRES_PASSWORD=xqueue \
  -e POSTGRES_DB=xqueue \
  -p 127.0.0.1:5432:5432 \
  postgres:19-alpine >/dev/null

for _ in $(seq 1 60); do
  if sudo docker exec -e PGPASSWORD=xqueue pg19 psql -h 127.0.0.1 -p 5432 -U xqueue -d xqueue -c "SELECT 1;" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
sudo docker exec -e PGPASSWORD=xqueue pg19 psql -h 127.0.0.1 -p 5432 -U xqueue -d xqueue -c "SELECT version();"
mkdir -p ~/xqueue
EOF

echo ">>> Syncing xqueue workspace to VM $VM_IP..."
SSH_OPTS="$(guest_ssh_opts "$PROXMOX_HOST")"
COPYFILE_DISABLE=1 tar --exclude='target' --exclude='.git' --exclude='node_modules' --exclude='dist' --exclude='profiling-out' --exclude='._*' -C "$REPO_DIR" -czf - . | ssh $SSH_OPTS "xqueue@$VM_IP" "tar --warning=no-unknown-keyword -C ~/xqueue -xzf -"

echo ">>> Running full xqueue verification suite on VM $VM_IP..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
source "$HOME/.cargo/env"
export PATH="$HOME/.bun/bin:$PATH"
export XQUEUE_TEST_POSTGRES_URL="postgres://xqueue:xqueue@127.0.0.1:5432/xqueue"

echo "=== [1/6] Clean Architecture <=300 LOC/file Gate & Workspace Clippy ==="
cd ~/xqueue
OVER_RS=$(find crates -name '*.rs' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300 {print $0}')
if [ -n "$OVER_RS" ]; then
  echo "FAIL: Rust files exceeding 300 lines:" >&2
  echo "$OVER_RS" >&2
  exit 1
fi
OVER_TS=$(find sdk/typescript/src -name '*.ts' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300 {print $0}')
if [ -n "$OVER_TS" ]; then
  echo "FAIL: TypeScript SDK files exceeding 300 lines:" >&2
  echo "$OVER_TS" >&2
  exit 1
fi
echo "PASS: All Rust and TypeScript SDK source files <= 300 lines!"
cargo clippy --workspace --all-targets -- -D warnings

echo "=== [2/6] Full Workspace Tests (SQLite + S3 + TLS + CloudAgent + PG 19 + Client + Workflow + MCP) ==="
cargo test --workspace -- --nocapture

echo "=== [3/6] Release Build (x86-64-v3 + 2-Stage PGO + mimalloc + LTO) ==="
bash ~/xqueue/scripts/build-pgo.sh
ls -lh ~/xqueue/target/release/xqueue ~/xqueue/target/release/xqueue-mcp

echo "=== [4/6] CLI & MCP Smoke Tests (io_uring pbuf+spsc active, tokio fallback, doctor --deep, top --once, mcp --doctor) ==="
~/xqueue/target/release/xqueue version --json
TCP_PORT=16789 HTTP_PORT=16790 XQUEUE_STORAGE_DRIVER=memory ~/xqueue/target/release/xqueue 2>/tmp/xq-uring.log &
SMOKE_PID=$!
sleep 1
cat /tmp/xq-uring.log
grep -q "io=io_uring(" /tmp/xq-uring.log || { echo "FAIL: io_uring did not activate on Linux!" >&2; exit 1; }
grep -q "pbuf,spsc" /tmp/xq-uring.log || { echo "FAIL: pbuf_ring + spsc did not activate on Linux 6.12!" >&2; exit 1; }
~/xqueue/target/release/xqueue --port 16789 --http-port 16790 doctor --deep --json
~/xqueue/target/release/xqueue --port 16789 top --once --json
TCP_PORT=16789 ~/xqueue/target/release/xqueue-mcp --doctor --json
kill "$SMOKE_PID" 2>/dev/null || true
wait "$SMOKE_PID" 2>/dev/null || true

TCP_PORT=16791 HTTP_PORT=16792 XQUEUE_STORAGE_DRIVER=memory XQUEUE_TCP_IO_ENGINE=tokio ~/xqueue/target/release/xqueue 2>/tmp/xq-tokio.log &
TOKIO_PID=$!
sleep 1
cat /tmp/xq-tokio.log
grep -q "io=tokio" /tmp/xq-tokio.log || { echo "FAIL: explicit tokio fallback did not activate!" >&2; exit 1; }
~/xqueue/target/release/xqueue --port 16791 --http-port 16792 doctor --deep --json >/dev/null
kill "$TOKIO_PID" 2>/dev/null || true
wait "$TOKIO_PID" 2>/dev/null || true

echo "=== [5/6] TypeScript SDK (xqueue-client) Typecheck, Build & E2E Tests ==="
(cd ~/xqueue/sdk/typescript && bun install --ignore-scripts >/dev/null && bun run typecheck && bun run build && XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" bun test tests/)

echo "=== [6/6] Standalone Linux KVM Benchmarks (xqueue x86-64-v3 + PGO + io_uring pbuf+spsc) ==="
XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" bun ~/xqueue/benches/bench.ts
EOF
