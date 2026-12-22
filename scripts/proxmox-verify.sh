#!/usr/bin/env bash
# End-to-end verification, conformance (C01-C26 SQLite + PG19), and head-to-head
# benchmark runner on a fresh disposable Debian 13 Proxmox KVM VM.
# NEVER touches existing VMs (e.g., 911/912); always destroys & purges the disposable VM on exit.
set -euo pipefail

PROXMOX_HOST="${PROXMOX_HOST:-root@100.101.56.81}"
STORAGE="${PROXMOX_STORAGE:-local-zfs}"
BRIDGE="${PROXMOX_BRIDGE:-vmbr0}"
IMAGE="${PROXMOX_IMAGE:-/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2}"
PUBKEY="${PROXMOX_PUBKEY:-$HOME/.ssh/id_ed25519.pub}"
CORES="${PROXMOX_CORES:-8}"
MEM_MB="${PROXMOX_MEM_MB:-2560}"
DISK_GB="${PROXMOX_DISK_GB:-30}"
START_VMID="${PROXMOX_START_VMID:-244}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUNQUEUE_REF="${BUNQUEUE_REF:-/Users/kernelvoid/.gemini/antigravity-cli/brain/b7a7ad69-7d93-4866-be79-79d3ba8dbded/scratch/bunqueue-ref}"
VM_HELPER="$BUNQUEUE_REF/.agents/skills/bunqueue-running-machine-gates/scripts/proxmox-vm.sh"

# shellcheck source=/dev/null
source "$VM_HELPER"

LOG_DIR="${LOG_DIR:-/Users/kernelvoid/.gemini/antigravity-cli/brain/b7a7ad69-7d93-4866-be79-79d3ba8dbded/scratch}"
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

echo ">>> Waiting for SSH on bunqueue@$VM_IP..."
for i in $(seq 1 60); do
  if guest_ssh "$PROXMOX_HOST" "$VM_IP" "true" >/dev/null 2>&1; then
    break
  fi
  sleep 3
done

echo ">>> Provisioning Debian 13 guest (swap, toolchain, Rust, Bun, Docker + PostgreSQL 19)..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
# Create 4 GiB swapfile so 2.5 GiB VM safely runs Rust release LTO + Bun 1M-job RSS test without OOM
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile >/dev/null
sudo swapon /swapfile

export DEBIAN_FRONTEND=noninteractive
# Wait for Debian cloud-init background apt tasks to finish before acquiring apt lock
sudo cloud-init status --wait >/dev/null 2>&1 || true
sudo apt-get -o DPkg::Lock::Timeout=180 update -qq
sudo apt-get -o DPkg::Lock::Timeout=180 install -y -qq build-essential pkg-config libssl-dev curl git jq unzip ca-certificates python3 docker.io >/dev/null
sudo systemctl enable --now docker
sudo usermod -aG docker bunqueue

# Install Rust stable
curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable --component clippy >/dev/null
source "$HOME/.cargo/env"
rustc --version
cargo --version

# Install Bun
curl -fsSL https://bun.sh/install | bash >/dev/null
export PATH="$HOME/.bun/bin:$PATH"
bun --version

# Start PostgreSQL 19 container
sudo docker run -d --name pg19 \
  -e POSTGRES_USER=bunqueue \
  -e POSTGRES_PASSWORD=bunqueue \
  -e POSTGRES_DB=bunqueue \
  -p 127.0.0.1:5432:5432 \
  postgres:19-alpine >/dev/null

for i in $(seq 1 60); do
  if sudo docker exec -e PGPASSWORD=bunqueue pg19 psql -h 127.0.0.1 -p 5432 -U bunqueue -d bunqueue -c "SELECT 1;" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
sudo docker exec -e PGPASSWORD=bunqueue pg19 psql -h 127.0.0.1 -p 5432 -U bunqueue -d bunqueue -c "SELECT version();"
sudo docker exec -e PGPASSWORD=bunqueue pg19 psql -h 127.0.0.1 -p 5432 -U bunqueue -d bunqueue -c "CREATE DATABASE bunqueue_conf;"
sudo docker exec -e PGPASSWORD=bunqueue pg19 psql -h 127.0.0.1 -p 5432 -U bunqueue -d bunqueue -c "CREATE DATABASE bunqueue_oracle_bq;"
sudo docker exec -e PGPASSWORD=bunqueue pg19 psql -h 127.0.0.1 -p 5432 -U bunqueue -d bunqueue -c "CREATE DATABASE bunqueue_oracle_xq;"
mkdir -p ~/xqueue ~/bunqueue-ref
EOF

echo ">>> Syncing xqueue workspace and bunqueue-ref to VM $VM_IP..."
SSH_OPTS="$(guest_ssh_opts "$PROXMOX_HOST")"
tar --exclude='target' --exclude='.git' -C "$REPO_DIR" -czf - . | ssh $SSH_OPTS "bunqueue@$VM_IP" "tar -C ~/xqueue -xzf -"
tar --exclude='.git' --exclude='node_modules' -C "$BUNQUEUE_REF" -czf - . | ssh $SSH_OPTS "bunqueue@$VM_IP" "tar -C ~/bunqueue-ref -xzf -"

echo ">>> Running full Rust clippy, full cargo test (SQLite + S3 + TLS + CloudAgent + PG19 + Client + Workflow + MCP), release build, C01-C26 conformance, and head-to-head benchmarks on VM $VM_IP..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
source "$HOME/.cargo/env"
export PATH="$HOME/.bun/bin:$PATH"
export BUNQUEUE_TEST_POSTGRES_URL="postgres://bunqueue:bunqueue@127.0.0.1:5432/bunqueue"

echo "=== [1/7] Clean Architecture <=300 LOC/file Check & Workspace Clippy ==="
cd ~/xqueue
OVER_300=$(find crates -name '*.rs' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300 {print $0}')
if [ -n "$OVER_300" ]; then
  echo "FAIL: Rust files exceeding 300 lines:" >&2
  echo "$OVER_300" >&2
  exit 1
fi
echo "PASS: All Rust files <= 300 lines!"
cargo clippy --workspace --all-targets -- -D warnings

echo "=== [2/7] Full Workspace Tests (including real PG 19 multi-broker HA!) ==="
cargo test --workspace -- --nocapture

echo "=== [3/7] Release Build (xqueue + xqueue-mcp with mimalloc + LTO) ==="
cargo build --release --bin xqueue --bin xqueue-mcp
ls -lh ~/xqueue/target/release/xqueue ~/xqueue/target/release/xqueue-mcp

echo "=== [4/7] CLI Smoke Tests (version, doctor --deep, top --once, mcp --doctor) ==="
~/xqueue/target/release/xqueue version --json
TCP_PORT=16789 HTTP_PORT=16790 BUNQUEUE_STORAGE_DRIVER=memory ~/xqueue/target/release/xqueue &
SMOKE_PID=$!
sleep 1
~/xqueue/target/release/xqueue --port 16789 --http-port 16790 doctor --deep --json
~/xqueue/target/release/xqueue --port 16789 top --once --json
TCP_PORT=16789 ~/xqueue/target/release/xqueue-mcp --doctor --json
kill "$SMOKE_PID" 2>/dev/null || true
wait "$SMOKE_PID" 2>/dev/null || true

echo "=== [5/7] Official bunqueue sdk/conformance (C01-C26) against xqueue (SQLite WAL & PostgreSQL 19) ==="
cd ~/bunqueue-ref
bun install --frozen-lockfile --ignore-scripts >/dev/null 2>&1 || bun install --ignore-scripts >/dev/null
(cd ~/bunqueue-ref/sdk/typescript && bun install --ignore-scripts >/dev/null 2>&1 || true; bun run build >/dev/null)
# Patch ONLY the VM's disposable harness.ts copy so XQUEUE_BIN spawns our Rust binary!
python3 - <<'PY'
p = "sdk/conformance/harness.ts"
s = open(p).read()
old = "const proc = spawn('bun', ['src/main.ts'], {"
assert old in s, "harness.ts spawn pattern not found"
s = s.replace(
    old,
    "const [spawnCmd, spawnArgs] = process.env.XQUEUE_BIN ? [process.env.XQUEUE_BIN, []] : ['bun', ['src/main.ts']];\n  const proc = spawn(spawnCmd, spawnArgs, {",
    1,
)
open(p, "w").write(s)
PY

echo "--- Conformance C01-C26: xqueue SQLite WAL ---"
CONF_SQLITE_RC=0
XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" bun sdk/conformance/runner.ts --driver "bun drivers/typescript.ts" || CONF_SQLITE_RC=$?
echo "CONF_SQLITE_RC=$CONF_SQLITE_RC"

echo "--- Conformance C01-C26: xqueue PostgreSQL 19 ---"
CONF_PG_RC=0
XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" \
  BUNQUEUE_CONFORMANCE_POSTGRES_URL="postgres://bunqueue:bunqueue@127.0.0.1:5432/bunqueue_conf" \
  bun sdk/conformance/runner.ts --driver "bun drivers/typescript.ts" || CONF_PG_RC=$?
echo "CONF_PG_RC=$CONF_PG_RC"

echo "=== [6/7] Live Differential Oracle vs bunqueue v2.10.2 (SQLite WAL & PostgreSQL 19) ==="
cp ~/xqueue/benches/oracle_diff.ts ~/bunqueue-ref/sdk/conformance/oracle_diff.ts
cp ~/xqueue/benches/oracle_diff_extra.ts ~/bunqueue-ref/sdk/conformance/oracle_diff_extra.ts
ORACLE_RC=0
XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" \
  XQUEUE_MCP_BIN="$HOME/xqueue/target/release/xqueue-mcp" \
  BUNQUEUE_DIR="$HOME/bunqueue-ref" \
  BUNQUEUE_ORACLE_POSTGRES_URL_BQ="postgres://bunqueue:bunqueue@127.0.0.1:5432/bunqueue_oracle_bq" \
  BUNQUEUE_ORACLE_POSTGRES_URL_XQ="postgres://bunqueue:bunqueue@127.0.0.1:5432/bunqueue_oracle_xq" \
  bun ~/bunqueue-ref/sdk/conformance/oracle_diff.ts || ORACLE_RC=$?
echo "ORACLE_RC=$ORACLE_RC"

echo "=== [7/7] Head-to-Head Benchmarks: xqueue (Rust) vs bunqueue v2.10.2 (Bun) ==="
cp ~/xqueue/benches/head_to_head.ts ~/bunqueue-ref/sdk/conformance/head_to_head.ts
XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" \
  BUNQUEUE_DIR="$HOME/bunqueue-ref" \
  bun ~/bunqueue-ref/sdk/conformance/head_to_head.ts

if [ "$CONF_SQLITE_RC" -ne 0 ] || [ "$CONF_PG_RC" -ne 0 ] || [ "$ORACLE_RC" -ne 0 ]; then
  echo "ORACLE/CONFORMANCE FAILED: sqlite_rc=$CONF_SQLITE_RC pg_rc=$CONF_PG_RC oracle_rc=$ORACLE_RC" >&2
  exit 1
fi
EOF
