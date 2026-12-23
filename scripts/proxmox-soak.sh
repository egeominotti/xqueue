#!/usr/bin/env bash
# Runs the complete multi-subsystem production soak & chaos test (`benches/soak.ts`)
# on a fresh disposable 32-core / 32 GiB Debian 13 Proxmox KVM VM with real PostgreSQL 19.
# Always destroys and purges the disposable VM on exit.
set -euo pipefail

PROXMOX_HOST="${PROXMOX_HOST:-root@100.101.56.81}"
STORAGE="${PROXMOX_STORAGE:-local-zfs}"
BRIDGE="${PROXMOX_BRIDGE:-vmbr0}"
IMAGE="${PROXMOX_IMAGE:-/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2}"
PUBKEY="${PROXMOX_PUBKEY:-$HOME/.ssh/id_ed25519.pub}"
CORES="${PROXMOX_CORES:-32}"
MEM_MB="${PROXMOX_MEM_MB:-32768}"
DISK_GB="${PROXMOX_DISK_GB:-35}"
START_VMID="${PROXMOX_START_VMID:-247}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
CLEANUP_LOG="${SOAK_CLEANUP_LOG:-/tmp/xqueue-soak-cleanup.log}"

# shellcheck source=/dev/null
source "$SCRIPT_DIR/proxmox-vm.sh"

VMID=""
VM_IP=""

cleanup() {
  local rc=$?
  if [ -n "$VMID" ]; then
    echo ">>> Destroying and purging disposable soak VM $VMID..."
    local codes
    codes=$(destroy_debian_vm "$PROXMOX_HOST" "$VMID" "$CLEANUP_LOG" || true)
    echo ">>> VM $VMID destroy codes: ${codes:-done}"
  fi
  exit "$rc"
}
trap cleanup EXIT

VMID=$(allocate_vmid "$PROXMOX_HOST" "$START_VMID")
echo ">>> Allocated fresh soak VMID=$VMID (cores=$CORES, mem=${MEM_MB}MiB)"
create_debian_vm "$PROXMOX_HOST" "$VMID" "xqueue-soak-$VMID" "$IMAGE" "$STORAGE" "$BRIDGE" "$CORES" "$MEM_MB" "$DISK_GB" "$PUBKEY"

VM_IP=$(discover_vm_ip "$PROXMOX_HOST" "$VMID" "$BRIDGE" 180)
echo ">>> VM $VMID online at IP $VM_IP"

for _ in $(seq 1 60); do
  if guest_ssh "$PROXMOX_HOST" "$VM_IP" "true" >/dev/null 2>&1; then break; fi
  sleep 3
done

echo ">>> Provisioning Debian 13 soak guest (Rust, Bun, Docker + PostgreSQL 19)..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
sudo fallocate -l 4G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile >/dev/null && sudo swapon /swapfile
export DEBIAN_FRONTEND=noninteractive
sudo cloud-init status --wait >/dev/null 2>&1 || true
sudo apt-get -o DPkg::Lock::Timeout=180 update -qq
sudo apt-get -o DPkg::Lock::Timeout=180 install -y -qq build-essential pkg-config libssl-dev curl git jq unzip ca-certificates docker.io >/dev/null
sudo systemctl enable --now docker
sudo usermod -aG docker xqueue

curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable >/dev/null
curl -fsSL https://bun.sh/install | bash >/dev/null

sudo docker run -d --name pg19 \
  -e POSTGRES_USER=xqueue \
  -e POSTGRES_PASSWORD=xqueue \
  -e POSTGRES_DB=xqueue_soak \
  -p 127.0.0.1:5432:5432 \
  postgres:19-alpine >/dev/null

for _ in $(seq 1 60); do
  if sudo docker exec -e PGPASSWORD=xqueue pg19 psql -h 127.0.0.1 -p 5432 -U xqueue -d xqueue_soak -c "SELECT 1;" >/dev/null 2>&1; then break; fi
  sleep 1
done
mkdir -p ~/xqueue
EOF

echo ">>> Syncing xqueue workspace to VM $VM_IP..."
SSH_OPTS="$(guest_ssh_opts "$PROXMOX_HOST")"
COPYFILE_DISABLE=1 tar --exclude='target' --exclude='.git' --exclude='node_modules' --exclude='dist' --exclude='profiling-out' --exclude='._*' -C "$REPO_DIR" -czf - . \
  | ssh $SSH_OPTS "xqueue@$VM_IP" "tar --warning=no-unknown-keyword -C ~/xqueue -xzf -"

echo ">>> Building release x86-64-v3 binaries and running full 5-phase soak test on VM $VM_IP..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
source "$HOME/.cargo/env"
export PATH="$HOME/.bun/bin:$PATH"
cd ~/xqueue

RUSTFLAGS="-C target-cpu=x86-64-v3" cargo test --release -p xqueue-engine --test memory_bounds_tests
RUSTFLAGS="-C target-cpu=x86-64-v3" cargo build --release --bin xqueue --bin xqueue-mcp
XQUEUE_BIN="$HOME/xqueue/target/release/xqueue" \
  XQUEUE_MCP_BIN="$HOME/xqueue/target/release/xqueue-mcp" \
  PG_SOAK_URL="postgres://xqueue:xqueue@127.0.0.1:5432/xqueue_soak" \
  SOAK_P1_SEC="${SOAK_P1_SEC:-40}" \
  SOAK_P2_SEC="${SOAK_P2_SEC:-24}" \
  SOAK_P3_SEC="${SOAK_P3_SEC:-30}" \
  bun benches/soak.ts
EOF
