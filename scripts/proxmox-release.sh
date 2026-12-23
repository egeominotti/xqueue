#!/usr/bin/env bash
# Cross-compile, smoke-test, package, and verify Linux release assets for `xqueue`
# on a fresh disposable 32-core Debian 13 Proxmox KVM VM.
# Always destroys and purges the disposable VM on exit.
set -euo pipefail

PROXMOX_HOST="${PROXMOX_HOST:-root@100.101.56.81}"
STORAGE="${PROXMOX_STORAGE:-local-zfs}"
BRIDGE="${PROXMOX_BRIDGE:-vmbr0}"
IMAGE="${PROXMOX_IMAGE:-/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2}"
PUBKEY="${PROXMOX_PUBKEY:-$HOME/.ssh/id_ed25519.pub}"
CORES="${PROXMOX_CORES:-32}"
MEM_MB="${PROXMOX_MEM_MB:-32768}"
DISK_GB="${PROXMOX_DISK_GB:-40}"
START_VMID="${PROXMOX_START_VMID:-246}"
VERSION="${1:-0.1.0}"
OUT_DIR="${XQUEUE_RELEASE_OUT:-/Users/kernelvoid/.gemini/antigravity-cli/brain/b7a7ad69-7d93-4866-be79-79d3ba8dbded/scratch/release-v${VERSION}}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# shellcheck source=/dev/null
source "$SCRIPT_DIR/proxmox-vm.sh"

LOG_DIR="${LOG_DIR:-/tmp/xqueue-proxmox-logs}"
mkdir -p "$LOG_DIR" "$OUT_DIR"
CLEANUP_LOG="$LOG_DIR/proxmox-release-cleanup.log"

VMID=""
VM_IP=""

cleanup() {
  local rc=$?
  if [ -n "$VMID" ]; then
    echo ">>> Destroying and purging disposable release Proxmox VM $VMID..."
    local codes
    codes=$(destroy_debian_vm "$PROXMOX_HOST" "$VMID" "$CLEANUP_LOG" || true)
    echo ">>> VM $VMID destroy codes: ${codes:-done}"
  fi
  exit "$rc"
}
trap cleanup EXIT

VMID=$(allocate_vmid "$PROXMOX_HOST" "$START_VMID")
echo ">>> Allocated fresh disposable release Proxmox VMID=$VMID (cores=$CORES, mem=${MEM_MB}MiB, disk=${DISK_GB}G)"
create_debian_vm "$PROXMOX_HOST" "$VMID" "xqueue-release-$VMID" "$IMAGE" "$STORAGE" "$BRIDGE" "$CORES" "$MEM_MB" "$DISK_GB" "$PUBKEY"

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

echo ">>> Provisioning Debian 13 release builder (Rust + 4 Linux targets, Zig 0.14.0, cargo-zigbuild, file, python3)..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" 'bash -s' <<'EOF'
set -euo pipefail
sudo fallocate -l 4G /swapfile
sudo chmod 600 /swapfile
sudo mkswap /swapfile >/dev/null
sudo swapon /swapfile

export DEBIAN_FRONTEND=noninteractive
sudo cloud-init status --wait >/dev/null 2>&1 || true
sudo apt-get -o DPkg::Lock::Timeout=180 update -qq
sudo apt-get -o DPkg::Lock::Timeout=180 install -y -qq build-essential pkg-config libssl-dev curl git jq unzip xz-utils file ca-certificates python3 >/dev/null

# Install Rust stable + clippy + 4 Linux targets
curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable --component clippy >/dev/null
source "$HOME/.cargo/env"
rustup target add \
  x86_64-unknown-linux-gnu \
  x86_64-unknown-linux-musl \
  aarch64-unknown-linux-gnu \
  aarch64-unknown-linux-musl >/dev/null

# Install Zig 0.14.0
curl -fsSL "https://ziglang.org/download/0.14.0/zig-linux-x86_64-0.14.0.tar.xz" -o /tmp/zig.tar.xz
sudo mkdir -p /opt/zig
sudo tar -xf /tmp/zig.tar.xz -C /opt/zig --strip-components=1
sudo ln -sf /opt/zig/zig /usr/local/bin/zig
rm -f /tmp/zig.tar.xz
zig version

# Install cargo-zigbuild
cargo install cargo-zigbuild --locked >/dev/null
cargo-zigbuild --version

mkdir -p ~/xqueue ~/dist
EOF

echo ">>> Syncing xqueue workspace to release VM $VM_IP..."
SSH_OPTS="$(guest_ssh_opts "$PROXMOX_HOST")"
COPYFILE_DISABLE=1 tar --exclude='target' --exclude='.git' --exclude='node_modules' --exclude='dist' --exclude='profiling-out' --exclude='._*' -C "$REPO_DIR" -czf - . | ssh $SSH_OPTS "xqueue@$VM_IP" "tar --warning=no-unknown-keyword -C ~/xqueue -xzf -"

echo ">>> Running pre-release checks and cross-compiling all 5 Linux release targets on VM $VM_IP..."
guest_ssh "$PROXMOX_HOST" "$VM_IP" "RELEASE_VERSION='$VERSION' bash -s" <<'EOF'
set -euo pipefail
source "$HOME/.cargo/env"
cd ~/xqueue

echo "=== [1/4] Pre-Release Gate (LOC <= 300, Clippy -D warnings, Workspace Unit/Integration Tests) ==="
OVER_RS=$(find crates -name '*.rs' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300 {print $0}')
[ -z "$OVER_RS" ] || { echo "FAIL: Rust files > 300 LOC: $OVER_RS" >&2; exit 1; }
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

echo "=== [2/4] Cross-Compiling 5 Linux Targets (xqueue + xqueue-mcp) ==="
rm -rf ~/dist ~/stage
mkdir -p ~/dist ~/stage

build_target() {
  local zig_target="$1"
  local cargo_target="$2"
  local suffix="$3"
  local extra_rustflags="${4:-}"

  echo "--- Building $suffix ($zig_target) ---"
  if [ -n "$extra_rustflags" ]; then
    RUSTFLAGS="$extra_rustflags" cargo zigbuild --release --target "$zig_target" --bin xqueue --bin xqueue-mcp
  else
    cargo zigbuild --release --target "$zig_target" --bin xqueue --bin xqueue-mcp
  fi

  local bin_dir="target/${cargo_target}/release"
  rm -rf ~/stage/*
  cp "${bin_dir}/xqueue" "$HOME/stage/xqueue-${suffix}"
  cp "${bin_dir}/xqueue-mcp" "$HOME/stage/xqueue-mcp-${suffix}"
  chmod 0755 "$HOME/stage/xqueue-${suffix}" "$HOME/stage/xqueue-mcp-${suffix}"
  file "$HOME/stage/xqueue-${suffix}" "$HOME/stage/xqueue-mcp-${suffix}"

  # Smoke-test native x86_64 binaries directly on Debian 13 guest
  case "$suffix" in
    linux-x64*)
      local v_xq v_mcp
      v_xq=$("$HOME/stage/xqueue-${suffix}" version)
      v_mcp=$("$HOME/stage/xqueue-mcp-${suffix}" --version)
      echo "  Smoke: $v_xq | $v_mcp"
      printf '%s' "$v_xq" | grep -q "$RELEASE_VERSION" || { echo "FAIL: unexpected xqueue version: $v_xq" >&2; exit 1; }
      printf '%s' "$v_mcp" | grep -q "$RELEASE_VERSION" || { echo "FAIL: unexpected xqueue-mcp version: $v_mcp" >&2; exit 1; }
      ;;
  esac

  tar -C "$HOME/stage" -czf "$HOME/dist/xqueue-${suffix}.tar.gz" "xqueue-${suffix}"
  tar -C "$HOME/stage" -czf "$HOME/dist/xqueue-mcp-${suffix}.tar.gz" "xqueue-mcp-${suffix}"
}

build_target "x86_64-unknown-linux-gnu.2.31" "x86_64-unknown-linux-gnu" "linux-x64" ""
build_target "x86_64-unknown-linux-musl" "x86_64-unknown-linux-musl" "linux-x64-musl" ""
# Clean target dir for musl v3 so RUSTFLAGS change rebuilds cleanly without stale artifacts
rm -rf target/x86_64-unknown-linux-musl/release/xqueue target/x86_64-unknown-linux-musl/release/xqueue-mcp
build_target "x86_64-unknown-linux-musl" "x86_64-unknown-linux-musl" "linux-x64-v3-musl" "-C target-cpu=x86-64-v3"
build_target "aarch64-unknown-linux-gnu.2.31" "aarch64-unknown-linux-gnu" "linux-arm64" ""
build_target "aarch64-unknown-linux-musl" "aarch64-unknown-linux-musl" "linux-arm64-musl" ""

echo "=== [3/4] Attaching Installers & Generating SHA256SUMS ==="
cp install.sh install.ps1 "$HOME/dist/"
cd "$HOME/dist"
LC_ALL=C sha256sum xqueue-* install.sh install.ps1 | sort -k2 > SHA256SUMS
ls -lh "$HOME/dist"
cat SHA256SUMS

echo "=== [4/4] End-to-End install.sh Verification Against Local Release Server ==="
mkdir -p "/tmp/mock-gh/releases/download/v${RELEASE_VERSION}"
cp "$HOME/dist"/* "/tmp/mock-gh/releases/download/v${RELEASE_VERSION}/"
python3 -m http.server 18080 --bind 127.0.0.1 --directory /tmp/mock-gh >/tmp/mock-gh.log 2>&1 &
HTTP_PID=$!
sleep 1
XQUEUE_DOWNLOAD_BASE="http://127.0.0.1:18080" \
  sh "$HOME/dist/install.sh" --version "$RELEASE_VERSION" --bin-dir /tmp/test-install --no-modify-path
/tmp/test-install/xqueue version --json
kill "$HTTP_PID" 2>/dev/null || true
wait "$HTTP_PID" 2>/dev/null || true
EOF

echo ">>> Pulling verified release assets back to $OUT_DIR..."
rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"
scp $SSH_OPTS "xqueue@$VM_IP:~/dist/*" "$OUT_DIR/"
ls -lh "$OUT_DIR"
cat "$OUT_DIR/SHA256SUMS"
