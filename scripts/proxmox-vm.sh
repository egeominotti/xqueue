#!/usr/bin/env bash
# Standalone Proxmox KVM Debian 13 disposable VM lifecycle helpers for xqueue.
# Never touches pre-existing VMs; allocates a free VMID and purges on destroy.
set -euo pipefail

PSSH_OPTS='-o BatchMode=yes -o ForwardAgent=no -o ClearAllForwardings=yes -o ForwardX11=no -o ConnectTimeout=20'
GSSH_OPTS="$PSSH_OPTS -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"

proxmox_ssh() {
  local host=$1
  shift
  ssh $PSSH_OPTS "$host" "$@"
}

guest_ssh_opts() {
  local host=$1
  if [ "${XQUEUE_PROXMOX_JUMP:-1}" = 1 ]; then
    printf '%s -o ProxyJump=%s' "$GSSH_OPTS" "$host"
  else
    printf '%s' "$GSSH_OPTS"
  fi
}

guest_ssh() {
  local host=$1 ip=$2
  shift 2
  local opts
  opts=$(guest_ssh_opts "$host")
  ssh $opts "xqueue@$ip" "$@"
}

allocate_vmid() {
  local host=$1 start_id=$2 used id
  used=$(proxmox_ssh "$host" "qm list | awk 'NR>1 {print \$1}'; pct list 2>/dev/null | awk 'NR>1 {print \$1}'" 2>/dev/null) || return 1
  id=$start_id
  while [ "$id" -le 999 ]; do
    case " $(printf '%s' "$used" | tr '\n' ' ') " in
      *" $id "*) id=$((id + 1)) ;;
      *) echo "$id" && return 0 ;;
    esac
  done
  return 1
}

create_debian_vm() {
  local host=$1 vmid=$2 name=$3 image=$4 storage=$5 bridge=$6 cores=$7 mem=$8 disk=$9 pubkey=${10}
  local key_b64 ipcfg remote_cmd
  ipcfg=${XQUEUE_PROXMOX_IPCONFIG:-ip=dhcp}
  key_b64=$(base64 <"$pubkey" | tr -d '\r\n')
  remote_cmd=$(cat <<EOF
set -euo pipefail
test -f '$image' || { echo 'missing Debian cloud image: $image' >&2; exit 4; }
tmpkey=\$(mktemp /tmp/xq-key-${vmid}.XXXXXX)
trap 'rm -f "\$tmpkey"' EXIT
printf '%s' '$key_b64' | base64 -d >"\$tmpkey"
qm create $vmid --name '$name' --ostype l26 --machine q35 --cpu host \
  --cores $cores --memory $mem --balloon 0 --net0 virtio,bridge=$bridge \
  --scsihw virtio-scsi-single --serial0 socket --vga serial0 --agent enabled=1
echo "XQ_VM_CREATED=$vmid"
qm importdisk $vmid '$image' '$storage' --format raw >/dev/null
vol=\$(qm config $vmid | sed -nE 's/^unused0: (.*)$/\1/p' | head -n 1)
test -n "\$vol" || { echo 'imported disk volume not found' >&2; exit 4; }
qm set $vmid --scsi0 "\${vol},discard=on,iothread=1" --boot order=scsi0 \
  --ide2 '${storage}:cloudinit' --ciuser xqueue --ipconfig0 '$ipcfg' --sshkeys "\$tmpkey"
qm disk resize $vmid scsi0 ${disk}G
qm start $vmid
EOF
)
  proxmox_ssh "$host" "$remote_cmd"
}

discover_vm_ip() {
  local host=$1 vmid=$2 bridge=$3 timeout_sec=$4
  local waited=0 mac ip
  mac=$(proxmox_ssh "$host" "qm config $vmid | sed -nE 's/^net0: .*=([0-9A-Fa-f:]{17}).*/\1/p' | tr 'A-F' 'a-f' | head -n 1") || return 1
  [ -n "$mac" ] || return 1
  while [ "$waited" -lt "$timeout_sec" ]; do
    ip=$(proxmox_ssh "$host" "
      ip4=\$(qm guest cmd $vmid network-get-interfaces 2>/dev/null | jq -r '.[].\"ip-addresses\"[]? | select(.\"ip-address-type\"==\"ipv4\" and .\"ip-address\"!=\"127.0.0.1\") | .\"ip-address\"' 2>/dev/null | head -n 1 || true)
      if [ -n \"\$ip4\" ]; then echo \"\$ip4\"; exit 0; fi
      ip4=\$(ip -4 neigh show dev '$bridge' | awk -v m='$mac' '{for(i=1;i<=NF;i++) if(tolower(\$i)==m){print \$1; exit}}')
      if [ -n \"\$ip4\" ]; then echo \"\$ip4\"; exit 0; fi
      cidr=\$(ip -4 -o addr show dev '$bridge' | awk '{print \$4; exit}')
      base=\${cidr%.*}; if [ -n \"\$base\" ] && [ \"\$base\" != \"\$cidr\" ]; then
        seq 1 254 | xargs -P 64 -I{} ping -c 1 -W 1 \"\${base}.{}\" >/dev/null 2>&1 || true
        ip -4 neigh show dev '$bridge' | awk -v m='$mac' '{for(i=1;i<=NF;i++) if(tolower(\$i)==m){print \$1; exit}}'
      fi
    " 2>/dev/null || true)
    if printf '%s' "$ip" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$'; then
      echo "$ip"
      return 0
    fi
    sleep 3
    waited=$((waited + 3))
  done
  return 1
}

destroy_debian_vm() {
  local host=$1 vmid=$2 log_file=$3
  local attempt=1 rc codes=''
  while [ "$attempt" -le 5 ]; do
    rc=0
    proxmox_ssh "$host" "
      if ! qm status $vmid >/dev/null 2>&1; then exit 0; fi
      qm stop $vmid --skiplock 1 --timeout 30 >/dev/null 2>&1 || true
      qm destroy $vmid --purge 1 --destroy-unreferenced-disks 1
    " >>"$log_file" 2>&1 || rc=$?
    codes="${codes:+$codes,}$rc"
    if proxmox_ssh "$host" "! qm status $vmid >/dev/null 2>&1" >>"$log_file" 2>&1; then
      echo "$codes"
      return 0
    fi
    attempt=$((attempt + 1))
    sleep 2
  done
  echo "$codes"
  return 1
}
