#!/usr/bin/env bash
# Fetches what the distribution VM tests boot (crates/hyperstor-test/tests/
# vm_mount.rs, host check G64) into ~/.cache/hyperstor-test/vm, or $1:
# Cloud Hypervisor's static build, its UEFI firmware, and the cloud images
# of Ubuntu 26.04, Debian 13 and Fedora 45. Each file is checked against
# its publisher's checksum; files already there are checked, not fetched
# again. The tests also need qemu-img (qemu-utils) and mtools.
set -euo pipefail

dir=${1:-$HOME/.cache/hyperstor-test/vm}
mkdir -p "$dir"
cd "$dir"

# name, URL, then either a pinned SHA-256 or the URL of a checksum list.
fetch() {
    local name=$1 url=$2 sum=$3 want
    case $sum in
        http*)
            want=$(curl -sSLf "$sum" | awk -v f="$name" '
                $2 == f || $2 == "*" f { print $1 }
                $1 == "SHA256" && $2 == "(" f ")" { print $4 }' | head -1)
            [ -n "$want" ] || { echo "$name: not in $sum" >&2; exit 1; }
            ;;
        *) want=$sum ;;
    esac
    if [ ! -f "$name" ]; then
        echo "fetching $name"
        curl -sSLf -o "$name.part" "$url"
        mv "$name.part" "$name"
    fi
    case ${#want} in
        64) echo "$want  $name" | sha256sum -c --quiet ;;
        128) echo "$want  $name" | sha512sum -c --quiet ;;
        *) echo "$name: no checksum" >&2; exit 1 ;;
    esac
    echo "$name: ok"
}

fetch cloud-hypervisor \
    https://github.com/cloud-hypervisor/cloud-hypervisor/releases/download/v55.0/cloud-hypervisor-static \
    ce7133bf535ed5a4e2a63ea1f26025445a5b1241f73ddfb81ff2fbcb2e803a59
chmod +x cloud-hypervisor
fetch CLOUDHV.fd \
    https://github.com/cloud-hypervisor/edk2/releases/download/ch-97eeb7b09/CLOUDHV.fd \
    dc2fc8f0e43b96712d9fccc52a3a590769606412b3e1bc911d217addd3bef624

u=https://cloud-images.ubuntu.com/releases/26.04/release
fetch ubuntu-26.04-server-cloudimg-amd64.img "$u/ubuntu-26.04-server-cloudimg-amd64.img" "$u/SHA256SUMS"
d=https://cloud.debian.org/images/cloud/trixie/latest
fetch debian-13-genericcloud-amd64.raw "$d/debian-13-genericcloud-amd64.raw" "$d/SHA512SUMS"
f=https://dl.fedoraproject.org/pub/fedora/linux/releases/45/Cloud/x86_64/images
fetch Fedora-Cloud-Base-Generic-45-1.4.x86_64.qcow2 \
    "$f/Fedora-Cloud-Base-Generic-45-1.4.x86_64.qcow2" "$f/Fedora-Cloud-45-1.4-x86_64-CHECKSUM"
