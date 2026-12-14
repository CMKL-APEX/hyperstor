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

# Debian 13 with its newest backports cloud kernel (debian-bpo): the
# packages of linux-image-cloud-amd64 in trixie-backports, each checked
# against the archive's index, in debian-13-backports-kernel/.
b=https://deb.debian.org/debian
index=$(curl -sSLf "$b/dists/trixie-backports/main/binary-amd64/Packages.xz" | xz -d)
field() { # package, field
    awk -v p="$1" -v f="$2:" '$0 == "Package: " p { x = 1 } x && $1 == f { print $2; exit } /^$/ { x = 0 }' <<<"$index"
}
ver=$(field linux-image-cloud-amd64 Version)
release=$(awk '$0 == "Package: linux-image-cloud-amd64" { x = 1 }
    x && /^Depends:/ { if (match($0, /linux-image-[0-9][^ ,]*-cloud-amd64/)) print substr($0, RSTART + 12, RLENGTH - 12); exit }' <<<"$index")
[ -n "$ver" ] && [ -n "$release" ] || { echo "no cloud kernel in trixie-backports" >&2; exit 1; }
mkdir -p debian-13-backports-kernel
rm -f debian-13-backports-kernel/*.deb.part
for p in linux-image linux-binary linux-base linux-modules; do
    name=$p-$release
    file=$(field "$name" Filename)
    [ -n "$file" ] || { echo "$name: not in trixie-backports" >&2; exit 1; }
    (cd debian-13-backports-kernel && fetch "$(basename "$file")" "$b/$file" "$(field "$name" SHA256)")
done
# The kernel pre-depends on a newer linux-base than Debian 13's.
file=$(field linux-base Filename)
base=$(basename "$file")
(cd debian-13-backports-kernel && fetch "$base" "$b/$file" "$(field linux-base SHA256)")
# Older ones fetched before: only these stay.
find debian-13-backports-kernel -name '*.deb' ! -name "*$release*" ! -name "$base" -delete
echo "debian-13-backports-kernel: $release ($ver)"
