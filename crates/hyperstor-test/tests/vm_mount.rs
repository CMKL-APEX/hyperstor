//! hsfs through each distribution's own `mount` (host check G64; 29-hsfs.md
//! §32.11; D361, D484, D486): a cloud image of Ubuntu 26.04, Debian 13
//! and Fedora 45 boots under Cloud Hypervisor, Hyperstor is installed in
//! it as an all-in-one cluster with a metadata server, and a filesystem is
//! mounted with `mount -t fuse.hsfs`, through an `/etc/fstab` line, with
//! `mount -a`, through systemd's unit for that line, and, after a reboot,
//! at boot, while the cluster's own services start beside it; then, with
//! `hsfs mount`, the filesystem and its children, each a mount of its own
//! (D538, D554). A kernel
//! without FUSE over io_uring (Debian 13's 6.12) has its mounts refused by
//! the helper, naming why; Debian 13 with its backports kernel mounts.
//!
//! Needs `HS_VM=1`, `/dev/kvm` (directly, or through `sudo -n`), the
//! images, Cloud Hypervisor and its firmware in `HS_VM_IMAGES` (default
//! `~/.cache/hyperstor-test/vm`; `scripts/vm-images.sh` fetches them),
//! `qemu-img`, mtools (`mformat`, `mcopy`) and `strip`. `HS_VM_DISTROS`
//! picks some of `ubuntu,debian,debian-bpo,fedora`; `debian-bpo` is
//! Debian 13 with the newest cloud kernel of trixie-backports, installed
//! from a disk of its own before the checks. Each guest takes 4 CPUs and
//! 4 GiB, all at once; each boot a few minutes.

use hyperstor_test::{Scratch, bin_dir};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// What the installer installs, and the installer.
const INSTALLED: [&str; 11] = [
    "hyperstor-install",
    "hyperstor-meta",
    "hyperstord",
    "hsctl",
    "hyperstor-mgmt",
    "hyperstor-authd",
    "hyperstor-vhost",
    "hyperstor-smart",
    "hyperstor-s3",
    "hyperstor-fsmeta",
    "hyperstor-fuse",
];

/// The first boot, run by cloud-init from the seed disk: install, make a
/// filesystem, mount it each way, then leave an fstab line and a unit
/// that reports, at the next boot, whether the line mounted.
const FIRST: &str = r#"#!/bin/bash
say() { echo "HS $*" > /dev/ttyS0; }
fail() {
  say "FAIL $*"
  journalctl -b --no-pager -n 80 | sed 's/^/HS log /' > /dev/ttyS0
  say done; poweroff; exit 1
}
seed=$(dirname "$0")
say "os $(. /etc/os-release; echo "$ID $VERSION_ID") kernel $(uname -r)"
# A kernel to install first (debian-bpo): then this script again, from a
# unit, once the guest runs it.
if [ -e /dev/disk/by-label/HSKERNEL ] && [ ! -e /var/lib/hs-kernel ]; then
  mkdir -p /hs-kernel && mount -o ro LABEL=HSKERNEL /hs-kernel
  # The kernel pre-depends on linux-base: it goes in first.
  { dpkg -i /hs-kernel/linux-base_*.deb && dpkg -i /hs-kernel/*.deb; } > /tmp/kernel.log 2>&1 || { sed 's/^/HS log /' /tmp/kernel.log > /dev/ttyS0; fail "kernel install"; }
  touch /var/lib/hs-kernel
  cat > /etc/systemd/system/g64-first.service <<UNIT
[Unit]
After=multi-user.target
[Service]
Type=oneshot
ExecStart=/bin/bash -c "mkdir -p /hs-seed && mount -o ro LABEL=CIDATA /hs-seed && bash /hs-seed/first.sh"
[Install]
WantedBy=multi-user.target
UNIT
  systemctl enable g64-first.service 2> /dev/null
  say "kernel installed $(ls /hs-kernel | tr '\n' ' ')"
  reboot; exit 0
fi
systemctl disable g64-first.service 2> /dev/null
say "mount $(mount --version | head -1)"
mkdir -p /opt/hs && cp "$seed"/bin/* /opt/hs/ && chmod 755 /opt/hs/*
if ! /opt/hs/hyperstor-install install --all-in-one --fsmeta --nodes 3 --size-gib 1 > /tmp/install.log 2>&1; then
  sed 's/^/HS log /' /tmp/install.log > /dev/ttyS0; fail install
fi
say "helper $(readlink /sbin/mount.fuse.hsfs)"
say "uring $(cat /sys/module/fuse/parameters/enable_uring 2>/dev/null || echo none)"
for i in $(seq 60); do hsctl status --wait 5 > /dev/null 2>&1 && break; sleep 2; done
for i in $(seq 60); do
  [ "$(hsctl status --json 2>/dev/null | grep -o '"kind":"file"' | wc -l)" = 3 ] && break; sleep 1
done
for i in $(seq 60); do
  journalctl -u hyperstor-fsmeta --no-pager | grep -q "listed in the map" && break; sleep 1
done
hsctl pool create --name fast --classes file > /dev/null || fail pool
for i in $(seq 20); do hsctl pools | grep -q fast && break; sleep 1; done
t=$(hsctl tenant create --name acme | sed -n 's/.*(id \([^)]*\)).*/\1/p')
hsctl project create --tenant "$t" --name ml > /dev/null || fail project
hsfs set pool=fast acme/ml > /dev/null || fail property
id=$(hsfs create acme/ml/home | grep -oE '[0-9a-f]{32}' | head -1)
[ -n "$id" ] || fail create
say "filesystem fs-$id"
mkdir -p /mnt/a /mnt/b
if [ "$(cat /sys/module/fuse/parameters/enable_uring 2>/dev/null)" = "" ]; then
  # No FUSE over io_uring: mount(8) still runs the helper, which says why.
  if mount -t fuse.hsfs "fs-$id" /mnt/a 2> /tmp/err; then fail "mounted without io_uring"; fi
  say "refused $(head -1 /tmp/err)"
  say done; poweroff; exit 0
fi
mount -t fuse.hsfs "fs-$id" /mnt/a 2> /tmp/err || { cat /tmp/err > /dev/ttyS0; fail "mount -t"; }
grep -q " /mnt/a fuse.hsfs " /proc/mounts || fail "mount -t: not in /proc/mounts"
say "mount-t ok"
echo "g64 $id" > /mnt/a/f && sync /mnt/a/f || fail write
umount /mnt/a || fail umount
echo "fs-$id /mnt/b fuse.hsfs _netdev,nofail 0 0" >> /etc/fstab
mount /mnt/b 2> /tmp/err || { cat /tmp/err > /dev/ttyS0; fail "mount by the fstab line"; }
[ "$(cat /mnt/b/f)" = "g64 $id" ] || fail "fstab: read back"
umount /mnt/b
say "fstab ok"
mount -a -t fuse.hsfs || fail "mount -a"
grep -q " /mnt/b fuse.hsfs " /proc/mounts || fail "mount -a: nothing mounted"
umount /mnt/b
say "mount-a ok"
systemctl daemon-reload
systemctl start mnt-b.mount || fail "systemd: mnt-b.mount"
[ "$(cat /mnt/b/f)" = "g64 $id" ] || fail "systemd: read back"
systemctl stop mnt-b.mount
say "systemd ok"
# Locks between two mounts, two sessions (G79): a holder through one, a
# try, an interrupted waiter and a killed one through the other.
mount -t fuse.hsfs "fs-$id" /mnt/a && mount -t fuse.hsfs "fs-$id" /mnt/b || fail "two mounts"
python3 -c 'import fcntl, os, time; fd = os.open("/mnt/a/lk", os.O_RDWR | os.O_CREAT); fcntl.flock(fd, fcntl.LOCK_EX); time.sleep(20)' &
holder=$!
sleep 2
if flock -n -x /mnt/b/lk true; then say "locks b got it"; else say "locks b busy"; fi
ms() { echo $(( ($(date +%s%N) - $1) / 1000000 )); }
t=$(date +%s%N); timeout -s INT 3 flock -x /mnt/b/lk true; say "locks interrupted waiter gone after $(ms $t) ms"
t=$(date +%s%N); timeout -s KILL 3 flock -x /mnt/b/lk true; say "locks killed waiter gone after $(ms $t) ms"
kill $holder; wait $holder 2> /dev/null
t=$(date +%s%N)
if timeout 10 flock -x /mnt/b/lk true; then say "locks b after the holder's exit in $(ms $t) ms"; fi
# fallocate (D507): a hole punched through one mount reads as zeros
# through the other, whose page cache held the data; plain fallocate
# grows the size; collapsing a range is refused.
head -c 3000000 /dev/urandom > /tmp/ref && cp /tmp/ref /mnt/a/h && sync /mnt/a/h || fail "fallocate: write"
cmp -s /tmp/ref /mnt/b/h || fail "fallocate: read before"
fallocate -p -o 5000 -l 100000 /mnt/a/h 2> /tmp/err || { cat /tmp/err > /dev/ttyS0; fail "fallocate -p"; }
python3 - <<'PY' && say "fallocate punch ok" || say "fallocate punch wrong"
ref = open("/tmp/ref", "rb").read()
got = open("/mnt/b/h", "rb").read()
want = ref[:5000] + bytes(100000) + ref[105000:]
assert got == want, (len(got), next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), None))
PY
fallocate -l 4194304 /mnt/a/h && [ "$(stat -c %s /mnt/b/h)" = 4194304 ] && say "fallocate grow ok"
fallocate -c -o 0 -l 4096 /mnt/a/h 2> /tmp/err || say "fallocate collapse $(head -1 /tmp/err)"
umount /mnt/a /mnt/b
# Children (D538, D554): `hsfs mount` mounts each over its directory,
# parents first, as root, with FUSE over io_uring; renames across are
# refused. Mounted alone, a child is its own root, its children below.
{ hsfs create acme/ml/home/alice && hsfs create acme/ml/home/alice/x; } > /dev/null || fail "children: create"
mkdir -p /mnt/c /mnt/d
hsfs mount acme/ml/home /mnt/c 2> /tmp/err || { cat /tmp/err > /dev/ttyS0; fail "children: hsfs mount"; }
say "children $(awk '$3 == "fuse.hsfs" && $2 ~ "^/mnt/c" {print $2}' /proc/mounts | tr '\n' ' ')"
echo "alice's" > /mnt/c/alice/n && echo "x's" > /mnt/c/alice/x/n || fail "children: write"
say "children rename $(python3 -c 'import os
try:
    os.rename("/mnt/c/alice/n", "/mnt/c/n")
    print("done")
except OSError as e:
    print(e.strerror)')"
umount /mnt/c/alice/x /mnt/c/alice /mnt/c || fail "children: umount"
hsfs mount acme/ml/home/alice /mnt/d 2> /tmp/err || { cat /tmp/err > /dev/ttyS0; fail "children: mount alice"; }
say "children alone $(cat /mnt/d/n) $(cat /mnt/d/x/n)"
umount /mnt/d/x /mnt/d || fail "children: umount alice"
say "wanted-by $(systemctl show -p WantedBy --value mnt-b.mount)"
cp "$seed/boot.sh" /opt/hs/
cat > /etc/systemd/system/g64-boot.service <<UNIT
[Unit]
After=multi-user.target remote-fs.target
[Service]
Type=oneshot
ExecStart=/bin/bash /opt/hs/boot.sh
[Install]
WantedBy=multi-user.target
UNIT
systemctl enable g64-boot.service 2> /dev/null
say done
poweroff
"#;

/// The second boot: did the fstab line mount, with the cluster's services
/// starting at the same time?
const BOOT: &str = r#"#!/bin/bash
say() { echo "HS $*" > /dev/ttyS0; }
# With nofail, nothing at boot waits for the mount: wait for it here.
for i in $(seq 120); do
  [ "$(systemctl show -p ActiveState --value mnt-b.mount)" = activating ] || break
  sleep 1
done
say "boot waited ${i}s"
if grep -q " /mnt/b fuse.hsfs " /proc/mounts; then say "boot mounted"; else say "boot not mounted"; fi
journalctl -b --no-pager -u mnt-b.mount | tail -8 | sed 's/^/HS log /' > /dev/ttyS0
say "boot read $(cat /mnt/b/f 2>&1)"
say done
poweroff
"#;

const USER_DATA: &str = r#"#cloud-config
runcmd:
  - [bash, -c, "mkdir -p /hs-seed && mount -o ro LABEL=CIDATA /hs-seed && bash /hs-seed/first.sh"]
"#;

/// A distribution, whether its kernel has FUSE over io_uring, and a
/// directory of kernel packages to install first.
struct Distro {
    name: &'static str,
    image: &'static str,
    uring: bool,
    kernel: Option<&'static str>,
}

const DISTROS: [Distro; 4] = [
    Distro {
        name: "ubuntu",
        image: "ubuntu-26.04-server-cloudimg-amd64.img",
        uring: true,
        kernel: None,
    },
    Distro {
        name: "debian",
        image: "debian-13-genericcloud-amd64.raw",
        uring: false,
        kernel: None,
    },
    // Debian 13 with the newest cloud kernel of trixie-backports.
    Distro {
        name: "debian-bpo",
        image: "debian-13-genericcloud-amd64.raw",
        uring: true,
        kernel: Some("debian-13-backports-kernel"),
    },
    Distro {
        name: "fedora",
        image: "Fedora-Cloud-Base-Generic-45-1.4.x86_64.qcow2",
        uring: true,
        kernel: None,
    },
];

/// Ubuntu waits 2 minutes for a network it doesn't have.
const BOOT_LIMIT: Duration = Duration::from_secs(600);

fn tool(name: &str) {
    let found = Command::new("sh")
        .arg("-c")
        .arg(format!("command -v {name}"))
        .stdout(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    assert!(found, "{name} is needed (qemu-utils, mtools, binutils)");
}

fn run(cmd: &mut Command) {
    let o = cmd.output().unwrap();
    assert!(
        o.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
}

/// The seed disk: a FAT32 volume labelled `CIDATA` for cloud-init's
/// NoCloud, with the scripts and the binaries, stripped.
fn seed(scratch: &Scratch) -> PathBuf {
    let dir = scratch.path("seed");
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    let from = bin_dir();
    for b in INSTALLED {
        run(Command::new("strip")
            .arg("-o")
            .arg(dir.join("bin").join(b))
            .arg(from.join(b)));
    }
    std::fs::write(dir.join("user-data"), USER_DATA).unwrap();
    std::fs::write(
        dir.join("meta-data"),
        "instance-id: g64\nlocal-hostname: g64\n",
    )
    .unwrap();
    std::fs::write(dir.join("network-config"), "network:\n  config: disabled\n").unwrap();
    std::fs::write(dir.join("first.sh"), FIRST).unwrap();
    std::fs::write(dir.join("boot.sh"), BOOT).unwrap();
    let bytes: u64 = std::fs::read_dir(dir.join("bin"))
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum();
    let img = scratch.path("seed.img");
    let sectors = (bytes + (64 << 20)) / 512;
    run(Command::new("mformat").arg("-i").arg(&img).args([
        "-C",
        "-F",
        "-v",
        "CIDATA",
        "-T",
        &sectors.to_string(),
        "::",
    ]));
    run(Command::new("mcopy")
        .arg("-i")
        .arg(&img)
        .args(
            [
                "user-data",
                "meta-data",
                "network-config",
                "first.sh",
                "boot.sh",
                "bin",
            ]
            .map(|f| dir.join(f)),
        )
        .arg("::"));
    img
}

/// Cloud Hypervisor, with /dev/kvm directly or through `sudo -n`.
fn hypervisor(images: &Path, disk: &Path, seed: &Path, kernel: Option<&Path>) -> Command {
    let direct = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/kvm")
        .is_ok();
    let ch = images.join("cloud-hypervisor");
    let mut c = if direct {
        Command::new(&ch)
    } else {
        let mut c = Command::new("sudo");
        c.arg("-n").arg(&ch);
        c
    };
    c.arg("--firmware")
        .arg(images.join("CLOUDHV.fd"))
        .arg("--disk")
        .arg(format!("path={},image_type=raw", disk.display()))
        .arg(format!(
            "path={},readonly=on,image_type=raw",
            seed.display()
        ))
        .args(kernel.map(|k| format!("path={},readonly=on,image_type=raw", k.display())))
        .args(["--cpus", "boot=4", "--memory", "size=4G"])
        .args(["--serial", "tty", "--console", "off"]);
    c
}

/// Boots until the guest powers off, at most [`BOOT_LIMIT`]; its `HS`
/// lines.
fn boot(name: &str, mut cmd: Command) -> Vec<String> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("{name}: {e}"));
    let mut err_pipe = child.stderr.take().unwrap();
    let stderr = std::thread::spawn(move || {
        let mut err = String::new();
        let _ = std::io::Read::read_to_string(&mut err_pipe, &mut err);
        err
    });
    let out = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        // The console isn't always UTF-8 (colours, cursor queries).
        for l in BufReader::new(out).split(b'\n').map_while(Result::ok) {
            let _ = tx.send(String::from_utf8_lossy(&l).into_owned());
        }
    });
    let t = Instant::now();
    let mut lines = Vec::new();
    loop {
        match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(l) => {
                if let Some(i) = l.find("HS ") {
                    let l = l[i..].trim_end().to_string();
                    eprintln!("{name}: {l}");
                    lines.push(l);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(_) if t.elapsed() > BOOT_LIMIT => {
                // sudo passes SIGTERM on to the hypervisor.
                // SAFETY: a signal to our own child.
                unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
                let _ = child.wait();
                panic!(
                    "{name}: no poweroff within {BOOT_LIMIT:?}\n{}\n{}",
                    lines.join("\n"),
                    stderr.join().unwrap()
                );
            }
            Err(_) => {}
        }
    }
    let status = child.wait().unwrap();
    let err = stderr.join().unwrap();
    assert!(
        status.success() && lines.iter().any(|l| l == "HS done"),
        "{name}: the guest didn't finish ({status})\n{}\n{err}",
        lines.join("\n")
    );
    lines
}

fn has(lines: &[String], name: &str, want: &str) {
    assert!(
        lines.iter().any(|l| l.starts_with(want)),
        "{name}: no line {want:?}\n{}",
        lines.join("\n")
    );
}

/// One distribution: its image copied and grown, booted twice.
fn check(d: &Distro, images: &Path, seed: &Path, scratch: &Scratch) {
    let disk = scratch.path(&format!("{}.raw", d.name));
    run(Command::new("qemu-img")
        .args(["convert", "-O", "raw"])
        .arg(images.join(d.image))
        .arg(&disk));
    run(Command::new("truncate").args(["-s", "12G"]).arg(&disk));
    // Kernel packages on a disk of their own, labelled HSKERNEL.
    let kernel = d.kernel.map(|k| {
        let debs: Vec<PathBuf> = std::fs::read_dir(images.join(k))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "deb"))
            .collect();
        assert!(
            !debs.is_empty(),
            "{k}: no packages: run scripts/vm-images.sh"
        );
        let bytes: u64 = debs.iter().map(|p| p.metadata().unwrap().len()).sum();
        let img = scratch.path(&format!("{}-kernel.img", d.name));
        let sectors = (bytes + (64 << 20)) / 512;
        run(Command::new("mformat").arg("-i").arg(&img).args([
            "-C",
            "-F",
            "-v",
            "HSKERNEL",
            "-T",
            &sectors.to_string(),
            "::",
        ]));
        run(Command::new("mcopy")
            .arg("-i")
            .arg(&img)
            .args(&debs)
            .arg("::"));
        img
    });
    let first = boot(d.name, hypervisor(images, &disk, seed, kernel.as_deref()));
    assert!(
        !first.iter().any(|l| l.starts_with("HS FAIL")),
        "{}: {}",
        d.name,
        first.join("\n")
    );
    if d.kernel.is_some() {
        has(&first, d.name, "HS kernel installed");
        // The checks ran on the kernel installed.
        let os: Vec<&String> = first.iter().filter(|l| l.starts_with("HS os ")).collect();
        assert!(
            os.len() == 2 && os[0] != os[1],
            "{}: the guest didn't boot another kernel\n{}",
            d.name,
            first.join("\n")
        );
    }
    has(&first, d.name, "HS helper /usr/local/bin/hyperstor-fuse");
    let fs = first
        .iter()
        .find_map(|l| l.strip_prefix("HS filesystem "))
        .unwrap_or_else(|| panic!("{}: no filesystem made", d.name))
        .to_string();
    if !d.uring {
        has(&first, d.name, "HS uring none");
        has(
            &first,
            d.name,
            "HS refused mount.fuse.hsfs: this kernel has no FUSE over io_uring",
        );
        return;
    }
    // The installer turned it on (D484).
    has(&first, d.name, "HS uring Y");
    for step in ["mount-t", "fstab", "mount-a", "systemd"] {
        has(&first, d.name, &format!("HS {step} ok"));
    }
    // `_netdev` makes it a remote filesystem, after the network.
    has(&first, d.name, "HS wanted-by remote-fs.target");
    // G79: locks between two mounts' sessions; the holder's exit lets the
    // lock go.
    has(&first, d.name, "HS locks b busy");
    has(&first, d.name, "HS locks b after the holder's exit");
    // D507: a punched hole reads as zeros through another mount whose
    // page cache held the data; fallocate grows; collapsing is refused.
    has(&first, d.name, "HS fallocate punch ok");
    has(&first, d.name, "HS fallocate grow ok");
    has(&first, d.name, "HS fallocate collapse");
    // D554: a filesystem's children mounted with it.
    has(
        &first,
        d.name,
        "HS children /mnt/c /mnt/c/alice /mnt/c/alice/x",
    );
    has(
        &first,
        d.name,
        "HS children rename Invalid cross-device link",
    );
    has(&first, d.name, "HS children alone alice's x's");
    // A signal ends a waiter's wait: the kernel passes INTERRUPT on
    // (D498), unlike virtio-fs (D502). `timeout` signals it after 3 s.
    for w in ["interrupted", "killed"] {
        let ms: u64 = first
            .iter()
            .find_map(|l| l.strip_prefix(&format!("HS locks {w} waiter gone after ")))
            .and_then(|l| l.strip_suffix(" ms")?.parse().ok())
            .unwrap_or_else(|| panic!("{}: no {w} waiter\n{}", d.name, first.join("\n")));
        assert!(ms < 6000, "{}: the {w} waiter took {ms} ms", d.name);
    }
    // At boot, the line mounts though the map service and the metadata
    // server start beside it: the helper waits for them (D486).
    let second = boot(d.name, hypervisor(images, &disk, seed, kernel.as_deref()));
    has(&second, d.name, "HS boot mounted");
    let id = fs.strip_prefix("fs-").unwrap();
    has(&second, d.name, &format!("HS boot read g64 {id}"));
    let _ = std::fs::remove_file(&disk);
}

/// G64: `mount -t fuse.hsfs`, fstab lines (by hand, `mount -a`, systemd's
/// unit, and at boot) on each distribution we ship.
#[test]
fn hsfs_mounts_through_each_distributions_mount_and_fstab() {
    if std::env::var("HS_VM").is_err() {
        eprintln!(
            "skipped: set HS_VM=1 (needs /dev/kvm, scripts/vm-images.sh's files, qemu-img, mtools)"
        );
        return;
    }
    for t in ["qemu-img", "mformat", "mcopy", "strip"] {
        tool(t);
    }
    let images = std::env::var_os("HS_VM_IMAGES")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var("HOME").unwrap()).join(".cache/hyperstor-test/vm")
        });
    let picked =
        std::env::var("HS_VM_DISTROS").unwrap_or_else(|_| "ubuntu,debian,debian-bpo,fedora".into());
    let distros: Vec<&Distro> = DISTROS
        .iter()
        .filter(|d| picked.split(',').any(|p| p == d.name))
        .collect();
    assert!(
        !distros.is_empty(),
        "HS_VM_DISTROS={picked}: none of ubuntu, debian, debian-bpo, fedora"
    );
    for f in ["cloud-hypervisor", "CLOUDHV.fd"]
        .into_iter()
        .chain(distros.iter().map(|d| d.image))
        .chain(distros.iter().filter_map(|d| d.kernel))
    {
        assert!(
            images.join(f).exists(),
            "{} is missing: run scripts/vm-images.sh",
            images.join(f).display()
        );
    }
    let scratch = Scratch::new("vm-mount");
    let seed = seed(&scratch);
    let (images, seed, scratch) = (&images, &seed, &scratch);
    std::thread::scope(|s| {
        let runs: Vec<_> = distros
            .iter()
            .map(|&d| (d.name, s.spawn(move || check(d, images, seed, scratch))))
            .collect();
        let failed: Vec<&str> = runs
            .into_iter()
            .filter_map(|(n, h)| h.join().is_err().then_some(n))
            .collect();
        assert!(failed.is_empty(), "failed: {failed:?}");
    });
}
