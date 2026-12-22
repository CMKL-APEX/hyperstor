//! hsfs in VMs over virtio-fs (H2e; 29-hsfs.md §32.4, §32.11; D487–D489;
//! host check G78): the cluster, its metadata server and
//! `hyperstor-vhost` run on this host, and two cloud-image guests under
//! Cloud Hypervisor mount one filesystem with `mount -t virtiofs`, each
//! through a mount of its own. Guest A writes and reads files, a user of
//! A writes in a directory open to a group she is in only as a
//! supplementary group, A's read-only mount refuses writes, an fstab line
//! mounts with `mount -a`, and a file A holds open takes writes across a
//! restart of `hyperstor-vhost`. Guest B reads what A closed, its size
//! right after the open (close-to-open across VMs). The filesystem's
//! children are served on the same devices (D551, host check G80): A's
//! kernel mounts each over its directory, renames across are refused.
//!
//! Needs `HS_VM=1`, `/dev/kvm` (directly, or through `sudo -n`), the
//! images, Cloud Hypervisor and its firmware in `HS_VM_IMAGES` (default
//! `~/.cache/hyperstor-test/vm`; `scripts/vm-images.sh` fetches them),
//! `qemu-img` and mtools. `HS_VM_DISTROS` picks `ubuntu` (the default)
//! or `fedora`. Each guest takes 2 CPUs and 2 GiB.

use hyperstor_test::vhost::Service;
use hyperstor_test::virtiofs::with_filesystem;
use hyperstor_test::{Scratch, wait_for};
use serde_json::json;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const COMMON: &str = r#"#!/bin/bash
say() { echo "HS $*" > /dev/ttyS0; }
fail() {
  say "FAIL $*"
  dmesg | tail -20 | sed 's/^/HS log /' > /dev/ttyS0
  say done; poweroff; exit 1
}
# Waits up to 5 minutes for a file the other guest makes.
wait_file() { for i in $(seq 1500); do [ -e "$1" ] && return 0; sleep 0.2; done; fail "no $1"; }
say "os $(. /etc/os-release; echo "$ID $VERSION_ID") kernel $(uname -r)"
mkdir -p /mnt/hs
mount -t virtiofs "$TAG" /mnt/hs || fail "mount -t virtiofs $TAG"
say "mounted $(grep ' /mnt/hs ' /proc/mounts | cut -d' ' -f3)"
"#;

const GUEST_A: &str = r#"
head -c 3000000 /dev/urandom > /tmp/blob
cp /tmp/blob /mnt/hs/blob || fail "cp"
echo 3 > /proc/sys/vm/drop_caches
cmp -s /tmp/blob /mnt/hs/blob && say "blob ok" || say "blob differs"
# The filesystem's children (D551; host check G80): mounts of their own
# over their directories, the guest's kernel mounting each as it is
# reached.
ls /mnt/hs/alice/x > /dev/null || fail "ls alice/x"
say "sub $(awk '$2 == "/mnt/hs/alice" {print $3}' /proc/mounts) $(awk '$2 == "/mnt/hs/alice/x" {print $3}' /proc/mounts)"
[ "$(stat -c %d /mnt/hs)" != "$(stat -c %d /mnt/hs/alice)" ] && [ "$(stat -c %d /mnt/hs/alice)" != "$(stat -c %d /mnt/hs/alice/x)" ] && say "sub devices differ"
echo "alice's" > /mnt/hs/alice/notes && echo "x's" > /mnt/hs/alice/x/notes || fail "sub write"
echo 3 > /proc/sys/vm/drop_caches
say "sub read $(cat /mnt/hs/alice/notes) $(cat /mnt/hs/alice/x/notes)"
say "sub rename $(python3 -c 'import os
try:
    os.rename("/mnt/hs/blob", "/mnt/hs/alice/blob")
    print("done")
except OSError as e:
    print(e.strerror)')"
if rmdir /mnt/hs/alice 2>/tmp/e; then say "sub rmdir done"; else say "sub rmdir refused $(cat /tmp/e)"; fi
# A user in a group only as a supplementary group (G78).
groupadd -g 3000 team && useradd -M -u 2001 -U -G team alice || fail "useradd"
mkdir /mnt/hs/team && chgrp 3000 /mnt/hs/team && chmod 2770 /mnt/hs/team || fail "team"
if su alice -s /bin/sh -c 'echo x > /mnt/hs/team/x' 2>/tmp/e; then say "group write ok"; else say "group write refused $(cat /tmp/e)"; fi
say "owner $(stat -c '%u:%g' /mnt/hs/team/x 2>&1)"
# Close-to-open with guest B.
printf 'one\n' > /mnt/hs/c && touch /mnt/hs/step1
wait_file /mnt/hs/b-read1
printf 'two\n' >> /mnt/hs/c && touch /mnt/hs/step2
# Locks (G79): held here while B tries, let go of by the close; then
# one held for 20 s while B's waiter is killed.
python3 - <<'PY'
import fcntl, os, time
fd = os.open("/mnt/hs/lockf", os.O_RDWR | os.O_CREAT, 0o644)
fcntl.flock(fd, fcntl.LOCK_EX)
fcntl.lockf(fd, fcntl.LOCK_EX, 10, 0)
open("/mnt/hs/a-locked", "w").close()
while not os.path.exists("/mnt/hs/b-tried"):
    time.sleep(0.05)
time.sleep(1)
os.close(fd)
fd = os.open("/mnt/hs/lockf2", os.O_RDWR | os.O_CREAT, 0o644)
fcntl.lockf(fd, fcntl.LOCK_EX)
open("/mnt/hs/a-locked2", "w").close()
time.sleep(20)
os.close(fd)
PY
wait_file /mnt/hs/b-done
# Read-only, this VM's second mount.
mkdir -p /mnt/ro && mount -t virtiofs vmaro /mnt/ro || fail "mount vmaro"
if ( echo z > /mnt/ro/z ) 2>/tmp/e; then say "ro write ok"; else say "ro write refused $(cat /tmp/e)"; fi
say "ro read $(cat /mnt/ro/c | tr '\n' ' ')"
# A file held open across a restart of hyperstor-vhost.
exec 3>>/mnt/hs/long
echo before >&3
say "restart now"
wait_file /mnt/hs/restarted
echo after >&3 || say "write after the restart failed"
exec 3>&-
say "long $(cat /mnt/hs/long | tr '\n' ' ')"
# The tag mounted again while its children are mounted (G80): what the
# second mount shows, recorded. Then the children unmounted, so the
# fstab line mounts the filesystem.
mkdir -p /mnt/again && mount -t virtiofs vma /mnt/again && say "again $(ls /mnt/again | tr '\n' ' ')" && umount /mnt/again
umount /mnt/hs/alice/x /mnt/hs/alice || fail "umount the children"
# An fstab line.
echo "vma /mnt/fstab virtiofs defaults 0 0" >> /etc/fstab
mkdir -p /mnt/fstab
if mount -a && grep -q ' /mnt/fstab virtiofs ' /proc/mounts; then say "fstab ok"; else say "fstab failed"; fi
say "fstab read $(cat /mnt/fstab/c 2>&1 | tr '\n' ' ')"
umount /mnt/fstab /mnt/ro /mnt/hs && say "unmounted"
say done
poweroff
"#;

const GUEST_B: &str = r#"
wait_file /mnt/hs/step1
say "b read1 $(cat /mnt/hs/c | tr '\n' ' ')"
touch /mnt/hs/b-read1
wait_file /mnt/hs/step2
# The size right after the open, then the content.
say "b read2 $(python3 -c 'import os; fd = os.open("/mnt/hs/c", os.O_RDONLY); print(os.fstat(fd).st_size, os.read(fd, 100).decode().replace(chr(10), " "))')"
# Locks (G79): A's hold B off, then B waits for A's close.
wait_file /mnt/hs/a-locked
python3 - <<'PY'
import fcntl, os, time
tty = open("/dev/ttyS0", "w")
def say(m):
    tty.write("HS " + m + "\n")
    tty.flush()
def busy(f):
    try:
        f()
        return "got"
    except OSError:
        return "busy"
fd = os.open("/mnt/hs/lockf", os.O_RDWR)
say("b flock " + busy(lambda: fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)))
say("b lockf " + busy(lambda: fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 10, 0)))
open("/mnt/hs/b-tried", "w").close()
t = time.time()
fcntl.lockf(fd, fcntl.LOCK_EX, 10, 0)
say("b waited %.1f" % (time.time() - t))
os.close(fd)
PY
wait_file /mnt/hs/a-locked2
t=$(date +%s%N)
timeout -s KILL 3 python3 -c 'import fcntl, os; fcntl.lockf(os.open("/mnt/hs/lockf2", os.O_RDWR), fcntl.LOCK_EX)'
say "b killed waiter gone after $(( ($(date +%s%N) - t) / 1000000 )) ms"
touch /mnt/hs/b-done
umount /mnt/hs && say "unmounted"
say done
poweroff
"#;

const USER_DATA: &str = r#"#cloud-config
runcmd:
  - [bash, -c, "mkdir -p /hs-seed && mount -o ro LABEL=CIDATA /hs-seed && bash /hs-seed/first.sh"]
"#;

const IMAGES: [(&str, &str); 2] = [
    ("ubuntu", "ubuntu-26.04-server-cloudimg-amd64.img"),
    ("fedora", "Fedora-Cloud-Base-Generic-45-1.4.x86_64.qcow2"),
];

/// Ubuntu waits 2 minutes for a network it doesn't have.
const BOOT_LIMIT: Duration = Duration::from_secs(600);

fn run(cmd: &mut Command) {
    let o = cmd.output().unwrap();
    assert!(
        o.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
}

/// A seed disk for cloud-init's NoCloud, running `script` with `TAG` set.
fn seed(scratch: &Scratch, name: &str, tag: &str, script: &str) -> PathBuf {
    let dir = scratch.path(&format!("seed-{name}"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("user-data"), USER_DATA).unwrap();
    std::fs::write(
        dir.join("meta-data"),
        format!("instance-id: {name}\nlocal-hostname: {name}\n"),
    )
    .unwrap();
    std::fs::write(dir.join("network-config"), "network:\n  config: disabled\n").unwrap();
    std::fs::write(
        dir.join("first.sh"),
        COMMON.replace("\"$TAG\"", tag) + script,
    )
    .unwrap();
    let img = scratch.path(&format!("seed-{name}.img"));
    run(Command::new("mformat").arg("-i").arg(&img).args([
        "-C",
        "-F",
        "-v",
        "CIDATA",
        "-T",
        &((64u64 << 20) / 512).to_string(),
        "::",
    ]));
    run(Command::new("mcopy")
        .arg("-i")
        .arg(&img)
        .args(["user-data", "meta-data", "network-config", "first.sh"].map(|f| dir.join(f)))
        .arg("::"));
    img
}

/// Cloud Hypervisor with shared memory and a virtio-fs device per
/// `(tag, socket)`.
fn hypervisor(images: &Path, disk: &Path, seed: &Path, fs: &[(&str, PathBuf)]) -> Command {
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
        .args(["--cpus", "boot=2", "--memory", "size=2G,shared=on"])
        .args(["--serial", "tty", "--console", "off"]);
    for (tag, socket) in fs {
        c.arg("--fs").arg(format!(
            "tag={tag},socket={},num_queues=1,queue_size=512",
            socket.display()
        ));
    }
    c
}

/// Boots until the guest powers off; its `HS` lines. `on_line` sees each
/// as it comes.
fn boot(name: &str, mut cmd: Command, mut on_line: impl FnMut(&str)) -> Vec<String> {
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
                    on_line(&l);
                    lines.push(l);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(_) if t.elapsed() > BOOT_LIMIT => {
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

/// G78: virtio-fs from `hyperstor-vhost` in real guests.
#[test]
fn guests_mount_hsfs_over_virtio_fs() {
    if std::env::var("HS_VM").is_err() {
        eprintln!(
            "skipped: set HS_VM=1 (needs /dev/kvm, scripts/vm-images.sh's files, qemu-img, mtools)"
        );
        return;
    }
    let images = std::env::var_os("HS_VM_IMAGES")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var("HOME").unwrap()).join(".cache/hyperstor-test/vm")
        });
    let picked = std::env::var("HS_VM_DISTROS").unwrap_or_else(|_| "ubuntu".into());
    let (distro, image) = IMAGES
        .iter()
        .find(|(n, _)| picked.split(',').next() == Some(*n))
        .unwrap_or_else(|| panic!("HS_VM_DISTROS={picked}: ubuntu or fedora"));
    for f in ["cloud-hypervisor", "CLOUDHV.fd", image] {
        assert!(
            images.join(f).exists(),
            "{} is missing: run scripts/vm-images.sh",
            images.join(f).display()
        );
    }
    let (c, _fsmeta, fs) = with_filesystem("vm-virtiofs");
    // Children, served on the same devices (D551).
    c.hsfs(&["create", "acme/ml/home/alice"]).ok();
    c.hsfs(&["create", "acme/ml/home/alice/x"]).ok();
    let svc = Service::start(&c, "vmfs", &[]);
    let attach = |name: &str, readonly: bool| {
        let r = svc.ctl(json!({"id": 1, "op": "fs_attach", "args": {
            "filesystem": fs, "name": name, "readonly": readonly}}));
        PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")))
    };
    let (sa, sro, sb) = (
        attach("vma", false),
        attach("vmaro", true),
        attach("vmb", false),
    );
    // The test's own mount, to tell guest A the restart is over.
    let sh = attach("host", false);
    let svc = Mutex::new(svc);
    let scratch = Scratch::new("vm-virtiofs");
    let disk = |name: &str| {
        let d = scratch.path(&format!("{name}.raw"));
        run(Command::new("qemu-img")
            .args(["convert", "-O", "raw"])
            .arg(images.join(image))
            .arg(&d));
        run(Command::new("truncate").args(["-s", "12G"]).arg(&d));
        d
    };
    let (da, db) = (disk("a"), disk("b"));
    let (seed_a, seed_b) = (
        seed(&scratch, "vma", "vma", GUEST_A),
        seed(&scratch, "vmb", "vmb", GUEST_B),
    );
    let (a, b) = std::thread::scope(|s| {
        let a = s.spawn(|| {
            let cmd = hypervisor(
                &images,
                &da,
                &seed_a,
                &[("vma", sa.clone()), ("vmaro", sro.clone())],
            );
            boot(&format!("{distro}-a"), cmd, |l| {
                if l == "HS restart now" {
                    let mut svc = svc.lock().unwrap();
                    svc.restart();
                    wait_for("the mounts again", 60, || {
                        let l = svc.ctl(json!({"id": 1, "op": "list"}));
                        let fss = l["ok"]["filesystems"].as_array()?.clone();
                        fss.iter().all(|f| f["mounting"] == false).then_some(())
                    });
                    drop(svc);
                    let mut g = hyperstor_test::virtiofs::FsGuest::connect(&sh);
                    g.init();
                    g.create(1, "restarted", 2).unwrap();
                }
            })
        });
        let b = s.spawn(|| {
            let cmd = hypervisor(&images, &db, &seed_b, &[("vmb", sb.clone())]);
            boot(&format!("{distro}-b"), cmd, |_| {})
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    let (na, nb) = (format!("{distro}-a"), format!("{distro}-b"));
    for (n, lines) in [(&na, &a), (&nb, &b)] {
        assert!(
            !lines.iter().any(|l| l.starts_with("HS FAIL")),
            "{n}: {}",
            lines.join("\n")
        );
        has(lines, n, "HS mounted virtiofs");
        has(lines, n, "HS unmounted");
    }
    has(&a, &na, "HS blob ok");
    // G80: the guest's kernel mounts each child where its device marks
    // it, a superblock of its own, and refuses renames across.
    has(&a, &na, "HS sub virtiofs virtiofs");
    has(&a, &na, "HS sub devices differ");
    has(&a, &na, "HS sub read alice's x's");
    has(&a, &na, "HS sub rename Invalid cross-device link");
    let rmdir = a.iter().find(|l| l.starts_with("HS sub rmdir")).cloned();
    let again = a.iter().find(|l| l.starts_with("HS again")).cloned();
    eprintln!("G80: {rmdir:?}, {again:?}");
    assert!(
        rmdir.as_deref().is_some_and(|l| l.contains("refused")),
        "{na}: the child's directory was removed: {rmdir:?}"
    );
    assert!(
        a.iter()
            .any(|l| l.starts_with("HS ro write refused") && l.ends_with("Read-only file system")),
        "{na}: the read-only mount took a write\n{}",
        a.join("\n")
    );
    has(&a, &na, "HS ro read one two");
    has(&a, &na, "HS long before after");
    has(&a, &na, "HS fstab ok");
    has(&a, &na, "HS fstab read one two");
    has(&b, &nb, "HS b read1 one");
    // Close-to-open: B had the file's first line cached, and sees the
    // second as soon as it opens the file again.
    has(&b, &nb, "HS b read2 8 one two");
    // G79: A's locks hold B off; B's blocked lock is granted at A's close,
    // a second after B tried, within the longest wait (D498).
    has(&b, &nb, "HS b flock busy");
    has(&b, &nb, "HS b lockf busy");
    let waited: f64 = b
        .iter()
        .find_map(|l| l.strip_prefix("HS b waited "))
        .and_then(|w| w.parse().ok())
        .unwrap_or_else(|| panic!("{nb}: no wait\n{}", b.join("\n")));
    assert!((0.5..3.0).contains(&waited), "{nb}: waited {waited} s");
    // What killing a guest's blocked waiter does: recorded, not asserted.
    let killed = b.iter().find(|l| l.starts_with("HS b killed")).cloned();
    eprintln!("G79: {killed:?}");
    // G78: what a supplementary group gets a guest's user.
    let group = a.iter().find(|l| l.starts_with("HS group write")).cloned();
    let owner = a.iter().find(|l| l.starts_with("HS owner")).cloned();
    eprintln!("G78: {group:?}, {owner:?}");
    // The guest's check lets her in (D490), and the file is hers, in the
    // directory's group.
    has(&a, &na, "HS group write ok");
    has(&a, &na, "HS owner 2001:3000");
    svc.into_inner().unwrap().stop();
}
