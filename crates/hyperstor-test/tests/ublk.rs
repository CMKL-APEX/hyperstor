//! ublk devices (04-decisions.md D94, D95): a volume served as /dev/ublkbN by
//! `hyperstor-ublk`, used as a raw device and as a filesystem, detached and
//! served again with its data. Needs root (through `sudo -n`) and the
//! `ublk_drv` module, so it runs only with `HS_UBLK=1`.

use hyperstor_test::{Cluster, bin_dir};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

fn sudo(args: &[&str]) -> (bool, String) {
    let o = Command::new("sudo")
        .arg("-n")
        .args(args)
        .output()
        .expect("sudo");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    (o.status.success(), text)
}

fn must(args: &[&str]) -> String {
    let (ok, out) = sudo(args);
    assert!(ok, "sudo {args:?} failed:\n{out}");
    out
}

/// A running `hyperstor-ublk attach`, stopped (and its device and mount
/// cleaned up) when dropped, so a failed test leaves nothing behind.
struct Served {
    child: Child,
    dev: String,
    mounted: Option<String>,
}

impl Served {
    fn start(c: &Cluster, id: &str, extra: &[&str]) -> Served {
        let bin = bin_dir().join("hyperstor-ublk");
        let mut child = Command::new("sudo")
            .arg("-n")
            .arg(&bin)
            .args(["attach", "--meta", &c.map, "--id", id])
            .args(extra)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("hyperstor-ublk");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let dev = line
            .split_whitespace()
            .last()
            .filter(|d| d.starts_with("/dev/ublkb"))
            .unwrap_or_else(|| panic!("no device in {line:?}"))
            .to_string();
        Served {
            child,
            dev,
            mounted: None,
        }
    }

    fn mount(&mut self, dir: &str) {
        must(&["mount", &self.dev, dir]);
        self.mounted = Some(dir.into());
    }

    fn umount(&mut self) {
        if let Some(d) = self.mounted.take() {
            must(&["umount", &d]);
        }
    }

    /// SIGTERM, as an operator stops it; it must exit cleanly.
    fn stop(mut self) {
        self.umount();
        must(&["kill", "-TERM", &self.child.id().to_string()]);
        let st = self.child.wait().unwrap();
        assert!(st.success(), "hyperstor-ublk exited with {st}");
        self.child_done();
    }

    fn child_done(&mut self) {
        self.dev.clear();
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        if self.dev.is_empty() {
            return;
        }
        if let Some(d) = self.mounted.take() {
            let _ = sudo(&["umount", "-l", &d]);
        }
        let _ = sudo(&["kill", "-TERM", &self.child.id().to_string()]);
        let _ = self.child.wait();
    }
}

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31) ^ seed)
        .collect()
}

#[test]
fn a_volume_is_a_block_device_and_keeps_its_data() {
    if std::env::var("HS_UBLK").is_err() {
        eprintln!("skipped: set HS_UBLK=1 (needs sudo -n and the ublk_drv module)");
        return;
    }
    let c = Cluster::all_in_one("ublk", 3);
    let made = c
        .ctl(&["create-volume", "--size", "256M", "--name", "ublk"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let mut s = Served::start(&c, &id, &[]);
    // Attached: the lease is held, and a second attach is refused.
    let l = c.ctl(&["volumes"]).ok();
    assert!(
        !l.out.lines().any(|x| x.contains(&id) && x.ends_with(" -")),
        "{}",
        l.out
    );
    let bin = bin_dir().join("hyperstor-ublk");
    let (ok, out) = sudo(&[
        bin.to_str().unwrap(),
        "attach",
        "--meta",
        &c.map,
        "--id",
        &id,
    ]);
    assert!(!ok && out.contains("attached by"), "{out}");
    assert_eq!(
        must(&["blockdev", "--getsize64", &s.dev]).trim(),
        (256u64 << 20).to_string()
    );
    // Raw I/O, direct, at an offset across a chunk boundary.
    let data = pattern(7, 8 << 20);
    let file = c.scratch.path("pattern");
    std::fs::write(&file, &data).unwrap();
    let of = format!("of={}", s.dev);
    let iff = format!("if={}", file.display());
    must(&[
        "dd",
        &iff,
        &of,
        "bs=1M",
        "seek=2",
        "oflag=direct",
        "status=none",
    ]);
    let back = c.scratch.path("back");
    let bf = format!("of={}", back.display());
    let dif = format!("if={}", s.dev);
    must(&[
        "dd",
        &dif,
        &bf,
        "bs=1M",
        "skip=2",
        "count=8",
        "iflag=direct",
        "status=none",
    ]);
    must(&["chmod", "a+r", back.to_str().unwrap()]);
    assert!(std::fs::read(&back).unwrap() == data, "read back differs");
    // A filesystem on it.
    must(&["mkfs.ext4", "-q", "-F", &s.dev]);
    let mnt = c.scratch.path("mnt");
    std::fs::create_dir_all(&mnt).unwrap();
    s.mount(mnt.to_str().unwrap());
    let inside = mnt.join("hello");
    must(&["cp", file.to_str().unwrap(), inside.to_str().unwrap()]);
    must(&["sync"]);
    s.stop();
    let l = c.ctl(&["volumes"]).ok();
    assert!(
        l.out.lines().any(|x| x.contains(&id) && x.ends_with(" -")),
        "detached: {}",
        l.out
    );
    // Served again: the filesystem and its file are there.
    let mut s = Served::start(&c, &id, &[]);
    s.mount(mnt.to_str().unwrap());
    let again = c.scratch.path("again");
    must(&["cp", inside.to_str().unwrap(), again.to_str().unwrap()]);
    must(&["chmod", "a+r", again.to_str().unwrap()]);
    assert!(
        std::fs::read(&again).unwrap() == data,
        "file differs after re-attach"
    );
    s.stop();
    // Volumes are thin: one larger than the cluster holds fills it, and
    // the device then says so (ENOSPC), not an I/O error. The data isn't
    // zeros, which the primary drops (D491) and which would never fill it.
    let big = c
        .ctl(&["create-volume", "--size", "4G", "--name", "big"])
        .ok();
    let big = big.out.split_whitespace().nth(1).unwrap().to_string();
    let s = Served::start(&c, &big, &[]);
    let of = format!("of={}", s.dev);
    let (ok, out) = sudo(&[
        "dd",
        "if=/dev/urandom",
        &of,
        "bs=1M",
        "count=4096",
        "oflag=direct",
        "status=none",
    ]);
    assert!(!ok && out.contains("No space left on device"), "{out}");
    s.stop();
}

/// #701: while the cluster can't serve a request (every storage node down,
/// the map service stopped), `hyperstor-ublk` holds reads and writes and
/// tries them again every second; once the cluster is back they finish
/// without an error. Past `--hold-outage` the request fails with `EIO`.
#[test]
fn requests_are_held_through_an_outage() {
    if std::env::var("HS_UBLK").is_err() {
        eprintln!("skipped: set HS_UBLK=1 (needs sudo -n and the ublk_drv module)");
        return;
    }
    // A bad value is refused before anything starts.
    let o = Command::new(bin_dir().join("hyperstor-ublk"))
        .args(["attach", "--meta", "127.0.0.1:1", "--id", "1"])
        .args(["--hold-outage", "86401"])
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));

    let mut c = Cluster::all_in_one("ublkout", 3);
    let volume = |c: &Cluster, name: &str| {
        let made = c
            .ctl(&["create-volume", "--size", "256M", "--name", name])
            .ok();
        made.out.split_whitespace().nth(1).unwrap().to_string()
    };
    let outage = |c: &mut Cluster| {
        c.stop_meta();
        for n in 0..3 {
            c.kill_node(n);
        }
    };
    let back = |c: &mut Cluster| {
        c.start_meta();
        for n in 0..3 {
            c.start_node(n);
        }
    };
    let id = volume(&c, "held");
    let s = Served::start(&c, &id, &["--hold-outage", "120"]);
    let data = pattern(5, 64 << 10);
    let file = c.scratch.path("held");
    std::fs::write(&file, &data).unwrap();
    let iff = format!("if={}", file.display());
    let of = format!("of={}", s.dev);
    let write = |seek: &str| {
        sudo(&[
            "dd",
            &iff,
            &of,
            "bs=64K",
            seek,
            "oflag=direct",
            "status=none",
        ])
    };
    let back_file = c.scratch.path("held-back");
    let bf = format!("of={}", back_file.display());
    let dif = format!("if={}", s.dev);
    let read = |skip: &str| {
        let r = sudo(&[
            "dd",
            &dif,
            &bf,
            "bs=64K",
            skip,
            "count=1",
            "iflag=direct",
            "status=none",
        ]);
        let _ = sudo(&["chmod", "a+r", back_file.to_str().unwrap()]);
        r
    };
    let (ok, out) = write("seek=0");
    assert!(ok, "{out}");

    // A write held through the outage lands.
    let down = std::time::Duration::from_secs(5);
    outage(&mut c);
    let ((ok, out), t) = std::thread::scope(|sc| {
        let w = sc.spawn(|| {
            let t = std::time::Instant::now();
            (write("seek=64"), t.elapsed())
        });
        std::thread::sleep(down);
        back(&mut c);
        w.join().unwrap()
    });
    assert!(ok, "held until the cluster was back: {out}");
    assert!(t >= down, "held {t:?}");
    // A read waits the same way, and sees the held write.
    outage(&mut c);
    let ((ok, out), t) = std::thread::scope(|sc| {
        let r = sc.spawn(|| {
            let t = std::time::Instant::now();
            (read("skip=64"), t.elapsed())
        });
        std::thread::sleep(down);
        back(&mut c);
        r.join().unwrap()
    });
    assert!(ok, "{out}");
    assert!(t >= down, "held {t:?}");
    assert!(
        std::fs::read(&back_file).unwrap() == data,
        "the held write landed"
    );
    s.stop();

    // Held for 2 s, then an I/O error.
    let other = volume(&c, "short");
    let s = Served::start(&c, &other, &["--hold-outage", "2"]);
    let of = format!("of={}", s.dev);
    outage(&mut c);
    let t = std::time::Instant::now();
    let (ok, out) = sudo(&["dd", &iff, &of, "bs=64K", "oflag=direct", "status=none"]);
    assert!(
        !ok && out.contains("Input/output error"),
        "past the hold: {out}"
    );
    assert!(
        t.elapsed() >= std::time::Duration::from_secs(2),
        "{:?}",
        t.elapsed()
    );
    back(&mut c);
    s.stop();
}
