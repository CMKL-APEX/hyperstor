//! hsfs mounted on an installed cluster (29-hsfs.md §32.4, 04-decisions.md
//! D470, D484, D485):
//!
//! - The installer puts `mount.fuse.hsfs` beside `hyperstor-fuse`, writes
//!   `hsfs.conf` with the map service's addresses, and turns FUSE over
//!   io_uring on at every boot.
//! - `hsfs mount` finds a filesystem by its name and mounts it, as root,
//!   for every user; files written there are read back after a remount.
//!
//! Mounting needs root and FUSE over io_uring, which CI's runners lack: it
//! runs with `HS_FUSE=1`, through `sudo -n`.

use hyperstor_test::*;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

/// The metadata server, started from its installed `fsmeta.env`.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A mountpoint, unmounted on drop once its helper is gone.
struct Mounted(PathBuf);

impl Drop for Mounted {
    fn drop(&mut self) {
        let _ = Command::new("sudo")
            .args(["-n", "umount", "-l"])
            .arg(&self.0)
            .status();
    }
}

fn made_id(r: &Run) -> String {
    let at = r.out.find("(id ").unwrap_or_else(|| panic!("{}", r.out));
    r.out[at + 4..].split(')').next().unwrap().to_string()
}

fn mounted(dir: &Path) -> bool {
    let dir = dir.to_string_lossy();
    std::fs::read_to_string("/proc/mounts")
        .unwrap()
        .lines()
        .any(|l| l.split(' ').nth(1) == Some(&dir) && l.contains("fuse.hsfs"))
}

/// D484, D485: what the installer writes for mounts, then `hsfs mount`
/// by name with its options, files through the mount, and the same files
/// after an unmount and a mount again.
#[test]
fn filesystems_mount_by_name() {
    let port = free_ports(1);
    let c = Cluster::all_in_one_with("fuse", 3, &["--fsmeta", "--fsmeta-port", &port.to_string()]);
    let link = std::fs::read_link(c.root.join("sbin/mount.fuse.hsfs")).unwrap();
    assert_eq!(link, Path::new("/usr/local/bin/hyperstor-fuse"));
    let modprobe =
        std::fs::read_to_string(c.root.join("etc/modprobe.d/hyperstor-fuse.conf")).unwrap();
    assert!(
        modprobe.contains("options fuse enable_uring=1"),
        "{modprobe}"
    );
    let conf = std::fs::read_to_string(c.root.join("etc/hyperstor/hsfs.conf")).unwrap();
    assert!(conf.contains(&format!("meta={}\n", c.map)), "{conf}");
    if std::env::var("HS_FUSE").as_deref() != Ok("1") {
        eprintln!("mounts skipped: set HS_FUSE=1 (needs sudo and FUSE over io_uring)");
        return;
    }

    let run = c.scratch.path("fsmeta-run");
    std::fs::create_dir_all(&run).unwrap();
    let log = c.scratch.path("fsmeta.log");
    let _server = Server(
        Command::new(c.root.join("usr/local/bin/hyperstor-fsmeta"))
            .args(env_args(&c.root, &run, "fsmeta.env"))
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    wait_for("the metadata server in the map", 30, || {
        std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("listed in the map")
            .then_some(())
    });
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&["pool", "create", "--name", "fast", "--classes", "file"])
        .ok();
    wait_for("pool fast in the map", 10, || {
        c.ctl(&["pools"]).has("fast").then_some(())
    });
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
        .ok();
    c.hsfs(&["set", "pool=fast", "acme/ml"]).ok();
    c.hsfs(&["create", "acme/ml/home"]).ok();

    // The options the installer wrote, as a host's own mount takes them
    // from /etc; the scratch root's are given.
    let opts: Vec<String> = conf
        .lines()
        .filter(|l| !l.starts_with('#') && l.contains('='))
        .map(|l| match l.split_once('=') {
            Some(("identity", d)) => format!("identity={}", c.root.join(&d[1..]).display()),
            _ => l.replace(',', "+"),
        })
        .collect();
    let mount = |dir: &Path, extra: &str| {
        let r = Run::of(
            Command::new("sudo")
                .arg("-n")
                .arg(c.root.join("usr/local/bin/hsfs"))
                .args(["--api", &c.api, "--tls", c.pki().to_str().unwrap()])
                .args(["mount", "-o", &format!("{}{extra}", opts.join(","))])
                .arg("acme/ml/home")
                .arg(dir)
                .output()
                .unwrap(),
        );
        assert_eq!(r.code, 0, "{}", r.out);
        assert!(mounted(dir));
        Mounted(dir.to_path_buf())
    };
    let dir = c.scratch.path("mnt");
    std::fs::create_dir_all(&dir).unwrap();
    let m = mount(&dir, "");
    // allow_other (D485): this test runs as a user, the mount as root.
    // Permissions are the server's, by each call's uid: root's directory
    // refuses the user until root opens it up.
    let e = std::fs::create_dir(dir.join("data")).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(13), "{e}");
    let chmod = Command::new("sudo")
        .args(["-n", "chmod", "1777"])
        .arg(&dir)
        .status()
        .unwrap();
    assert!(chmod.success());
    std::fs::create_dir(dir.join("data")).unwrap();
    let body: Vec<u8> = (0..5_000_000u32)
        .map(|i| (i * 7 + i / 4096) as u8)
        .collect();
    std::fs::write(dir.join("data/blob"), &body).unwrap();
    std::fs::write(dir.join("notes"), b"kept\n").unwrap();
    std::os::unix::fs::symlink("data/blob", dir.join("latest")).unwrap();
    drop(m);
    wait_for("the unmount", 15, || (!mounted(&dir)).then_some(()));

    // Mounted again, read-only: what was written is there.
    let _m = mount(&dir, ",ro");
    assert!(std::fs::read(dir.join("latest")).unwrap() == body);
    assert_eq!(std::fs::read(dir.join("notes")).unwrap(), b"kept\n");
    let e = std::fs::write(dir.join("more"), b"x").unwrap_err();
    // EROFS.
    assert_eq!(e.raw_os_error(), Some(30), "{e}");
    drop(_m);
    wait_for("the unmount", 15, || (!mounted(&dir)).then_some(()));

    // A refquota (D558, D561): `df` shows it, and once the counts reach
    // it, files stop growing; deleting frees, and with the limit gone they
    // grow again.
    c.hsfs(&["set", "refquota=16M", "acme/ml/home"]).ok();
    let _m = mount(&dir, "");
    let df = || {
        let r = Run::of(
            Command::new("df")
                .args(["-B1", "--output=size,used"])
                .arg(&dir)
                .output()
                .unwrap(),
        );
        let n: Vec<u64> = r
            .out
            .lines()
            .nth(1)
            .unwrap_or_default()
            .split_whitespace()
            .filter_map(|n| n.parse().ok())
            .collect();
        (
            n.first().copied().unwrap_or(0),
            n.get(1).copied().unwrap_or(0),
        )
    };
    wait_for("df to show the refquota", 90, || {
        let (size, used) = df();
        (size <= 16 << 20 && used >= 5_000_000).then_some(())
    });
    let mut f = std::fs::File::create(dir.join("data/fill")).unwrap();
    let mib = vec![7u8; 1 << 20];
    let t = std::time::Instant::now();
    let e = loop {
        use std::io::Write;
        if let Err(e) = f.write_all(&mib).and_then(|()| f.sync_all()) {
            break e;
        }
        assert!(t.elapsed().as_secs() < 180, "never refused");
    };
    // EDQUOT.
    assert_eq!(e.raw_os_error(), Some(122), "{e}");
    drop(f);
    std::fs::remove_file(dir.join("data/fill")).unwrap();
    std::fs::remove_file(dir.join("data/blob")).unwrap();
    c.hsfs(&["set", "refquota=none", "acme/ml/home"]).ok();
    wait_for("files to grow again", 120, || {
        std::fs::write(dir.join("again"), &mib).ok()
    });
}
