//! The node plugin's [`Host`] on a real node: volumes served by
//! `hyperstor-ublk`'s library, each on a reactor thread of its own, and
//! filesystems made, mounted and grown with the host's tools (`blkid`,
//! `mkfs.ext4`, `mkfs.xfs`, `mount`, `umount`, `resize2fs`,
//! `xfs_growfs`), as other block CSI drivers do.

use crate::node::{AttachError, Host, LABEL_PREFIX, Stats};
use hyperstor_ublk::{ErrorKind, Options, Take};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How the node reaches the cluster.
pub struct Ublk {
    pub meta: Vec<SocketAddr>,
    /// The node's name: its lease label is `csi:<node>`, and it is the
    /// host it names to storage nodes (D259, D261).
    pub node: String,
    pub hold_outage: Duration,
    pub depth: u16,
}

/// A volume served as `/dev/ublkbN` by a thread of this process.
pub struct Device {
    dev: u32,
    stop: mpsc::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Set when the server stops: its result.
    ended: Arc<Mutex<Option<Result<(), String>>>>,
}

impl Host for Ublk {
    type Dev = Device;

    fn attach(&self, id: u128) -> Result<Device, AttachError> {
        let opts = Options {
            meta: self.meta.clone(),
            volume: id,
            take: Take::Preempt,
            depth: self.depth,
            host: self.node.clone(),
            hold_outage: self.hold_outage,
            label: format!("{LABEL_PREFIX}{}", self.node),
            preempt_only: Some(LABEL_PREFIX.into()),
        };
        let (ready_tx, ready) = mpsc::channel();
        let (stop, stop_rx) = mpsc::channel();
        let ended = Arc::new(Mutex::new(None));
        let (e2, rtx) = (ended.clone(), ready_tx.clone());
        let thread = std::thread::Builder::new()
            .name(format!("hs-csi-{id:x}"))
            .spawn(move || {
                let r = hyperstor_ublk::serve(opts, |s| drop(rtx.send(Ok(s.dev))), stop_rx);
                if let Err(e) = &r {
                    let _ = ready_tx.send(Err((e.kind.clone(), e.msg.clone())));
                }
                *e2.lock().unwrap() = Some(r.map_err(|e| e.msg));
            })
            .map_err(|e| AttachError::Other(e.to_string()))?;
        match ready.recv() {
            Ok(Ok(dev)) => Ok(Device {
                dev,
                stop,
                thread: Some(thread),
                ended,
            }),
            Ok(Err((kind, msg))) => {
                let _ = thread.join();
                Err(match kind {
                    ErrorKind::Held(l) => AttachError::Held(l),
                    ErrorKind::NoVolume => AttachError::NoVolume,
                    ErrorKind::Other => AttachError::Other(msg),
                })
            }
            Err(_) => {
                let _ = thread.join();
                Err(AttachError::Other("the device's server stopped".into()))
            }
        }
    }

    fn detach(&self, mut d: Device) -> Result<(), String> {
        let _ = d.stop.send(());
        if let Some(t) = d.thread.take() {
            let _ = t.join();
        }
        match d.ended.lock().unwrap().take() {
            Some(Err(e)) => Err(format!("/dev/ublkb{}: {e}", d.dev)),
            _ => Ok(()),
        }
    }

    fn path(&self, d: &Device) -> PathBuf {
        PathBuf::from(format!("/dev/ublkb{}", d.dev))
    }

    fn failed(&self, d: &Device) -> Option<String> {
        match &*d.ended.lock().unwrap() {
            None => None,
            Some(Ok(())) => Some("stopped from outside".into()),
            Some(Err(e)) => Some(e.clone()),
        }
    }

    fn size(&self, dev: &Path) -> Result<u64, String> {
        let name = dev
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| format!("{}: no device name", dev.display()))?;
        let p = format!("/sys/class/block/{name}/size");
        let s = std::fs::read_to_string(&p).map_err(|e| format!("{p}: {e}"))?;
        s.trim()
            .parse::<u64>()
            .map(|sectors| sectors * 512)
            .map_err(|e| format!("{p}: {e}"))
    }

    fn fs_type(&self, dev: &Path) -> Result<Option<String>, String> {
        probe(dev, "TYPE")
    }

    fn fs_size(&self, dev: &Path) -> Result<u64, String> {
        // util-linux 2.39 and later tell both, of ext4 and xfs.
        let number = |tag: &str| {
            probe(dev, tag)?
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| format!("blkid {}: no {tag}", dev.display()))
        };
        Ok(number("FSLASTBLOCK")? * number("FSBLOCKSIZE")?)
    }

    fn mkfs(&self, dev: &Path, fs: &str) -> Result<(), String> {
        // A new volume reads as zeros: no discard pass over it.
        let args: &[&str] = match fs {
            "ext4" => &["-q", "-F", "-E", "nodiscard"],
            "xfs" => &["-q", "-K"],
            f => return Err(format!("filesystem {f:?}: ext4 or xfs")),
        };
        run(Command::new(format!("mkfs.{fs}")).args(args).arg(dev))
    }

    fn mounted(&self, target: &Path) -> Result<bool, String> {
        Ok(mounts()?.iter().any(|m| m.target == target))
    }

    fn mounts_of(&self, dev: &Path) -> Result<Vec<PathBuf>, String> {
        let name = dev.file_name().and_then(|n| n.to_str()).unwrap_or("");
        Ok(mounts()?
            .into_iter()
            // A filesystem on the device, or a bind of the device node.
            .filter(|m| {
                m.source == dev || (m.fs == "devtmpfs" && m.root == Path::new("/").join(name))
            })
            .map(|m| m.target)
            .collect())
    }

    fn mount(&self, dev: &Path, target: &Path, fs: &str, flags: &[String]) -> Result<(), String> {
        std::fs::create_dir_all(target).map_err(|e| format!("{}: {e}", target.display()))?;
        let mut c = Command::new("mount");
        c.args(["-t", fs]);
        let mut flags = flags.to_vec();
        // XFS refuses a second filesystem of one UUID on a host, which a
        // clone beside its source is (§34.5).
        if fs == "xfs" && !flags.iter().any(|f| f == "nouuid") {
            flags.push("nouuid".into());
        }
        if !flags.is_empty() {
            c.arg("-o").arg(flags.join(","));
        }
        run(c.arg(dev).arg(target))
    }

    fn bind(&self, src: &Path, target: &Path, read_only: bool, device: bool) -> Result<(), String> {
        if device {
            if let Some(d) = target.parent() {
                std::fs::create_dir_all(d).map_err(|e| format!("{}: {e}", d.display()))?;
            }
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(target)
                .map_err(|e| format!("{}: {e}", target.display()))?;
        } else {
            std::fs::create_dir_all(target).map_err(|e| format!("{}: {e}", target.display()))?;
        }
        let mut c = Command::new("mount");
        // util-linux remounts a read-only bind itself (2.27).
        c.args(["--bind", "-o", if read_only { "ro" } else { "rw" }]);
        run(c.arg(src).arg(target))
    }

    fn unmount(&self, target: &Path) -> Result<(), String> {
        run(Command::new("umount").arg(target))
    }

    fn remove(&self, target: &Path) -> Result<(), String> {
        let r = match std::fs::symlink_metadata(target) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => Err(e),
            Ok(m) if m.is_dir() => std::fs::remove_dir(target),
            Ok(_) => std::fs::remove_file(target),
        };
        r.map_err(|e| format!("{}: {e}", target.display()))
    }

    fn grow(&self, dev: &Path, at: &Path, fs: &str) -> Result<(), String> {
        match fs {
            "ext4" => run(Command::new("resize2fs").arg(dev)),
            "xfs" => run(Command::new("xfs_growfs").arg(at)),
            f => Err(format!("filesystem {f:?}: ext4 or xfs")),
        }
    }

    fn stats(&self, path: &Path, device: bool) -> Result<Option<Stats>, String> {
        if device {
            // The device bound at the path.
            let Some(m) = mounts()?.into_iter().find(|m| m.target == path) else {
                return Ok(None);
            };
            // A bind of `/dev/ublkbN` has root `/ublkbN` in devtmpfs.
            let bytes = self.size(&m.root)?;
            return Ok(Some(Stats {
                bytes_total: bytes,
                ..Stats::default()
            }));
        }
        let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())
            .map_err(|e| e.to_string())?;
        // SAFETY: struct statvfs is plain data, valid zeroed; the call
        // reads a NUL-terminated path and fills it in.
        let (r, s) = unsafe {
            let mut s: libc::statvfs = std::mem::zeroed();
            (libc::statvfs(c.as_ptr(), &mut s), s)
        };
        if r != 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() == std::io::ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(format!("{}: {e}", path.display()));
        }
        let f = s.f_frsize;
        Ok(Some(Stats {
            bytes_total: s.f_blocks * f,
            bytes_available: s.f_bavail * f,
            bytes_used: (s.f_blocks - s.f_bfree) * f,
            inodes_total: s.f_files,
            inodes_free: s.f_ffree,
            inodes_used: s.f_files - s.f_ffree,
        }))
    }
}

/// What blkid finds on `dev` for `tag`, if anything.
fn probe(dev: &Path, tag: &str) -> Result<Option<String>, String> {
    // `-p`: the device itself, not the cache; exit 2 when it finds nothing.
    let o = Command::new("blkid")
        .args(["-p", "-s", tag, "-o", "value"])
        .arg(dev)
        .output()
        .map_err(|e| format!("blkid: {e}"))?;
    match o.status.code() {
        Some(0) => Ok(Some(String::from_utf8_lossy(&o.stdout).trim().to_string())),
        Some(2) => Ok(None),
        _ => Err(format!(
            "blkid {}: {}",
            dev.display(),
            String::from_utf8_lossy(&o.stderr).trim()
        )),
    }
}

fn run(c: &mut Command) -> Result<(), String> {
    let o = c.output().map_err(|e| format!("{c:?}: {e}"))?;
    if o.status.success() {
        return Ok(());
    }
    Err(format!(
        "{c:?}: {}: {}",
        o.status,
        String::from_utf8_lossy(&o.stderr).trim()
    ))
}

/// One line of `/proc/self/mountinfo`.
#[derive(Debug, PartialEq, Eq)]
pub struct Mount {
    /// The path inside its filesystem that is mounted (a bind's source).
    pub root: PathBuf,
    pub target: PathBuf,
    pub fs: String,
    pub source: PathBuf,
}

fn mounts() -> Result<Vec<Mount>, String> {
    let s = std::fs::read_to_string("/proc/self/mountinfo")
        .map_err(|e| format!("/proc/self/mountinfo: {e}"))?;
    Ok(parse_mountinfo(&s))
}

/// Parses mountinfo (proc(5)): `id parent major:minor root target
/// options [optional fields] - fs source super-options`, with spaces and
/// other bytes in paths escaped as octal (`\040`).
pub fn parse_mountinfo(s: &str) -> Vec<Mount> {
    s.lines()
        .filter_map(|l| {
            let (left, right) = l.split_once(" - ")?;
            let f: Vec<&str> = left.split(' ').collect();
            let mut r = right.split(' ');
            Some(Mount {
                root: unescape(f.get(3)?),
                target: unescape(f.get(4)?),
                fs: r.next()?.to_string(),
                source: unescape(r.next()?),
            })
        })
        .collect()
}

fn unescape(s: &str) -> PathBuf {
    use std::os::unix::ffi::OsStringExt;
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\'
            && i + 3 < b.len()
            && b[i + 1..i + 4].iter().all(|c| (b'0'..=b'7').contains(c))
        {
            out.push((b[i + 1] - b'0') * 64 + (b[i + 2] - b'0') * 8 + (b[i + 3] - b'0'));
            i += 4;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    PathBuf::from(std::ffi::OsString::from_vec(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mountinfo_lines_are_parsed_and_unescaped() {
        let s = "\
36 35 98:0 / /mnt/a\\040b rw,noatime master:1 - ext4 /dev/ublkb3 rw,errors=continue
37 35 0:5 /ublkb3 /var/lib/kubelet/pods/p/vol rw shared:2 - devtmpfs udev rw
bad line
";
        let m = parse_mountinfo(s);
        assert_eq!(m.len(), 2);
        assert_eq!(m[0].target, Path::new("/mnt/a b"));
        assert_eq!(m[0].fs, "ext4");
        assert_eq!(m[0].source, Path::new("/dev/ublkb3"));
        assert_eq!(m[0].root, Path::new("/"));
        assert_eq!(m[1].root, Path::new("/ublkb3"));
        assert_eq!(m[1].fs, "devtmpfs");
    }
}
