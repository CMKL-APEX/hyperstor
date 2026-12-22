//! Filesystems served to VMs over virtio-fs by `hyperstor-vhost` (H2e;
//! 29-hsfs.md §32.4; 04-decisions.md D487–D489), with the test playing the
//! hypervisor (`hyperstor_test::virtiofs`). No VM or root needed.

use hyperstor_fuse::abi::{self, op};
use hyperstor_test::vhost::Service;
use hyperstor_test::virtiofs::{FsGuest, with_filesystem};
use hyperstor_test::*;
use serde_json::json;
use std::path::PathBuf;

const ROOT: u64 = 1;
const O_RDWR: u32 = 2;
const EBADF: i32 = 9;
const EROFS: i32 = 30;

fn fs_attach(svc: &Service, fs: &str, name: &str, readonly: bool) -> serde_json::Value {
    svc.ctl(json!({"id": 1, "op": "fs_attach", "args": {
        "filesystem": fs, "name": name, "readonly": readonly}}))
}

fn socket(r: &serde_json::Value) -> PathBuf {
    PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")))
}

/// D487, D489: a filesystem attached for a VM through the control socket
/// and served on its own socket: `INIT`, names, files written and read,
/// directories; root and a user as the guest's callers, the user refused
/// in root's directory. A second attach under another name is another
/// mount of the same filesystem, read-only. `list` shows both; a detach is
/// refused while a hypervisor is connected, unless forced.
#[test]
fn a_filesystem_is_served_over_virtio_fs() {
    let (c, _server, fs) = with_filesystem("virtiofs");
    let svc = Service::start(&c, "vfs", &[]);
    let hello = svc.ctl(json!({"id": 1, "op": "hello"}));
    assert_eq!(hello["ok"]["protocol"], 5, "{hello}");
    assert!(hello["ok"]["features"].to_string().contains("virtio_fs"));
    let r = fs_attach(&svc, &fs, "vm1-home", false);
    let sock = socket(&r);
    assert_eq!(r["ok"]["tag"], "vm1-home");
    assert!(sock.ends_with("fs-vm1-home.sock"), "{}", sock.display());
    // A retry answers the same; the name for another filesystem is refused.
    assert_eq!(socket(&fs_attach(&svc, &fs, "vm1-home", false)), sock);
    let other = "0".repeat(31) + "1";
    let r = fs_attach(&svc, &other, "vm1-home", false);
    assert_eq!(r["error"]["code"], "invalid", "{r}");
    // A filesystem that isn't there.
    let r = fs_attach(&svc, &other, "vm9", false);
    assert_eq!(r["error"]["code"], "not_found", "{r}");

    let mut g = FsGuest::connect(&sock);
    let init = g.init();
    assert_eq!(init.max_write, 1 << 20);
    assert_eq!(g.getattr(ROOT).unwrap().mode & 0o170000, 0o040000);
    let dir = g.mkdir(ROOT, "data").unwrap();
    let (ino, fh) = g.create(dir, "notes", O_RDWR).unwrap();
    let body: Vec<u8> = (0..3_000_000u32)
        .map(|i| (i * 7 + i / 4096) as u8)
        .collect();
    for (k, part) in body.chunks(1 << 20).enumerate() {
        g.write(ino, fh, (k << 20) as u64, part).unwrap();
    }
    g.on_handle(op::FLUSH, ino, fh).unwrap();
    g.on_handle(op::RELEASE, ino, fh).unwrap();
    let (found, attr) = g.lookup(dir, "notes").unwrap();
    assert_eq!((found, attr.size), (ino, body.len() as u64));
    let fh = g.open(ino, 0, false).unwrap();
    let mut back = Vec::new();
    while back.len() < body.len() {
        back.extend(g.read(ino, fh, back.len() as u64, 1 << 20).unwrap());
    }
    assert!(back == body, "the file reads back");
    g.on_handle(op::RELEASE, ino, fh).unwrap();
    // fallocate (D507): a punched hole reads as zeros with the size kept,
    // a zeroed range past the end grows the file, plain fallocate only
    // grows it, and collapsing a range is refused.
    {
        use abi::falloc::{COLLAPSE_RANGE, KEEP_SIZE, PUNCH_HOLE, ZERO_RANGE};
        const EOPNOTSUPP: i32 = 95;
        let fh = g.open(ino, O_RDWR, false).unwrap();
        let size = body.len() as u64;
        g.fallocate(ino, fh, 5000, 100_000, PUNCH_HOLE | KEEP_SIZE)
            .unwrap();
        assert_eq!(g.getattr(ino).unwrap().size, size);
        let got = g.read(ino, fh, 0, 1 << 20).unwrap();
        assert!(got[..5000] == body[..5000]);
        assert!(got[5000..105_000].iter().all(|&b| b == 0));
        assert!(got[105_000..] == body[105_000..1 << 20]);
        g.fallocate(ino, fh, size - 10, 4096, ZERO_RANGE).unwrap();
        assert_eq!(g.getattr(ino).unwrap().size, size - 10 + 4096);
        let tail = g.read(ino, fh, size - 20, 8192).unwrap();
        assert!(tail[..10] == body[body.len() - 20..body.len() - 10]);
        assert!(tail[10..].iter().all(|&b| b == 0));
        g.fallocate(ino, fh, 0, 4 << 20, 0).unwrap();
        assert_eq!(g.getattr(ino).unwrap().size, 4 << 20);
        g.fallocate(ino, fh, 0, 1 << 30, KEEP_SIZE).unwrap();
        assert_eq!(g.getattr(ino).unwrap().size, 4 << 20);
        assert_eq!(g.fallocate(ino, fh, 0, 4096, PUNCH_HOLE), Err(EOPNOTSUPP));
        assert_eq!(
            g.fallocate(ino, fh, 0, 4096, COLLAPSE_RANGE),
            Err(EOPNOTSUPP)
        );
        g.on_handle(op::FLUSH, ino, fh).unwrap();
        g.on_handle(op::RELEASE, ino, fh).unwrap();
    }
    let dh = g.open(dir, 0, true).unwrap();
    assert_eq!(g.readdir(dir, dh, 0).unwrap(), [".", "..", "notes"]);
    g.on_handle(op::RELEASEDIR, dir, dh).unwrap();
    g.forget(ino);
    // The guest's users are as they are (D489), and its kernel checked
    // the call (D490): the server lets one not root create in root's
    // directory, and the file is theirs.
    g.who = (1000, 1000);
    let (mine, mfh) = g.create(dir, "mine", O_RDWR).unwrap();
    let attr = g.getattr(mine).unwrap();
    assert_eq!((attr.uid, attr.gid), (1000, 1000));
    g.on_handle(op::RELEASE, mine, mfh).unwrap();
    g.who = (0, 0);

    // Another VM's mount of the same filesystem, read-only.
    let ro = socket(&fs_attach(&svc, &fs, "vm2-home", true));
    let mut g2 = FsGuest::connect(&ro);
    g2.init();
    let (ino2, _) = g2.lookup(ROOT, "data").unwrap();
    let (n2, _) = g2.lookup(ino2, "notes").unwrap();
    assert_eq!(n2, ino);
    assert_eq!(g2.create(ino2, "more", O_RDWR).unwrap_err(), EROFS);
    let listed = svc.ctl(json!({"id": 1, "op": "list"}));
    let fss = listed["ok"]["filesystems"].as_array().unwrap();
    assert_eq!(fss.len(), 2, "{listed}");
    assert_eq!(fss[0]["name"], "vm1-home");
    assert_eq!(fss[0]["filesystem"], fs.as_str());
    assert_eq!(
        (fss[0]["connected"].as_bool(), fss[1]["readonly"].as_bool()),
        (Some(true), Some(true))
    );
    // Connected: refused unless forced (D256).
    let r = svc.ctl(json!({"id": 1, "op": "fs_detach", "args": {"name": "vm2-home"}}));
    assert_eq!(r["error"]["code"], "busy", "{r}");
    let r =
        svc.ctl(json!({"id": 1, "op": "fs_detach", "args": {"name": "vm2-home", "force": true}}));
    assert!(r.get("ok").is_some(), "{r}");
    assert!(!ro.exists());
    drop(g2);
    drop(g);
    let r = svc.ctl(json!({"id": 1, "op": "fs_detach", "args": {"name": "vm1-home"}}));
    assert!(r.get("ok").is_some(), "{r}");
    let listed = svc.ctl(json!({"id": 1, "op": "list"}));
    assert_eq!(listed["ok"]["filesystems"], json!([]), "{listed}");
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    assert!(!state.contains("vm1-home"), "{state}");
    svc.stop();
}

/// D488: a restart while a guest holds files open. The service commits
/// what was written before it stops, mounts the filesystem again under the
/// same socket, and the guest's open handles go on working on the new
/// process: written to, read, flushed and closed. A handle of the new
/// process's own that it never gave stays unknown.
#[test]
fn a_restart_keeps_a_guests_open_files() {
    let (c, _server, fs) = with_filesystem("virtiofs-restart");
    let mut svc = Service::start(&c, "vfs-r", &[]);
    let sock = socket(&fs_attach(&svc, &fs, "vm1", false));
    let mut g = FsGuest::connect(&sock);
    g.init();
    let (ino, fh) = g.create(ROOT, "log", O_RDWR).unwrap();
    g.write(ino, fh, 0, b"before the restart\n").unwrap();
    let dh = g.open(ROOT, 0, true).unwrap();
    // Not flushed: the stop commits it.
    svc.restart();
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    assert!(
        state.contains("\"vm1\"") && state.contains("\"epoch\":2"),
        "{state}"
    );
    wait_for("the mount again", 30, || {
        let l = svc.ctl(json!({"id": 1, "op": "list"}));
        (l["ok"]["filesystems"][0]["mounting"] == false).then_some(())
    });
    drop(g);
    let mut g = FsGuest::connect(&sock);
    assert_eq!(g.getattr(ino).unwrap().size, 19, "committed at the stop");
    g.write(ino, fh, 19, b"after it\n").unwrap();
    assert_eq!(
        g.read(ino, fh, 0, 4096).unwrap(),
        b"before the restart\nafter it\n"
    );
    assert_eq!(g.readdir(ROOT, dh, 0).unwrap(), [".", "..", "log"]);
    g.on_handle(op::FLUSH, ino, fh).unwrap();
    g.on_handle(op::RELEASE, ino, fh).unwrap();
    g.on_handle(op::RELEASEDIR, ROOT, dh).unwrap();
    let mine = (2u64 << 48) | 12345;
    assert_eq!(g.read(ino, mine, 0, 1).unwrap_err(), EBADF);
    let l = svc.ctl(json!({"id": 1, "op": "list"}));
    assert_eq!(l["ok"]["filesystems"][0]["opens"], 0, "{l}");
    drop(g);
    svc.stop();
}

/// F7, D498, D499: locks between two VMs' mounts of one filesystem, kept
/// across a restart of the service, which resumes each mount's session.
#[test]
fn locks_hold_between_vms_and_across_a_restart() {
    const EAGAIN: i32 = 11;
    let all = (0, abi::OFFSET_MAX);
    let (c, _server, fs) = with_filesystem("virtiofs-locks");
    let mut svc = Service::start(&c, "vfs-l", &[]);
    let s1 = socket(&fs_attach(&svc, &fs, "vm1", false));
    let s2 = socket(&fs_attach(&svc, &fs, "vm2", false));
    let (mut g1, mut g2) = (FsGuest::connect(&s1), FsGuest::connect(&s2));
    // Both kinds of lock are the device's to keep, not the guest's.
    let flags = g1.init().flags;
    assert_eq!(
        flags & (abi::init::POSIX_LOCKS | abi::init::FLOCK_LOCKS),
        abi::init::POSIX_LOCKS | abi::init::FLOCK_LOCKS
    );
    g2.init();
    let (ino, f1) = g1.create(ROOT, "db", O_RDWR).unwrap();
    let f2 = g2.open(ino, O_RDWR, false).unwrap();
    g1.lock(op::SETLK, ino, f1, 1, abi::F_WRLCK, all, false)
        .unwrap();
    g1.lock(op::SETLK, ino, f1, 2, abi::F_WRLCK, all, true)
        .unwrap();
    let held = g2
        .lock(op::GETLK, ino, f2, 9, abi::F_RDLCK, (10, 20), false)
        .unwrap();
    assert_eq!(
        (held.typ, held.start, held.end),
        (abi::F_WRLCK, 0, abi::OFFSET_MAX)
    );
    let r = g2.lock(op::SETLK, ino, f2, 9, abi::F_RDLCK, (10, 20), false);
    assert_eq!(r.unwrap_err(), EAGAIN);

    svc.restart();
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    assert!(state.contains("\"session\""), "{state}");
    wait_for("the mounts again", 30, || {
        let l = svc.ctl(json!({"id": 1, "op": "list"}));
        let fss = l["ok"]["filesystems"].as_array()?.clone();
        fss.iter().all(|f| f["mounting"] == false).then_some(())
    });
    drop((g1, g2));
    let (mut g1, mut g2) = (FsGuest::connect(&s1), FsGuest::connect(&s2));
    // Both kinds kept (D499).
    let r = g2.lock(op::SETLK, ino, f2, 9, abi::F_RDLCK, (10, 20), false);
    assert_eq!(r.unwrap_err(), EAGAIN);
    let r = g2.lock(op::SETLK, ino, f2, 8, abi::F_RDLCK, all, true);
    assert_eq!(r.unwrap_err(), EAGAIN);
    // The guest's close lets go of what it took before the restart.
    g1.close_as(op::FLUSH, ino, f1, 1, 0).unwrap();
    g2.lock(op::SETLK, ino, f2, 9, abi::F_RDLCK, (10, 20), false)
        .unwrap();
    g1.close_as(op::RELEASE, ino, f1, 2, abi::RELEASE_FLOCK_UNLOCK)
        .unwrap();
    g2.lock(op::SETLK, ino, f2, 8, abi::F_RDLCK, all, true)
        .unwrap();
    drop((g1, g2));
    svc.stop();
}

/// The id `hsfs create` answers.
fn made_id(out: &str) -> String {
    out.split(|ch: char| !ch.is_ascii_hexdigit())
        .find(|w| w.len() == 32)
        .unwrap_or_else(|| panic!("{out}"))
        .to_string()
}

/// A name's bytes as FUSE sends them.
fn z(name: &str) -> Vec<u8> {
    let mut v = name.as_bytes().to_vec();
    v.push(0);
    v
}

/// D551: a filesystem's children served on its device, each over its
/// directory, made there if missing: a lookup of it answers the child's
/// root, marked a submount, in a slot of its own (its node ids' top 16
/// bits); a child's child likewise. What is written through a child is
/// the child's own; renames across are refused (`EXDEV`), and the
/// directory covered can't be removed or renamed (`EBUSY`). A restart
/// serves the same children in the same slots, so the guest's node ids
/// still name them. A read-only device serves them too.
#[test]
fn a_filesystems_children_are_submounts_of_its_device() {
    const EXDEV: i32 = 18;
    const EBUSY: i32 = 16;
    let (c, _server, fs) = with_filesystem("virtiofs-children");
    let alice = made_id(&c.hsfs(&["create", "acme/ml/home/alice"]).ok().out);
    let x = made_id(&c.hsfs(&["create", "acme/ml/home/alice/x"]).ok().out);
    let mut svc = Service::start(&c, "vfs-c", &[]);
    let sock = socket(&fs_attach(&svc, &fs, "vm1", false));
    let l = svc.ctl(json!({"id": 1, "op": "list"}));
    assert_eq!(
        l["ok"]["filesystems"][0]["children"],
        json!([
            {"filesystem": alice, "path": "alice", "served": true},
            {"filesystem": x, "path": "alice/x", "served": true},
        ]),
        "{l}"
    );
    let mut g = FsGuest::connect(&sock);
    g.init();
    let (a, attr) = g.lookup(ROOT, "alice").unwrap();
    assert_eq!(a, 1 << 48 | ROOT, "alice's root, slot 1");
    assert_eq!(attr.flags & abi::ATTR_SUBMOUNT, abi::ATTR_SUBMOUNT);
    assert_eq!((attr.ino, attr.mode & 0o170000), (ROOT, 0o040000));
    let (ax, attr) = g.lookup(a, "x").unwrap();
    assert_eq!(ax, 2 << 48 | ROOT, "x's root, slot 2");
    assert_eq!(attr.flags & abi::ATTR_SUBMOUNT, abi::ATTR_SUBMOUNT);
    // The parent's own: node ids as before, and no mark.
    let (top_file, tfh) = g.create(ROOT, "top", O_RDWR).unwrap();
    assert_eq!(top_file >> 48, 0);
    g.on_handle(op::RELEASE, top_file, tfh).unwrap();
    let d = g.mkdir(ROOT, "plain").unwrap();
    assert_eq!(g.lookup(ROOT, "plain").unwrap().1.flags, 0);
    assert_eq!(d >> 48, 0);
    // Written through alice: alice's.
    let (f, fh) = g.create(a, "notes", O_RDWR).unwrap();
    assert_eq!(f >> 48, 1);
    g.write(f, fh, 0, b"alice's\n").unwrap();
    g.on_handle(op::FLUSH, f, fh).unwrap();
    g.on_handle(op::RELEASE, f, fh).unwrap();
    assert_eq!(g.getattr(f).unwrap().size, 8);
    // Across a child: refused.
    let mut w = abi::Writer::default();
    abi::RenameIn {
        newdir: a,
        flags: 0,
    }
    .encode(op::RENAME, &mut w);
    let to: Vec<u8> = [z("top"), z("moved")].concat();
    assert_eq!(g.call(op::RENAME, ROOT, &w.0, &to, 0).0, EXDEV);
    let link = f.to_ne_bytes();
    let room = abi::EntryOut::SIZE as u32;
    assert_eq!(g.call(op::LINK, ROOT, &link, &z("l"), room).0, EXDEV);
    // The directory covered: as a mountpoint.
    assert_eq!(g.call(op::RMDIR, ROOT, &[], &z("alice"), 0).0, EBUSY);
    let mut w = abi::Writer::default();
    abi::RenameIn {
        newdir: ROOT,
        flags: 0,
    }
    .encode(op::RENAME, &mut w);
    let away: Vec<u8> = [z("alice"), z("bob")].concat();
    assert_eq!(g.call(op::RENAME, ROOT, &w.0, &away, 0).0, EBUSY);
    let over: Vec<u8> = [z("plain"), z("alice")].concat();
    assert_eq!(g.call(op::RENAME, ROOT, &w.0, &over, 0).0, EBUSY);
    // Alice's own mount has it at her root.
    let own = socket(&fs_attach(&svc, &alice, "alice", true));
    let mut ga = FsGuest::connect(&own);
    ga.init();
    let (n, attr) = ga.lookup(ROOT, "notes").unwrap();
    assert_eq!((n, attr.size), (attr.ino, 8));
    assert_eq!(
        ga.lookup(ROOT, "x").unwrap().1.flags & abi::ATTR_SUBMOUNT,
        abi::ATTR_SUBMOUNT
    );
    drop(ga);
    // A restart: the same slots.
    svc.restart();
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    assert!(state.contains("\"path\":\"alice/x\""), "{state}");
    wait_for("the mounts again", 30, || {
        let l = svc.ctl(json!({"id": 1, "op": "list"}));
        let fss = l["ok"]["filesystems"].as_array()?.clone();
        fss.iter().all(|f| f["mounting"] == false).then_some(())
    });
    drop(g);
    let mut g = FsGuest::connect(&sock);
    assert_eq!(g.getattr(f).unwrap().size, 8);
    assert_eq!(g.lookup(a, "x").unwrap().0, ax);
    drop(g);
    // Read only: the children too.
    let ro = socket(&fs_attach(&svc, &fs, "vm1ro", true));
    let mut g = FsGuest::connect(&ro);
    g.init();
    assert_eq!(g.lookup(ROOT, "alice").unwrap().0, a);
    assert_eq!(g.lookup(a, "notes").unwrap().1.size, 8);
    drop(g);
    svc.stop();
}
