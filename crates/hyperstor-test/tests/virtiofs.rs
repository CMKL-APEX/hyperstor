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
    assert_eq!(hello["ok"]["protocol"], 6, "{hello}");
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

/// `fs_attach` for a VM whose ids are `ids` (D590).
fn attach_for(svc: &Service, fs: &str, name: &str, ids: serde_json::Value) -> serde_json::Value {
    svc.ctl(json!({"id": 1, "op": "fs_attach", "args": {
        "filesystem": fs, "name": name, "ids": ids}}))
}

fn mounted_again(svc: &Service) {
    wait_for("the mounts again", 60, || {
        let l = svc.ctl(json!({"id": 1, "op": "list"}));
        let fss = l["ok"]["filesystems"].as_array()?.clone();
        (!fss.is_empty() && fss.iter().all(|f| f["mounting"] == false)).then_some(())
    });
}

/// G82 (D590, D592, D594): a VM one user owns, whose guest sends any
/// request it likes. It gets what the server gives it by path, or by an
/// id it was given: not by an inode's number, an id of another mount, a
/// handle it made up, or one it may only write through; nor after a
/// restart, a crash or an expired session. A guest that goes on making
/// ids up is detached, and others' mounts serve on.
#[test]
fn a_hostile_guest_gets_nothing_by_making_ids_up() {
    const EACCES: i32 = 13;
    const EIO: i32 = 5;
    const O_RDONLY: u32 = 0;
    const O_WRONLY: u32 = 1;
    const NOBODY: u32 = 65534;
    let (c, _server, fs) = with_filesystem("virtiofs-hostile");
    c.hsfs(&["create", "acme/ml/home/child"]).ok();
    let start = |name: &str| -> u32 {
        let r = c.ctl(&["fs-owner", "create", "--name", name]).ok();
        let line = r.out.lines().find(|l| l.starts_with(name)).unwrap();
        let stored = line.split_whitespace().nth(2).unwrap();
        stored.split('-').next().unwrap().parse().unwrap()
    };
    let (alice, bob) = (start("alice"), start("bob"));
    let mut svc = Service::start(&c, "vfs-h", &[]);

    // A filesystem that wants the choice said: a mount that says nothing
    // is refused, its child's too, which inherits it.
    c.hsfs(&["set", "idmap=required", "acme/ml/home"]).ok();
    let child = made_id(&c.hsfs(&["list", "acme/ml/home/child", "--json"]).ok().out);
    for (id, name) in [(&fs, "x"), (&child, "y")] {
        let r = fs_attach(&svc, id, name, false);
        assert_eq!(r["error"]["code"], "denied", "{r}");
        assert!(r["error"]["message"].to_string().contains("idmap"), "{r}");
    }
    let r = attach_for(&svc, &fs, "x", json!({"owner": "carol"}));
    assert_eq!(r["error"]["code"], "denied", "{r}");

    // The administrator's part, from a VM of the tenant's own.
    let admin = socket(&attach_for(&svc, &fs, "admin", json!("passthrough")));
    let mut root = FsGuest::connect(&admin);
    root.init();
    let give = |g: &mut FsGuest, name: &str, who: u32, mode: u32| {
        let d = g.mkdir(ROOT, name).unwrap();
        g.setattr(d, Some(mode), Some((who, who))).unwrap();
        d
    };
    let home_a = give(&mut root, "alice", alice, 0o700);
    let home_b = give(&mut root, "bob", bob, 0o700);
    let public = give(&mut root, "public", 0, 0o755);
    let file = |g: &mut FsGuest, dir: u64, name: &str, who: u32, mode: u32, body: &[u8]| {
        let (ino, fh) = g.create(dir, name, O_RDWR).unwrap();
        g.write(ino, fh, 0, body).unwrap();
        g.on_handle(op::FLUSH, ino, fh).unwrap();
        g.on_handle(op::RELEASE, ino, fh).unwrap();
        g.setattr(ino, Some(mode), Some((who, who))).unwrap();
        ino
    };
    // Open to all by its own mode, behind a directory that isn't.
    let bobs_file = file(&mut root, home_b, "secret", bob, 0o666, b"bob's secret");
    // Which others may write and not read, and one they may read for now.
    file(&mut root, public, "drop", bob, 0o622, b"unread");
    let news_i = file(&mut root, public, "news", bob, 0o644, b"news");

    let ids = json!({"owner": "alice", "groups": []});
    let sock = socket(&attach_for(&svc, &fs, "vm-a", ids.clone()));
    assert_eq!(socket(&attach_for(&svc, &fs, "vm-a", ids.clone())), sock);
    let r = attach_for(&svc, &fs, "vm-a", json!("passthrough"));
    assert_eq!(r["error"]["code"], "invalid", "{r}");
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    let state: serde_json::Value = serde_json::from_str(&state).unwrap();
    // Where a service from before maps doesn't look.
    assert_eq!(state["mapped_filesystems"][0]["name"], "vm-a");
    assert_eq!(state["filesystems"][0]["name"], "admin");
    let l = svc.ctl(json!({"id": 1, "op": "list"}));
    assert_eq!(l["ok"]["filesystems"][1]["ids"], ids, "{l}");
    assert!(!l.to_string().contains("node_key"), "{l}");

    let mut g = FsGuest::connect(&sock);
    g.init();
    // Its own files, with its own ids.
    let (a, _) = g.lookup(ROOT, "alice").unwrap();
    assert_ne!(a, home_a, "an id, not a number");
    g.who = (1000, 1000);
    let (mine, mfh) = g.create(a, "mine", O_RDWR).unwrap();
    g.write(mine, mfh, 0, b"alice's").unwrap();
    g.on_handle(op::FLUSH, mine, mfh).unwrap();
    let at = g.getattr(mine).unwrap();
    assert_eq!((at.uid, at.gid), (1000, 1000));
    assert_eq!(root.getattr(at.ino).unwrap().uid, alice + 1000);
    g.who = (0, 0);
    let (sub, attr) = g.lookup(ROOT, "child").unwrap();
    assert_eq!(attr.flags & abi::ATTR_SUBMOUNT, abi::ATTR_SUBMOUNT);
    assert_ne!(sub, 1 << 48 | ROOT);
    assert_eq!(g.getattr(sub).unwrap().ino, ROOT);

    // By path: the directory above decides.
    let (b, attr) = g.lookup(ROOT, "bob").unwrap();
    assert_eq!((attr.uid, attr.gid), (NOBODY, NOBODY));
    assert_eq!(g.lookup(b, "secret").unwrap_err(), EACCES);
    assert_eq!(g.open(b, 0, true).unwrap_err(), EACCES);
    // By its number, which a passthrough mount would take, or by the id
    // another mount was given.
    assert_eq!(root.getattr(bobs_file).unwrap().size, 12);
    let sock_b = socket(&attach_for(&svc, &fs, "vm-b", json!({"owner": "bob"})));
    let mut gb = FsGuest::connect(&sock_b);
    gb.init();
    let (hb, _) = gb.lookup(ROOT, "bob").unwrap();
    let (theirs, _) = gb.lookup(hb, "secret").unwrap();
    let made_up = [
        bobs_file,
        1 << 48 | bobs_file,
        2 << 48 | bobs_file,
        theirs,
        hb,
    ];
    for id in made_up {
        assert!(g.getattr(id).is_err(), "{id:x}");
        assert!(g.open(id, O_RDONLY, false).is_err(), "{id:x}");
        let h = 9 << 48 | u64::from(O_RDWR) << 40 | 1;
        assert!(g.read(id, h, 0, 64).is_err(), "{id:x}");
        assert!(g.write(id, h, 0, b"x").is_err(), "{id:x}");
    }
    // Named in a request's own fields: a link, and a rename's directory.
    let (e, _) = g.call(
        op::LINK,
        a,
        &bobs_file.to_ne_bytes(),
        &z("l"),
        abi::EntryOut::SIZE as u32,
    );
    assert_ne!(e, 0);
    let mut w = abi::Writer::default();
    abi::RenameIn {
        newdir: home_b,
        flags: 0,
    }
    .encode(op::RENAME, &mut w);
    let to = [z("mine"), z("planted")].concat();
    assert_ne!(g.call(op::RENAME, a, &w.0, &to, 0).0, 0);

    // What it may only write isn't read through the handle it writes by.
    let (p, _) = g.lookup(ROOT, "public").unwrap();
    let (drop_id, _) = g.lookup(p, "drop").unwrap();
    assert_eq!(g.open(drop_id, O_RDONLY, false).unwrap_err(), EACCES);
    let wfh = g.open(drop_id, O_WRONLY, false).unwrap();
    g.write(drop_id, wfh, 6, b"!").unwrap();
    assert_eq!(g.read(drop_id, wfh, 0, 64).unwrap_err(), EBADF);
    // Nor through handles made up: of a process before this one, in any
    // mode, or of this one.
    let old = |epoch: u64, mode: u32, seq: u64| epoch << 48 | u64::from(mode) << 40 | seq;
    for mode in [O_RDONLY, O_RDWR, 3] {
        let r = g.read(drop_id, old(9, mode, 1), 0, 64);
        assert_eq!(r.unwrap_err(), EACCES, "{mode}");
    }
    assert_eq!(g.read(drop_id, old(1, 0, 99), 0, 64).unwrap_err(), EBADF);
    assert_eq!(g.readdir(b, old(9, 0x80, 1), 0).unwrap_err(), EACCES);

    // Files it opened while it might: kept across a restart, in the mode
    // it opened them, until it closes them.
    let (news, _) = g.lookup(p, "news").unwrap();
    assert_eq!(g.open(news, O_RDWR, false).unwrap_err(), EACCES);
    let f1 = g.open(news, O_RDONLY, false).unwrap();
    let f2 = g.open(news, O_RDONLY, false).unwrap();
    root.setattr(news_i, Some(0o600), None).unwrap();
    assert_eq!(g.open(news, O_RDONLY, false).unwrap_err(), EACCES);
    svc.restart();
    mounted_again(&svc);
    drop((g, gb, root));
    let mut g = FsGuest::connect(&sock);
    assert_eq!(g.read(news, f1, 0, 64).unwrap(), b"news");
    // The same ids, without a lookup.
    assert_eq!(g.read(mine, mfh, 0, 64).unwrap(), b"alice's");
    let forged = old(1, O_RDWR, 77);
    assert_eq!(g.write(news, forged, 0, b"x").unwrap_err(), EACCES);
    assert_eq!(g.read(drop_id, wfh, 0, 64).unwrap_err(), EBADF);
    assert_eq!(g.read(drop_id, old(1, 0, 5), 0, 64).unwrap_err(), EACCES);
    for id in made_up {
        assert!(g.getattr(id).is_err(), "{id:x}");
    }
    // Closed, one of them not used since the restart: a handle kept past
    // its close opens nothing.
    g.on_handle(op::RELEASE, news, f1).unwrap();
    g.on_handle(op::RELEASE, news, f2).unwrap();
    assert_eq!(g.read(news, f1, 0, 64).unwrap_err(), EACCES);
    assert_eq!(g.read(news, f2, 0, 64).unwrap_err(), EACCES);

    // A crash: the same, and what the record has stays open.
    let mut root = FsGuest::connect(&admin);
    root.setattr(news_i, Some(0o644), None).unwrap();
    let f3 = g.open(news, O_RDONLY, false).unwrap();
    root.setattr(news_i, Some(0o600), None).unwrap();
    svc.kill();
    svc.resume();
    mounted_again(&svc);
    drop((g, root));
    let mut g = FsGuest::connect(&sock);
    assert_eq!(g.read(news, f3, 0, 64).unwrap(), b"news");
    assert_eq!(g.read(drop_id, old(2, 0, 5), 0, 64).unwrap_err(), EACCES);

    // An expired session: every handle is a fresh open, checked.
    svc.kill();
    std::thread::sleep(std::time::Duration::from_secs(50));
    svc.resume();
    mounted_again(&svc);
    drop(g);
    let mut g = FsGuest::connect(&sock);
    assert_eq!(g.read(news, f3, 0, 64).unwrap_err(), EACCES);
    assert_eq!(g.read(mine, mfh, 0, 64).unwrap(), b"alice's");

    // Guessing on: cut off, then detached. Others' mounts serve on.
    let tried = (0..1000u64)
        .take_while(|i| g.getattr(0x1234_5678_9abc + i).unwrap_err() != EIO)
        .count();
    assert!(tried < 100, "{tried} made-up ids answered");
    wait_for("the hostile VM's mount to go", 10, || {
        let l = svc.ctl(json!({"id": 1, "op": "list"}));
        let l = l["ok"]["filesystems"].as_array()?.clone();
        l.iter().all(|f| f["name"] != "vm-a").then_some(())
    });
    assert!(!sock.exists());
    let mut gb = FsGuest::connect(&sock_b);
    assert_eq!(gb.getattr(theirs).unwrap().size, 12);
    drop((g, gb));
    svc.stop();
}
