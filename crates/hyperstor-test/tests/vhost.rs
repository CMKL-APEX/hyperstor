//! `hyperstor-vhost` (11-frontends.md §11.1, 04-decisions.md D116, D117): volumes
//! attached through its control socket and served over vhost-user-blk,
//! with the test playing the hypervisor (`hyperstor_test::vhost`). No VM
//! or root needed.

use hyperstor_test::Cluster;
use hyperstor_test::vhost::*;
use std::path::{Path, PathBuf};

fn volume(c: &Cluster, size: &str) -> String {
    let made = c
        .ctl(&["create-volume", "--size", size, "--name", "vhost"])
        .ok();
    made.out.split_whitespace().nth(1).unwrap().to_string()
}

#[test]
fn a_volume_is_served_over_vhost_user_blk() {
    let c = Cluster::all_in_one("vhost", 3);
    let id = volume(&c, "64M");
    // A directory too long for the volumes' sockets is refused at start.
    let long = std::env::temp_dir().join("d".repeat(90));
    let o = std::process::Command::new(hyperstor_test::bin_dir().join("hyperstor-vhost"))
        .args(["serve", "--meta", &c.map, "--dir", long.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!o.status.success());
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("too long"),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let svc = Service::start(&c, "vhost-a", &[]);
    let hello = svc.ctl(serde_json::json!({"id": 9, "op": "hello"}));
    assert_eq!(hello["ok"]["protocol"], 6);
    // Without a certificate it says so; with one, whose (glidex #665).
    assert!(
        hello["ok"].get("identity").is_some_and(|i| i.is_null()),
        "{hello}"
    );
    {
        let pki = c.pki();
        let with = Service::start(&c, "vhost-id", &["--identity", pki.to_str().unwrap()]);
        let hello = with.ctl(serde_json::json!({"id": 9, "op": "hello"}));
        assert!(
            hello["ok"]["identity"]
                .as_str()
                .is_some_and(|i| i.starts_with(&format!("hyperstor://{}/", c.cluster_id))),
            "{hello}"
        );
    }
    let r = svc.attach(&id, "attach");
    let socket = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    assert_eq!(r["ok"]["size"], 64 << 20);
    // D355: the directory is passed through, not listed; the control
    // socket is gated by its uid check; a volume's socket is its user's.
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&svc.dir), 0o711);
        assert_eq!(mode(&svc.dir.join("control.sock")), 0o666);
        assert_eq!(mode(&socket), 0o660);
        // SAFETY: getuid has no preconditions.
        let me = unsafe { libc::getuid() };
        assert_eq!(std::fs::metadata(&socket).unwrap().uid(), me);
        let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
        assert!(state.contains(&format!("\"uid\":{me}")), "{state}");
    }
    // A retry answers with the same socket.
    assert_eq!(svc.attach(&id, "attach")["ok"]["socket"], r["ok"]["socket"]);
    let mut g = Guest::connect(&socket, false);
    assert_eq!(g.capacity(), 64 << 20);
    // Writes and reads, across a 4 MiB chunk boundary.
    let data = pattern(5, 256 << 10);
    let off = (4 << 20) - (128 << 10);
    g.write(off, &data);
    assert!(g.called(), "the device calls on completion");
    assert!(g.read(off, data.len() as u32) == data, "read back differs");
    assert!(g.read(0, 4096).iter().all(|b| *b == 0), "never written");
    // Flush, the id, write-zeroes, and what's refused.
    assert_eq!(g.request(T_FLUSH, 0, &[], 0).0, S_OK);
    let (s, idb, _) = g.request(T_GET_ID, 0, &[], 20);
    assert_eq!(s, S_OK);
    assert_eq!(&idb[..15], b"disk-under-test");
    let mut z = (off / 512).to_le_bytes().to_vec();
    z.extend(16u32.to_le_bytes());
    z.extend(0u32.to_le_bytes());
    assert_eq!(g.request(T_WRITE_ZEROES, 0, &z, 0).0, S_OK);
    assert!(g.read(off, 8192).iter().all(|b| *b == 0), "zeroed");
    assert!(g.read(off + 8192, 4096) == data[8192..12288]);
    assert_eq!(g.request(99, 0, &[], 0).0, S_UNSUPP);
    let (s, _, _) = g.request(T_IN, (64 << 20) / 512, &[], 4096);
    assert_eq!(s, S_IOERR, "past the end");
    let (s, _, _) = g.request(T_IN, 1, &[], 4000);
    assert_eq!(s, S_IOERR, "not whole sectors");
    // The limits a driver is told (size_max, seg_max), which add up to
    // 8 MiB. Firmware ignores them and sends more in one request, in
    // segments larger than size_max: such a request is served in pieces.
    // 12 MiB from a sector inside a block, across a piece boundary,
    // written and read in one request each, then read in small requests.
    assert_eq!(g.config_u32(8), 64 << 10, "size_max");
    assert_eq!(g.config_u32(12), 128, "seg_max");
    // Bytes that don't repeat, so a piece put in the wrong place shows.
    let big: Vec<u8> = (0..12u64 << 20)
        .map(|i| (i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 56) as u8)
        .collect();
    let at = (32 << 20) + 1536;
    assert_eq!(
        g.request(T_OUT, at / 512, &big, 0).0,
        S_OK,
        "a 12 MiB write"
    );
    let (s, back, _) = g.request(T_IN, at / 512, &[], 12 << 20);
    assert_eq!(s, S_OK, "a 12 MiB read");
    assert!(back == big, "the 12 MiB read differs");
    for o in [0, (8 << 20) - 1536 - 4096, (12 << 20) - 4096] {
        assert!(
            g.read(at + o as u64, 4096) == big[o..o + 4096],
            "small read at {o}"
        );
    }
    // 512-byte sectors (D126): the disk's logical blocks are sectors, its
    // physical ones the volume's 4 KiB blocks.
    assert_eq!(g.config_u32(20), 512, "blk_size");
    assert_eq!(g.config_u8(24), 3, "physical blocks of 2^3 sectors");
    // (The first 8 KiB were zeroed above.)
    assert!(
        g.read(off + 8704, 1024) == data[8704..9728],
        "inside a block"
    );
    assert!(
        g.read(off + 11776, 5120) == data[11776..16896],
        "across blocks, partial at both ends"
    );
    // A partial block written: read, merged and written back, the rest of
    // the block kept; and across three blocks, partial at both ends.
    let mut want = data.clone();
    let patch = pattern(9, 512);
    g.write(off + 16384 + 1024, &patch);
    want[16384 + 1024..16384 + 1536].copy_from_slice(&patch);
    let wide = pattern(11, 9216);
    g.write(off + 20480 + 3072, &wide);
    want[20480 + 3072..20480 + 3072 + 9216].copy_from_slice(&wide);
    assert!(g.read(off + 16384, 20480) == want[16384..36864]);
    // Eight writes into the eight sectors of one block, in flight at once:
    // each read-modify-write waits for the others', so none is lost.
    let sectors: Vec<Vec<u8>> = (0..8u8).map(|i| pattern(20 + i, 512)).collect();
    let blk = off + 65536;
    let batch: Vec<(u64, &[u8])> = sectors
        .iter()
        .enumerate()
        .map(|(i, s)| (blk + 512 * i as u64, s.as_slice()))
        .collect();
    assert_eq!(g.write_together(&batch), vec![S_OK; 8]);
    assert!(
        g.read(blk, 4096) == sectors.concat(),
        "a sector's write was lost"
    );
    // Write-zeroes on sectors: only those.
    let mut z = ((blk + 512) / 512).to_le_bytes().to_vec();
    z.extend(2u32.to_le_bytes());
    z.extend(0u32.to_le_bytes());
    assert_eq!(g.request(T_WRITE_ZEROES, 0, &z, 0).0, S_OK);
    let mut zeroed = sectors.concat();
    zeroed[512..1536].fill(0);
    assert!(g.read(blk, 4096) == zeroed, "two sectors zeroed");
    // Discard and write-zeroes drop whole blocks (D357, D358), one range
    // of up to 16 MiB, discards on 4 KiB blocks.
    assert_eq!(g.config_u32(36), 32768, "max_discard_sectors");
    assert_eq!(g.config_u32(40), 1, "max_discard_seg");
    assert_eq!(g.config_u32(44), 8, "discard_sector_alignment");
    assert_eq!(g.config_u8(56), 1, "write_zeroes_may_unmap");
    let range = |at: u64, sectors: u32| {
        let mut r = (at / 512).to_le_bytes().to_vec();
        r.extend(sectors.to_le_bytes());
        r.extend(0u32.to_le_bytes());
        r
    };
    // A discard from a sector inside a block: that block is kept, the
    // two whole blocks after it read as zeros (no snapshot holds them).
    let d = off + 40960;
    assert_eq!(g.request(T_DISCARD, 0, &range(d + 512, 23), 0).0, S_OK);
    assert!(
        g.read(d, 4096) == data[40960..45056],
        "a partial block is kept"
    );
    assert!(g.read(d + 4096, 8192).iter().all(|b| *b == 0), "dropped");
    assert!(g.read(d + 12288, 4096) == data[53248..57344]);
    // A write-zeroes partial at both ends: exactly its sectors.
    let w = off + 81920;
    assert_eq!(
        g.request(T_WRITE_ZEROES, 0, &range(w + 1024, 15), 0).0,
        S_OK
    );
    let mut want = data[81920..98304].to_vec();
    want[1024..1024 + 15 * 512].fill(0);
    assert!(g.read(w, 16384) == want, "zeroed sectors only");
    // The hypervisor reconnects (it restarted, say): the volume stayed
    // attached and serves the same data.
    drop(g);
    let mut g = Guest::connect(&socket, true);
    assert!(g.read(off + 8192, 4096) == data[8192..12288]);
    g.write(0, &data[..8192]);
    assert!(g.read(0, 8192) == data[..8192], "with EVENT_IDX");
    let listed = svc.ctl(serde_json::json!({"id": 2, "op": "list"}));
    assert_eq!(listed["ok"]["disks"][0]["connected"], true, "{listed}");
    drop(g);
    // A second disk on the same service, which a preemption of the first
    // leaves alone (D150).
    let id2 = volume(&c, "16M");
    let r = svc.ctl(serde_json::json!({"id": 7, "op": "attach", "args": {
        "volume": id2, "take": "attach", "holder": "node-a"}}));
    let socket_b = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    let mut gb = Guest::connect(&socket_b, false);
    let other_data = pattern(7, 8192);
    gb.write(0, &other_data);
    // Found held, the answer says who holds it (D153).
    let other0 = Service::start(&c, "vhost-b0", &[]);
    let held = other0.attach(&id2, "attach");
    assert_eq!(held["error"]["code"], "held", "{held}");
    assert_eq!(held["error"]["holder"], "vhost:node-a", "{held}");
    other0.stop();
    // Another node's service can't take a held volume, but preempts it
    // (D79): the first holder's I/O fails from then on.
    let other = Service::start(&c, "vhost-b", &[]);
    let held = other.attach(&id, "attach");
    assert_eq!(held["error"]["code"], "held", "{held}");
    let mut g = Guest::connect(&socket, false);
    let r2 = other.attach(&id, "preempt");
    let socket2 = PathBuf::from(
        r2["ok"]["socket"]
            .as_str()
            .unwrap_or_else(|| panic!("{r2}")),
    );
    // Each error the guest is answered is counted, by operation and cause
    // (#805): one past the volume's end, then the lease lost, which fails
    // at the first try.
    let errors = |svc: &Service| {
        let l = svc.ctl(serde_json::json!({"id": 8, "op": "list"}));
        let disks = l["ok"]["disks"].as_array().unwrap();
        disks.iter().find(|d| d["volume"] == id).unwrap().clone()
    };
    let e = errors(&svc);
    assert_eq!(e["io_errors"], 2, "the two bad reads above: {e}");
    let (s, _, _) = g.request(T_IN, (64 << 20) / 512, &[], 4096);
    assert_eq!(s, S_IOERR, "past the end");
    let e = errors(&svc);
    assert_eq!(e["io_errors"], 3, "{e}");
    assert_eq!(e["io_errors_by"]["read"]["range"], 3, "{e}");
    let (s, _, _) = g.request(T_IN, 0, &[], 4096);
    assert_eq!(s, S_IOERR, "the preempted holder is cut off");
    let e = errors(&svc);
    assert_eq!(e["io_errors"], 4, "{e}");
    let last = e["last_io_error"].as_str().unwrap();
    assert!(last.starts_with("read of 4096 bytes at 0: "), "{e}");
    assert!(
        e["last_io_error_at"].as_u64().unwrap() > 1_700_000_000,
        "{e}"
    );
    drop(g);
    let mut g2 = Guest::connect(&socket2, true);
    assert!(
        g2.read(off + 8192, 4096) == data[8192..12288],
        "data moved with the lease"
    );
    drop(g2);
    // Detach: the socket goes, and the volume can be attached elsewhere.
    let d = other.ctl(serde_json::json!({"id": 3, "op": "detach", "args": {"volume": id}}));
    assert!(d.get("ok").is_some(), "{d}");
    assert!(!socket2.exists());
    // Only that volume's lease was fenced, not the service (D150): its
    // other disk goes on, it lets the preempted one go cleanly, and it can
    // attach it again.
    assert!(gb.read(0, 8192) == other_data, "the other disk is cut off");
    gb.write(8192, &other_data);
    assert!(gb.read(8192, 8192) == other_data);
    drop(gb);
    let listed = svc.ctl(serde_json::json!({"id": 5, "op": "list"}));
    let lost = |v: &str| {
        listed["ok"]["disks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["volume"] == v)
            .map(|d| d["lost"].clone())
    };
    assert_eq!(lost(&id), Some(serde_json::json!(true)), "{listed}");
    assert_eq!(lost(&id2), Some(serde_json::json!(false)), "{listed}");
    let d = svc.ctl(serde_json::json!({"id": 4, "op": "detach", "args": {"volume": id}}));
    assert!(d.get("ok").is_some(), "{d}");
    let r3 = svc.attach(&id, "attach");
    assert!(r3.get("ok").is_some(), "{r3}");
    let e = errors(&svc);
    assert_eq!(e["io_errors"], 0, "counted from the attach: {e}");
    assert!(e["last_io_error"].is_null(), "{e}");
    // Preempted again, and taken back without a detach (glidex starting
    // its VM here again, D153): the lost disk is let go and attached
    // afresh.
    let r4 = other.attach(&id, "preempt");
    assert!(r4.get("ok").is_some(), "{r4}");
    let d = other.ctl(serde_json::json!({"id": 6, "op": "detach", "args": {"volume": id}}));
    assert!(d.get("ok").is_some(), "{d}");
    let r5 = svc.attach(&id, "preempt");
    let socket5 = PathBuf::from(
        r5["ok"]["socket"]
            .as_str()
            .unwrap_or_else(|| panic!("{r5}")),
    );
    let mut g5 = Guest::connect(&socket5, false);
    assert!(g5.read(off + 8192, 4096) == data[8192..12288]);
    drop(g5);
    svc.stop();
    other.stop();
}

/// A restart keeps the volumes attached (04-decisions.md D143): the service
/// names them in its state file, takes them back from the instance it was
/// before, and serves them on the same sockets, where the hypervisor
/// reconnects. One that another client took while it was down is left to
/// that client.
#[test]
fn a_restarted_service_takes_its_volumes_back() {
    let c = Cluster::all_in_one("vhost-restart", 3);
    let (a, b) = (volume(&c, "16M"), volume(&c, "16M"));
    let mut svc = Service::start(&c, "vhost-r", &[]);
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    assert!(svc.attach(&b, "attach").get("ok").is_some());
    let data = pattern(3, 64 << 10);
    let mut g = Guest::connect(&sa, true);
    g.write(4096, &data);
    // A restart while the hypervisor is connected: the guest's next
    // requests go to the new process, on the same socket.
    svc.restart();
    assert_eq!(svc.listed().len(), 2, "both taken back");
    drop(g);
    let mut g = Guest::connect(&sa, true);
    assert!(g.read(4096, data.len() as u32) == data, "the data is there");
    g.write(0, &data[..4096]);
    drop(g);
    // Stopped: the control socket goes, the state file stays.
    svc.pause();
    assert!(!svc.dir.join("control.sock").exists());
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    assert!(state.contains(&a) && state.contains(&b), "{state}");
    // Meanwhile another node takes volume b over (its holder is gone).
    let other = Service::start(&c, "vhost-o", &[]);
    let r = other.attach(&b, "take_over");
    assert!(r.get("ok").is_some(), "{r}");
    svc.resume();
    assert_eq!(svc.listed(), vec![a.clone()], "b is left to the other");
    let mut g = Guest::connect(&sa, true);
    assert!(g.read(0, 4096) == data[..4096], "written before the stop");
    drop(g);
    // The other keeps b, and serves it.
    assert_eq!(other.listed(), vec![b.clone()]);
    other.stop();
    svc.stop();
}

/// A restart listens on every volume's socket before it takes the
/// volumes back (#525): a hypervisor's connect succeeds at once, as Cloud
/// Hypervisor needs within 60 s, and its handshake waits until the volume
/// is served. A lease under this host's label that the state file doesn't
/// name is waited out and taken over, not dropped.
#[test]
fn a_restart_listens_at_once_and_waits_out_its_own_label() {
    let c = Cluster::all_in_one("vhost-early", 3);
    let a = volume(&c, "16M");
    let attach = |svc: &Service, take: &str| {
        svc.ctl(serde_json::json!({"id": 1, "op": "attach", "args": {
            "volume": a, "serial": "disk-under-test", "take": take, "holder": "host-e"}}))
    };
    let mut svc = Service::start(&c, "vhost-e", &[]);
    let r = attach(&svc, "attach");
    let sa = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    let data = pattern(5, 64 << 10);
    let mut g = Guest::connect(&sa, true);
    g.write(0, &data);
    drop(g);
    svc.pause();
    // Meanwhile a lease under the same label, which the state file
    // doesn't name, is held and renewed.
    let other = Service::start(&c, "vhost-e2", &[]);
    let r = attach(&other, "take_over");
    assert!(r.get("ok").is_some(), "{r}");
    std::thread::scope(|s| {
        let started = s.spawn(|| svc.resume());
        let t0 = std::time::Instant::now();
        while std::os::unix::net::UnixStream::connect(&sa).is_err() {
            assert!(t0.elapsed().as_secs() < 20, "the socket never listened");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let guest = s.spawn(|| Guest::connect(&sa, true).read(0, data.len() as u32));
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert!(
            !started.is_finished(),
            "it listened before taking the volume"
        );
        assert!(!guest.is_finished(), "the handshake waits for the volume");
        // Let go: the restarted service takes it.
        let d = other.ctl(serde_json::json!({"id": 2, "op": "detach", "args": {"volume": a}}));
        assert!(d.get("ok").is_some(), "{d}");
        started.join().unwrap();
        assert!(guest.join().unwrap() == data, "served once taken back");
    });
    assert_eq!(svc.listed(), vec![a.clone()]);
    other.stop();
    svc.stop();
}

/// A stopping service refuses connects before its frontends are cut off
/// (I498): a hypervisor that reconnects as soon as its connection closes
/// is refused, and retries until the next process listens, rather than
/// taken into the old listener's backlog and reset mid-handshake, which
/// Cloud Hypervisor takes as fatal.
#[test]
fn a_stopping_service_refuses_reconnects_until_the_next_one_listens() {
    use std::os::unix::net::UnixStream;
    let c = Cluster::all_in_one("vhost-stop", 3);
    let disks: Vec<String> = (0..4).map(|_| volume(&c, "16M")).collect();
    let mut svc = Service::start(&c, "vhost-stop", &["--cpus", "0,1,2,3"]);
    let sockets: Vec<PathBuf> = disks
        .iter()
        .map(|v| PathBuf::from(svc.attach(v, "attach")["ok"]["socket"].as_str().unwrap()))
        .collect();
    let data = pattern(9, 4096);
    for round in 0..5 {
        // Hypervisors with their disks set up and in use.
        let guests: Vec<Guest> = sockets
            .iter()
            .map(|s| {
                let mut g = Guest::connect(s, true);
                g.write(0, &data);
                g
            })
            .collect();
        let fds: Vec<i32> = guests.iter().map(|g| g.socket_fd()).collect();
        svc.terminate();
        std::thread::scope(|s| {
            for (fd, socket) in fds.into_iter().zip(&sockets) {
                s.spawn(move || {
                    // Cut off as the service stops; reconnect at once.
                    assert!(
                        Guest::hung_up(fd, std::time::Duration::from_secs(20)),
                        "round {round}: never hung up"
                    );
                    match UnixStream::connect(socket) {
                        Err(e) => assert_eq!(
                            e.kind(),
                            std::io::ErrorKind::ConnectionRefused,
                            "round {round}: {e}"
                        ),
                        Ok(_) => panic!("round {round}: taken by a stopping service"),
                    }
                });
            }
        });
        drop(guests);
        svc.wait_stopped();
        svc.resume();
        assert_eq!(svc.listed().len(), disks.len(), "round {round}: taken back");
    }
    svc.stop();
}

/// A restart whose take-back the cluster can't serve yet keeps trying
/// (I507): on the pilot a node without its map lease made the take-back
/// give up after 30 s and drop the volume, and the VM lost its disk. Here
/// every storage node is down while the service restarts: its control
/// socket answers after a while with the volume listed as being taken
/// back, the hypervisor's connection waits on the socket, attach and
/// detach without force are refused, and once the nodes are back the
/// volume is taken back and the guest reads its data.
#[test]
fn a_take_back_the_cluster_cant_serve_yet_is_tried_again() {
    let mut c = Cluster::all_in_one("vhost-retake", 3);
    let a = volume(&c, "16M");
    let mut svc = Service::start(&c, "vhost-retake", &[]);
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    let data = pattern(11, 64 << 10);
    let mut g = Guest::connect(&sa, true);
    g.write(0, &data);
    drop(g);
    svc.pause();
    for n in 0..3 {
        c.kill_node(n);
    }
    let t = std::time::Instant::now();
    svc.resume();
    assert!(
        t.elapsed().as_secs() >= 25,
        "answered before giving up waiting"
    );
    let l = svc.ctl(serde_json::json!({"id": 1, "op": "list"}));
    let disks = l["ok"]["disks"].as_array().unwrap_or_else(|| panic!("{l}"));
    assert_eq!(disks.len(), 1, "{l}");
    assert_eq!(disks[0]["taking_back"], true, "{l}");
    let busy = svc.attach(&a, "attach");
    assert_eq!(busy["error"]["code"], "busy", "{busy}");
    let d = svc.ctl(serde_json::json!({"id": 2, "op": "detach", "args": {"volume": a}}));
    assert_eq!(d["error"]["code"], "busy", "{d}");
    let state = std::fs::read_to_string(svc.dir.join("state.json")).unwrap();
    assert!(state.contains(&a), "still in the state file: {state}");
    std::thread::scope(|s| {
        // The hypervisor connects meanwhile; its handshake waits.
        let guest = s.spawn(|| Guest::connect(&sa, true).read(0, data.len() as u32));
        std::thread::sleep(std::time::Duration::from_secs(2));
        assert!(!guest.is_finished(), "served before the nodes are back");
        for n in 0..3 {
            c.start_node(n);
        }
        assert!(guest.join().unwrap() == data, "served once taken back");
    });
    let l = svc.ctl(serde_json::json!({"id": 3, "op": "list"}));
    assert_eq!(l["ok"]["disks"][0]["taking_back"], false, "{l}");
    svc.stop();
}

/// A take-back of a volume still held under this node's own label is
/// tried again, not dropped (I510). On the pilot, a primary that had just
/// restarted timed the old lease afresh, and the take-over's wait ran out
/// before the lease did. Here another service of the same node keeps the
/// lease alive across the restart, longer than a take-over waits; once it
/// lets go, the volume is taken back and served.
#[test]
fn a_take_back_of_its_own_lease_still_running_is_tried_again() {
    let c = Cluster::all_in_one("vhost-ownlease", 3);
    let a = volume(&c, "16M");
    let attach = |svc: &Service, take: &str| {
        svc.ctl(serde_json::json!({"id": 1, "op": "attach", "args": {
            "volume": a, "serial": "disk-under-test", "take": take, "holder": "node-s"}}))
    };
    let mut svc = Service::start(&c, "vhost-own", &[]);
    let r = attach(&svc, "attach");
    let sa = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    let data = pattern(13, 64 << 10);
    let mut g = Guest::connect(&sa, true);
    g.write(0, &data);
    drop(g);
    svc.pause();
    // The same node's lease, held and renewed by another service.
    let other = Service::start(&c, "vhost-own2", &[]);
    let r = attach(&other, "take_over");
    assert!(r.get("ok").is_some(), "{r}");
    let t = std::time::Instant::now();
    svc.resume();
    assert!(
        t.elapsed().as_secs() >= 25,
        "answered before giving up waiting"
    );
    let l = svc.ctl(serde_json::json!({"id": 1, "op": "list"}));
    let disks = l["ok"]["disks"].as_array().unwrap_or_else(|| panic!("{l}"));
    assert_eq!(disks.len(), 1, "still being taken back: {l}");
    assert_eq!(disks[0]["taking_back"], true, "{l}");
    std::thread::scope(|s| {
        let guest = s.spawn(|| Guest::connect(&sa, true).read(0, data.len() as u32));
        std::thread::sleep(std::time::Duration::from_secs(2));
        assert!(!guest.is_finished(), "served while the other holds it");
        let d = other.ctl(serde_json::json!({"id": 2, "op": "detach", "args": {"volume": a}}));
        assert!(d.get("ok").is_some(), "{d}");
        assert!(guest.join().unwrap() == data, "served once taken back");
    });
    let l = svc.ctl(serde_json::json!({"id": 3, "op": "list"}));
    assert_eq!(l["ok"]["disks"][0]["taking_back"], false, "{l}");
    other.stop();
    svc.stop();
}

/// A detach is refused while a hypervisor is connected (04-decisions.md
/// D256): the guest keeps its disk. Once the hypervisor hangs up, or with
/// `force`, it goes.
#[test]
fn a_detach_leaves_a_connected_disk_alone() {
    let c = Cluster::all_in_one("vhost-busy", 3);
    let (a, b) = (volume(&c, "16M"), volume(&c, "16M"));
    let svc = Service::start(&c, "vhost-busy", &[]);
    let detach = |v: &str, force: bool| {
        svc.ctl(serde_json::json!({"id": 2, "op": "detach", "args": {"volume": v, "force": force}}))
    };
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    let data = pattern(7, 64 << 10);
    let mut g = Guest::connect(&sa, true);
    g.write(0, &data);
    let t = std::time::Instant::now();
    let d = detach(&a, false);
    assert_eq!(d["error"]["code"], "busy", "{d}");
    assert!(t.elapsed().as_millis() >= 1900, "it waited for a hang-up");
    assert!(sa.exists(), "the socket stays");
    assert!(g.read(0, data.len() as u32) == data, "the guest goes on");
    // A hypervisor that hangs up while the detach waits (#265): a VM just
    // stopped, still exiting. Its disk goes without force.
    let d = std::thread::scope(|s| {
        let pending = s.spawn(|| detach(&a, false));
        std::thread::sleep(std::time::Duration::from_millis(200));
        drop(g);
        pending.join().unwrap()
    });
    assert!(d.get("ok").is_some(), "{d}");
    assert!(!sa.exists());
    // Forced: the hypervisor is cut off.
    let sb = PathBuf::from(svc.attach(&b, "attach")["ok"]["socket"].as_str().unwrap());
    let mut g = Guest::connect(&sb, true);
    g.write(0, &data[..4096]);
    let d = detach(&b, true);
    assert!(d.get("ok").is_some(), "{d}");
    assert!(!sb.exists());
    drop(g);
    assert!(svc.listed().is_empty());
    svc.stop();
}

/// The service's peak resident memory since it was last reset, in bytes
/// (`VmHWM`); resetting it to what is resident now (`clear_refs` 5).
fn peak_rss(pid: u32, reset: bool) -> u64 {
    let kb = std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
        .unwrap();
    if reset {
        std::fs::write(format!("/proc/{pid}/clear_refs"), "5").unwrap();
    }
    kb << 10
}

/// I375: a connection's requests hold at most
/// `budget::CONNECTION_BYTES` in buffers at once. 32 reads of 8 MiB in
/// flight together (256 MiB of buffers) all complete, whole, while the
/// service's memory grows by far less than they would hold together.
#[test]
fn a_connections_requests_keep_to_its_memory_budget() {
    let c = Cluster::all_in_one("vhost-budget", 3);
    let id = volume(&c, "16M");
    let svc = Service::start(&c, "vhost-budget", &[]);
    let socket = PathBuf::from(svc.attach(&id, "attach")["ok"]["socket"].as_str().unwrap());
    let mut g = Guest::connect(&socket, true);
    g.wait = std::time::Duration::from_secs(60);
    let len = 8u32 << 20;
    let data = pattern(11, len as usize);
    g.write(0, &data);
    // Warm: one alone, then the peak from here.
    assert!(g.read(0, len) == data);
    peak_rss(svc.pid(), true);
    let before = peak_rss(svc.pid(), false);
    let written = g.read_together(32, 0, len);
    assert_eq!(written, vec![len + 1; 32], "every read completes whole");
    let grew = peak_rss(svc.pid(), false).saturating_sub(before);
    eprintln!("peak grew {} MiB", grew >> 20);
    assert!(
        grew < 192 << 20,
        "peak memory grew {} MiB for 256 MiB of reads in flight",
        grew >> 20
    );
    assert!(g.read(0, len) == data, "and the disk goes on");
    drop(g);
    svc.stop();
}

/// D293: a disk attached with `poll` takes requests its guest makes
/// available without notifying, while busy and just after; one without
/// waits for the notification. The choice is listed and kept across a
/// restart, and an idle polled disk lets its reactor sleep.
#[test]
fn a_polled_disk_takes_requests_its_guest_doesnt_notify() {
    let c = Cluster::all_in_one("vhost-poll", 3);
    let (a, b) = (volume(&c, "16M"), volume(&c, "16M"));
    let mut svc = Service::start(&c, "vhost-poll", &[]);
    let r = svc.ctl(serde_json::json!({"id": 1, "op": "attach", "args": {
        "volume": a, "serial": "polled", "poll": true}}));
    let sa = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    let sb = PathBuf::from(svc.attach(&b, "attach")["ok"]["socket"].as_str().unwrap());
    let polled = |svc: &Service| -> Vec<(String, bool)> {
        let l = svc.ctl(serde_json::json!({"id": 2, "op": "list"}));
        let mut v: Vec<(String, bool)> = l["ok"]["disks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| (d["volume"].as_str().unwrap().to_string(), d["poll"] == true))
            .collect();
        v.sort();
        v
    };
    let mut want = vec![(a.clone(), true), (b.clone(), false)];
    want.sort();
    assert_eq!(polled(&svc), want);
    let data = pattern(9, 4096);
    const READS: u32 = 200;
    for event_idx in [false, true] {
        let mut g = Guest::connect(&sa, event_idx);
        g.write(8192, &data);
        g.kick_after = Some(std::time::Duration::from_millis(20));
        for _ in 0..READS {
            assert!(g.read(8192, 4096) == data, "read back differs");
        }
        // Most are taken without a notification; a busy host may let the
        // window pass now and then.
        assert!(
            g.late_kicks <= READS - 10,
            "event_idx {event_idx}: {} of {READS} needed a notification",
            g.late_kicks
        );
    }
    let mut g = Guest::connect(&sb, true);
    g.write(8192, &data);
    g.kick_after = Some(std::time::Duration::from_millis(5));
    for _ in 0..20 {
        assert!(g.read(8192, 4096) == data);
    }
    assert_eq!(
        g.late_kicks, 20,
        "not polled: each waits for its notification"
    );
    drop(g);
    // Idle, a polled disk's reactor sleeps: well under a core.
    let g = Guest::connect(&sa, true);
    std::thread::sleep(std::time::Duration::from_millis(200));
    let ticks = || {
        let s = std::fs::read_to_string(format!("/proc/{}/stat", svc.pid())).unwrap();
        let f: Vec<u64> = s[s.rfind(')').unwrap() + 2..]
            .split_whitespace()
            .map(|x| x.parse().unwrap_or(0))
            .collect();
        f[11] + f[12]
    };
    let before = ticks();
    std::thread::sleep(std::time::Duration::from_secs(2));
    let used = ticks() - before;
    assert!(used < 50, "{used} ticks in 2 s idle");
    drop(g);
    svc.restart();
    assert_eq!(polled(&svc), want, "kept across a restart");
    svc.stop();
}

/// The host's NUMA nodes with CPUs, and each one's first CPU.
fn nodes() -> Vec<(u32, usize)> {
    let mut out: Vec<(u32, usize)> = std::fs::read_dir("/sys/devices/system/node")
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let e = e.ok()?;
            let n = e.file_name().to_str()?.strip_prefix("node")?.parse().ok()?;
            let list = std::fs::read_to_string(e.path().join("cpulist")).ok()?;
            let first = list.trim().split([',', '-']).next()?.parse().ok()?;
            Some((n, first))
        })
        .collect();
    out.sort();
    out
}

/// D290–D292: a reactor on each CPU of `--cpus`. A disk goes to the
/// reactor of the node its guest's memory is bound to, else to the least
/// loaded, and its lease goes with it (D291): I/O there works, as do a
/// reconnect, `list` and a detach. On a host of one node both reactors
/// are on it and only the least-loaded rule is seen.
#[test]
fn each_disk_runs_on_its_guests_reactor() {
    let c = Cluster::all_in_one("vhost-numa", 3);
    let (a, b) = (volume(&c, "16M"), volume(&c, "16M"));
    let nodes = nodes();
    let (cpus, bind) = match (nodes.first(), nodes.last()) {
        (Some(f), Some(l)) if f.0 != l.0 => (format!("{},{}", f.1, l.1), Some(l.0)),
        _ => ("0,1".to_string(), None),
    };
    let svc = Service::start(&c, "vhost-numa", &["--cpus", &cpus]);
    let list = || {
        let r = svc.ctl(serde_json::json!({"id": 1, "op": "list"}));
        r["ok"]["disks"].as_array().unwrap().clone()
    };
    let reactor = |v: &str| {
        let l = list();
        let d = l.iter().find(|d| d["volume"] == v).unwrap();
        assert_eq!(d["lost"], false, "{d}");
        d["reactor"].as_u64().unwrap()
    };
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    let sb = PathBuf::from(svc.attach(&b, "attach")["ok"]["socket"].as_str().unwrap());
    // Before a hypervisor connects, on the first reactor.
    assert_eq!(reactor(&a), 0);
    let data = pattern(3, 64 << 10);
    let mut ga = Guest::connect_bound(&sa, true, bind);
    ga.write(0, &data);
    let ra = reactor(&a);
    assert_eq!(
        ra, 1,
        "bound to the second reactor's node, or the least loaded of none"
    );
    if let Some(n) = bind {
        let l = list();
        let d = l.iter().find(|d| d["volume"] == a.as_str()).unwrap();
        assert_eq!(d["node"], n, "{d}");
    }
    // Unbound: the least loaded.
    let mut gb = Guest::connect(&sb, true);
    gb.write(0, &data);
    assert_eq!(reactor(&b), 0);
    assert!(ga.read(0, data.len() as u32) == data);
    assert!(gb.read(0, data.len() as u32) == data);
    // A hypervisor reconnecting: the lease went with the disk, which takes
    // what was written.
    drop(ga);
    let mut ga = Guest::connect_bound(&sa, true, bind);
    assert!(ga.read(0, data.len() as u32) == data, "after a reconnect");
    ga.write(64 << 10, &data);
    assert_eq!(reactor(&a), 1);
    drop(ga);
    drop(gb);
    for v in [&a, &b] {
        let d = svc.ctl(serde_json::json!({"id": 2, "op": "detach", "args": {"volume": v}}));
        assert!(d.get("ok").is_some(), "{d}");
    }
    assert!(svc.listed().is_empty());
    // Detached from the reactor that held it: attached again from scratch.
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    let mut ga = Guest::connect(&sa, true);
    assert!(ga.read(64 << 10, data.len() as u32) == data);
    drop(ga);
    svc.stop();
}

/// Pins this thread to `cpu`.
fn pin(cpu: usize) {
    // SAFETY: cpu_set_t is plain data; CPU_SET writes within it.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        assert_eq!(
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set),
            0
        );
    }
}

/// D292's second half: a guest whose memory isn't bound starts on the
/// least-loaded reactor; once the pages its requests use show its memory
/// is on another node, its disk moves to that node's reactor, requests in
/// flight finished first, and goes on there. Needs two NUMA nodes.
#[test]
fn an_unbound_guests_disk_follows_its_pages() {
    let nodes = nodes();
    let (Some(first), Some(last)) = (nodes.first(), nodes.last()) else {
        return;
    };
    if first.0 == last.0 {
        eprintln!("one NUMA node: nothing to move between");
        return;
    }
    let c = Cluster::all_in_one("vhost-pages", 3);
    let a = volume(&c, "16M");
    // Reactor 0 on the last node, 1 on the first: an unbound guest
    // starts on 1, the least loaded that isn't the control socket's.
    let cpus = format!("{},{}", last.1, first.1);
    let svc = Service::start(&c, "vhost-pages", &["--cpus", &cpus]);
    let reactor = || {
        let r = svc.ctl(serde_json::json!({"id": 1, "op": "list"}));
        let d = r["ok"]["disks"][0].clone();
        assert_eq!(d["lost"], false, "{d}");
        (d["reactor"].as_u64().unwrap(), d["node"].as_u64())
    };
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    // The guest's memory first touched on the last node.
    pin(last.1);
    let mut g = Guest::connect_touched(&sa, true);
    let data = pattern(9, 256 << 10);
    g.write(0, &data);
    assert_eq!(reactor().0, 1, "unbound: the least loaded, not the first");
    let t = std::time::Instant::now();
    let mut i = 0u64;
    while reactor().0 != 0 {
        assert!(
            t.elapsed() < std::time::Duration::from_secs(20),
            "never moved"
        );
        i += 1;
        g.write((i % 32) * (256 << 10), &data);
    }
    assert_eq!(reactor().1, Some(last.0 as u64));
    // It goes on there, with what was written before and while it moved.
    for k in 0..=i.min(31) {
        assert!(
            g.read(k * (256 << 10), data.len() as u32) == data,
            "block {k}"
        );
    }
    g.write(0, &data[..4096]);
    std::thread::sleep(std::time::Duration::from_millis(2500));
    assert_eq!(reactor().0, 0, "placed by its pages once");
    drop(g);
    let d = svc.ctl(serde_json::json!({"id": 2, "op": "detach", "args": {"volume": a}}));
    assert!(d.get("ok").is_some(), "{d}");
    svc.stop();
}

/// #531: a move whose requests in flight outlast the park's wait (5 s)
/// leaves the disk where it is and starts its ring again, without running
/// those requests a second time from the in-flight buffer: each is
/// answered once. A second answer is a used entry for a head the guest no
/// longer has out, which Linux reports as "id N is not a head" and stops
/// the disk for. Needs two NUMA nodes.
#[test]
fn a_move_that_waits_too_long_answers_each_request_once() {
    let nodes = nodes();
    let (Some(first), Some(last)) = (nodes.first(), nodes.last()) else {
        return;
    };
    if first.0 == last.0 {
        eprintln!("one NUMA node: nothing to move between");
        return;
    }
    let mut c = Cluster::all_in_one("vhost-park", 3);
    let a = volume(&c, "16M");
    let cpus = format!("{},{}", last.1, first.1);
    let svc = Service::start(&c, "vhost-park", &["--cpus", &cpus, "--hold-outage", "120"]);
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    // Its memory on the last node, its disk on the first node's reactor.
    pin(last.1);
    let mut g = Guest::connect_touched(&sa, true);
    assert!(
        g.inflight.is_some(),
        "the service offers in-flight tracking"
    );
    g.wait = std::time::Duration::from_secs(60);
    let reactor = || {
        let r = svc.ctl(serde_json::json!({"id": 1, "op": "list"}));
        r["ok"]["disks"][0]["reactor"].as_u64().unwrap()
    };
    assert_eq!(reactor(), 1, "unbound: the least loaded");
    // Its first requests, writes, are held while the storage nodes are
    // away, as they restart in a roll. Their pages (64, past the 32 a
    // move needs to see, D292), read as each was taken, ask for a move,
    // which waits for them past its 5 s and gives up.
    let data: Vec<Vec<u8>> = (0..4).map(|k| pattern(10 + k, 64 << 10)).collect();
    let writes: Vec<(u64, &[u8])> = data
        .iter()
        .enumerate()
        .map(|(k, d)| ((k as u64) << 16, &d[..]))
        .collect();
    for n in 0..3 {
        c.kill_node(n);
    }
    let statuses = std::thread::scope(|s| {
        let w = s.spawn(|| g.write_together(&writes));
        std::thread::sleep(std::time::Duration::from_secs(9));
        for n in 0..3 {
            c.start_node(n);
        }
        w.join().unwrap()
    });
    assert_eq!(statuses, vec![S_OK; 4]);
    std::thread::sleep(std::time::Duration::from_secs(2));
    assert_eq!(g.used_idx(), g.avail_idx(), "each write answered once");
    assert_eq!(reactor(), 1, "the move gave up");
    for (k, d) in data.iter().enumerate() {
        assert!(g.read((k as u64) << 16, d.len() as u32) == *d, "write {k}");
    }
    // The ring goes on.
    g.write(0, &pattern(4, 4096));
    assert!(g.read(0, 4096) == pattern(4, 4096));
    drop(g);
    svc.stop();
}

/// D183: a write refused for space (a device past full, D27) is held and
/// tried again every second; space freed in time lets it finish, and past
/// `--hold-full` the guest sees `IOERR`. An overwrite of written blocks
/// isn't refused, so isn't held.
#[test]
fn a_write_refused_for_space_is_held() {
    let c = Cluster::all_in_one("vhostfull", 3);
    // Exits 1 while health is an error, as it is once full.
    let used = || -> f64 {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        let n = |d: &serde_json::Value, f: &str| {
            d[f].as_str()
                .and_then(|t| t.parse::<f64>().ok())
                .or(d[f].as_f64())
        };
        v["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|n| n["devices"].as_array().unwrap().clone())
            .filter_map(|d| Some(100.0 * (1.0 - n(&d, "free_bytes")? / n(&d, "total_bytes")?)))
            .fold(0.0, f64::max)
    };
    let held = volume(&c, "1G");
    let refused = volume(&c, "1G");
    let chunk = 32u64 << 20;
    let src = c.scratch.path("chunk.raw");
    std::fs::write(&src, pattern(3, chunk as usize)).unwrap();
    let write = |id: &str, at: u64| {
        c.ctl(&[
            "write-volume",
            "--id",
            id,
            "--file",
            src.to_str().unwrap(),
            "--offset",
            &(at * chunk).to_string(),
            "--map",
            &c.map,
        ])
    };
    // Past 52 % on every device (each holds a copy of everything).
    let mut next = 0;
    while used() < 52.0 {
        let had = used();
        for _ in 0..4 {
            write(&held, next).ok();
            next += 1;
        }
        assert!(next * chunk < 1 << 30, "the volume filled first");
        hyperstor_test::wait_for("a space report", 15, || (used() > had).then_some(()));
    }
    let full = |pct: &str| {
        c.ctl(&[
            "full-ratios",
            "--nearfull",
            "50",
            "--backfillfull",
            "50.5",
            "--full",
            pct,
        ])
        .ok();
    };
    // Each probe a chunk never written: one written before the devices
    // had the ratio would let the next through as an overwrite.
    let probe = std::cell::Cell::new(0);
    let refuses = || {
        probe.set(probe.get() + 1);
        write(&refused, probe.get()).code != 0
    };
    full("51");
    hyperstor_test::wait_for("new blocks refused", 20, || refuses().then_some(()));

    // Held for 30 s: space freed after 3 s lets the write finish.
    let a = Service::start(&c, "full-a", &["--hold-full", "30"]);
    let r = a.attach(&held, "attach");
    let mut g = Guest::connect(&PathBuf::from(r["ok"]["socket"].as_str().unwrap()), false);
    g.wait = std::time::Duration::from_secs(40);
    let t = std::time::Instant::now();
    g.write(0, &pattern(4, 8192));
    assert!(
        t.elapsed() < std::time::Duration::from_secs(1),
        "an overwrite isn't held"
    );
    let fresh = 1000 << 20;
    let data = pattern(5, 64 << 10);
    let (status, t) = std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(std::time::Duration::from_secs(3));
            full("95");
        });
        let t = std::time::Instant::now();
        let (status, _, _) = g.request(T_OUT, fresh / 512, &data, 0);
        (status, t.elapsed())
    });
    assert_eq!(status, S_OK, "held until space was freed");
    assert!(t >= std::time::Duration::from_secs(3), "held {t:?}");
    assert!(g.read(fresh, data.len() as u32) == data);

    // Held for 2 s, then an I/O error.
    full("51");
    hyperstor_test::wait_for("new blocks refused again", 20, || refuses().then_some(()));
    let b = Service::start(&c, "full-b", &["--hold-full", "2"]);
    let r = b.attach(&refused, "attach");
    let mut g = Guest::connect(&PathBuf::from(r["ok"]["socket"].as_str().unwrap()), false);
    let t = std::time::Instant::now();
    let (status, _, _) = g.request(T_OUT, fresh / 512, &data, 0);
    assert_eq!(status, S_IOERR, "past the hold");
    assert!(
        t.elapsed() >= std::time::Duration::from_secs(2),
        "{:?}",
        t.elapsed()
    );
    // A bad value is refused at start.
    let o = std::process::Command::new(hyperstor_test::bin_dir().join("hyperstor-vhost"))
        .args(["serve", "--meta", &c.map, "--hold-full", "3601"])
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    drop(g);
    a.stop();
    b.stop();
}

/// D354: while the cluster can't serve a request (every storage node down,
/// the map service stopped), the service holds the guest's reads and
/// writes and tries them again every second; once the cluster is back
/// they finish, and the guest saw no error. Past `--hold-outage` the guest
/// sees `IOERR`.
#[test]
fn requests_are_held_through_an_outage() {
    let mut c = Cluster::all_in_one("vhostout", 3);
    let id = volume(&c, "256M");
    let metrics = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap()
        .to_string();
    let svc = Service::start(
        &c,
        "out-a",
        &["--hold-outage", "120", "--metrics", &metrics],
    );
    // A metric's value for the volume's outages (#809).
    let metric = |name: &str| -> f64 {
        let m = hyperstor_test::scrape(&metrics);
        let line = format!("{name}{{volume=\"{id}\",kind=\"outage\"}} ");
        m.lines()
            .find_map(|l| l.strip_prefix(&line))
            .unwrap_or_else(|| panic!("{name}: {m}"))
            .parse()
            .unwrap()
    };
    let r = svc.attach(&id, "attach");
    let mut g = Guest::connect(&PathBuf::from(r["ok"]["socket"].as_str().unwrap()), false);
    g.wait = std::time::Duration::from_secs(150);
    g.write(0, &pattern(1, 8192));
    assert!(g.read(0, 8192) == pattern(1, 8192));

    // The whole cluster goes away.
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
    outage(&mut c);
    let data = pattern(2, 64 << 10);
    let down = std::time::Duration::from_secs(5);
    let listed = |svc: &Service| {
        let l = svc.ctl(serde_json::json!({"id": 9, "op": "list"}));
        l["ok"]["disks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["volume"] == id.as_str())
            .unwrap()
            .clone()
    };
    let (status, t) = std::thread::scope(|s| {
        let w = s.spawn(|| {
            let t = std::time::Instant::now();
            let (status, _, _) = g.request(T_OUT, (4 << 20) / 512, &data, 0);
            (status, t.elapsed())
        });
        std::thread::sleep(down);
        // The hold shows in `ctl list`, with what it waits on (#419).
        let d = listed(&svc);
        assert_eq!(d["held"], 1, "{d}");
        assert_eq!(d["held_for"], "outage", "{d}");
        assert!(d["held_secs"].as_u64().unwrap() >= 2, "{d}");
        assert!(!d["held_cause"].as_str().unwrap().is_empty(), "{d}");
        assert_eq!(metric("hyperstor_vhost_held_requests"), 1.0);
        assert!(metric("hyperstor_vhost_held_seconds") >= 2.0);
        back(&mut c);
        w.join().unwrap()
    });
    assert_eq!(status, S_OK, "held until the cluster was back");
    assert!(t >= down, "held {t:?}");
    let d = listed(&svc);
    assert_eq!(d["held"], 0, "{d}");
    assert!(d["held_for"].is_null() && d["held_cause"].is_null(), "{d}");
    // Over, and still seen to have been.
    assert_eq!(metric("hyperstor_vhost_held_requests"), 0.0);
    assert_eq!(metric("hyperstor_vhost_held_seconds"), 0.0);
    assert!(metric("hyperstor_vhost_holds_total") >= 1.0);
    assert!(metric("hyperstor_vhost_held_seconds_total") >= 2.0);
    // A read waits the same way.
    outage(&mut c);
    let (got, t) = std::thread::scope(|s| {
        let r = s.spawn(|| {
            let t = std::time::Instant::now();
            (g.read(4 << 20, data.len() as u32), t.elapsed())
        });
        std::thread::sleep(down);
        back(&mut c);
        r.join().unwrap()
    });
    assert!(
        got == data,
        "the held write landed, and the held read saw it"
    );
    assert!(t >= down, "held {t:?}");
    assert!(g.read(0, 8192) == pattern(1, 8192));

    // Held for 2 s, then an I/O error.
    let short = Service::start(&c, "out-b", &["--hold-outage", "2"]);
    let other = volume(&c, "256M");
    let r = short.attach(&other, "attach");
    let mut g2 = Guest::connect(&PathBuf::from(r["ok"]["socket"].as_str().unwrap()), false);
    g2.wait = std::time::Duration::from_secs(60);
    g2.write(0, &pattern(3, 8192));
    outage(&mut c);
    let t = std::time::Instant::now();
    let (status, _, _) = g2.request(T_OUT, 0, &pattern(4, 8192), 0);
    assert_eq!(status, S_IOERR, "past the hold");
    assert!(
        t.elapsed() >= std::time::Duration::from_secs(2),
        "{:?}",
        t.elapsed()
    );
    back(&mut c);
    // A bad value is refused at start.
    let o = std::process::Command::new(hyperstor_test::bin_dir().join("hyperstor-vhost"))
        .args(["serve", "--meta", &c.map, "--hold-outage", "86401"])
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    drop((g, g2));
    svc.stop();
    short.stop();
}

/// A host bound to a realm (D251, D259) attaches only volumes of its
/// realm's tenants, on the name it gives (`--host`, D261); unbound, or
/// bound to "default" too, it attaches the others. A realm with a host
/// bound to it isn't deleted.
#[test]
fn a_host_bound_to_a_realm_attaches_only_its_volumes() {
    let c = Cluster::all_in_one("vhostrealm", 3);
    c.ctl(&["realm", "create", "--name", "acme"]).ok();
    c.ctl(&["realm", "tenant", "--tenant", "2", "--realm", "acme"])
        .ok();
    let vol = |name: &str, tenant: &str| {
        let mut args = vec!["create-volume", "--size", "16M", "--name", name];
        if !tenant.is_empty() {
            args.extend(["--tenant", tenant]);
        }
        let made = c.ctl(&args).ok();
        made.out.split_whitespace().nth(1).unwrap().to_string()
    };
    let (acmes, plain, before, other) = (
        vol("acmes", "2"),
        vol("plain", ""),
        vol("before", ""),
        vol("other", "3"),
    );
    let svc = Service::start(&c, "vhost-realm", &["--host", "hv-acme"]);
    // Unbound: any realm's.
    let r = svc.attach(&before, "attach");
    assert!(r.get("ok").is_some(), "{r}");
    let bound = c
        .ctl(&["realm", "host", "--host", "hv-acme", "--realm", "acme"])
        .ok();
    assert!(bound.has("only volumes of realm(s) acme"), "{}", bound.out);
    let list = c.ctl(&["realm", "list"]).ok();
    let row = list.out.lines().find(|l| l.starts_with("acme"));
    assert!(row.unwrap_or_default().contains("hv-acme"), "{}", list.out);
    // Bound to acme: acme's, and not default's.
    let r = svc.attach(&plain, "attach");
    assert!(r.to_string().contains("isn't bound to realm 0"), "{r}");
    let r = svc.attach(&acmes, "attach");
    assert!(r.get("ok").is_some(), "{r}");
    // ...until bound to default too.
    c.ctl(&[
        "realm",
        "host",
        "--host",
        "hv-acme",
        "--realm",
        "acme,default",
    ])
    .ok();
    let r = svc.attach(&other, "attach");
    assert!(r.get("ok").is_some(), "{r}");
    let r = c.ctl(&["realm", "delete", "--name", "acme"]).expect(1);
    assert!(r.has("1 host(s)"), "{}", r.out);
    c.ctl(&["realm", "host", "--host", "hv-acme", "--realm", "any"])
        .ok();
    let r = svc.attach(&plain, "attach");
    assert!(r.get("ok").is_some(), "{r}");
    c.ctl(&["realm", "host", "--host", "bad host", "--realm", "acme"])
        .expect(1);
    svc.stop();
}

/// A ring turned off with requests in flight (`SET_VRING_ENABLE`, how
/// Cloud Hypervisor pauses a disk) answers only once they are done (#826):
/// a migration's target has no record of them.
#[test]
fn a_ring_turned_off_finishes_its_requests() {
    let c = Cluster::all_in_one("vhost-off", 3);
    let id = volume(&c, "64M");
    let svc = Service::start(&c, "vhost-off", &[]);
    let r = svc.attach(&id, "attach");
    let socket = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    let mut g = Guest::connect(&socket, true);
    g.write(0, &pattern(7, 64 << 10));
    g.post_reads(16, 0, 1 << 20);
    g.wait_taken();
    g.disable_ring();
    assert_eq!(
        g.used_idx(),
        g.avail_idx(),
        "every request taken completed before the ring was off"
    );
}

/// A migration's target whose hypervisor gives it the available index as
/// its base, as Cloud Hypervisor does, still serves the requests the
/// source never took (#826), each once.
#[test]
fn a_migrations_target_serves_requests_its_base_passes_over() {
    let c = Cluster::all_in_one("vhost-base", 3);
    let v = volume(&c, "16M");
    let src = Service::start(&c, "base-src", &[]);
    let dst = Service::start(&c, "base-dst", &[]);
    let ctl = |s: &Service, op: &str, args: serde_json::Value| {
        let r = s.ctl(serde_json::json!({"id": 9, "op": op, "args": args}));
        assert!(r.get("ok").is_some(), "{op}: {r}");
        r["ok"].clone()
    };
    let at = ctl(
        &src,
        "attach",
        serde_json::json!({"volume": v, "holder": "n1"}),
    );
    let mut gs = Guest::connect(Path::new(at["socket"].as_str().unwrap()), true);
    let data = pattern(3, 64 << 10);
    gs.write(0, &data);
    let d = ctl(&src, "delegate", serde_json::json!({"volume": v}));
    let at = ctl(
        &dst,
        "attach",
        serde_json::json!({"volume": v, "delegate": d["delegate"], "holder": "n2"}),
    );
    // Made available once the source's ring is off: no one has taken them.
    gs.disable_ring();
    gs.post_reads(5, 0, 64 << 10);
    assert_eq!(gs.avail_idx().wrapping_sub(gs.used_idx()), 5);
    let mut gt = Guest::connect_migrated(Path::new(at["socket"].as_str().unwrap()), &gs);
    drop(gs);
    ctl(&dst, "promote", serde_json::json!({"volume": v}));
    gt.wait = std::time::Duration::from_secs(10);
    assert_eq!(gt.wait_reads(5), vec![(64 << 10) + 1; 5]);
    assert_eq!(gt.used_idx(), gt.avail_idx(), "answered once each");
    assert!(gt.read(0, 64 << 10) == data, "and it goes on");
    drop(gt);
    ctl(&src, "detach", serde_json::json!({"volume": v}));
}

/// A guest migrating live (D349): once the hypervisor turns logging on,
/// the pages each request writes (read data, the status byte, the used
/// ring) are marked in its dirty-page log, and nothing before; and a ring
/// stopped by `GET_VRING_BASE` with requests in flight answers only once
/// they are done, their data and completions on the used ring and logged.
#[test]
fn a_migrating_guests_writes_are_logged_and_a_stop_finishes_its_requests() {
    let c = Cluster::all_in_one("vhostlog", 3);
    let id = volume(&c, "64M");
    let svc = Service::start(&c, "vhost-log", &[]);
    let r = svc.attach(&id, "attach");
    let socket = PathBuf::from(r["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{r}")));
    // EVENT_IDX, so the device's avail_event shows what it has taken.
    let mut g = Guest::connect(&socket, true);
    let data = pattern(7, 64 << 10);
    g.write(0, &data);
    let log = g.start_log();
    assert!(
        Guest::dirty_pages(&log).is_empty(),
        "nothing before logging"
    );
    let (_, buf, status, used) = Guest::layout();
    let used_pages: Vec<u64> = Guest::pages(used, 4 + 8 * 64 + 2).collect();
    let want = |more: &[u64]| {
        let mut w: Vec<u64> = Guest::pages(status, 1).chain(used_pages.clone()).collect();
        w.extend_from_slice(more);
        w.sort_unstable();
        w.dedup();
        w
    };
    // A write: the device writes only its status and the used ring.
    g.write(1 << 20, &data);
    assert_eq!(Guest::dirty_pages(&log), want(&[]));
    // A read: its data's pages too.
    Guest::clear_log(&log);
    assert!(g.read(0, data.len() as u32) == data);
    let read: Vec<u64> = Guest::pages(buf, data.len() as u64).collect();
    assert_eq!(Guest::dirty_pages(&log), want(&read));
    // Reads in flight when the ring stops: the stop answers once each is
    // on the used ring, with the next available index after them all.
    Guest::clear_log(&log);
    g.post_reads(16, 0, 1 << 20);
    // Requests made available but not yet taken are the target's to serve
    // from the base the stop answers: the stop is sent once the device
    // has taken them, as the kick only wakes its ring later (#404).
    g.wait_taken();
    let base = g.stop_ring();
    assert_eq!(base, 19, "the ring's next available request");
    assert_eq!(
        g.used_idx(),
        19,
        "every request taken completed before the stop"
    );
    let mut read: Vec<u64> = Guest::pages(buf, (1 << 20) + 1).collect();
    read.extend(used_pages.iter());
    read.sort_unstable();
    read.dedup();
    assert_eq!(Guest::dirty_pages(&log), read);
    drop(g);
    svc.stop();
}

/// A live migration's handover, as glidex drives it (D350–D352): the
/// source hands out a delegate, the target attaches it standing by and
/// serves the receiving hypervisor, and `promote` at the switch makes the
/// target the holder; the source's detach then leaves it alone, and its
/// restart takes the volume back as any holder's. A cancelled migration:
/// the target detaches and the source fences its delegate.
#[test]
fn a_disk_is_handed_to_a_migrations_target() {
    let c = Cluster::all_in_one("vhost-migrate", 3);
    let (v, w) = (volume(&c, "16M"), volume(&c, "16M"));
    let src = Service::start(&c, "mig-src", &[]);
    let mut dst = Service::start(&c, "mig-dst", &["--hold-standby", "5"]);
    let ctl = |s: &Service, op: &str, args: serde_json::Value| {
        s.ctl(serde_json::json!({"id": 9, "op": op, "args": args}))
    };
    let hello = ctl(&src, "hello", serde_json::json!({}));
    assert_eq!(hello["ok"]["protocol"], 6, "{hello}");
    assert_eq!(
        hello["ok"]["features"],
        serde_json::json!(["live_migration", "standby_hold", "virtio_fs", "fs_ids"]),
        "{hello}"
    );
    let attached = ctl(
        &src,
        "attach",
        serde_json::json!({"volume": v, "holder": "n1"}),
    );
    let ss = PathBuf::from(attached["ok"]["socket"].as_str().unwrap());
    let a = pattern(1, 64 << 10);
    let mut gs = Guest::connect(&ss, true);
    gs.write(0, &a);
    // The copy: the target stands by with a delegate the source handed out.
    let d = ctl(&src, "delegate", serde_json::json!({"volume": v}));
    let id = d["ok"]["delegate"]
        .as_str()
        .expect("a delegate")
        .to_string();
    let t = ctl(
        &dst,
        "attach",
        serde_json::json!({"volume": v, "delegate": id, "holder": "n2", "serial": "disk-under-test"}),
    );
    let ts = PathBuf::from(t["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{t}")));
    let role =
        |s: &Service| ctl(s, "list", serde_json::json!({}))["ok"]["disks"][0]["role"].clone();
    assert_eq!(
        (role(&src), role(&dst)),
        ("holder".into(), "delegate".into())
    );
    // Asked again (glidex retrying), the same answer.
    let again = ctl(
        &dst,
        "attach",
        serde_json::json!({"volume": v, "delegate": id, "holder": "n2"}),
    );
    assert_eq!(again["ok"]["socket"], t["ok"]["socket"], "{again}");
    // A delegate of a volume that isn't held here can't be had.
    let none = ctl(&dst, "delegate", serde_json::json!({"volume": v}));
    assert_eq!(none["error"]["code"], "invalid", "{none}");
    let mut gt = Guest::connect(&ts, true);
    assert!(gt.read(0, a.len() as u32) == a);
    // The switch: the source's hypervisor stops, and the target's resumes
    // the guest before glidex promotes it (#437): its write is held until
    // the promotion (D381), then runs.
    drop(gs);
    gt.wait = std::time::Duration::from_secs(30);
    let b = pattern(2, 64 << 10);
    let early = std::time::Duration::from_secs(1);
    // Timed from before the writer starts, as the promotion is: a writer
    // thread started late on a busy runner would otherwise measure a write
    // held until the promotion as under `early`.
    let t0 = std::time::Instant::now();
    let (status, t, p) = std::thread::scope(|s| {
        let w = s.spawn(|| {
            let (status, _, _) = gt.request(T_OUT, 0, &b, 0);
            (status, t0.elapsed())
        });
        std::thread::sleep(early);
        let p = ctl(&dst, "promote", serde_json::json!({"volume": v}));
        let (status, t) = w.join().unwrap();
        (status, t, p)
    });
    assert_eq!(p["ok"]["fencing"].as_array().map(Vec::len), Some(1), "{p}");
    assert_eq!(status, S_OK, "held until the promotion");
    assert!(t >= early, "held {t:?}");
    assert_eq!(role(&dst), "holder");
    assert!(gt.read(0, b.len() as u32) == b);
    let gone = ctl(&src, "detach", serde_json::json!({"volume": v}));
    assert!(gone.get("ok").is_some(), "{gone}");
    let cc = pattern(3, 64 << 10);
    gt.write(4096, &cc);
    assert!(gt.read(4096, cc.len() as u32) == cc);
    // Promoted, it is the target's like any holder's: a restart keeps it.
    drop(gt);
    dst.restart();
    assert_eq!(dst.listed(), vec![v.clone()]);
    // A cancelled migration: the target lets go, the source fences it,
    // and the source's guest goes on.
    let sw = PathBuf::from(
        ctl(
            &src,
            "attach",
            serde_json::json!({"volume": w, "holder": "n1"}),
        )["ok"]["socket"]
            .as_str()
            .unwrap(),
    );
    let mut gw = Guest::connect(&sw, true);
    gw.write(0, &a);
    let d = ctl(&src, "delegate", serde_json::json!({"volume": w}));
    let id = d["ok"]["delegate"].as_str().unwrap().to_string();
    let t = ctl(
        &dst,
        "attach",
        serde_json::json!({"volume": w, "delegate": id, "holder": "n2"}),
    );
    assert!(t.get("ok").is_some(), "{t}");
    // Never promoted: past `--hold-standby` the guest's write fails, and
    // nothing of it reaches the volume.
    let mut gd = Guest::connect(&PathBuf::from(t["ok"]["socket"].as_str().unwrap()), true);
    gd.wait = std::time::Duration::from_secs(30);
    let t0 = std::time::Instant::now();
    let (status, _, _) = gd.request(T_OUT, 0, &pattern(4, 8192), 0);
    assert_eq!(status, S_IOERR, "past the hold");
    assert!(
        t0.elapsed() >= std::time::Duration::from_secs(5),
        "{:?}",
        t0.elapsed()
    );
    assert!(gw.read(0, a.len() as u32) == a);
    drop(gd);
    let off = ctl(
        &dst,
        "detach",
        serde_json::json!({"volume": w, "force": true}),
    );
    assert!(off.get("ok").is_some(), "{off}");
    let u = ctl(
        &src,
        "undelegate",
        serde_json::json!({"volume": w, "delegate": id}),
    );
    assert!(u.get("ok").is_some(), "{u}");
    let late = ctl(
        &dst,
        "attach",
        serde_json::json!({"volume": w, "delegate": id, "holder": "n2"}),
    );
    assert!(
        late.get("error").is_some(),
        "a fenced delegate attaches no more: {late}"
    );
    gw.write(0, &b);
    assert!(gw.read(0, b.len() as u32) == b);
    drop(gw);
    // A hold past an hour is refused at start.
    let o = std::process::Command::new(hyperstor_test::bin_dir().join("hyperstor-vhost"))
        .args(["serve", "--meta", &c.map, "--hold-standby", "3601"])
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    src.stop();
    dst.stop();
}

/// I497: a ring whose available index jumps more than a ring ahead of the
/// device (the pilot's, after a restart) is stopped, instead of holding
/// its reactor in `drain` forever: another disk on the same reactor keeps
/// serving, and `list` answers.
/// A migration's target takes requests the guest made available before
/// the switch, though no kick ever reaches it (#738). Its hypervisor
/// sets the ring up while the guest's memory is copied, so the ring's
/// first look finds nothing. The guest's last requests arrive with its
/// last memory, and their notification went to the source; with
/// `EVENT_IDX` the guest doesn't notify again. The promotion has the
/// target look at its rings once.
#[test]
fn a_migrations_target_takes_requests_made_before_the_switch() {
    let c = Cluster::all_in_one("vhost-switch", 3);
    let v = volume(&c, "16M");
    let src = Service::start(&c, "switch-src", &[]);
    let dst = Service::start(&c, "switch-dst", &[]);
    let ctl = |s: &Service, op: &str, args: serde_json::Value| {
        s.ctl(serde_json::json!({"id": 9, "op": op, "args": args}))
    };
    let attached = ctl(
        &src,
        "attach",
        serde_json::json!({"volume": v, "holder": "n1"}),
    );
    let ss = PathBuf::from(attached["ok"]["socket"].as_str().unwrap());
    let mut gs = Guest::connect(&ss, true);
    let a = pattern(1, 64 << 10);
    gs.write(0, &a);
    let d = ctl(&src, "delegate", serde_json::json!({"volume": v}));
    let id = d["ok"]["delegate"]
        .as_str()
        .expect("a delegate")
        .to_string();
    let t = ctl(
        &dst,
        "attach",
        serde_json::json!({"volume": v, "delegate": id, "holder": "n2"}),
    );
    let ts = PathBuf::from(t["ok"]["socket"].as_str().unwrap_or_else(|| panic!("{t}")));
    // The copy: the target's ring is set up, and finds nothing to take.
    let mut gt = Guest::connect_migrated(&ts, &gs);
    // The switch: the source stops its ring and hangs up.
    gs.stop_ring();
    drop(gs);
    // The guest's write, made available with no kick to the target.
    gt.kick_after = Some(std::time::Duration::from_secs(10));
    gt.wait = std::time::Duration::from_secs(30);
    let b = pattern(2, 64 << 10);
    let (status, p) = std::thread::scope(|s| {
        let w = s.spawn(|| gt.request(T_OUT, 0, &b, 0).0);
        std::thread::sleep(std::time::Duration::from_secs(1));
        let p = ctl(&dst, "promote", serde_json::json!({"volume": v}));
        (w.join().unwrap(), p)
    });
    assert!(p.get("ok").is_some(), "{p}");
    assert_eq!(status, S_OK);
    assert_eq!(gt.late_kicks, 0, "taken without a kick");
    gt.kick_after = None;
    assert!(gt.read(0, b.len() as u32) == b);
    drop(gt);
    ctl(&src, "detach", serde_json::json!({"volume": v}));
}

#[test]
fn a_ring_out_of_step_stops_without_holding_its_reactor() {
    let c = Cluster::all_in_one("vhost-step", 3);
    let (a, b) = (volume(&c, "16M"), volume(&c, "16M"));
    // One reactor: both disks on it.
    let svc = Service::start(&c, "vhost-step", &["--cpus", "0"]);
    let sa = PathBuf::from(svc.attach(&a, "attach")["ok"]["socket"].as_str().unwrap());
    let sb = PathBuf::from(svc.attach(&b, "attach")["ok"]["socket"].as_str().unwrap());
    let mut ga = Guest::connect(&sa, true);
    let mut gb = Guest::connect(&sb, true);
    let data = pattern(7, 8192);
    ga.write(0, &data);
    gb.write(0, &data);
    ga.jump_avail(Guest::queue_size() + 5);
    std::thread::sleep(std::time::Duration::from_millis(300));
    // `list` answers, from another thread so that a hang fails the test.
    let dir = svc.dir.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::{BufRead, Write};
        let mut s = std::os::unix::net::UnixStream::connect(dir.join("control.sock")).unwrap();
        writeln!(s, "{}", serde_json::json!({"id": 1, "op": "list"})).unwrap();
        let mut line = String::new();
        std::io::BufReader::new(s).read_line(&mut line).unwrap();
        let _ = tx.send(line);
    });
    let line = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("list answers while a ring is out of step");
    let l: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(l["ok"]["disks"].as_array().unwrap().len(), 2, "{l}");
    // The other disk, on the same reactor, still serves.
    gb.wait = std::time::Duration::from_secs(10);
    assert!(gb.read(0, 8192) == data, "the other disk reads back");
    let more = pattern(8, 4096);
    gb.write(8192, &more);
    assert!(gb.read(8192, 4096) == more);
}
