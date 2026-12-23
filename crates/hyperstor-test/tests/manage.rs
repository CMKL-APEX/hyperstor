//! Managing a running cluster with `hsctl` (19-administration.md
//! §23.6): status and tables, I/O on every pool, taking devices out and
//! in, and a node failing and coming back.

use hyperstor_test::*;

#[test]
fn status_and_tables() {
    let c = Cluster::all_in_one("status", 3);
    // A node whose device opens slowly on a shared runner disk is down
    // for a moment at the start (I284, I307): health ok first, read from
    // the answer that saw it, since a node first heard just after may
    // still be marked down and up again, and every PG backfill (#723).
    let s = c.ctl(&["status", "--wait", "60", "--json"]).ok();
    assert!(s.has("\"health\":\"HEALTH_OK\""), "{}", s.out);
    assert!(
        s.has(&format!("\"cluster_id\":\"{}\"", c.cluster_id)),
        "{}",
        s.out
    );
    assert_eq!(s.out.matches("\"up\":true").count(), 3, "{}", s.out);
    assert_eq!(
        s.out.matches("\"last_heard_ms\"").count(),
        3,
        "every node heard from: {}",
        s.out
    );
    // Every device reports its space within a period (D156): then every
    // device and every pool has it.
    // Status exits 1 while health warns (#723): these read fields only.
    wait_for("every pool's space", 10, || {
        let s = c.ctl(&["status", "--json"]);
        assert!(s.code == 0 || s.code == 1, "{}", s.out);
        (s.out.matches("\"free_bytes\"").count()
            == s.out.matches("\"pg_count\"").count() + s.out.matches("\"up_in\"").count())
        .then_some(())
    });
    let n = c.ctl(&["nodes"]).ok();
    assert!(
        n.has("FREE") && n.out.lines().skip(1).all(|l| !l.contains(" - ")),
        "{}",
        n.out
    );
    // Each node names the host it runs on (D348), at start: all three
    // here are this machine.
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap();
    wait_for("every node's host name", 10, || {
        let s = c.ctl(&["status", "--json"]);
        assert!(s.code == 0 || s.code == 1, "{}", s.out);
        (s.out
            .matches(&format!("\"host\":\"{}\"", host.trim()))
            .count()
            == 3)
            .then_some(())
    });
    let n = c.ctl(&["nodes"]).ok();
    assert!(n.has(&format!(" {} ", host.trim())), "{}", n.out);
    let t = c.ctl(&["status", "--wait", "60"]).ok();
    assert!(
        t.has("health  ok")
            && t.has("nodes   3 up of 3; devices 3 in of 3")
            && t.has(" raw (")
            && !t.has("not reported"),
        "{}",
        t.out
    );
    let p = c.ctl(&["pools"]).ok();
    assert!(p.has("replicated") && p.has("cache"), "{}", p.out);
    let n = c.ctl(&["nodes"]).ok();
    assert_eq!(n.out.lines().count(), 4, "{}", n.out);
    let g = c.ctl(&["pgs", "--pool", "1"]).ok();
    assert_eq!(g.out.lines().count(), 65, "64 PGs and a header: {}", g.out);
    c.ctl(&["pgs", "--pool", "9"]).expect(1);
    let g = c.ctl(&["pgs", "--pool", "1", "--pg", "5"]).ok();
    assert!(
        g.out.lines().count() == 2 && g.has("\n1.5 "),
        "one PG: {}",
        g.out
    );
    c.ctl(&["pgs", "--pool", "1", "--pg", "64"]).expect(1);
    // The grid: a character per PG, 64 to a line (D154).
    let g = c.ctl(&["pg-grid", "--pool", "1"]).ok();
    assert!(
        g.has(&format!("\n     0  {}\n", ".".repeat(64))),
        "{}",
        g.out
    );
    c.ctl(&["pg-grid", "--pool", "9"]).expect(1);
}

/// A PG's objects are listed copy by copy (#535): a volume's chunks name
/// the volume and their offset, every copy agrees, `--differing` lists
/// none, the listing is audited, and a PG or pool that isn't there is
/// refused.
#[test]
fn a_pgs_objects_are_listed_copy_by_copy() {
    let c = Cluster::all_in_one("pgobjects", 3);
    c.ctl(&["status", "--wait", "60"]).ok();
    let made = c
        .ctl(&["create-volume", "--size", "16M", "--name", "listed"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let data: Vec<u8> = (0..(8u32 << 20)).map(|i| (i % 251) as u8).collect();
    let src = c.scratch.path("listed.raw");
    std::fs::write(&src, &data).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    // The PGs holding its chunks, from each PG's listing.
    let mut found = Vec::new();
    for pg in 0..64 {
        let pg = pg.to_string();
        // On a loaded host a node can leave a PG's acting set after
        // `status --wait` (marked down, then up and backfilled), and the
        // listing is then right but degraded (#624): a PG is listed
        // again until all 3 copies are there and agree, for up to 60 s. A
        // member that stops answering meanwhile fails the listing; that
        // too is asked again.
        let started = std::time::Instant::now();
        let v = loop {
            let r = c.ctl(&["pg", "objects", "--pool", "1", "--pg", &pg, "--json"]);
            if r.code == 0 {
                let v: serde_json::Value = serde_json::from_str(&r.out).unwrap();
                if v["devices"].as_array().unwrap().len() == 3
                    && v["differing"].as_u64().unwrap_or(0) == 0
                {
                    break v;
                }
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(60),
                "PG 1.{pg} without 3 agreeing copies for 60 s (exit {}): {}",
                r.code,
                r.out
            );
            std::thread::sleep(std::time::Duration::from_millis(500));
        };
        let ours = v["rows"].as_array().into_iter().flatten().any(|row| {
            row["chunk"]["volumes"]
                .as_array()
                .is_some_and(|vs| vs.iter().any(|x| x["id"] == id.as_str()))
        });
        if ours {
            found.push(pg);
        }
    }
    assert!(!found.is_empty(), "no PG lists volume {id}");
    let t = c
        .ctl(&["pg", "objects", "--pool", "1", "--pg", &found[0]])
        .ok();
    assert!(
        t.has(&format!("PG 1.{}, map epoch ", found[0]))
            && t.has(&format!("  volume listed ({id}) chunk "))
            && t.has(", 0 differing")
            && !t.has("\n* ")
            && t.has(" blocks\n"),
        "{}",
        t.out
    );
    let d = c
        .ctl(&[
            "pg",
            "objects",
            "--pool",
            "1",
            "--pg",
            &found[0],
            "--differing",
        ])
        .ok();
    assert_eq!(d.out.lines().count(), 1, "only the summary: {}", d.out);
    // Deep: each member reads the PG's blocks first; still alike.
    c.ctl(&["pg", "objects", "--pool", "1", "--pg", &found[0], "--deep"])
        .ok();
    c.ctl(&["pg", "objects", "--pool", "1", "--pg", "64"])
        .expect(1);
    c.ctl(&["pg", "objects", "--pool", "9", "--pg", "0"])
        .expect(1);
    let audit = wait_for("ListPgObjects in the audit log", 20, || {
        let r = c.ctl(&["audit", "list", "--op", "ListPgObjects"]).ok();
        r.has(&format!("PG 1.{} deep", found[0])).then_some(r)
    });
    assert!(audit.has("ok, map epoch"), "{}", audit.out);
}

/// D167: a device appended to a running node waits at weight 0, so
/// nothing moves; once the node is restarted with one more `--shard`, the
/// device reports its capacity, is weighted, and PGs move onto it, while
/// the data written before reads back. The answer comes once the map that
/// has the device is published (D236). An address in use and a node that
/// isn't there are refused, and the change is audited.
#[test]
fn a_device_is_added_to_a_running_node() {
    let mut c = Cluster::all_in_one("adddev", 3);
    let made = c
        .ctl(&["create-volume", "--size", "16M", "--name", "before"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let data: Vec<u8> = (0..(8u32 << 20)).map(|i| (i % 251) as u8).collect();
    let src = c.scratch.path("before.raw");
    std::fs::write(&src, &data).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    // Each device's (id, weight), and the PGs that list device 1.
    let devices = |c: &Cluster| -> Vec<(u64, f64)> {
        // Exit status 1 while health is warn (backfilling): read it anyway.
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|n| n["devices"].as_array().unwrap().clone())
            .map(|d| {
                (
                    d["id"].as_u64().unwrap_or(0),
                    d["weight"].as_f64().unwrap_or(0.0),
                )
            })
            .collect()
    };
    let on_device_1 = |c: &Cluster| -> usize {
        let s = c.ctl(&["pgs", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["pgs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| {
                p["acting"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|d| d.as_u64() == Some(1)))
            })
            .count()
    };
    let addr = format!("127.0.0.1:{}", free_ports(1));
    let add = c
        .ctl(&["device", "add", "--node", "0", "--address", &addr])
        .ok();
    assert!(add.has("device 1 added to node 0"), "{}", add.out);
    // Answered once published (D236): read at once, with no wait.
    assert!(devices(&c).contains(&(1, 0.0)), "{:?}", devices(&c));
    assert_eq!(on_device_1(&c), 0, "nothing placed on it yet");
    c.ctl(&["device", "add", "--node", "1", "--address", &addr])
        .expect(1);
    c.ctl(&["device", "add", "--node", "9", "--address", "127.0.0.1:1"])
        .expect(1);
    c.ctl(&["device", "add", "--node", "0"]).expect(2);
    // The node runs it once restarted with one more --shard.
    c.kill_node(0);
    let img = c.data_dir().join("node-0-1.img");
    let shard = format!("{addr}={}:1", img.display());
    c.start_node_with(0, &["--shard", &shard]);
    wait_for("device 1 weighted by its capacity", 30, || {
        devices(&c)
            .iter()
            .any(|(d, w)| *d == 1 && *w > 0.0)
            .then_some(())
    });
    wait_for("PGs on device 1, and health ok", 120, || {
        (on_device_1(&c) > 0 && c.ctl(&["status"]).has("health  ok")).then_some(())
    });
    let out = c.scratch.path("after.raw");
    c.ctl(&[
        "read-volume",
        "--id",
        &id,
        "--size",
        &data.len().to_string(),
        "--out",
        out.to_str().unwrap(),
    ])
    .ok();
    assert!(std::fs::read(&out).unwrap() == data, "the data reads back");
    wait_for("the change in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "AddDevice"]).ok();
        a.has(&format!("node 0 address {addr}")).then_some(())
    });
}

/// D169: a reactor serves only a device the map has, on its node, at its
/// address; a `--shard` the map lacks or places elsewhere stops the node,
/// saying why. A device id can be named (`--shard ID@ADDR=...`), so a
/// node can run its second added device without its first.
#[test]
fn a_shard_must_be_the_maps_and_can_name_its_id() {
    let mut c = Cluster::all_in_one("deviceids", 3);
    let ports = free_ports(2);
    let (a, b) = (
        format!("127.0.0.1:{ports}"),
        format!("127.0.0.1:{}", ports + 1),
    );
    let img = |i: u32| c.data_dir().join(format!("node-0-{i}.img"));
    let (img1, img2) = (img(1), img(2));
    let stopped_saying = |c: &mut Cluster, what: &str| {
        wait_for("node 0 to stop", 20, || c.node_exited(0));
        let log = c.node_log(0);
        assert!(log.contains(what), "{log}");
    };
    // Not in the map: refused, after asking again for a few seconds.
    c.kill_node(0);
    c.start_node_with(0, &["--shard", &format!("7@{a}={}:1", img1.display())]);
    stopped_saying(&mut c, "device 7: not in the map");
    // Its file is made (sparse) before the check, but nothing is written:
    // no superblock.
    let mut head = vec![0u8; 64 << 10];
    if let Ok(mut f) = std::fs::File::open(&img1) {
        use std::io::Read;
        let _ = f.read_exact(&mut head);
    }
    assert!(
        head.iter().all(|&x| x == 0),
        "nothing written for a refused device"
    );
    // Two devices added: 1 at a, 2 at b.
    c.ctl(&["device", "add", "--node", "0", "--address", &a])
        .ok();
    let add = c
        .ctl(&["device", "add", "--node", "0", "--address", &b])
        .ok();
    assert!(add.has("device 2 added"), "{}", add.out);
    // Device 2 at device 1's address: refused.
    c.start_node_with(0, &["--shard", &format!("2@{a}={}:1", img2.display())]);
    stopped_saying(&mut c, "device 2: the map has it on node 0 at");
    // Device 2 by its id, without device 1: served, weighted, given PGs.
    c.start_node_with(0, &["--shard", &format!("2@{b}={}:1", img2.display())]);
    wait_for("device 2 weighted by its capacity", 30, || {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).ok()?;
        v["nodes"]
            .as_array()?
            .iter()
            .flat_map(|n| n["devices"].as_array().cloned().unwrap_or_default())
            .any(|d| d["id"].as_u64() == Some(2) && d["weight"].as_f64().unwrap_or(0.0) > 0.0)
            .then_some(())
    });
    assert!(c.node_exited(0).is_none(), "node 0 runs");
}

/// §27.2.5, D175, D186: `hsctl device remove` takes a device out,
/// follows its PGs off it as an operation and removes it from the map,
/// while the data written before reads back; a node restarted with its
/// `--shard` stops, saying so. A removal that would leave pools short of
/// copies is refused unless forced; forced, the pools keep fewer copies
/// and the node leaves the map with its last device. Neither id is given
/// again, and each removal is audited.
#[test]
fn a_device_is_removed_once_its_pgs_have_moved() {
    let mut c = Cluster::all_in_one("rmdev", 3);
    // The PGs that list device `d` in `up` or `acting`, and the map's
    // devices and nodes.
    let listing = |c: &Cluster, d: u64| -> usize {
        let s = c.ctl(&["pgs", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["pgs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| {
                ["up", "acting"].iter().any(|k| {
                    p[k].as_array()
                        .is_some_and(|a| a.iter().any(|x| x.as_u64() == Some(d)))
                })
            })
            .count()
    };
    let in_map = |c: &Cluster| -> (Vec<u64>, Vec<u64>) {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        let nodes = v["nodes"].as_array().unwrap();
        (
            nodes
                .iter()
                .flat_map(|n| n["devices"].as_array().unwrap().clone())
                .map(|d| d["id"].as_u64().unwrap_or(0))
                .collect(),
            nodes
                .iter()
                .map(|n| n["id"].as_u64().unwrap_or(0))
                .collect(),
        )
    };
    // A second device on node 0, run and given PGs.
    let ports = free_ports(2);
    let addr = format!("127.0.0.1:{ports}");
    c.ctl(&["device", "add", "--node", "0", "--address", &addr])
        .ok();
    c.kill_node(0);
    let img = c.data_dir().join("node-0-1.img");
    let shard = format!("{addr}={}:1", img.display());
    c.start_node_with(0, &["--shard", &shard]);
    wait_for("PGs on device 1, and every PG clean", 120, || {
        (listing(&c, 1) > 0 && c.settled()).then_some(())
    });
    let made = c
        .ctl(&["create-volume", "--size", "16M", "--name", "kept"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let data: Vec<u8> = (0..(8u32 << 20)).map(|i| (i % 253) as u8).collect();
    let src = c.scratch.path("kept.raw");
    std::fs::write(&src, &data).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    // A dry run changes nothing.
    let dry = c
        .ctl(&["device", "remove", "--device", "1", "--dry-run"])
        .ok();
    assert!(dry.has("would move off device 1"), "{}", dry.out);
    assert!(listing(&c, 1) > 0 && in_map(&c).0.contains(&1));
    c.ctl(&["device", "remove", "--device", "9"]).expect(1);
    c.ctl(&["device", "remove", "--device", "1", "--node", "0"])
        .expect(2);
    let rm = c
        .ctl(&["device", "remove", "--device", "1", "--wait", "600"])
        .ok();
    assert!(rm.has("device 1 removed from the map"), "{}", rm.out);
    wait_for("device 1 out of the map", 10, || {
        (!in_map(&c).0.contains(&1)).then_some(())
    });
    assert_eq!(listing(&c, 1), 0);
    let out = c.scratch.path("kept.out");
    c.ctl(&[
        "read-volume",
        "--id",
        &id,
        "--size",
        &data.len().to_string(),
        "--out",
        out.to_str().unwrap(),
    ])
    .ok();
    assert!(std::fs::read(&out).unwrap() == data, "the data reads back");
    // Its --shard stops the node, which runs without it.
    c.kill_node(0);
    c.start_node_with(0, &["--shard", &shard]);
    wait_for("node 0 to stop", 20, || c.node_exited(0));
    let log = c.node_log(0);
    assert!(log.contains("device 1: removed from the map"), "{log}");
    c.start_node(0);
    wait_for("every PG clean without device 1", 120, || {
        c.settled().then_some(())
    });
    // Node 2's only device: three copies would span two hosts.
    let short = c.ctl(&["device", "remove", "--device", "2000"]).expect(1);
    assert!(
        short.has("would keep 2 of its 3 copies; --force"),
        "{}",
        short.out
    );
    let forced = c
        .ctl(&[
            "device", "remove", "--device", "2000", "--force", "--wait", "600",
        ])
        .ok();
    assert!(
        forced.has("pool 1 keeps 2 of its 3 copies")
            && forced.has("device 2000 removed from the map, and node 2 with it"),
        "{}",
        forced.out
    );
    wait_for("node 2 out of the map", 10, || {
        (!in_map(&c).1.contains(&2)).then_some(())
    });
    c.ctl(&[
        "read-volume",
        "--id",
        &id,
        "--size",
        &data.len().to_string(),
        "--out",
        out.to_str().unwrap(),
    ])
    .ok();
    assert!(std::fs::read(&out).unwrap() == data, "and on two copies");
    // Device 1's id isn't given again.
    let again = format!("127.0.0.1:{}", ports + 1);
    let add = c
        .ctl(&["device", "add", "--node", "0", "--address", &again])
        .ok();
    assert!(add.has("device 2 added to node 0"), "{}", add.out);
    wait_for("both removals in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "RemoveDevice"]).ok();
        (a.has("device 1 ") && a.has("device 2000 force") && a.has("done")).then_some(())
    });
}

/// D167, D168: `hyperstor-install install --node N --device PATH` adds a
/// device to an installed node: checked for another system's data first
/// (refused with the map unchanged), registered, formatted, recorded in
/// install.conf and written into the node's options, so a later run keeps
/// it and the node runs it once restarted.
#[test]
fn the_installer_adds_a_device_to_a_node() {
    let mut c = Cluster::all_in_one("instdev", 3);
    let device_ids = |c: &Cluster| -> Vec<u64> {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|n| n["devices"].as_array().unwrap().clone())
            .map(|d| d["id"].as_u64().unwrap_or(0))
            .collect()
    };
    let addr = format!("127.0.0.1:{}", free_ports(1));
    // An LVM physical volume: refused before the map changes.
    let lvm = c.scratch.path("lvm.img");
    let mut b = vec![0u8; 8192];
    b[512..520].copy_from_slice(b"LABELONE");
    b[536..544].copy_from_slice(b"LVM2 001");
    std::fs::write(&lvm, &b).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&lvm)
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    let refused = install_cmd(
        &c.root,
        "install",
        &[
            "--no-start",
            "--node",
            "0",
            "--device",
            lvm.to_str().unwrap(),
            "--device-address",
            &addr,
        ],
    );
    assert!(
        refused.code != 0 && refused.has("an LVM physical volume"),
        "{}",
        refused.out
    );
    assert!(!device_ids(&c).contains(&1), "nothing registered");
    // A blank disk: added as device 1.
    let disk = c.scratch.path("extra.img");
    std::fs::File::create(&disk)
        .unwrap()
        .set_len(1 << 30)
        .unwrap();
    let d = disk.to_str().unwrap();
    let added = install(
        &c.root,
        &[
            "--no-start",
            "--node",
            "0",
            "--device",
            d,
            "--device-address",
            &addr,
        ],
    );
    assert!(
        added.has(&format!(
            "added {d} to node 0 as device 1, served at {addr}"
        )),
        "{}",
        added.out
    );
    let conf = std::fs::read_to_string(c.root.join("etc/hyperstor/install.conf")).unwrap();
    assert!(conf.contains(&format!("devices = 1@{addr}={d}")), "{conf}");
    let env = std::fs::read_to_string(c.root.join("etc/hyperstor/node-0.env")).unwrap();
    assert!(env.contains(&format!("--shard {addr}={d}:0")), "{env}");
    // A later run keeps it, and adds nothing twice; it removes the rules
    // file where it was before I333.
    let old = c.root.join("etc/udev/rules.d/60-hyperstor.rules");
    std::fs::create_dir_all(old.parent().unwrap()).unwrap();
    std::fs::write(&old, "# rules\n").unwrap();
    let again = install(&c.root, &["--no-start", "--node", "0", "--device", d]);
    assert!(!again.has("added"), "{}", again.out);
    assert!(
        again.has("removed /etc/udev/rules.d/60-hyperstor.rules") && !old.exists(),
        "{}",
        again.out
    );
    let env2 = std::fs::read_to_string(c.root.join("etc/hyperstor/node-0.env")).unwrap();
    assert_eq!(env, env2);
    // The node runs it once restarted from its options.
    c.kill_node(0);
    c.start_node(0);
    wait_for("device 1 weighted, with PGs, and health ok", 120, || {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).ok()?;
        let weighted = v["nodes"]
            .as_array()?
            .iter()
            .flat_map(|n| n["devices"].as_array().cloned().unwrap_or_default())
            .any(|d| d["id"].as_u64() == Some(1) && d["weight"].as_f64().unwrap_or(0.0) > 0.0);
        let pgs: serde_json::Value = serde_json::from_str(&c.ctl(&["pgs", "--json"]).out).ok()?;
        let on_1 = pgs["pgs"].as_array()?.iter().any(|p| {
            p["acting"]
                .as_array()
                .is_some_and(|a| a.iter().any(|d| d.as_u64() == Some(1)))
        });
        (weighted && on_1 && c.ctl(&["status"]).has("health  ok")).then_some(())
    });
}

/// D284, D285: a running cluster takes a data network (`hsctl
/// network set`); a device gets an endpoint on it by hand; the network
/// stays while it has one; the installer on the map service host writes
/// the endpoint into the node's options, and the node, restarted, serves
/// it.
#[test]
fn a_running_cluster_takes_a_network_and_its_node_serves_endpoints_on_it() {
    let mut c = Cluster::all_in_one("netset", 3);
    assert!(c.ctl(&["network", "list"]).ok().has("no networks"));
    let r = c
        .ctl(&[
            "network",
            "set",
            "--name",
            "fast",
            "--kind",
            "data",
            "--match",
            "subnet 127.0.0.2/32",
        ])
        .ok();
    assert!(r.has("network fast set"), "{}", r.out);
    let list = c.ctl(&["network", "list"]).ok();
    assert!(
        list.has("fast") && list.has("subnet 127.0.0.2/32"),
        "{}",
        list.out
    );
    // HS6: its transports and its service level on InfiniBand
    // (13-protocol.md §13.2, D31) are checked, shown, kept by a change
    // that doesn't name them, and set back. No
    // end has a port on this address, so every session stays on TCP and
    // the cluster goes on as it was.
    {
        let set = |more: &[&str]| {
            let mut args = vec![
                "network",
                "set",
                "--name",
                "fast",
                "--kind",
                "data",
                "--match",
                "subnet 127.0.0.2/32",
            ];
            args.extend_from_slice(more);
            c.ctl(&args)
        };
        let r = set(&["--transports", "tcp,ib", "--service-level", "3"]).ok();
        assert!(r.has("network fast set"), "{}", r.out);
        let list = c.ctl(&["network", "list"]).ok();
        assert!(
            list.has("TRANSPORTS") && list.has(" tcp,ib      3   -    -   subnet 127.0.0.2/32"),
            "{}",
            list.out
        );
        for (more, why) in [
            (&["--transports", "ib"][..], "list tcp"),
            (&["--transports", "tcp,ib,roce"], "not both"),
            (
                &["--transports", "tcp,roce", "--service-level", "3"],
                "list ib",
            ),
            (&["--transports", "tcp", "--service-level", "3"], "list ib"),
            (&["--transports", "tcp,ib", "--dscp", "26"], "list roce"),
            (&["--transports", "tcp,roce", "--dscp", "64"], "0 to 63"),
            (
                &["--transports", "tcp,roce", "--pfc-priority", "8"],
                "0 to 7",
            ),
            (
                &["--transports", "tcp,ib", "--service-level", "16"],
                "0 to 15",
            ),
        ] {
            let bad = set(more);
            assert!(bad.code == 1 && bad.has(why), "{more:?}: {}", bad.out);
        }
        // A change of its trust alone leaves them as they were, from
        // hsctl as from the web UI, which doesn't send them.
        set(&["--trusted"]).ok();
        let list = c.ctl(&["network", "list"]).ok();
        assert!(
            list.has(" yes      tcp,ib      3   -    -   subnet 127.0.0.2/32"),
            "{}",
            list.out
        );
        // On RoCE its DSCP value and its PFC priority are set, shown
        // and kept the same way.
        set(&[
            "--transports",
            "tcp,roce",
            "--dscp",
            "26",
            "--pfc-priority",
            "3",
        ])
        .ok();
        set(&["--trusted"]).ok();
        let list = c.ctl(&["network", "list"]).ok();
        assert!(
            list.has(" yes      tcp,roce    -   26   3   subnet 127.0.0.2/32"),
            "{}",
            list.out
        );
        set(&["--transports", "tcp"]).ok();
        let list = c.ctl(&["network", "list"]).ok();
        assert!(
            list.has(" no       tcp         -   -    -   subnet 127.0.0.2/32"),
            "{}",
            list.out
        );
    }
    let bad = c.ctl(&[
        "network",
        "set",
        "--name",
        "f a",
        "--kind",
        "data",
        "--match",
        "subnet 127.0.0.2/32",
    ]);
    assert!(bad.code == 1 && bad.has("lowercase"), "{}", bad.out);
    let bad = c.ctl(&[
        "network",
        "set",
        "--name",
        "slow",
        "--kind",
        "data",
        "--match",
        "127.0.0.3",
    ]);
    assert!(bad.code == 1 && bad.has("subnet CIDR"), "{}", bad.out);
    let ep = format!("127.0.0.2:{}", free_ports(1));
    c.ctl(&[
        "device",
        "endpoints",
        "--device",
        "0",
        "--endpoints",
        &format!("fast={ep}"),
    ])
    .ok();
    let held = c.ctl(&["network", "remove", "--name", "fast"]);
    assert!(held.code == 1 && held.has("devices [0]"), "{}", held.out);
    // The map service host's installer serves the map's endpoints (D285).
    install(&c.root, &["--no-start"]);
    let env = std::fs::read_to_string(c.root.join("etc/hyperstor/node-0.env")).unwrap();
    assert!(
        env.contains(&format!("--endpoint 0={ep}")) && env.contains("--networks fast"),
        "{env}"
    );
    // The host's S3 gateway takes the network its storage uses (D289).
    let s3 = std::fs::read_to_string(c.root.join("etc/hyperstor/s3.env")).unwrap();
    assert!(s3.trim_end().ends_with(" --networks fast"), "{s3}");
    c.kill_node(0);
    c.start_node(0);
    wait_for("node 0 serving its endpoint", 60, || {
        std::net::TcpStream::connect(&ep).ok()
    });
    wait_for("health ok", 120, || {
        c.ctl(&["status"]).has("health  ok").then_some(())
    });
    // Without endpoints on it, it goes.
    c.ctl(&[
        "device",
        "endpoints",
        "--device",
        "0",
        "--endpoints",
        "none",
    ])
    .ok();
    assert!(
        c.ctl(&["network", "remove", "--name", "fast"])
            .ok()
            .has("network fast removed")
    );
    assert!(c.ctl(&["network", "list"]).ok().has("no networks"));
}

/// D186: `hyperstor-install install --remove-device ID` drops a device
/// removed from the map from its node: refused while the map still has
/// it; then kept in install.conf, so the node's options lose its
/// `--shard` on this run and every later one, and the node runs without
/// it. A node's last device is refused.
#[test]
fn the_installer_drops_a_removed_device() {
    let mut c = Cluster::all_in_one("instrm", 3);
    let addr = format!("127.0.0.1:{}", free_ports(1));
    let disk = c.scratch.path("extra.img");
    std::fs::File::create(&disk)
        .unwrap()
        .set_len(1 << 30)
        .unwrap();
    let d = disk.to_str().unwrap();
    install(
        &c.root,
        &[
            "--no-start",
            "--node",
            "0",
            "--device",
            d,
            "--device-address",
            &addr,
        ],
    );
    // Registered, at weight 0, and not run: it holds no PG, so its removal
    // below needs no data to move (the removal itself is
    // `a_device_is_removed_once_its_pgs_have_moved`'s).
    let drop = |c: &Cluster, id: &str| {
        install_cmd(
            &c.root,
            "install",
            &["--no-start", "--node", "0", "--remove-device", id],
        )
    };
    // `device add` answers once the map with the device is published
    // (D236), which the installer reads: no wait.
    let early = drop(&c, "1");
    assert!(
        early.code != 0 && early.has("device 1 is still in the map"),
        "{}",
        early.out
    );
    let kept = drop(&c, "0");
    assert!(
        kept.code != 0 && kept.has("device 0 is still in the map"),
        "{}",
        kept.out
    );
    let other = drop(&c, "2000");
    // The trial's nodes are all this host's: node 2's only device.
    assert!(
        other.code != 0 && other.has("device 2000 is node 2's last"),
        "{}",
        other.out
    );
    c.ctl(&["device", "remove", "--device", "1", "--wait", "600"])
        .ok();
    let done = drop(&c, "1").ok();
    assert!(done.has("dropped device 1 from node 0"), "{}", done.out);
    let conf = std::fs::read_to_string(c.root.join("etc/hyperstor/install.conf")).unwrap();
    assert!(
        conf.contains("removed_devices = 1") && !conf.contains(d),
        "{conf}"
    );
    let env = std::fs::read_to_string(c.root.join("etc/hyperstor/node-0.env")).unwrap();
    assert!(!env.contains(&addr) && !env.contains(d), "{env}");
    let last = drop(&c, "0");
    assert!(
        last.code != 0 && last.has("device 0 is node 0's last"),
        "{}",
        last.out
    );
    // A later run keeps it out.
    install(&c.root, &["--no-start"]);
    let env2 = std::fs::read_to_string(c.root.join("etc/hyperstor/node-0.env")).unwrap();
    assert_eq!(env, env2);
    c.kill_node(0);
    c.start_node(0);
    wait_for("node 0 runs without device 1, every PG clean", 120, || {
        c.settled().then_some(())
    });
    assert!(c.node_exited(0).is_none(), "node 0 runs");
}

/// D178, D179: each node reports its device's kind; once every node has,
/// a device whose class no operator set takes its kind ("nvme" until
/// then, for every device), so these files become "file". An operator's
/// class stays and is marked; one named after another kind is refused;
/// `auto` goes back to the kind. Audited.
#[test]
fn devices_report_their_kind_and_classes_follow_it() {
    let c = Cluster::all_in_one("kinds", 3);
    // (id, kind, class, class_fixed) of each device.
    let devices = |c: &Cluster| -> Vec<(u64, String, String, bool)> {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|n| n["devices"].as_array().unwrap().clone())
            .map(|d| {
                (
                    d["id"].as_u64().unwrap_or(0),
                    d["kind"].as_str().unwrap_or("").to_string(),
                    d["class"].as_str().unwrap_or("").to_string(),
                    d["class_fixed"].as_bool().unwrap_or(false),
                )
            })
            .collect()
    };
    wait_for("every device's kind, and its class from it", 20, || {
        devices(&c)
            .iter()
            .all(|d| d.1 == "file" && d.2 == "file" && !d.3)
            .then_some(())
    });
    let set = c
        .ctl(&["device", "class", "--device", "1000", "--class", "scratch"])
        .ok();
    assert!(
        set.has("device 1000 class scratch, kept as set"),
        "{}",
        set.out
    );
    wait_for("the class set", 10, || {
        devices(&c)
            .contains(&(1000, "file".into(), "scratch".into(), true))
            .then_some(())
    });
    let n = c.ctl(&["nodes"]).ok();
    assert!(
        n.has(" scratch+ ") && n.has("+ class set with hsctl device class"),
        "{}",
        n.out
    );
    let refused = c
        .ctl(&["device", "class", "--device", "0", "--class", "nvme"])
        .expect(1);
    assert!(
        refused.has("class nvme is for nvme devices"),
        "{}",
        refused.out
    );
    c.ctl(&["device", "class", "--device", "0"]).expect(2);
    c.ctl(&["device", "class", "--device", "99", "--class", "x"])
        .expect(1);
    let auto = c
        .ctl(&["device", "class", "--device", "1000", "--class", "auto"])
        .ok();
    assert!(auto.has("class file, following its kind"), "{}", auto.out);
    wait_for("back to its kind", 10, || {
        devices(&c)
            .contains(&(1000, "file".into(), "file".into(), false))
            .then_some(())
    });
    wait_for("both changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetDeviceClass"]).ok();
        (a.has("class=scratch") && a.has("class=auto")).then_some(())
    });
}

/// D274: devices a v0.0.8 install formats are in its shard format; each
/// node reports it, `nodes` shows it, and `device upgrade` answers that
/// they are converted already. A device not in the map, or neither a
/// device nor `--all`, is refused. Audited. (Converting a device of the
/// first format is in hyperstor-daemon's cluster test.)
#[test]
fn installed_devices_report_the_new_format() {
    let c = Cluster::all_in_one("format", 2);
    let formats = |c: &Cluster| -> Vec<(u64, Option<u64>, bool)> {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|n| n["devices"].as_array().unwrap().clone())
            .map(|d| {
                (
                    d["id"].as_u64().unwrap_or(0),
                    d["format"].as_u64(),
                    d["upgrade_asked"].as_bool().unwrap_or(false),
                )
            })
            .collect()
    };
    wait_for("every device's format", 20, || {
        let f = formats(&c);
        (!f.is_empty() && f.iter().all(|d| d.1 == Some(2) && !d.2)).then_some(())
    });
    let n = c.ctl(&["nodes"]).ok();
    assert!(n.has(" FORMAT STATE"), "{}", n.out);
    let up = c.ctl(&["device", "upgrade", "--all"]).ok();
    assert!(
        up.has("devices 0, 1000 are already in v0.0.8's format"),
        "{}",
        up.out
    );
    assert!(formats(&c).iter().all(|d| !d.2), "nothing asked");
    let missing = c.ctl(&["device", "upgrade", "--device", "99"]).expect(1);
    assert!(missing.has("no device 99"), "{}", missing.out);
    c.ctl(&["device", "upgrade"]).expect(2);
    c.ctl(&["device", "upgrade", "--all", "--device", "0"])
        .expect(2);
    wait_for("the upgrade in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "UpgradeDevices"]).ok();
        a.has("every device").then_some(())
    });
    // HS22 X4c (D445, D451, D452): to the on-device index (format 6), devices
    // are asked; `nodes` and `status` show it; an unknown index is
    // refused, as is --index with another command.
    let up = c
        .ctl(&["device", "upgrade", "--all", "--index", "tree"])
        .ok();
    assert!(
        up.has("devices 0, 1000 convert to the on-device index at their node's next start"),
        "{}",
        up.out
    );
    wait_for("the tree conversion published", 20, || {
        let n = c.ctl(&["nodes"]).ok();
        (n.has("2>6") && n.has(">6 converts to the on-device index")).then_some(())
    });
    // Status exits 1 while health warns, as it may here on a loaded host
    // (PGs still backfilling after a node was slow to start, #611): only
    // the devices' state is checked.
    let s = c.ctl(&["status", "--json"]);
    assert!(s.code == 0 || s.code == 1, "{}", s.out);
    assert!(s.has("\"tree_asked\":true"), "{}", s.out);
    c.ctl(&["device", "upgrade", "--all", "--index", "btree"])
        .expect(2);
    c.ctl(&["nodes", "--index", "tree"]).expect(2);
    wait_for("the tree upgrade in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "UpgradeDevices"]).ok();
        a.has("to the on-device index").then_some(())
    });
}

/// D237: an operator gives a port a role, `port list` shows it as set,
/// and `default` returns it to the default; a bad role, an unknown node
/// or a missing name is refused. Audited.
#[test]
fn a_ports_role_is_set_and_returned_to_its_default() {
    let c = Cluster::all_in_one("portrole", 1);
    let set = c
        .ctl_again(&[
            "port", "role", "--node", "0", "--name", "ib9", "--role", "compute",
        ])
        .ok();
    assert!(set.has("port 0/ib9: role compute"), "{}", set.out);
    let l = c.ctl(&["port", "list", "--node", "0"]).ok();
    assert!(l.has(" ib9 ") && l.has(" compute* "), "{}", l.out);
    let j = c.ctl(&["port", "list", "--json"]).ok();
    assert!(
        j.has("\"name\":\"ib9\"") && j.has("\"role_set\":true"),
        "{}",
        j.out
    );
    c.ctl(&[
        "port", "role", "--node", "0", "--name", "ib9", "--role", "gpu",
    ])
    .expect(1);
    c.ctl(&[
        "port", "role", "--node", "9", "--name", "ib9", "--role", "host",
    ])
    .expect(1);
    c.ctl(&["port", "role", "--node", "0", "--role", "host"])
        .expect(2);
    let d = c
        .ctl_again(&[
            "port", "role", "--node", "0", "--name", "ib9", "--role", "default",
        ])
        .ok();
    assert!(d.has("port 0/ib9: role default"), "{}", d.out);
    let l = c.ctl(&["port", "list"]).ok();
    assert!(!l.has(" ib9 "), "no role, no report: gone: {}", l.out);
    wait_for("both changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPortRole"]).ok();
        (a.has("role=compute") && a.has("role=default")).then_some(())
    });
}

/// D513, D517: holds on key–value transactions' timestamps, by name:
/// listed with the safe point, refused below it, moved by setting the
/// name again, and released; an operator's only (`op/…`). Audited.
#[test]
fn a_kv_hold_is_set_listed_and_released() {
    let c = Cluster::all_in_one("kvhold", 1);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    let empty = c.ctl_again(&["kv", "holds"]).ok();
    assert!(empty.has("safe point "), "{}", empty.out);
    let ts = now.to_string();
    let set = c
        .ctl(&["kv", "hold", "--name", "op/snap-a", "--ts", &ts])
        .ok();
    assert!(set.has(&format!("hold op/snap-a at {ts}")), "{}", set.out);
    let l = c.ctl(&["kv", "holds"]).ok();
    assert!(l.has(&format!("{ts}  op/snap-a")), "{}", l.out);
    let j = c.ctl(&["kv", "holds", "--json"]).ok();
    assert!(j.has("\"name\":\"op/snap-a\""), "{}", j.out);
    // An hour ago: below the safe point (ten minutes ago).
    let old = (now - 3_600_000_000).to_string();
    let refused = c
        .ctl(&["kv", "hold", "--name", "op/snap-b", "--ts", &old])
        .expect(1);
    assert!(refused.has("below the safe point"), "{}", refused.out);
    c.ctl(&["kv", "hold", "--name", "op/snap-b"]).expect(2);
    // Others' holds aren't an operator's (D517): hsfs's are fs/….
    let theirs = c
        .ctl(&["kv", "hold", "--name", "fs/1/3", "--ts", &ts])
        .expect(1);
    assert!(
        theirs.has("an operator's holds are named op/"),
        "{}",
        theirs.out
    );
    c.ctl(&["kv", "release", "--name", "fs/1/3"]).expect(1);
    c.ctl(&["kv", "release"]).expect(2);
    let gone = c.ctl(&["kv", "release", "--name", "op/snap-a"]).ok();
    assert!(gone.has("hold op/snap-a released"), "{}", gone.out);
    let again = c.ctl(&["kv", "release", "--name", "op/snap-a"]).ok();
    assert!(again.has("no hold op/snap-a"), "{}", again.out);
    assert!(!c.ctl(&["kv", "holds"]).ok().has("op/snap-a"));
    wait_for("the hold in the audit log", 20, || {
        let set = c.ctl(&["audit", "list", "--op", "SetKvHold"]).ok();
        let rel = c.ctl(&["audit", "list", "--op", "ReleaseKvHold"]).ok();
        (set.has("op/snap-a=") && rel.has("op/snap-a")).then_some(())
    });
}

/// D164: a pool's class set: refused when its devices span fewer hosts
/// than the pool's copies; set, its PGs leave devices of other classes;
/// `any` brings every device back. Audited.
#[test]
fn a_pool_places_on_its_classes_only() {
    let c = Cluster::all_in_one("classsets", 4);
    // Classes once the kinds are in (D178).
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 4).then_some(())
    });
    for (d, cl) in [("0", "a"), ("1000", "a"), ("2000", "b"), ("3000", "c")] {
        c.ctl(&["device", "class", "--device", d, "--class", cl])
            .ok();
    }
    let on_3000 = |c: &Cluster| -> usize {
        let pgs: serde_json::Value =
            serde_json::from_str(&c.ctl(&["pgs", "--pool", "1", "--json"]).out).unwrap();
        pgs["pgs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| {
                p["up"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|d| d.as_u64() == Some(3000)))
            })
            .count()
    };
    wait_for("the classes in the map, PGs on device 3000", 10, || {
        (c.ctl(&["nodes"]).out.matches("+ ").count() >= 1 && on_3000(&c) > 0).then_some(())
    });
    let narrow = c
        .ctl(&["pool", "set", "--pool", "1", "--classes", "a"])
        .expect(1);
    assert!(
        narrow.has("span 2 host(s); pool 1 keeps 3 copies"),
        "{}",
        narrow.out
    );
    let set = c
        .ctl(&["pool", "set", "--pool", "1", "--classes", "a,b"])
        .ok();
    assert!(set.has("pool 1 places on classes a,b"), "{}", set.out);
    wait_for("no PG of pool 1 on device 3000", 10, || {
        (on_3000(&c) == 0).then_some(())
    });
    let pools = c.ctl(&["pools"]).ok();
    assert!(pools.has(" a,b"), "{}", pools.out);
    c.ctl(&["pool", "set", "--pool", "0", "--classes", "a,b"])
        .expect(1);
    c.ctl(&["pool", "set", "--pool", "1"]).expect(2);
    c.ctl(&["pool", "set", "--pool", "1", "--classes", "any"])
        .ok();
    wait_for("device 3000 back in pool 1", 10, || {
        (on_3000(&c) > 0).then_some(())
    });
    wait_for("both changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPool"]).ok();
        (a.has("classes=a,b") && a.has("classes=any")).then_some(())
    });
}

/// D180: a pool stops using one device of its classes, and its PGs
/// leave it; a second removal would leave too few hosts; a device of
/// another class is added to it, and PGs come to it. Audited.
#[test]
fn devices_are_added_to_and_removed_from_a_pool() {
    let c = Cluster::all_in_one("pooldevs", 4);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 4).then_some(())
    });
    let on_3000 = |c: &Cluster| -> usize {
        let pgs: serde_json::Value =
            serde_json::from_str(&c.ctl(&["pgs", "--pool", "1", "--json"]).out).unwrap();
        pgs["pgs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| {
                p["up"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|d| d.as_u64() == Some(3000)))
            })
            .count()
    };
    c.ctl(&["pool", "set", "--pool", "1", "--classes", "file"])
        .ok();
    wait_for("PGs of pool 1 on device 3000", 10, || {
        (on_3000(&c) > 0).then_some(())
    });
    let out = c
        .ctl(&["pool", "remove-device", "--pool", "1", "--device", "3000"])
        .ok();
    assert!(out.has("pool 1 no longer uses device 3000"), "{}", out.out);
    wait_for("no PG of pool 1 on device 3000", 10, || {
        (on_3000(&c) == 0).then_some(())
    });
    let pools = c.ctl(&["pools"]).ok();
    assert!(pools.has(" file-3000"), "{}", pools.out);
    let narrow = c
        .ctl(&["pool", "remove-device", "--pool", "1", "--device", "2000"])
        .expect(1);
    assert!(narrow.has("span 2 host(s)"), "{}", narrow.out);
    c.ctl(&["pool", "remove-device", "--pool", "0", "--device", "0"])
        .expect(1);
    c.ctl(&["pool", "add-device", "--pool", "1", "--device", "99"])
        .expect(1);
    c.ctl(&["pool", "add-device", "--pool", "1"]).expect(2);
    // Device 3000 in a class of its own: still out of pool 1 once taken
    // back, then added beyond the pool's classes.
    c.ctl(&["device", "class", "--device", "3000", "--class", "spare"])
        .ok();
    c.ctl(&["pool", "add-device", "--pool", "1", "--device", "3000"])
        .ok();
    wait_for("device 3000 back in pool 1", 10, || {
        (on_3000(&c) > 0).then_some(())
    });
    let pools = c.ctl(&["pools"]).ok();
    assert!(pools.has(" file+3000"), "{}", pools.out);
    wait_for("both changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPoolDevice"]).ok();
        (a.has("pool 1 remove device 3000") && a.has("pool 1 add device 3000")).then_some(())
    });
}

/// §27.3.2: a pool is renamed and keeps a copy per device rather than
/// per host, its classes staying; it still takes I/O; nothing to change
/// is a usage error; audited.
#[test]
fn a_pool_is_renamed_and_its_domain_changed() {
    let c = Cluster::all_in_one("setpool", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&["pool", "create", "--name", "fast", "--classes", "file"])
        .ok();
    // §27.3.2: renamed, and a copy per device rather than per host; the
    // classes stay. Nothing to change is a usage error.
    let set = c
        .ctl(&[
            "pool", "set", "--pool", "3", "--name", "quick", "--domain", "device",
        ])
        .ok();
    assert!(
        set.has("pool 3 keeps a copy per device, is named quick"),
        "{}",
        set.out
    );
    wait_for("the new name in the map", 10, || {
        let p = c.ctl(&["pools"]).ok();
        (p.has("quick") && p.has(" file")).then_some(())
    });
    c.ctl(&["pool", "set", "--pool", "3"]).expect(2);
    c.ctl(&["io-test", "--pool", "3", "--mib", "4"]).ok();
    wait_for("the change in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPool"]).ok();
        a.has("pool 3 name=quick domain=device").then_some(())
    });
}

/// §27.3.5, D287: a replicated pool's copies change on a running cluster.
/// 2/1 → 3/2 adds a member to each PG, which backfills while I/O goes on;
/// 3/2 → 2/1 drops one at once. More copies than hosts, and a dry run's
/// change, are refused or change nothing; data reads back throughout.
#[test]
fn a_pools_copies_are_raised_and_lowered() {
    let c = Cluster::all_in_one("copies", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&[
        "pool",
        "create",
        "--name",
        "two",
        "--classes",
        "file",
        "--copies",
        "2",
        "--min",
        "1",
    ])
    .ok();
    c.ctl(&["io-test", "--pool", "3", "--mib", "8"]).ok();
    let members = |c: &Cluster| -> Vec<(usize, usize)> {
        let v: serde_json::Value =
            serde_json::from_str(&c.ctl(&["pgs", "--pool", "3", "--json"]).ok().out).unwrap();
        v["pgs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                let n = |k: &str| p[k].as_array().map_or(0, Vec::len);
                (n("up"), n("acting"))
            })
            .collect()
    };
    let refused = c.ctl(&[
        "pool", "copies", "--pool", "3", "--copies", "4", "--min", "2",
    ]);
    assert!(
        refused.code == 1 && refused.has("span 3 failure domain(s)"),
        "{}",
        refused.out
    );
    let dry = c
        .ctl(&[
            "pool",
            "copies",
            "--pool",
            "3",
            "--copies",
            "3",
            "--min",
            "2",
            "--dry-run",
        ])
        .ok();
    assert!(
        dry.has("dry run: pool 3 would keep 3 copies"),
        "{}",
        dry.out
    );
    assert!(
        members(&c).len() == 256 && members(&c).iter().all(|&(up, _)| up == 2),
        "a dry run changes nothing"
    );
    let raised = c
        .ctl(&[
            "pool", "copies", "--pool", "3", "--copies", "3", "--min", "2",
        ])
        .ok();
    assert!(raised.has("pool 3 keeps 3 copies, min 2"), "{}", raised.out);
    wait_for("every PG of pool 3 with three copies", 120, || {
        let m = members(&c);
        (!m.is_empty() && m.iter().all(|&pg| pg == (3, 3))).then_some(())
    });
    c.ctl(&["io-test", "--pool", "3", "--mib", "8"]).ok();
    let lowered = c
        .ctl(&[
            "pool", "copies", "--pool", "3", "--copies", "2", "--min", "1",
        ])
        .ok();
    assert!(
        lowered.has("pool 3 keeps 2 copies, min 1"),
        "{}",
        lowered.out
    );
    wait_for("every PG of pool 3 with two copies", 30, || {
        (members(&c).len() == 256 && members(&c).iter().all(|&pg| pg == (2, 2))).then_some(())
    });
    c.ctl(&["io-test", "--pool", "3", "--mib", "8"]).ok();
    wait_for("the changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPoolCopies"]).ok();
        (a.has("pool 3 size=3 min=2") && a.has("pool 3 size=2 min=1")).then_some(())
    });
}

/// D176, D181: a pool that holds a volume, or a volume in the trash,
/// isn't deleted, and `--dry-run` lists it; once purged, the pool is
/// deleted and leaves the map, and a new pool doesn't get its id;
/// `.meta` is refused; audited.
#[test]
fn a_pool_is_deleted_once_it_holds_nothing() {
    let c = Cluster::all_in_one("delpool", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&["pool", "create", "--name", "gone", "--classes", "file"])
        .ok();
    wait_for("pool 3 in the map", 10, || {
        c.ctl(&["pools"]).has("gone").then_some(())
    });
    let made = c
        .ctl(&[
            "create-volume",
            "--pool",
            "3",
            "--size",
            "16M",
            "--name",
            "v",
        ])
        .ok();
    let v = made.out.split_whitespace().nth(1).unwrap().to_string();
    let dry = c
        .ctl(&["pool", "delete", "--pool", "3", "--dry-run"])
        .expect(1);
    assert!(dry.has("holds these volumes") && dry.has(&v), "{}", dry.out);
    let refused = c.ctl(&["pool", "delete", "--pool", "3"]).expect(1);
    assert!(refused.has("holds 1 volume(s)"), "{}", refused.out);
    // In the trash, it still holds the pool.
    c.ctl(&["delete-volume", "--id", &v]).ok();
    c.ctl(&["pool", "delete", "--pool", "3"]).expect(1);
    c.ctl(&["trash", "purge", "--id", &v, "--wait", "60"]).ok();
    let dry = c.ctl(&["pool", "delete", "--pool", "3", "--dry-run"]).ok();
    assert!(dry.has("holds nothing"), "{}", dry.out);
    let del = c.ctl(&["pool", "delete", "--pool", "3"]).ok();
    assert!(del.has("pool 3 deleted"), "{}", del.out);
    wait_for("pool 3 out of the map", 10, || {
        (!c.ctl(&["pools"]).has("gone")).then_some(())
    });
    c.ctl(&["pool", "delete", "--pool", "3"]).expect(1);
    c.ctl(&["pool", "delete", "--pool", "0"]).expect(1);
    c.ctl(&["pool", "delete"]).expect(2);
    let again = c
        .ctl(&["pool", "create", "--name", "gone", "--classes", "file"])
        .ok();
    assert!(again.has("pool 4 gone made"), "{}", again.out);
    wait_for("the delete in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "DeletePool"]).ok();
        (a.has("pool 3") && a.has("ok, map epoch")).then_some(())
    });
}

/// D176: `pool delete --force` deletes what the pool holds first, as
/// an operation: a volume with a snapshot, its clone, and a volume in the
/// trash, each audited; then the pool.
#[test]
fn a_forced_pool_delete_takes_its_volumes_with_it() {
    let c = Cluster::all_in_one("forcepool", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&["pool", "create", "--name", "doomed", "--classes", "file"])
        .ok();
    wait_for("pool 3 in the map", 10, || {
        c.ctl(&["pools"]).has("doomed").then_some(())
    });
    let id_of = |r: &Run| r.out.split_whitespace().nth(1).unwrap().to_string();
    let v = id_of(
        &c.ctl(&[
            "create-volume",
            "--pool",
            "3",
            "--size",
            "16M",
            "--name",
            "v",
        ])
        .ok(),
    );
    c.ctl(&["snapshot", "create", "--id", &v, "--name", "s"])
        .ok();
    let k = id_of(
        &c.ctl(&["clone-volume", "--id", &v, "--epoch", "1", "--name", "k"])
            .ok(),
    );
    let t = id_of(
        &c.ctl(&[
            "create-volume",
            "--pool",
            "3",
            "--size",
            "16M",
            "--name",
            "t",
        ])
        .ok(),
    );
    c.ctl(&["delete-volume", "--id", &t]).ok();
    let dry = c
        .ctl(&["pool", "delete", "--pool", "3", "--dry-run"])
        .expect(1);
    assert!(dry.has(&v) && dry.has(&k) && dry.has(&t), "{}", dry.out);
    let del = c
        .ctl(&["pool", "delete", "--pool", "3", "--force", "--wait", "120"])
        .ok();
    assert!(
        del.has("deleting these volumes") && del.has("pool 3 deleted"),
        "{}",
        del.out
    );
    wait_for("pool 3 out of the map", 10, || {
        (!c.ctl(&["pools"]).has("doomed")).then_some(())
    });
    assert!(!c.ctl(&["trash", "list"]).ok().has(&t));
    wait_for("each volume's delete in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "PurgeFromTrash"]).ok();
        [&v, &k, &t]
            .iter()
            .all(|id| a.has(&format!("volume {id} (pool 3 deleted)")))
            .then_some(())
    });
    // The operation is stored done before its audit entry is written.
    wait_for("the forced delete done in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "DeletePool"]).ok();
        (a.has("pool 3 force") && a.has("done")).then_some(())
    });
}

/// §27.5, D173, D187: `hsctl pool set --pgs` doubles a pool's PG
/// count, splitting PG by PG while volumes are written; the new PGs then
/// move to their own devices; what was written before and during the
/// split reads back, also after a node restarts; a count that isn't
/// twice the pool's is refused; audited.
#[test]
fn a_pool_splits_its_pgs_in_place() {
    let mut c = Cluster::all_in_one("split", 3);
    let made = c
        .ctl(&["create-volume", "--size", "32M", "--name", "v"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let block =
        |seed: u32| -> Vec<u8> { (0..(8u32 << 20)).map(|i| (i % 249 + seed) as u8).collect() };
    let (before, during) = (block(1), block(2));
    let write = |c: &Cluster, data: &[u8], off: &str, name: &str| {
        let f = c.scratch.path(name);
        std::fs::write(&f, data).unwrap();
        c.ctl(&[
            "write-volume",
            "--id",
            &id,
            "--offset",
            off,
            "--file",
            f.to_str().unwrap(),
        ])
        .ok();
    };
    let read = |c: &Cluster, off: &str| -> Vec<u8> {
        let f = c.scratch.path("read.raw");
        c.ctl(&[
            "read-volume",
            "--id",
            &id,
            "--offset",
            off,
            "--size",
            &(8u32 << 20).to_string(),
            "--out",
            f.to_str().unwrap(),
        ])
        .ok();
        std::fs::read(&f).unwrap()
    };
    write(&c, &before, "0", "before.raw");
    c.ctl(&["pool", "set", "--pool", "1", "--pgs", "100"])
        .expect(1);
    c.ctl(&["pool", "set", "--pool", "0", "--pgs", "128"])
        .expect(1);
    let set = c.ctl(&["pool", "set", "--pool", "1", "--pgs", "128"]).ok();
    assert!(set.has("pool 1 splits to 128 PGs"), "{}", set.out);
    c.ctl(&["pool", "set", "--pool", "1", "--pgs", "128"])
        .expect(1);
    write(&c, &during, "16M", "during.raw");
    wait_for("pool 1 split to 128 PGs", 300, || {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).ok()?;
        let p = v["pools"]
            .as_array()?
            .iter()
            .find(|p| p["id"].as_u64() == Some(1))?
            .clone();
        (p["pg_count"].as_u64() == Some(128) && p["splitting"].as_bool() != Some(true))
            .then_some(())
    });
    // Then the new PGs move to their own devices, a few at a time (D173).
    wait_for(
        "every PG of pool 1 placed on its own, and clean",
        300,
        || {
            let s = c.ctl(&["status", "--json"]);
            let v: serde_json::Value = serde_json::from_str(&s.out).ok()?;
            let p = v["pools"]
                .as_array()?
                .iter()
                .find(|p| p["id"].as_u64() == Some(1))?
                .clone();
            (p["placement_count"].as_u64() == Some(128) && c.settled()).then_some(())
        },
    );
    assert!(!c.ctl(&["pools"]).ok().has("placed as"));
    let pgs = c.ctl(&["pgs", "--pool", "1", "--json"]).ok();
    let v: serde_json::Value = serde_json::from_str(&pgs.out).unwrap();
    assert_eq!(v["pgs"].as_array().unwrap().len(), 128);
    assert!(read(&c, "0") == before, "written before the split");
    assert!(read(&c, "16M") == during, "written during it");
    c.kill_node(1);
    c.start_node(1);
    wait_for("every PG clean after node 1 restarts", 120, || {
        c.settled().then_some(())
    });
    assert!(read(&c, "0") == before && read(&c, "16M") == during);
    wait_for("the split in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPool"]).ok();
        a.has("pool 1 pgs=128").then_some(())
    });
}

/// D174, D184: the map service doubles a pool's PG count while its
/// devices call for at least twice as many, one pool at a time, and the
/// new PGs move; a pool made with `--autoscale off` keeps its count until
/// it is turned on; the trial's own pools are sized so they don't split.
#[test]
fn the_autoscaler_grows_pools_that_ask_for_it() {
    let c = Cluster::all_in_one("autoscale", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    // Each pool's (PG count, placement count, splitting).
    let pool = |c: &Cluster, id: u64| -> Option<(u64, u64, bool)> {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).ok()?;
        let p = v["pools"]
            .as_array()?
            .iter()
            .find(|p| p["id"].as_u64() == Some(id))?
            .clone();
        Some((
            p["pg_count"].as_u64()?,
            p["placement_count"].as_u64()?,
            p["splitting"].as_bool().unwrap_or(false),
        ))
    };
    c.ctl(&[
        "pool",
        "create",
        "--name",
        "quiet",
        "--classes",
        "file",
        "--pgs",
        "16",
        "--autoscale",
        "off",
    ])
    .ok();
    // Three devices, three copies: about 100 PGs, so 16 grows to 64.
    c.ctl(&[
        "pool",
        "create",
        "--name",
        "grow",
        "--classes",
        "file",
        "--pgs",
        "16",
    ])
    .ok();
    wait_for("pool 4 grown to 64 PGs, all placed", 300, || {
        (pool(&c, 4) == Some((64, 64, false)) && c.settled()).then_some(())
    });
    assert_eq!(pool(&c, 3), Some((16, 16, false)), "autoscale off");
    assert!(c.ctl(&["pools"]).ok().has("pool 3: autoscale off"));
    // The trial's pools were sized for their devices.
    assert_eq!(pool(&c, 1).map(|p| p.0), Some(64));
    assert_eq!(pool(&c, 2).map(|p| p.0), Some(256));
    c.ctl(&["pool", "set", "--pool", "3", "--autoscale", "on"])
        .ok();
    wait_for("pool 3 grown to 64 PGs", 300, || {
        (pool(&c, 3) == Some((64, 64, false))).then_some(())
    });
    assert!(
        c.ctl(&["audit", "list", "--op", "SetPool"])
            .ok()
            .has("pool 3 autoscale=on")
    );
    assert!(
        c.meta_log().contains("pool 4 splits to 32 PGs"),
        "{}",
        c.meta_log()
    );
}

/// D188, D189: a cache pool keeps what it holds across a split, the
/// moves of its new PGs (backfilled, not started empty) and a restart of
/// every node, as an upgrade does, its PGs waiting for a node marked down
/// while it reopens; with a node down, reads of its PGs miss and a write
/// moves the PGs it touches.
#[test]
fn a_cache_pool_keeps_its_data_across_splits_and_restarts() {
    let mut c = Cluster::all_in_one("cachekeep", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    // On a slow host a node may be marked down at the start while its
    // device opens (I284); a cache PG written then moves and starts empty,
    // and its data is gone when the node comes up (CI). Every node is up
    // once health is ok.
    c.ctl(&["status", "--wait", "60"]).ok();
    c.ctl(&[
        "pool",
        "create",
        "--name",
        "hot",
        "--kind",
        "cache",
        "--classes",
        "file",
        "--pgs",
        "16",
        "--chunk",
        "65536",
        "--autoscale",
        "off",
    ])
    .ok();
    wait_for("pool 3 in the map", 10, || {
        c.ctl(&["pools"]).has("hot").then_some(())
    });
    let made = c
        .ctl(&[
            "create-volume",
            "--pool",
            "3",
            "--size",
            "16M",
            "--name",
            "c",
        ])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let data: Vec<u8> = (0..(8u32 << 20)).map(|i| (i % 241 + 3) as u8).collect();
    let src = c.scratch.path("cache.raw");
    std::fs::write(&src, &data).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    let read = |c: &Cluster| -> Vec<u8> {
        let f = c.scratch.path("cache.out");
        c.ctl(&[
            "read-volume",
            "--id",
            &id,
            "--size",
            &data.len().to_string(),
            "--out",
            f.to_str().unwrap(),
        ])
        .ok();
        std::fs::read(&f).unwrap()
    };
    assert!(read(&c) == data);
    c.ctl(&["pool", "set", "--pool", "3", "--pgs", "32", "--wait", "300"])
        .ok();
    wait_for("pool 3's new PGs placed, every PG clean", 300, || {
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).ok()?;
        let p = v["pools"]
            .as_array()?
            .iter()
            .find(|p| p["id"].as_u64() == Some(3))?
            .clone();
        (p["placement_count"].as_u64() == Some(32) && c.settled()).then_some(())
    });
    assert!(read(&c) == data, "after the split and the moves");
    // A restart keeps the data even when the node is marked down while
    // it reopens: its cache PGs wait for it (D189, I227). Each node is
    // started only once it is down.
    for n in 0..3 {
        c.kill_node(n);
        wait_for("the node's cache PGs waiting for it", 30, || {
            c.ctl(&["status"]).has("waiting up to 60 s").then_some(())
        });
        c.start_node(n);
        wait_for("every PG clean after the restart", 120, || {
            c.settled().then_some(())
        });
    }
    assert!(read(&c) == data, "after every node restarted");
    // A node down: its PGs wait, reads of them miss (a volume's read as
    // zeros, as from an empty device), and health warns. 64 KiB chunks
    // spread the volume over every node's PGs.
    c.kill_node(0);
    wait_for("pool 3's PGs waiting for node 0", 30, || {
        c.ctl(&["status"]).has("waiting up to 60 s").then_some(())
    });
    let chunks_like = |got: &[u8], want: &[u8]| -> (usize, usize) {
        let pairs = got.chunks(65536).zip(want.chunks(65536));
        let same = pairs.clone().filter(|(g, w)| g == w).count();
        let zero = pairs.filter(|(g, _)| g.iter().all(|b| *b == 0)).count();
        (same, zero)
    };
    let (same, zero) = chunks_like(&read(&c), &data);
    assert!(
        same > 0 && zero > 0 && same + zero == 128,
        "{same} kept, {zero} missed"
    );
    // A write ends the wait of the PGs it touches: they move, empty, and
    // take it.
    let newer: Vec<u8> = data.iter().map(|b| b.wrapping_add(1)).collect();
    std::fs::write(&src, &newer).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    assert!(read(&c) == newer, "written while node 0 was down");
    assert!(c.meta_log().contains("written while waiting"));
    // The node back, those PGs move back to it and start empty again, as
    // a cache PG that moved always has (D188): neither the old data nor
    // the write survives there, so they read as zeros until written again.
    c.start_node(0);
    wait_for("every PG clean with node 0 back", 120, || {
        c.settled().then_some(())
    });
    let (same, zero) = chunks_like(&read(&c), &newer);
    assert!(
        same > 0 && zero > 0 && same + zero == 128,
        "{same} kept, {zero} missed"
    );
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    assert!(read(&c) == newer, "written again");
}

/// D163, D171: `hsctl pool create` makes a pool on its classes,
/// with about 100 PGs per device per copy; volumes and I/O go to it;
/// a pool without classes, a name in use and classes with too few hosts
/// are refused; audited.
#[test]
fn a_pool_is_made_on_its_classes() {
    let c = Cluster::all_in_one("mkpool", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    let made = c
        .ctl(&["pool", "create", "--name", "fast", "--classes", "file"])
        .ok();
    // Pools 0, 1 and 2 are the trial's; 3 devices, 3 copies: 100, so 128.
    assert!(made.has("pool 3 fast made, 128 PGs"), "{}", made.out);
    wait_for("pool 3 in the map", 10, || {
        c.ctl(&["pools"]).has("fast").then_some(())
    });
    let pools = c.ctl(&["pools"]).ok();
    assert!(pools.has("fast") && pools.has(" file"), "{}", pools.out);
    c.ctl(&["io-test", "--pool", "3", "--mib", "4"]).ok();
    c.ctl(&["pool", "create", "--name", "x"]).expect(2);
    c.ctl(&["pool", "create", "--name", "fast", "--classes", "file"])
        .expect(1);
    let narrow = c
        .ctl(&["pool", "create", "--name", "y", "--classes", "nvme"])
        .expect(1);
    assert!(narrow.has("span 0 host(s)"), "{}", narrow.out);
    wait_for("the pool in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "CreatePool"]).ok();
        a.has("pool fast replicated copies=3 classes=file")
            .then_some(())
    });
}

/// D158: each device's weight follows its capacity in TiB, from its own
/// reports; an operator's weight stays, marked, until set back to auto.
#[test]
fn weights_follow_capacity_or_are_set() {
    let c = Cluster::all_in_one("weights", 3);
    // (id, weight, fixed, reported bytes) of each device.
    let devices = || -> Vec<(u64, f64, bool, Option<u64>)> {
        // Exit status 1 while health is an error, as it is while PGs are
        // fenced for a new map on a slow runner: read it anyway.
        let s = c.ctl(&["status", "--json"]);
        let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
        v["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|n| n["devices"].as_array().unwrap().clone())
            .map(|d| {
                (
                    d["id"].as_u64().unwrap_or(0),
                    d["weight"].as_f64().unwrap_or(0.0),
                    d["weight_fixed"].as_bool().unwrap_or(false),
                    // uint64 is a string in protobuf's JSON.
                    d["total_bytes"]
                        .as_str()
                        .and_then(|t| t.parse().ok())
                        .or(d["total_bytes"].as_u64()),
                )
            })
            .collect()
    };
    let capacity = |bytes: u64| bytes as f64 / (1u64 << 40) as f64;
    let near = |a: f64, b: f64| (a - b).abs() <= b / 100.0;
    wait_for("weights from capacity", 20, || {
        devices()
            .iter()
            .all(|(_, w, fixed, t)| !fixed && t.is_some_and(|t| near(*w, capacity(t))))
            .then_some(())
    });
    let (id, _, _, total) = devices()[0];
    let id = id.to_string();
    let set = c.ctl(&["weight", "--device", &id, "--weight", "0.5"]).ok();
    assert!(set.has("weight 0.5000, kept as set"), "{}", set.out);
    // Published once fenced, as out and in are.
    let device = || {
        devices()
            .into_iter()
            .find(|d| d.0.to_string() == id)
            .unwrap()
    };
    wait_for("the weight set", 10, || {
        let d = device();
        (d.1 == 0.5 && d.2).then_some(())
    });
    let n = c.ctl(&["nodes"]).ok();
    assert!(
        n.has(" 0.5000* ") && n.has("weight set with hsctl weight"),
        "{}",
        n.out
    );
    let auto = c.ctl(&["weight", "--device", &id, "--weight", "auto"]).ok();
    assert!(auto.has("following its capacity"), "{}", auto.out);
    wait_for("the weight back to auto", 10, || {
        let d = device();
        (!d.2 && near(d.1, capacity(total.unwrap()))).then_some(())
    });
    assert!(!c.ctl(&["nodes"]).ok().has("*"));
    c.ctl(&["weight", "--device", &id, "--weight", "-1"])
        .expect(2);
    c.ctl(&["weight", "--device", &id]).expect(2);
    c.ctl(&["weight", "--device", "999", "--weight", "1"])
        .expect(1);
    // Audited, as every change; the log's writer reaches .meta every
    // second.
    wait_for("both changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetDeviceWeight"]).ok();
        (a.has("weight=0.5") && a.has("weight=auto")).then_some(())
    });
}

/// D27: past `full`, a device refuses what would grow its used space,
/// and overwrites go on; the ratios are shown, set and checked. Each
/// device's and pool's fullness shows in health, the tables and the audit
/// log, and nothing new is made in a full pool.
#[test]
fn a_full_device_refuses_growth_only() {
    let c = Cluster::all_in_one("full", 3);
    // A node whose device opens slowly on a shared runner disk is down
    // for a moment at the start (I284, I307): health ok first.
    c.ctl(&["status", "--wait", "60"]).ok();
    let r = c.ctl(&["full-ratios"]).ok();
    assert!(
        r.has("nearfull 85%  backfillfull 90%  full 95%"),
        "{}",
        r.out
    );
    let bad = c.ctl(&["full-ratios", "--nearfull", "96"]).expect(1);
    assert!(bad.has("nearfull < backfillfull < full"), "{}", bad.out);
    c.ctl(&["full-ratios", "--full", "x"]).expect(2);
    c.ctl(&["full-ratios", "--device", "0"]).expect(2);
    // The most any device has used, as a percentage of its data area.
    // Only devices are read: health may be a warning by now (PGs
    // backfilling once devices are weighted, #345), and `status` exits 1.
    let used = || -> f64 {
        let s = c.ctl(&["status", "--json"]);
        assert!(s.code == 0 || s.code == 1, "status: {}", s.out);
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
    let made = c
        .ctl(&["create-volume", "--size", "1G", "--name", "filling"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let chunk = 32u64 << 20;
    let src = c.scratch.path("chunk.raw");
    std::fs::write(&src, hyperstor_test::vhost::pattern(7, chunk as usize)).unwrap();
    let write = |at: u64| {
        c.ctl(&[
            "write-volume",
            "--id",
            &id,
            "--file",
            src.to_str().unwrap(),
            "--offset",
            &(at * chunk).to_string(),
            "--map",
            &c.map,
        ])
    };
    // Past 52 % on every device (each holds a copy of everything), as the
    // devices report it every few seconds.
    let mut next = 0;
    while used() < 52.0 {
        let had = used();
        for _ in 0..4 {
            write(next).ok();
            next += 1;
        }
        assert!(next * chunk < 1 << 30, "the volume filled first");
        wait_for("a space report", 15, || (used() > had).then_some(()));
    }
    let set = c
        .ctl(&[
            "full-ratios",
            "--nearfull",
            "50",
            "--backfillfull",
            "50.5",
            "--full",
            "51",
        ])
        .ok();
    assert!(
        set.has("nearfull 50%  backfillfull 50.5%  full 51%"),
        "{}",
        set.out
    );
    // Published once fenced: new blocks are refused, once devices have it.
    // Each try a chunk never written: one written before the devices had
    // the ratio would let the next try through as an overwrite.
    let written = next;
    wait_for("new blocks refused", 20, || {
        next += 1;
        (write(next).code != 0).then_some(())
    });
    write(0).ok();
    write(written - 1).ok();
    let st = wait_for("health to say so", 20, || {
        let st = c.ctl(&["status"]);
        st.has("full: ").then_some(st)
    });
    assert!(
        st.has("health  error") && st.has("it refuses new data"),
        "{}",
        st.out
    );
    let pools = c.ctl(&["pools"]).ok();
    assert!(pools.has("  full (device "), "{}", pools.out);
    assert!(c.ctl(&["nodes"]).ok().has(" in full"));
    let refused = c
        .ctl(&["create-volume", "--size", "4M", "--name", "more"])
        .expect(1);
    assert!(refused.has("pool 1 is full: device "), "{}", refused.out);
    let snap = c.ctl(&["snapshot", "create", "--id", &id]).expect(1);
    assert!(snap.has("pool 1 is full"), "{}", snap.out);
    c.ctl(&["full-ratios", "--full", "95"]).ok();
    wait_for("new blocks taken again", 20, || {
        next += 1;
        (write(next).code == 0).then_some(())
    });
    // Still past nearfull and backfillfull, both 50 % or so.
    wait_for("the pool nearfull", 20, || {
        c.ctl(&["pools"])
            .ok()
            .has("  nearfull (device ")
            .then_some(())
    });
    c.ctl(&["create-volume", "--size", "4M", "--name", "more"])
        .ok();
    c.ctl(&["snapshot", "create", "--id", &id]).ok();
    wait_for("the changes in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetFullRatios"]).ok();
        (a.has("full=51") && a.has("full=95")).then_some(())
    });
    wait_for("devices' fullness in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "DeviceFullness"]).ok();
        (a.has("full, was ") && a.has("backfillfull, was full")).then_some(())
    });
}

/// D115: a full pool whose trash is set to `purge` purges its oldest
/// trash, one item at a time, until it is no longer full; one set to
/// `keep` (the default) keeps it.
#[test]
fn a_full_pool_purges_its_oldest_trash() {
    let c = Cluster::all_in_one("trashfull", 3);
    let used = || -> f64 {
        // Exits 1 while health is an error, as it is once full.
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
    let chunk = 32u64 << 20;
    let src = c.scratch.path("chunk.raw");
    std::fs::write(&src, hyperstor_test::vhost::pattern(9, chunk as usize)).unwrap();
    let make = |name: &str| {
        let made = c
            .ctl(&["create-volume", "--size", "1G", "--name", name])
            .ok();
        made.out.split_whitespace().nth(1).unwrap().to_string()
    };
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
        .ok();
    };
    // The older volume takes the devices past 52 %; the newer holds one
    // chunk. Both go to the trash, kept a day.
    let old = make("old");
    let mut next = 0;
    while used() < 52.0 {
        let had = used();
        for _ in 0..4 {
            write(&old, next);
            next += 1;
        }
        assert!(next * chunk < 1 << 30, "the volume filled first");
        wait_for("a space report", 15, || (used() > had).then_some(()));
    }
    let newer = make("newer");
    write(&newer, 0);
    // Trashed in different seconds, as the trash records them.
    c.ctl(&["delete-volume", "--id", &old]).ok();
    std::thread::sleep(std::time::Duration::from_secs(2));
    c.ctl(&["delete-volume", "--id", &newer]).ok();
    c.ctl(&[
        "full-ratios",
        "--nearfull",
        "50",
        "--backfillfull",
        "50.5",
        "--full",
        "51",
    ])
    .ok();
    wait_for("the pool full", 20, || {
        c.ctl(&["pools"]).ok().has("  full (device ").then_some(())
    });
    // Kept: the default.
    std::thread::sleep(std::time::Duration::from_secs(6));
    let l = c.ctl(&["trash", "list"]).ok();
    assert!(l.has(&old) && l.has(&newer), "{}", l.out);
    // Purged, the oldest first, until the pool is no longer full.
    c.ctl(&["trash", "settings", "--pool", "1", "--on-full", "purge"])
        .ok();
    // While the purge deletes, listing the trash reads volume headers
    // from devices busy with its deletes: on a slow host a call can fail,
    // and is tried again (CI).
    wait_for("the oldest purged", 60, || {
        let l = c.ctl(&["trash", "list"]);
        (l.code == 0 && !l.has(&old)).then_some(())
    });
    wait_for("the pool no longer full", 30, || {
        let p = c.ctl(&["pools"]);
        (p.code == 0 && !p.has("  full (device ")).then_some(())
    });
    std::thread::sleep(std::time::Duration::from_secs(12));
    let l = c.ctl(&["trash", "list"]).ok();
    assert!(
        l.has(&newer),
        "only the oldest is purged: {}\n{}",
        l.out,
        c.ctl(&["op", "list", "--json"]).ok().out
    );
    let ops = c.ctl(&["op", "list", "--json"]).ok();
    assert!(
        ops.has("\"created_by\":\"map-service/purger\"")
            && ops.has(&format!("volume {old}"))
            && !ops.has(&format!("volume {newer}")),
        "{}",
        ops.out
    );
    c.ctl(&["create-volume", "--size", "4M", "--name", "more"])
        .ok();
}

/// I203: each device's superblock names its device and cluster. A node
/// given another node's device (swapped paths) refuses it and says whose
/// it is, writing nothing; with the paths put right it serves again.
#[test]
fn a_swapped_device_is_refused() {
    let mut c = Cluster::all_in_one("swap", 3);
    c.kill_node(1);
    c.kill_node(2);
    let (one, two, tmp) = (
        c.data_dir().join("node-1.img"),
        c.data_dir().join("node-2.img"),
        c.data_dir().join("swap.img"),
    );
    let swap = || {
        std::fs::rename(&one, &tmp).unwrap();
        std::fs::rename(&two, &one).unwrap();
        std::fs::rename(&tmp, &two).unwrap();
    };
    swap();
    // A rename keeps the time it was last written.
    let written = || std::fs::metadata(&one).unwrap().modified().unwrap();
    let before = written();
    c.start_node(1);
    let want = format!(
        "device 1000: the device holds device 2000 of cluster {}, not device 1000 of cluster {}",
        c.cluster_id, c.cluster_id
    );
    wait_for("node 1 to refuse node 2's device", 20, || {
        c.node_log(1).contains(&want).then_some(())
    });
    assert!(
        c.node_log(1).contains("reactor failed"),
        "{}",
        c.node_log(1)
    );
    assert_eq!(written(), before, "the refused device was written");
    c.kill_node(1);
    swap();
    c.start_node(1);
    c.start_node(2);
    let s = c.ctl(&["status", "--wait", "60"]).ok();
    assert!(s.has("health  ok"), "{}", s.out);
}

#[test]
fn io_on_every_pool() {
    let c = Cluster::all_in_one("io", 3);
    let r = c.ctl(&["io-test", "--mib", "8"]).ok();
    assert!(r.has("read and verified"), "{}", r.out);
    c.ctl(&["io-test", "--pool", "2", "--mib", "4"]).ok();
}

/// Out: PGs run degraded (three copies need three hosts) and I/O goes on;
/// in: back to clean. An unknown device is refused.
#[test]
fn out_and_in_settle() {
    let c = Cluster::all_in_one("outin", 3);
    assert!(
        c.ctl(&["out", "--node", "2", "--wait", "30"])
            .ok()
            .has("PGs settled")
    );
    let s = c.ctl(&["status"]).expect(1);
    assert!(
        s.has("device(s) down or out") && s.has("PG(s) degraded"),
        "{}",
        s.out
    );
    // Every PG of three copies on three hosts lost one.
    let g = c.ctl(&["pg-grid", "--pool", "1"]).ok();
    assert!(g.has(&"d".repeat(64)), "{}", g.out);
    c.ctl(&["io-test", "--mib", "4"]).ok();
    assert!(
        c.ctl(&["in", "--node", "2", "--wait", "30"])
            .ok()
            .has("PGs settled")
    );
    c.ctl(&["status", "--wait", "30"]).ok();
    let r = c.ctl(&["out", "--device", "999999"]).expect(1);
    assert!(r.has("no device 999999"), "{}", r.out);
}

/// A killed node is marked down within about a second (D48), status
/// says so and exits 1, I/O goes on with two copies; started again, it
/// is refilled and health returns to ok.
#[test]
fn a_killed_node_is_reported_and_comes_back() {
    let mut c = Cluster::all_in_one("kill", 3);
    c.ctl(&["io-test", "--mib", "4"]).ok();
    c.kill_node(2);
    // Down, and settled at warn: while the map moves the dead node's PGs
    // a slow host can show error for a moment (CI).
    wait_for("node 2 down, writes going on", 20, || {
        let r = c.ctl(&["status"]);
        (r.code == 1 && r.has("node(s) down: 2") && r.has("health  warn")).then_some(r)
    });
    c.ctl(&["io-test", "--mib", "4"]).ok();
    c.start_node(2);
    c.ctl(&["status", "--wait", "60"]).ok();
    c.ctl(&["io-test", "--mib", "4"]).ok();
}

/// #546: recovery logs each copy it changes. Objects written while a node
/// was down are brought to its copies when it comes back, by peering (a
/// line per object) or backfill (a line per PG), and those lines name the
/// pool, PG and target device.
#[test]
fn recovery_logs_the_copies_it_changes() {
    let mut c = Cluster::all_in_one("recoverylog", 3);
    let made = c
        .ctl(&["create-volume", "--size", "8M", "--name", "logged"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let src = c.scratch.path("logged.raw");
    std::fs::write(&src, vec![1u8; 4 << 20]).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    c.kill_node(2);
    wait_for("node 2 down", 20, || {
        c.ctl(&["status"]).has("node(s) down: 2").then_some(())
    });
    std::fs::write(&src, vec![2u8; 4 << 20]).unwrap();
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    c.start_node(2);
    wait_for("every PG clean with node 2 back", 120, || {
        c.settled().then_some(())
    });
    let logs: String = (0..3).map(|n| c.node_log(n)).collect();
    let peering = logs.lines().any(|l| {
        l.contains("peering: pool ")
            && l.contains("replaced device ")
            && l.contains("copy of object ")
            && l.contains("lineage ")
    });
    let backfill = logs
        .lines()
        .any(|l| l.contains("backfill: pool ") && l.contains(" PG ") && l.contains("sent device "));
    assert!(
        peering || backfill,
        "no recovery line in the nodes' logs:\n{logs}"
    );
}

/// A node that comes back isn't reported silent again (D40): its peers
/// forget its old silence, so it goes down once, for the kill, and stays
/// up after. The map service says why each change happened.
#[test]
fn a_returning_node_goes_down_once() {
    let mut c = Cluster::all_in_one("return", 3);
    // Liveness that a loaded host's pauses don't trip (#565): a 3 s
    // heartbeat timeout and 2 s peer reports, not 800 ms and 600 ms. Under
    // load the returned node missed a heartbeat and went down a second
    // time, which flap damping rightly reports (D149), so health never got
    // back to ok. Peers still report before the timeout, as deployed.
    let slow = ["--peer-timeout-ms", "2000"];
    c.stop_meta();
    c.start_meta_with(&["--down-after-ms", "3000"]);
    for n in 0..3 {
        c.kill_node(n);
        c.start_node_with(n, &slow);
    }
    // On a slow host every node may be marked down once at the start, by
    // the heartbeat timeout, while its device opens (I198), and up again
    // later (not a flap, I284): what is checked is the kill and the
    // return, so the log is counted from once the cluster is healthy (CI).
    c.ctl(&["status", "--wait", "60"]).ok();
    let before = c.meta_log().lines().count();
    c.kill_node(2);
    wait_for("node 2 down", 20, || {
        c.ctl(&["status"]).has("node(s) down: 2").then_some(())
    });
    c.start_node_with(2, &slow);
    c.ctl(&["status", "--wait", "60"]).ok();
    // Long enough for stale reports to have done their damage.
    std::thread::sleep(std::time::Duration::from_secs(3));
    let log = std::fs::read_to_string(&c.meta_log).unwrap();
    let changes: Vec<&str> = log
        .lines()
        .skip(before)
        .filter(|l| l.starts_with("hyperstor-meta: node 2 "))
        .collect();
    assert_eq!(
        changes.iter().filter(|l| l.contains(" down (")).count(),
        1,
        "{changes:#?}"
    );
    // Its peers usually notice a dead node first (2 s here, before the
    // 3 s heartbeat timeout), but on a slow host the timeout can come
    // first (CI): either way it goes down once, held down 2 s (D149).
    assert!(
        (changes[0].contains("down (reported silent by nodes [0, 1]")
            || changes[0].contains("down (no heartbeat for "))
            && changes[0].ends_with("held down 2 s)"),
        "{changes:#?}"
    );
    assert!(
        changes
            .last()
            .unwrap()
            .contains("node 2 up (heartbeats again)"),
        "{changes:#?}"
    );
}

/// A node that comes back empty, as a rebuilt host does, is refilled
/// without anyone flapping: backfill keeps its peers busy, but pings
/// still get through, so no node is reported silent. On the pilot, a
/// rejoining host set off a cascade of every node reporting the others.
#[test]
fn an_empty_node_is_refilled_without_flapping() {
    let mut c = Cluster::all_in_one("refill", 3);
    let made = c
        .ctl(&["create-volume", "--size", "512M", "--name", "filler"])
        .ok();
    let id = made.out.split_whitespace().nth(1).unwrap().to_string();
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let data: Vec<u8> = (0..(384usize << 20))
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect();
    let src = c.scratch.path("filler.raw");
    std::fs::write(&src, &data).unwrap();
    drop(data);
    c.ctl(&["write-volume", "--id", &id, "--file", src.to_str().unwrap()])
        .ok();
    // Writing the filler on a loaded runner can hold a reactor past the
    // peer timeout, so a node may go down and come back before the kill;
    // D149 then warns "flapping" for 10 minutes (I200). What is checked is
    // the refill, so that is allowed, once every node is up again.
    let settled = |s: &str| {
        s.contains("health  ok")
            || s.contains("health  warn")
                && s.lines()
                    .filter(|l| l.starts_with("  "))
                    .all(|l| l.contains(" flapping ("))
    };
    wait_for("every node up before the kill", 90, || {
        settled(&c.ctl(&["status"]).out).then_some(())
    });
    c.kill_node(2);
    wait_for("node 2 down", 20, || {
        c.ctl(&["status"]).has("node(s) down: 2").then_some(())
    });
    let before = c.meta_log().lines().count();
    // Node 2's log starts afresh when it starts again.
    let node_before = [0, 1].map(|n| c.node_log(n).lines().count());
    for f in std::fs::read_dir(c.data_dir()).unwrap() {
        let p = f.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy().into_owned();
        if name.starts_with("node-2") && name.ends_with(".img") {
            std::fs::remove_file(&p).unwrap();
        }
    }
    c.start_node(2);
    let t = std::time::Instant::now();
    let mut status = String::new();
    while t.elapsed().as_secs() < 180 {
        status = c.ctl(&["status"]).out;
        if settled(&status) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    let log = c.meta_log();
    let changes: Vec<&str> = log
        .lines()
        .skip(before)
        .filter(|l| l.contains(" down (") || l.contains(" up ("))
        .collect();
    // Only node 2 comes back, and no one flaps (I187), except a node that
    // held its reactor long enough to be timed out since the kill: the
    // engine's I/O is synchronous on the reactor (I200), and a runner's
    // shared disk took 1.2–1.8 s for one call during the refill. Peers
    // ping every 100 ms, so a hold of 500 ms or more can leave a node
    // silent past the 600 ms peer timeout (a 589 ms hold did). Pings
    // drowned by backfill hold no reactor.
    let held = |n: u32| {
        let skip = node_before.get(n as usize).copied().unwrap_or(0);
        c.node_log(n)
            .lines()
            .skip(skip)
            .filter_map(|l| l.split("reactor held ").nth(1))
            .filter_map(|r| r.split(" ms").next()?.parse::<u64>().ok())
            .any(|ms| ms >= 500)
    };
    let unexplained: Vec<&str> = changes
        .iter()
        .skip(1)
        .copied()
        .filter(|l| {
            let n = l
                .split("node ")
                .nth(1)
                .and_then(|r| r.split(' ').next()?.parse::<u32>().ok());
            !n.is_some_and(held)
        })
        .collect();
    assert!(
        changes.first() == Some(&"hyperstor-meta: node 2 up (heartbeats again)")
            && unexplained.is_empty(),
        "only node 2 comes back; no one flaps: {changes:?}, not explained by a reactor held 500 ms or more: {unexplained:?}"
    );
    // So any flapping warning left is from before the kill.
    assert!(settled(&status), "{status}");
}

/// Volumes through the cluster API (D77): `hsctl` creates, lists
/// and deletes them; an id in use and a volume that isn't there are
/// refused.
#[test]
fn volumes_through_hsctl() {
    let c = Cluster::all_in_one("volumes", 3);
    let made = c
        .ctl(&["create-volume", "--size", "64M", "--name", "scratch"])
        .ok();
    let id = made
        .out
        .split_whitespace()
        .nth(1)
        .expect("volume ID created")
        .to_string();
    assert_eq!(id.len(), 32, "{}", made.out);
    c.ctl(&[
        "create-volume",
        "--size",
        "1G",
        "--name",
        "fixed",
        "--id",
        "00000000000000000000000000000abc",
    ])
    .ok();
    let l = c.ctl(&["volumes"]).ok();
    assert!(
        l.has(&id) && l.has("scratch") && l.has("67108864"),
        "{}",
        l.out
    );
    assert!(
        l.has("00000000000000000000000000000abc") && l.has("fixed"),
        "{}",
        l.out
    );
    let r = c
        .ctl(&["create-volume", "--size", "1G", "--id", "abc"])
        .expect(1);
    assert!(r.has("exists"), "{}", r.out);
    c.ctl(&["delete-volume", "--id", &id, "--force"]).ok();
    let l = c.ctl(&["volumes", "--json"]).ok();
    assert!(!l.has(&id) && l.has("fixed"), "{}", l.out);
    let r = c.ctl(&["delete-volume", "--id", &id]).expect(1);
    assert!(r.has("no volume"), "{}", r.out);
    c.ctl(&["volumes", "--force"]).expect(2);
    c.ctl(&["create-volume", "--size", "1000", "--name", "odd"])
        .expect(1);
}

/// Snapshots through `hsctl` (10-volumes.md §10.3, §10.4): taken,
/// listed, cloned, refused deletion while the clone depends on them,
/// flattened, rolled back and deleted; a consistency group taken and
/// deleted.
#[test]
fn snapshots_through_hsctl() {
    let c = Cluster::all_in_one("snapshots", 3);
    let id_of = |r: &hyperstor_test::Run| r.out.split_whitespace().nth(1).unwrap().to_string();
    let v = id_of(
        &c.ctl(&["create-volume", "--size", "64M", "--name", "v"])
            .ok(),
    );
    let w = id_of(
        &c.ctl(&["create-volume", "--size", "64M", "--name", "w"])
            .ok(),
    );
    let s = c
        .ctl(&["snapshot", "create", "--id", &v, "--name", "first"])
        .ok();
    assert!(s.has("snapshot 1 of volume"), "{}", s.out);
    let l = c.ctl(&["snapshot", "list", "--id", &v]).ok();
    assert!(l.has("first") && l.has("active"), "{}", l.out);
    let k = c
        .ctl(&["clone-volume", "--id", &v, "--epoch", "1", "--name", "k"])
        .ok();
    assert!(k.has("created"), "{}", k.out);
    let kid = id_of(&k);
    assert!(c.ctl(&["volumes"]).ok().has(&kid));
    let r = c
        .ctl(&["snapshot", "delete", "--id", &v, "--epoch", "1"])
        .expect(1);
    assert!(r.has("in_use"), "{}", r.out);
    // A flatten is an operation (D121): its id at once, then followed.
    let f = c
        .ctl(&["flatten-volume", "--id", &kid, "--wait", "120"])
        .ok();
    assert!(
        f.has(&format!("volume {kid} flattening: operation "))
            && f.has(&format!("flatten volume {kid}: done")),
        "{}",
        f.out
    );
    c.ctl(&["snapshot", "create", "--id", &v, "--name", "second"])
        .ok();
    let r = c.ctl(&["rollback-volume", "--id", &v, "--epoch", "1"]).ok();
    assert!(r.has("rolled back to snapshot 1"), "{}", r.out);
    // Not to the newest: a new branch, which depends on snapshot 1 until
    // flattened.
    c.ctl(&["snapshot", "delete", "--id", &v, "--epoch", "1"])
        .expect(1);
    c.ctl(&["flatten-volume", "--id", &v, "--wait", "120"]).ok();
    c.ctl(&["snapshot", "delete", "--id", &v, "--epoch", "1"])
        .ok();
    let l = c.ctl(&["snapshot", "list", "--id", &v, "--json"]).ok();
    assert!(!l.has("\"first\"") && l.has("\"second\""), "{}", l.out);
    // A group of both volumes, then gone.
    let ids = format!("{v},{w}");
    let g = c
        .ctl(&["snapshot", "group", "--ids", &ids, "--name", "vm"])
        .ok();
    assert!(g.has("group ") && g.has(&w), "{}", g.out);
    let gid = g.out.split_whitespace().nth(1).unwrap().to_string();
    assert!(c.ctl(&["snapshot", "list", "--id", &w]).ok().has(&gid));
    c.ctl(&["snapshot", "group-delete", "--group", &gid]).ok();
    assert!(!c.ctl(&["snapshot", "list", "--id", &w]).ok().has(&gid));
    // Flags only where they belong.
    c.ctl(&["snapshot", "delete", "--id", &v]).expect(2);
    c.ctl(&["volumes", "--epoch", "1"]).expect(2);
}

/// D224, D226: scrub's settings are each pool's, set with `scrub set`;
/// weakening them is refused without a reason, kept in the audit log, and
/// health warns while they are weaker than the defaults.
#[test]
fn scrub_settings_are_set_and_weakening_needs_a_reason() {
    let c = Cluster::all_in_one("scrubset", 3);
    // A node whose device opens slowly on a shared runner disk is down
    // for a moment at the start (I284, I307): health ok first.
    c.ctl(&["status", "--wait", "60"]).ok();
    let r = c
        .ctl_again(&[
            "scrub",
            "set",
            "--pool",
            "1",
            "--hours",
            "12",
            "--deep-every",
            "3",
        ])
        .ok();
    assert!(
        r.has("pool 1: scrub every 12 hours, deep every 3 passes, holes repaired"),
        "{}",
        r.out
    );
    // Published once fenced, as every map change. Status exits 1 while
    // health warns, as it may here on a loaded host: a node first heard
    // just after the wait above is marked down, then up, and every PG
    // backfills for a while (#690). Only the settings are checked here.
    wait_for("the settings in the published map", 20, || {
        let s = c.ctl(&["status", "--json"]);
        assert!(s.code == 0 || s.code == 1, "{}", s.out);
        (s.has("\"hours\":12") && s.has("\"deep_every\":3")).then_some(())
    });
    // Weaker than the defaults: refused without a reason, saying what.
    let refused = c
        .ctl(&["scrub", "set", "--pool", "1", "--hole-repair", "report"])
        .expect(1);
    assert!(
        refused.has("holes only reported") && refused.has("--reason"),
        "{}",
        refused.out
    );
    // Health ok again before the warning below is looked for.
    assert!(c.ctl(&["status", "--wait", "60"]).ok().has("health  ok"));
    let r = c
        .ctl_again(&[
            "scrub",
            "set",
            "--pool",
            "1",
            "--hole-repair",
            "report",
            "--reason",
            "dry run before a fix",
        ])
        .ok();
    assert!(
        r.has("weaker than the defaults: holes only reported"),
        "{}",
        r.out
    );
    wait_for("health to warn", 20, || {
        // Status exits 1 while health warns.
        let st = c.ctl(&["status"]);
        (st.has("health  warn") && st.has("scrub reduced: holes only reported")).then_some(())
    });
    wait_for("the change and its reason in the audit log", 20, || {
        let a = c
            .ctl(&["audit", "list", "--op", "WeakenScrubSettings"])
            .ok();
        (a.has("hole_repair=report") && a.has("dry run before a fix")).then_some(())
    });
    // Back to the defaults: no reason needed, and the warning goes.
    c.ctl_again(&["scrub", "set", "--pool", "1", "--hole-repair", "repair"])
        .ok();
    wait_for("the warning to go", 20, || {
        c.ctl(&["status"]).has("health  ok").then_some(())
    });
    // Out of range, and a reason with nothing to change.
    c.ctl(&["scrub", "set", "--pool", "1", "--hours", "1000"])
        .expect(1);
    c.ctl(&["scrub", "set", "--pool", "1", "--reason", "x"])
        .expect(2);
}

/// D227, D228: each pool's scrub and each PG's last scrubs, from the map
/// service's records. A new cluster has scrubbed nothing yet, and nothing
/// is overdue: its PGs count from when they were made.
#[test]
fn scrub_status_and_pgs_are_shown() {
    let c = Cluster::all_in_one("scrubstat", 3);
    // A node whose device opens slowly on a shared runner disk is down
    // for a moment at the start (I284, I307): health ok first.
    c.ctl(&["status", "--wait", "60"]).ok();
    let r = c.ctl(&["scrub", "status"]).ok();
    assert!(
        r.has("POOL") && r.has("OVERDUE") && r.has(".meta") && r.has("last 7 days"),
        "{}",
        r.out
    );
    let j = c.ctl(&["scrub", "status", "--pool", "1", "--json"]).ok();
    assert!(
        j.has("\"pool\":1") && j.has("\"pg_count\":") && !j.has("\"overdue\":"),
        "{}",
        j.out
    );
    let pgs = c.ctl(&["scrub", "pgs", "--pool", "1"]).ok();
    assert!(
        pgs.has("1.0 ") && pgs.has("never") && pgs.has("FOUND"),
        "{}",
        pgs.out
    );
    let overdue = c.ctl(&["scrub", "pgs", "--pool", "1", "--overdue"]).ok();
    assert_eq!(overdue.out.lines().count(), 1, "{}", overdue.out);
    // A pool is needed, and only `scrub pgs` takes --overdue.
    c.ctl(&["scrub", "pgs"]).expect(2);
    c.ctl(&["scrub", "status", "--overdue"]).expect(2);
    c.ctl(&["scrub", "status", "--pool", "99"]).expect(1);
    // Nothing to warn of.
    assert!(c.ctl(&["status"]).ok().has("health  ok"));
}

/// D229: `scrub start` scrubs a pool's PGs now, as an operation that ends
/// once each reported a scrub, and is audited; not for cache pools.
#[test]
fn a_scrub_started_now_finishes_as_an_operation() {
    let c = Cluster::all_in_one("scrubnow", 3);
    let r = c
        .ctl(&["scrub", "start", "--pool", "1", "--deep", "--wait", "300"])
        .ok();
    assert!(r.has("scrubbing") && r.has("done"), "{}", r.out);
    let ops = c.ctl(&["op", "list"]).ok();
    assert!(ops.has("scrub") && ops.has("done"), "{}", ops.out);
    // Every PG of the pool has a deep scrub now.
    let pgs = c.ctl(&["scrub", "pgs", "--pool", "1"]).ok();
    let never: Vec<&str> = pgs
        .out
        .lines()
        .skip(1)
        .filter(|l| l.split_whitespace().nth(3) == Some("never"))
        .collect();
    assert!(never.is_empty(), "never scrubbed deep: {never:?}");
    let audit = c.ctl(&["audit", "list", "--op", "StartScrub"]).ok();
    assert!(audit.has("pool 1 scrub deep"), "{}", audit.out);
    // A cache pool isn't scrubbed; --deep is only for scrub start.
    let cache = c.ctl(&["scrub", "start", "--pool", "2"]).expect(1);
    assert!(cache.has("cache pool"), "{}", cache.out);
    c.ctl(&["scrub", "status", "--deep"]).expect(2);
    c.ctl(&["scrub", "start"]).expect(2);
}

/// D455: `hyperstor-install --api-addresses` serves the cluster API on more
/// addresses, each named in its certificate, so a client on another
/// network reaches it there over mutual TLS; an address not asked for
/// isn't served.
#[test]
fn the_api_is_served_on_the_addresses_asked_for() {
    let c = Cluster::all_in_one_with("apiaddrs", 3, &["--api-addresses", "127.0.0.2"]);
    let port = c.api.rsplit_once(':').unwrap().1.to_string();
    let env = std::fs::read_to_string(c.root.join("etc/hyperstor/meta.env")).unwrap();
    assert!(
        env.contains(&format!("--api 127.0.0.1:{port},127.0.0.2:{port} ")),
        "{env}"
    );
    assert!(
        c.meta_log().contains(&format!("127.0.0.2:{port}")),
        "{}",
        c.meta_log()
    );
    let at = |addr: &str| ctl_at(&c.bin, &format!("{addr}:{port}"), &c.pki(), &["status"]);
    let other = at("127.0.0.2");
    assert!(other.has("health"), "{}", other.out);
    assert!(at("127.0.0.1").has("health"));
    // Not asked for: nothing listens there.
    assert_ne!(at("127.0.0.3").code, 0);
}
