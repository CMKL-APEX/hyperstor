//! `hsctl dedup-estimate` (34-dedup.md §37.6): what deduplication and
//! compression would save, read from a running cluster's volumes without
//! changing them.

use hyperstor_test::*;

/// `n` bytes, every 4 KiB block different and incompressible.
fn noise(seed: u64, n: usize) -> Vec<u8> {
    let mut x = seed | 1;
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

/// The 4K row's cells: units, zero units and the four scopes' savings.
fn row_4k(out: &str) -> (u64, u64, Vec<f64>, f64) {
    let row: Vec<&str> = out
        .lines()
        .find(|l| l.trim_start().starts_with("4K "))
        .unwrap_or_else(|| panic!("no 4K row: {out}"))
        .split_whitespace()
        .collect();
    let pct = |s: &str| s.trim_end_matches('%').parse::<f64>().unwrap();
    (
        row[1].parse().unwrap(),
        row[2].parse().unwrap(),
        row[3..7].iter().map(|s| pct(s)).collect(),
        row[7].parse().unwrap(),
    )
}

/// Two volumes holding the same 8 MiB, a third holding zeros and a clone
/// of the first: across the cluster half the non-zero blocks go, none
/// within a volume; the clone's blocks, read through its parent, count
/// once; the zeros, dropped as written (D491), take no blocks to count;
/// the volumes keep no lease.
#[test]
fn dedup_estimate_counts_copies_across_volumes_once_per_clone_lineage() {
    let c = Cluster::all_in_one("dedupest", 3);
    c.ctl(&["status", "--wait", "60"]).ok();
    let make = |name: &str| {
        let r = c
            .ctl(&["create-volume", "--size", "16M", "--name", name])
            .ok();
        r.out.split_whitespace().nth(1).unwrap().to_string()
    };
    let (a, b, z) = (make("a"), make("b"), make("z"));
    let data = c.scratch.path("data.raw");
    std::fs::write(&data, noise(42, 8 << 20)).unwrap();
    let zeros = c.scratch.path("zeros.raw");
    std::fs::write(&zeros, vec![0u8; 4 << 20]).unwrap();
    for (id, f) in [(&a, &data), (&b, &data), (&z, &zeros)] {
        c.ctl(&["write-volume", "--id", id, "--file", f.to_str().unwrap()])
            .ok();
    }
    c.ctl(&["snapshot", "create", "--id", &a, "--name", "s"])
        .ok();
    let list = c.ctl(&["snapshot", "list", "--id", &a, "--json"]).ok();
    let v: serde_json::Value = serde_json::from_str(&list.out).unwrap();
    let epoch = &v["snapshots"][0]["epoch"];
    let epoch = epoch
        .as_u64()
        .or_else(|| epoch.as_str().and_then(|s| s.parse().ok()))
        .unwrap()
        .to_string();
    c.ctl(&[
        "clone-volume",
        "--id",
        &a,
        "--epoch",
        &epoch,
        "--name",
        "a-clone",
    ])
    .ok();

    let r = c.ctl(&["dedup-estimate", "--sample", "1"]).ok();
    // 2048 blocks of each copy; the clone reads a's.
    assert!(r.has("volumes 4,"), "{}", r.out);
    assert!(r.has("read through clone parents 2048"), "{}", r.out);
    let (units, zero, saved, lz4) = row_4k(&r.out);
    // z's zeros were dropped as written (D491): holes, not zero units.
    assert_eq!((units, zero), (4096, 0), "{}", r.out);
    // Branch, tenant, PG, cluster.
    assert_eq!(saved[0], 0.0, "{}", r.out);
    assert_eq!(saved[1], 50.0, "{}", r.out);
    assert!(saved[2] <= 50.0, "{}", r.out);
    assert_eq!(saved[3], 50.0, "{}", r.out);
    assert!(lz4 > 0.99, "{}", r.out);

    // One volume: nothing to share with itself.
    let r = c.ctl(&["dedup-estimate", "--id", &b, "--sample", "1"]).ok();
    let (units, _, saved, _) = row_4k(&r.out);
    assert_eq!((units, saved[3]), (2048, 0.0), "{}", r.out);

    // Read without a lease: each volume attaches as before.
    for id in [&a, &b] {
        c.ctl(&[
            "write-volume",
            "--id",
            id,
            "--file",
            zeros.to_str().unwrap(),
        ])
        .ok();
    }
    // Only its own command takes its options.
    let r = c.ctl(&["status", "--sample", "4"]);
    assert_eq!(r.code, 2, "{}", r.out);
}

/// Each device's id and reported format, from `status --json`.
fn formats(c: &Cluster) -> Vec<(u64, Option<u64>)> {
    let s = c.ctl(&["status", "--json"]);
    let v: serde_json::Value = serde_json::from_str(&s.out).unwrap();
    v["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|n| n["devices"].as_array().unwrap().clone())
        .map(|d| (d["id"].as_u64().unwrap_or(0), d["format"].as_u64()))
        .collect()
}

/// `hsctl pool set --dedup on|off [--cold-after S] [--dedup-every H]
/// [--dedup-rate R]` (34-dedup.md §37.10.7, D546): refused while a device of the pool lacks the on-device
/// index, naming it; once every device converted, on, shown by `status`
/// and `pools --json`, and audited. With a cold-after of 0, two volumes
/// holding the same data are deduplicated: the devices move to format 7
/// and both read back as written. `pool dedup undo` is refused while
/// dedup is on (D555); off is shown and audited, and then undo gives the
/// blocks back as an operation, the volumes reading as written.
/// `pool dedup sweep` (D571) starts the next sweep, audited; once the
/// pool is off and measured empty, it is refused.
#[test]
fn dedup_is_turned_on_and_off_with_hsctl() {
    let mut c = Cluster::all_in_one("dedupset", 3);
    c.ctl(&["status", "--wait", "60"]).ok();
    // Usage: a cold-after goes with --dedup on, and on|off only.
    c.ctl(&["pool", "set", "--pool", "1", "--cold-after", "60"])
        .expect(2);
    c.ctl(&["pool", "set", "--pool", "1", "--dedup", "yes"])
        .expect(2);
    let refused = c
        .ctl(&["pool", "set", "--pool", "1", "--dedup", "on"])
        .expect(1);
    assert!(
        refused.has("dedup needs the on-device index (format 6)"),
        "{}",
        refused.out
    );

    // To the on-device index: each node converts at its next start.
    c.ctl(&["device", "upgrade", "--all", "--index", "tree"])
        .ok();
    wait_for("the conversion published", 20, || {
        c.ctl(&["nodes"]).ok().has(">6").then_some(())
    });
    for n in 0..3 {
        c.kill_node(n);
        c.start_node(n);
    }
    wait_for("every device at format 6", 120, || {
        let f = formats(&c);
        f.iter().all(|d| d.1 == Some(6)).then_some(())
    });
    // Sweeps every 2 s, not daily, so savings are measured (D555).
    c.stop_meta();
    c.start_meta_with_env(&[], &[("HS_DEDUP_SWEEP_MS", "2000")]);
    c.ctl(&["status", "--wait", "120"]).ok();
    // The restarted map service learns the formats from the nodes again.
    wait_for("every device's format reported again", 120, || {
        let f = formats(&c);
        f.iter().all(|d| d.1 == Some(6)).then_some(())
    });

    let on = c
        .ctl(&[
            "pool",
            "set",
            "--pool",
            "1",
            "--dedup",
            "on",
            "--cold-after",
            "0",
        ])
        .ok();
    assert!(on.has("dedup on, cold after 0 s"), "{}", on.out);
    let s = c.ctl(&["status"]);
    assert!(s.has("pool 1: dedup on, cold after 0 s"), "{}", s.out);
    assert!(
        c.ctl(&["pools", "--json"])
            .ok()
            .has("\"dedup_cold_after\":0"),
    );
    wait_for("dedup on in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPool"]).ok();
        a.has("dedup=on cold-after=0").then_some(())
    });
    // The pace (D546): a round and rate set later keep the cold-after;
    // out of range is refused; they go with --dedup on.
    c.ctl(&["pool", "set", "--pool", "1", "--dedup-rate", "32"])
        .expect(2);
    let paced = c
        .ctl(&[
            "pool",
            "set",
            "--pool",
            "1",
            "--dedup",
            "on",
            "--dedup-every",
            "48",
            "--dedup-rate",
            "32",
        ])
        .ok();
    assert!(
        paced.has("dedup on, read again every 48 h, at 32 MiB/s a device"),
        "{}",
        paced.out
    );
    let s = c.ctl(&["status"]);
    assert!(
        s.has("pool 1: dedup on, cold after 0 s, read again every 48 h, at 32 MiB/s a device"),
        "{}",
        s.out
    );
    assert!(
        c.ctl(&["pools", "--json"])
            .ok()
            .has("\"dedup_rate_mib\":32"),
    );
    let slow = c
        .ctl(&[
            "pool",
            "set",
            "--pool",
            "1",
            "--dedup",
            "on",
            "--dedup-rate",
            "1025",
        ])
        .expect(1);
    assert!(slow.has("outside 1-1024"), "{}", slow.out);

    // Two volumes with the same 8 MiB: a pass converts their cold units,
    // which moves the devices holding them to format 7.
    let make = |name: &str| {
        let r = c
            .ctl(&["create-volume", "--size", "16M", "--name", name])
            .ok();
        r.out.split_whitespace().nth(1).unwrap().to_string()
    };
    let (a, b) = (make("a"), make("b"));
    let data = noise(7, 8 << 20);
    let src = c.scratch.path("data.raw");
    std::fs::write(&src, &data).unwrap();
    for id in [&a, &b] {
        c.ctl(&["write-volume", "--id", id, "--file", src.to_str().unwrap()])
            .ok();
    }
    wait_for("a device at format 7", 300, || {
        formats(&c).iter().any(|d| d.1 == Some(7)).then_some(())
    });
    for id in [&a, &b] {
        let out = c.scratch.path(&format!("back-{id}.raw"));
        c.ctl(&[
            "read-volume",
            "--id",
            id,
            "--size",
            "8M",
            "--out",
            out.to_str().unwrap(),
        ])
        .ok();
        assert!(
            std::fs::read(&out).unwrap() == data,
            "volume {id} reads back"
        );
    }

    // What dedup saved (D555): measured by a sweep, shown by `status`
    // and `pools`, at least the 8 MiB the second volume shares.
    let measured = || {
        let pools = c.ctl(&["pools", "--json"]).ok();
        let v: serde_json::Value = serde_json::from_str(&pools.out).unwrap();
        let p1 = v["pools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"].as_u64() == Some(1))
            .unwrap()
            .clone();
        let num = |k: &str| {
            p1[k]
                .as_u64()
                .or_else(|| p1[k].as_str().and_then(|s| s.parse().ok()))
        };
        Some((num("dedup_referenced_bytes")?, num("dedup_content_bytes")?))
    };
    wait_for("savings measured", 120, || {
        measured().filter(|(r, c)| *r >= c + (8 << 20))
    });
    let s = c.ctl(&["status"]).ok();
    assert!(
        s.has(", saved ") && s.has("of content objects) at sweep"),
        "{}",
        s.out
    );
    assert!(c.ctl(&["pools"]).ok().has(", saved "));
    let refused = c.ctl(&["pool", "dedup", "undo", "--pool", "1"]).expect(1);
    assert!(refused.has("has dedup on"), "{}", refused.out);
    // Cancelled, a sweep's operation says it was abandoned (D587). It may
    // complete first, a sweep of this small pool taking a second or two:
    // then the next is tried.
    let cancelled = (0..20).any(|_| {
        let s = c.ctl(&["pool", "dedup", "sweep", "--pool", "1"]).ok();
        let id = s
            .out
            .split(": operation ")
            .nth(1)
            .and_then(|r| r.split_whitespace().next())
            .expect("the sweep's operation")
            .to_string();
        c.ctl(&["op", "cancel", "--id", &id]);
        let op = wait_for("the sweep's operation ended", 60, || {
            // Exit status 1 for a cancelled one.
            let o = c.ctl(&["op", "get", "--id", &id, "-o", "yaml"]);
            (o.has("state: ") && !o.has("OPERATION_STATE_RUNNING")).then_some(o)
        });
        op.has("OPERATION_STATE_CANCELLED") && op.has("abandoned")
    });
    assert!(cancelled, "no sweep was cancelled in 20 tries");
    c.ctl(&["pool", "dedup", "undo"]).expect(2);
    // `--rate` goes with `undo` and `dedup-estimate` only (D566).
    c.ctl(&["pool", "set", "--pool", "1", "--rate", "4"])
        .expect(2);
    c.ctl(&["pool", "dedup", "redo", "--pool", "1"]).expect(2);
    let off = c
        .ctl(&["pool", "set", "--pool", "1", "--dedup", "off"])
        .ok();
    assert!(off.has("dedup off"), "{}", off.out);
    let s = c.ctl(&["status"]);
    assert!(!s.has("dedup on"), "{}", s.out);
    // Off, the pool keeps its rate for the sweeps that free its content
    // objects (D570), and takes another with dedup off.
    assert!(
        s.has("pool 1: dedup off, sweeps at 32 MiB/s a device, saved "),
        "{}",
        s.out
    );
    assert!(
        c.ctl(&["pools", "--json"])
            .ok()
            .has("\"dedup_rate_mib\":32")
    );
    let slower = c
        .ctl(&[
            "pool",
            "set",
            "--pool",
            "1",
            "--dedup",
            "off",
            "--dedup-rate",
            "8",
        ])
        .ok();
    assert!(
        slower.has("dedup off, sweeps at 8 MiB/s a device"),
        "{}",
        slower.out
    );
    assert!(
        c.ctl(&["status"])
            .ok()
            .has("pool 1: dedup off, sweeps at 8 MiB/s a device, saved ")
    );
    c.ctl(&["pool", "set", "--pool", "1", "--dedup-rate", "8"])
        .expect(2);
    c.ctl(&[
        "pool",
        "set",
        "--pool",
        "1",
        "--dedup",
        "off",
        "--cold-after",
        "60",
    ])
    .expect(2);
    wait_for("dedup off in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "SetPool"]).ok();
        (a.has("dedup=off") && a.has("dedup=off rate=8MiB/s")).then_some(())
    });

    // An undo's own rate is 1 to 1024 MiB/s (D566).
    let fast = c
        .ctl(&["pool", "dedup", "undo", "--pool", "1", "--rate", "1025"])
        .expect(1);
    assert!(fast.has("outside 1-1024"), "{}", fast.out);

    // Undo, with dedup off, within 8 MiB/s for the pool (D567): an operation that
    // gives the blocks back; both volumes still read as written, and it
    // is audited with its rate.
    let undo = wait_for("undo accepted", 30, || {
        let r = c.ctl(&[
            "pool", "dedup", "undo", "--pool", "1", "--rate", "8", "--wait", "300",
        ]);
        if r.code != 0 {
            eprintln!("undo: exit {}: {}", r.code, r.out);
        }
        (r.code == 0).then_some(r)
    });
    assert!(undo.has("undoing dedup over"), "{}", undo.out);
    for id in [&a, &b] {
        let out = c.scratch.path(&format!("undone-{id}.raw"));
        c.ctl(&[
            "read-volume",
            "--id",
            id,
            "--size",
            "8M",
            "--out",
            out.to_str().unwrap(),
        ])
        .ok();
        assert!(
            std::fs::read(&out).unwrap() == data,
            "volume {id} reads back after undo"
        );
    }
    wait_for("undo in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "UndoDedup"]).ok();
        a.has("pool 1 dedup undo rate=8MiB/s").then_some(())
    });
    // A sweep started now (D571): its number, started or running;
    // usage needs a pool and a known word.
    c.ctl(&["pool", "dedup", "sweep"]).expect(2);
    c.ctl(&["pool", "dedup", "sweeps", "--pool", "1"]).expect(2);
    // Followed as an operation until it completes (D586).
    let s = c
        .ctl(&["pool", "dedup", "sweep", "--pool", "1", "--wait", "120"])
        .ok();
    assert!(
        s.out.contains("pool 1: dedup sweep ")
            && (s.has("started") || s.has("already running"))
            && s.has(": operation ")
            && s.has("complete"),
        "{}",
        s.out
    );
    assert!(c.ctl(&["op", "list"]).ok().has("dedup-sweep"));
    // Freeing after a completed sweep is an operation that ends (D588).
    wait_for("a dedup-free operation done", 120, || {
        let l = c.ctl(&["op", "list", "-o", "json"]).ok();
        let v: serde_json::Value = serde_json::from_str(&l.out).ok()?;
        v["operations"]
            .as_array()?
            .iter()
            .any(|o| o["kind"] == "dedup-free" && o["state"] == "OPERATION_STATE_DONE")
            .then_some(())
    });
    let meta = c.ctl(&["pool", "dedup", "sweep", "--pool", "0"]).expect(1);
    assert!(meta.has(".meta has no dedup"), "{}", meta.out);
    wait_for("sweep in the audit log", 20, || {
        let a = c.ctl(&["audit", "list", "--op", "StartDedupSweep"]).ok();
        a.has("pool 1 dedup sweep").then_some(())
    });
    // Swept with dedup off while content is left: freed, and measured
    // empty, the pool shows no savings any more. (Its line reads "pool 1:
    // dedup off, sweeps at 8 MiB/s a device, saved …" while it keeps a
    // rate, D570.)
    wait_for("content freed", 180, || {
        let s = c.ctl(&["status"]).ok();
        let saving = s
            .out
            .lines()
            .any(|l| l.starts_with("pool 1: dedup off") && l.contains("saved"));
        (!saving).then_some(())
    });
    // Off and measured empty: nothing to sweep.
    let none = c.ctl(&["pool", "dedup", "sweep", "--pool", "1"]).expect(1);
    assert!(none.has("nothing to sweep"), "{}", none.out);
}

/// `hyperstord check-copies` (#827) on a running cluster that requires
/// authenticated connections: with a storage node's own identity it reads
/// every copy and finds them whole; without one it is refused, and says
/// where to go on from.
#[test]
fn check_copies_reads_every_copy_as_a_storage_node() {
    let c = Cluster::all_in_one("checkcopies", 3);
    c.ctl(&["status", "--wait", "60"]).ok();
    let r = c
        .ctl(&["create-volume", "--size", "16M", "--name", "v"])
        .ok();
    let id = r.out.split_whitespace().nth(1).unwrap().to_string();
    let data = c.scratch.path("data.raw");
    std::fs::write(&data, noise(7, 12 << 20)).unwrap();
    c.ctl(&[
        "write-volume",
        "--id",
        &id,
        "--file",
        data.to_str().unwrap(),
    ])
    .ok();
    c.ctl(&["data-tls", "set", "--mode", "require"]).ok();
    let node = env_args(&c.root, c.scratch.run(), "node-0.env");
    let option = |name: &str| {
        let i = node.iter().position(|a| a == name);
        node[i.unwrap_or_else(|| panic!("no {name} in {node:?}")) + 1].clone()
    };
    let (meta, dir) = (option("--meta"), option("--identity"));
    let check = |more: &[&str]| {
        Run::of(
            std::process::Command::new(c.bin.join("hyperstord"))
                .args([
                    "check-copies",
                    "--node",
                    "0",
                    "--meta",
                    &meta,
                    "--pool",
                    "1",
                ])
                .args(more)
                .output()
                .unwrap(),
        )
    };
    let whole = check(&["--identity", &dir, "--primaries", "--rate", "1024"]).expect(0);
    // Three chunks of 4 MiB, a copy of each on every node.
    assert!(
        whole.has("64 PG(s) checked, 9 copies, 36 MiB read, 0 can't be read whole"),
        "{}",
        whole.out
    );
    let refused = check(&["--rate", "1024"]).expect(2);
    assert!(refused.has("certificate"), "{}", refused.out);
    check(&["--identity", &dir, "--sideways"]).expect(2);
    c.ctl(&["status", "--wait", "30"]).ok();
}
