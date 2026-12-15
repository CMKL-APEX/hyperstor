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
