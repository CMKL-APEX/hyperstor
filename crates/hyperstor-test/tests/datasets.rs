//! Datasets and their properties (spec/29-hsfs.md §32.2, §32.3;
//! 04-decisions.md D360, D361): volumes named `tenant/project/name`,
//! properties set on a tenant, a project or a dataset and inherited down,
//! `pool` choosing where a volume goes, names unique in a project (copies
//! and restores taking their own, claimed once however many ask, D424),
//! filesystems made and deleted (D472, D474), cloned from their
//! snapshots (D528), and `hsfs` as `hsctl dataset`.

use hyperstor_test::*;
use std::process::{Child, Command, Stdio};

fn json(body: &str) -> serde_json::Value {
    serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {body}"))
}

/// The id a `... made (id N)` line names first.
fn made_id(r: &Run) -> String {
    let at = r.out.find("(id ").unwrap_or_else(|| panic!("{}", r.out));
    r.out[at + 4..].split(')').next().unwrap().to_string()
}

/// The id a `volume ID created ...` line names.
fn volume_id(r: &Run) -> String {
    r.out.split_whitespace().nth(1).unwrap().to_string()
}

#[test]
fn datasets_are_named_in_projects_and_inherit_properties() {
    let c = Cluster::all_in_one("datasets", 3);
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
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );

    // Properties: set on the tenant, inherited by the project, overridden
    // there, each with its source.
    c.hsfs(&["set", "quota=1024G", "class=bulk", "acme"]).ok();
    c.hsfs(&["set", "pool=fast", "class=latency", "acme/ml"])
        .ok();
    let got = json(&c.hsfs(&["get", "all", "acme/ml", "--json"]).ok().out);
    let prop = |g: &serde_json::Value, n: &str| {
        g["properties"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == n)
            .cloned()
            .unwrap_or_else(|| panic!("{n}: {g}"))
    };
    assert_eq!(got["kind"], "project");
    assert_eq!(prop(&got, "quota")["value"], "1T");
    assert_eq!(prop(&got, "quota")["source"], "acme");
    assert_eq!(prop(&got, "class")["value"], "latency");
    assert_eq!(prop(&got, "class")["source"], "local");
    assert_eq!(prop(&got, "pool")["value"], "fast");
    assert_eq!(prop(&got, "pool")["enforced"], true);
    assert_eq!(prop(&got, "reads")["source"], "default");
    let text = c.ctl(&["dataset", "get", "--dataset", "acme/ml"]).ok();
    assert!(text.has("not enforced yet"), "{}", text.out);
    // Refused: no such property, a value it doesn't take, a pool that
    // isn't, and nfs on a volume (below).
    c.hsfs(&["set", "nope=1", "acme"]).expect(1);
    c.hsfs(&["set", "quota=lots", "acme"]).expect(1);
    c.hsfs(&["set", "pool=nowhere", "acme"]).expect(1);
    c.hsfs(&["get", "all", "acme/nothing"]).expect(1);

    // `pool`: a volume made naming no pool goes to its project's.
    let v = c
        .ctl(&[
            "create-volume",
            "--size",
            "1M",
            "--name",
            "train",
            "--project",
            &ml,
        ])
        .ok();
    assert!(v.has("created in pool 3"), "{}", v.out);
    let train = volume_id(&v);
    // Without the property, the first pool, as before.
    c.hsfs(&["inherit", "pool", "acme/ml"]).ok();
    let w = c
        .ctl(&[
            "create-volume",
            "--size",
            "1M",
            "--name",
            "eval",
            "--project",
            &ml,
        ])
        .ok();
    assert!(!w.has("created in pool 3"), "{}", w.out);
    let eval = volume_id(&w);

    // Names are unique in a project; another project may have one.
    let r = c.ctl(&[
        "create-volume",
        "--size",
        "1M",
        "--name",
        "train",
        "--project",
        &ml,
    ]);
    assert!(r.code == 1 && r.has("unique in its project"), "{}", r.out);
    c.ctl(&[
        "create-volume",
        "--size",
        "1M",
        "--name",
        "train",
        "--tenant",
        &acme,
    ])
    .ok();
    // A copy named by none is NAME-copy.
    c.ctl(&["copy-volume", "--id", &train, "--pool", "1", "--wait", "60"])
        .ok();
    let list = json(&c.hsfs(&["list", "acme", "--json"]).ok().out);
    let names: Vec<&str> = list["datasets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    for n in [
        "acme/ml/train",
        "acme/ml/eval",
        "acme/ml/train-copy",
        "acme/default/train",
    ] {
        assert!(names.contains(&n), "{n}: {names:?}");
    }
    let only_ml = json(
        &c.hsfs(&["list", "-t", "volume", "acme/ml", "--json"])
            .ok()
            .out,
    );
    assert_eq!(
        only_ml["datasets"].as_array().unwrap().len(),
        3,
        "{only_ml}"
    );
    // A name clone may not take; one of its own it may.
    let snap = c
        .ctl(&["snapshot", "create", "--id", &train, "--name", "s"])
        .ok();
    let epoch = json(
        &c.ctl(&["snapshot", "list", "--id", &train, "--json"])
            .ok()
            .out,
    )["snapshots"][0]["epoch"]
        .clone();
    let epoch = epoch
        .as_u64()
        .or_else(|| epoch.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("{epoch} {}", snap.out))
        .to_string();
    let r = c.ctl(&[
        "clone-volume",
        "--id",
        &train,
        "--epoch",
        &epoch,
        "--name",
        "eval",
    ]);
    assert!(r.code == 1 && r.has("unique in its project"), "{}", r.out);
    c.ctl(&[
        "clone-volume",
        "--id",
        &train,
        "--epoch",
        &epoch,
        "--name",
        "train-2",
    ])
    .ok();

    // A dataset's own properties, and one that doesn't apply to it.
    c.hsfs(&["set", "readonly=on", "acme/ml/train"]).ok();
    let got = json(
        &c.hsfs(&["get", "readonly,class", "acme/ml/train", "--json"])
            .ok()
            .out,
    );
    assert_eq!(got["kind"], "volume");
    assert_eq!(prop(&got, "readonly")["source"], "local");
    assert_eq!(prop(&got, "class")["source"], "acme/ml");
    assert_eq!(got["properties"].as_array().unwrap().len(), 2);
    c.hsfs(&["set", "nfs=rw", "acme/ml/train"]).expect(1);
    c.hsfs(&["get", "snapdir", "acme/ml/train"]).expect(1);

    // A volume back from the trash whose name was taken meanwhile.
    c.ctl(&["delete-volume", "--id", &eval]).ok();
    c.ctl(&[
        "create-volume",
        "--size",
        "1M",
        "--name",
        "eval",
        "--project",
        &ml,
        "--pool",
        "3",
    ])
    .ok();
    let back = c.ctl(&["trash", "restore", "--id", &eval]).ok();
    assert!(back.has("eval-restored"), "{}", back.out);

    // A deleted project takes its properties; the tenant keeps its own.
    let tmp = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "tmp"])
            .ok(),
    );
    c.hsfs(&["set", "quota=1G", "acme/tmp"]).ok();
    c.ctl(&["project", "delete", "--project", &tmp]).ok();
    let again = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "tmp"])
            .ok(),
    );
    assert_ne!(again, tmp);
    let got = json(&c.hsfs(&["get", "quota", "acme/tmp", "--json"]).ok().out);
    assert_eq!(prop(&got, "quota")["value"], "1T");
    assert_eq!(prop(&got, "quota")["source"], "acme");

    // Audited, by who set them: records reach .meta within a few
    // seconds, longer on a busy runner.
    let audit = wait_for("SetDatasetProperty in the audit log", 30, || {
        let r = c.ctl(&["audit", "list", "--op", "SetDatasetProperty"]).ok();
        (r.has("acme/ml") && r.has("pool=fast")).then_some(r)
    });
    assert!(
        audit.has("acme/ml") && audit.has("pool=fast"),
        "{}",
        audit.out
    );

    // hsfs prints its own usage line, and refuses what isn't a command.
    // Installed as a link to hsctl.
    assert_eq!(
        std::fs::read_link(c.root.join("usr/local/bin/hsfs")).unwrap(),
        std::path::Path::new("hsctl")
    );
    let u = Run::of(
        std::process::Command::new(c.root.join("usr/local/bin/hsfs"))
            .output()
            .unwrap(),
    );
    assert!(u.code == 2 && u.has("usage: hsfs"), "{}", u.out);
    c.hsfs(&["rename", "acme"]).expect(2);
}

/// `readonly=on` (D420): the volume's primaries refuse clients' writes,
/// set on it or inherited from its project, while it still reads; the
/// API refuses expanding and rolling it back; inherited back off, it
/// takes writes again.
#[test]
fn a_read_only_volume_reads_and_refuses_writes() {
    let c = Cluster::all_in_one("readonly", 3);
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    let v = volume_id(
        &c.ctl(&[
            "create-volume",
            "--size",
            "4M",
            "--name",
            "data",
            "--project",
            &ml,
        ])
        .ok(),
    );
    let image: Vec<u8> = (0..1 << 20).map(|i| (i / 4096 % 251) as u8 + 1).collect();
    let src = c.scratch.path("image.raw");
    std::fs::write(&src, &image).unwrap();
    let write = || c.ctl(&["write-volume", "--id", &v, "--file", src.to_str().unwrap()]);
    let read = || {
        let out = c.scratch.path("back.raw");
        c.ctl(&[
            "read-volume",
            "--id",
            &v,
            "--size",
            "1M",
            "--out",
            out.to_str().unwrap(),
        ])
        .ok();
        std::fs::read(out).unwrap()
    };
    write().ok();
    c.ctl(&["snapshot", "create", "--id", &v, "--name", "s"])
        .ok();

    // Inherited from its project.
    c.hsfs(&["set", "readonly=on", "acme/ml"]).ok();
    let r = write();
    assert!(r.code != 0 && r.has("read-only"), "{}", r.out);
    assert_eq!(read(), image, "it still reads");
    let r = c.ctl(&["expand-volume", "--id", &v, "--size", "8M"]);
    assert!(r.code == 1 && r.has("read-only"), "{}", r.out);
    let r = c.ctl(&["rollback-volume", "--id", &v, "--epoch", "1"]);
    assert!(r.code == 1 && r.has("read-only"), "{}", r.out);
    let got = json(
        &c.hsfs(&["get", "readonly", "acme/ml/data", "--json"])
            .ok()
            .out,
    );
    assert_eq!(got["properties"][0]["value"], "on");
    assert_eq!(got["properties"][0]["source"], "acme/ml");
    assert_eq!(got["properties"][0]["enforced"], true);

    // Set off on the volume itself, below its project's on: it writes.
    c.hsfs(&["set", "readonly=off", "acme/ml/data"]).ok();
    write().ok();
    // Back to its project's, then the project's cleared too.
    c.hsfs(&["inherit", "readonly", "acme/ml/data"]).ok();
    assert!(write().code != 0);
    c.hsfs(&["inherit", "readonly", "acme/ml"]).ok();
    write().ok();
    c.ctl(&["expand-volume", "--id", &v, "--size", "8M"]).ok();
}

/// D424: a name is claimed in the index before its dataset is made, so of
/// several creates of one name at once only one makes it; deleting it frees
/// the name; datasets made before the index are indexed by the leader.
#[test]
fn a_name_is_taken_once_however_many_ask() {
    let c = Cluster::all_in_one("names", 3);
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    let create = |name: &str| {
        c.ctl(&[
            "create-volume",
            "--size",
            "1M",
            "--pool",
            "1",
            "--name",
            name,
            "--project",
            &ml,
        ])
    };
    // Made before the index is complete: checked against the datasets,
    // then indexed with the others.
    let early = volume_id(&create("early").ok());
    wait_for("the names indexed", 90, || {
        c.meta_log().contains("dataset names indexed").then_some(())
    });
    assert!(create("early").expect(1).has("unique in its project"));

    // Six at once: one is made, five are refused, whichever member or
    // order.
    let runs: Vec<Run> = std::thread::scope(|s| {
        let all: Vec<_> = (0..6).map(|_| s.spawn(|| create("dup"))).collect();
        all.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let made: Vec<&Run> = runs.iter().filter(|r| r.code == 0).collect();
    assert_eq!(made.len(), 1, "{runs:#?}");
    for r in runs.iter().filter(|r| r.code != 0) {
        assert!(r.has("unique in its project"), "{}", r.out);
    }
    let dup = volume_id(made[0]);
    let listed = c.hsfs(&["list"]).ok();
    assert_eq!(
        listed.out.matches("acme/ml/dup").count(),
        1,
        "{}",
        listed.out
    );

    // Deleting frees the name; the trash doesn't hold it (D387).
    for id in [&dup, &early] {
        c.ctl(&["delete-volume", "--id", id]).ok();
    }
    create("dup").ok();
    create("early").ok();
}

/// Filesystems (D472, D474): made by `hsfs create` with their layout from
/// `-o` or inherited (their metadata in a pool of their own, D481), their
/// names claimed among the project's datasets,
/// listed with them, and deleted while empty, which frees the name.
#[test]
fn filesystems_are_made_in_projects_and_deleted_empty() {
    let c = Cluster::all_in_one("filesystems", 3);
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
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    c.hsfs(&["set", "pool=fast", "stripe=4", "acme/ml"]).ok();

    // Its layout: the project's pool and stripe width, chunk by default.
    let made = c.hsfs(&["create", "acme/ml/home"]).ok();
    assert!(made.has("filesystem acme/ml/home "), "{}", made.out);
    let list = json(
        &c.hsfs(&["list", "-t", "filesystem", "acme", "--json"])
            .ok()
            .out,
    );
    let fs = &list["datasets"][0];
    assert_eq!(
        (&fs["name"], &fs["kind"], &fs["pool_name"]),
        (&"acme/ml/home".into(), &"filesystem".into(), &"fast".into()),
        "{list}"
    );
    let id = fs["id"].as_str().unwrap().to_string();
    assert_eq!(id.len(), 32, "{list}");
    // Its layout and when it was made, listed with it (D547); no origin.
    assert_eq!(
        (&fs["chunk"], &fs["stripe"], &fs["origin"]),
        (&(4 << 20).into(), &4.into(), &serde_json::Value::Null),
        "{list}"
    );
    let made_ms = fs["created_ms"]
        .as_str()
        .and_then(|v| v.parse::<u64>().ok())
        .or(fs["created_ms"].as_u64());
    assert!(made_ms.is_some_and(|ms| ms > 0), "{list}");
    assert!(made.has(&id), "{}", made.out);
    let got = json(&c.hsfs(&["get", "all", "acme/ml/home", "--json"]).ok().out);
    let prop = |n: &str| {
        got["properties"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == n)
            .cloned()
            .unwrap_or_else(|| panic!("{n}: {got}"))
    };
    assert_eq!(got["kind"], "filesystem");
    assert_eq!(prop("stripe")["source"], "acme/ml");
    assert_eq!(prop("stripe")["enforced"], true);
    assert_eq!(prop("chunk")["enforced"], true);

    // `-o` sets a layout's property, its metadata's pool too (D481); the
    // tenant's default project is `-`.
    c.hsfs(&[
        "create",
        "-o",
        "chunk=1M",
        "-o",
        "pool=1",
        "-o",
        "index_pool=fast",
        "acme/-/scratch",
    ])
    .ok();
    let all = c.hsfs(&["list", "acme"]).ok();
    assert!(all.has("acme/default/scratch"), "{}", all.out);

    // A name is the project's, whatever kind has it.
    let r = c.hsfs(&["create", "acme/ml/home"]);
    assert!(r.code == 1 && r.has("unique in its project"), "{}", r.out);
    let r = c.ctl(&[
        "create-volume",
        "--size",
        "1M",
        "--name",
        "home",
        "--project",
        &ml,
    ]);
    assert!(r.code == 1 && r.has("unique in its project"), "{}", r.out);
    // Refused: a chunk that isn't a power of two, a pool that isn't, a
    // tenant that isn't, and a filesystem without a project's path.
    c.hsfs(&["create", "-o", "chunk=3K", "acme/ml/a"]).expect(1);
    c.hsfs(&["create", "-o", "pool=nowhere", "acme/ml/a"])
        .expect(1);
    // Nor its metadata in the `.meta` pool, which serves every client.
    let r = c.hsfs(&["create", "-o", "index_pool=.meta", "acme/ml/a"]);
    assert!(r.code == 1 && r.has("index pool .meta"), "{}", r.out);
    c.hsfs(&["set", "index_pool=.meta", "acme/ml"]).expect(1);
    c.hsfs(&["create", "nobody/ml/a"]).expect(1);
    c.hsfs(&["create", "acme/ml"]).expect(1);
    // Not an argument create takes, or a kind it makes.
    c.hsfs(&["create", "-o", "quota=1T", "acme/ml/a"]).expect(2);
    c.ctl(&[
        "dataset",
        "create",
        "--dataset",
        "acme/ml/a",
        "--kind",
        "volume",
    ])
    .expect(2);

    // Deleted while empty, by name or id; its name is free again.
    c.hsfs(&["destroy", "acme/ml/home"]).ok();
    c.ctl(&["dataset", "destroy", "--dataset", "acme/ml/home"])
        .expect(1);
    let left = json(
        &c.hsfs(&["list", "-t", "filesystem", "acme", "--json"])
            .ok()
            .out,
    );
    assert_eq!(left["datasets"].as_array().unwrap().len(), 1, "{left}");
    let scratch = left["datasets"][0]["id"].as_str().unwrap().to_string();
    c.ctl(&["dataset", "destroy", "--dataset", &scratch]).ok();
    c.hsfs(&["create", "acme/ml/home"]).ok();
}

/// Child filesystems (D537–D540): made below a filesystem of the same
/// project, which must be there (`no_parent`); their layout their
/// parent's, and properties inherited through it; listed under it;
/// snapshotted with it by `snapshot -r`, together; a parent with
/// children not destroyed (`has_children`, naming them), and `destroy -r`
/// destroying the children first, the deepest first.
#[test]
fn filesystems_have_children() {
    let c = Cluster::all_in_one("fs-children", 3);
    wait_for("every device's kind", 20, || {
        let s = c.ctl(&["status", "--json"]);
        (s.out.matches("\"kind\":\"file\"").count() == 3).then_some(())
    });
    c.ctl(&["pool", "create", "--name", "fast", "--classes", "file"])
        .ok();
    c.ctl(&["pool", "create", "--name", "slow", "--classes", "file"])
        .ok();
    wait_for("pools in the map", 10, || {
        let p = c.ctl(&["pools"]);
        (p.has("fast") && p.has("slow")).then_some(())
    });
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
        .ok();
    c.hsfs(&["set", "pool=fast", "acme/ml"]).ok();
    c.hsfs(&["create", "-o", "pool=slow", "acme/ml/home"]).ok();

    // Below a filesystem that is there, and named in parts.
    let r = c.hsfs(&["create", "acme/ml/nope/alice"]);
    assert!(r.code == 1 && r.has("(no_parent)"), "{}", r.out);
    c.hsfs(&["create", "acme/ml/home//x"]).expect(1);
    c.hsfs(&["create", "acme/ml/home/"]).expect(1);

    // Its parent's layout, not the project's pool; properties through it.
    c.hsfs(&["set", "quota=1G", "acme/ml/home"]).ok();
    c.hsfs(&["create", "acme/ml/home/alice"]).ok();
    c.hsfs(&["create", "acme/ml/home/alice/work"]).ok();
    c.hsfs(&["create", "acme/ml/homes"]).ok();
    let list = json(&c.hsfs(&["list", "-r", "acme/ml/home", "--json"]).ok().out);
    let names: Vec<(&str, &str)> = list["datasets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            (
                d["name"].as_str().unwrap(),
                d["pool_name"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        names,
        [
            ("acme/ml/home", "slow"),
            ("acme/ml/home/alice", "slow"),
            ("acme/ml/home/alice/work", "slow")
        ],
        "{list}"
    );
    let got = json(
        &c.hsfs(&["get", "quota", "acme/ml/home/alice/work", "--json"])
            .ok()
            .out,
    );
    let quota = &got["properties"][0];
    assert_eq!(
        (&quota["value"], &quota["source"]),
        (&"1G".into(), &"acme/ml/home".into()),
        "{got}"
    );

    // Snapshotted together.
    let r = c.hsfs(&["snapshot", "-r", "acme/ml/home@monday"]).ok();
    assert!(
        r.has("acme/ml/home/alice@monday taken with it")
            && r.has("acme/ml/home/alice/work@monday taken with it")
            && !r.has("homes"),
        "{}",
        r.out
    );
    for fs in [
        "acme/ml/home",
        "acme/ml/home/alice",
        "acme/ml/home/alice/work",
    ] {
        assert!(c.hsfs(&["snapshots", fs]).ok().has("monday"), "{fs}");
    }
    assert!(!c.hsfs(&["snapshots", "acme/ml/homes"]).ok().has("monday"));
    // A name one of them has: none is taken.
    c.hsfs(&["snapshot", "acme/ml/home/alice@tuesday"]).ok();
    c.hsfs(&["snapshot", "-r", "acme/ml/home@tuesday"])
        .expect(1);
    assert!(!c.hsfs(&["snapshots", "acme/ml/home"]).ok().has("tuesday"));
    c.hsfs(&["rollback", "-r", "acme/ml/home@monday"]).expect(2);

    // Properties of it and its children, each after its parent, in one
    // table (#713).
    let r = c.hsfs(&["get", "-r", "quota", "acme/ml/home"]).ok();
    let rows: Vec<&str> = r.out.lines().collect();
    assert!(
        rows.len() == 4
            && rows[0].starts_with("DATASET")
            && rows[1].starts_with("acme/ml/home ")
            && rows[2].starts_with("acme/ml/home/alice ")
            && rows[3].starts_with("acme/ml/home/alice/work "),
        "{}",
        r.out
    );

    // A snapshot deleted with its children's of its name, the deepest
    // first (#713); children without it are passed by, and the one
    // named must have it.
    let r = c
        .hsfs(&["snapshot-destroy", "-r", "acme/ml/home@monday"])
        .ok();
    let at = |s: &str| r.out.find(s).unwrap_or_else(|| panic!("{s}: {}", r.out));
    assert!(
        at("acme/ml/home/alice/work@monday deleted") < at("acme/ml/home/alice@monday deleted")
            && at("acme/ml/home/alice@monday deleted") < at("snapshot acme/ml/home@monday deleted"),
        "{}",
        r.out
    );
    for fs in [
        "acme/ml/home",
        "acme/ml/home/alice",
        "acme/ml/home/alice/work",
    ] {
        assert!(!c.hsfs(&["snapshots", fs]).ok().has("monday"), "{fs}");
    }
    let r = c.hsfs(&["snapshot-destroy", "-r", "acme/ml/home@tuesday"]);
    assert!(r.code == 1 && r.has("has no snapshot tuesday"), "{}", r.out);
    assert!(
        c.hsfs(&["snapshots", "acme/ml/home/alice"])
            .ok()
            .has("tuesday")
    );
    // On filesystems with no deletion pending (with no metadata server
    // here, one waits for ever: `in_use`).
    c.hsfs(&["create", "acme/ml/proj"]).ok();
    c.hsfs(&["create", "acme/ml/proj/x"]).ok();
    c.hsfs(&["snapshot", "acme/ml/proj@wednesday"]).ok();
    let r = c
        .hsfs(&["snapshot-destroy", "-r", "acme/ml/proj@wednesday"])
        .ok();
    assert!(
        r.has("acme/ml/proj@wednesday deleted") && !r.has("proj/x"),
        "{}",
        r.out
    );

    // Destroyed children first.
    let r = c.hsfs(&["destroy", "acme/ml/home"]);
    assert!(
        r.code == 1
            && r.has("(has_children)")
            && r.has("acme/ml/home/alice, acme/ml/home/alice/work"),
        "{}",
        r.out
    );
    // The refused destroy's mark is gone (D540): children are made.
    c.hsfs(&["create", "acme/ml/home/bob"]).ok();
    c.hsfs(&["destroy", "acme/ml/home/bob"]).ok();
    c.hsfs(&["create", "acme/ml/scratch"]).ok();
    c.hsfs(&["create", "acme/ml/scratch/a"]).ok();
    c.hsfs(&["create", "acme/ml/scratch/a/b"]).ok();
    let r = c.hsfs(&["destroy", "-r", "acme/ml/scratch"]).ok();
    let at = |s: &str| r.out.find(s).unwrap_or_else(|| panic!("{s}: {}", r.out));
    assert!(
        at("acme/ml/scratch/a/b deleted") < at("acme/ml/scratch/a deleted")
            && at("acme/ml/scratch/a deleted") < at("acme/ml/scratch deleted"),
        "{}",
        r.out
    );
    let left = c.hsfs(&["list", "acme/ml"]).ok();
    assert!(
        !left.has("scratch") && left.has("acme/ml/home/alice/work"),
        "{}",
        left.out
    );
    // So is a done destroy's: the name is destroyed again at once.
    c.hsfs(&["create", "acme/ml/scratch"]).ok();
    c.hsfs(&["destroy", "acme/ml/scratch"]).ok();
}

/// The metadata server, started from its installed `fsmeta.env`.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Clones (D509, D528): made from a snapshot by `hsctl dataset clone` as
/// an operation, in a project of the origin's tenant and not another's;
/// a clone of a clone; the snapshots they read through, and their
/// origins, kept and the refusals naming them. A clone flattened by
/// `hsfs flatten` (D532), which a metadata server does: refused for a
/// filesystem that isn't a clone or has clones. Then all of it deleted:
/// a filesystem waits for its deleted snapshot's data to be freed
/// (`in_use`), then goes.
#[test]
fn filesystems_are_cloned_and_deleted_after_their_clones() {
    let port = free_ports(1);
    let c = Cluster::all_in_one_with(
        "fs-clones",
        3,
        &["--fsmeta", "--fsmeta-port", &port.to_string()],
    );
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
    c.ctl(&["tenant", "create", "--name", "acme"]).ok();
    c.ctl(&["tenant", "create", "--name", "other"]).ok();
    c.hsfs(&["set", "pool=fast", "acme"]).ok();
    c.hsfs(&["create", "acme/-/home"]).ok();
    let snapshot = |named: &str| {
        wait_for(&format!("snapshot {named}"), 30, || {
            (c.hsfs(&["snapshot", named]).code == 0).then_some(())
        });
    };
    let clone = |from: &str, snap: &str, to: &str| {
        c.ctl(&[
            "dataset",
            "clone",
            "--dataset",
            from,
            "--name",
            snap,
            "--target",
            to,
            "--wait",
            "60",
        ])
    };

    // Cloned into a project of the tenant, as an operation; not into
    // another tenant's, nor from a snapshot that isn't.
    snapshot("acme/default/home@monday");
    let r = c.hsfs(&["clone", "acme/default/home@monday", "other/-/home"]);
    assert!(r.code == 1 && r.has("origin's tenant"), "{}", r.out);
    c.hsfs(&["clone", "acme/default/home@nope", "acme/-/copy"])
        .expect(1);
    let made = clone("acme/default/home", "monday", "acme/-/copy").ok();
    assert!(made.has("acme/-/copy cloning"), "{}", made.out);
    let all = c.hsfs(&["list", "-t", "filesystem", "acme"]).ok();
    assert!(all.has("acme/default/copy"), "{}", all.out);
    // Listed with its origin (D547) until flattened.
    let origin = |fs: &str| {
        let list = json(
            &c.hsfs(&["list", "-t", "filesystem", "acme", "--json"])
                .ok()
                .out,
        );
        list["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == fs)
            .unwrap_or_else(|| panic!("{fs}: {list}"))["origin"]
            .clone()
    };
    assert_eq!(origin("acme/default/copy"), "acme/default/home@monday");
    let r = c.hsfs(&["clone", "acme/default/home@monday", "acme/-/copy"]);
    assert!(r.code == 1 && r.has("unique in its project"), "{}", r.out);

    // What clones read through is kept, and the refusals name them.
    let r = c.hsfs(&["snapshot-destroy", "acme/default/home@monday"]);
    assert!(
        r.code == 1 && r.has("delete them first (acme/default/copy)"),
        "{}",
        r.out
    );
    let r = c.hsfs(&["destroy", "acme/default/home"]);
    assert!(
        r.code == 1 && r.has("has clones: delete them first (acme/default/copy)"),
        "{}",
        r.out
    );
    // A clone of the clone, by hsfs, which answers once it is copied.
    snapshot("acme/default/copy@tuesday");
    let made = c
        .hsfs(&["clone", "acme/default/copy@tuesday", "acme/-/copy2"])
        .ok();
    assert!(made.has(": done ("), "{}", made.out);
    let r = c.hsfs(&["snapshot-destroy", "acme/default/copy@tuesday"]);
    assert!(
        r.code == 1 && r.has("delete them first (acme/default/copy2)"),
        "{}",
        r.out
    );

    // Flattened (D532): not a filesystem that isn't a clone, nor one
    // with clones; the newest clone first, after which its snapshot goes.
    let r = c.ctl(&["dataset", "flatten", "--dataset", "acme/default/home"]);
    assert!(r.code == 1 && r.has("(not_a_clone)"), "{}", r.out);
    let r = c.hsfs(&["flatten", "acme/default/copy"]);
    assert!(
        r.code == 1 && r.has("(has_clones)") && r.has("acme/default/copy2"),
        "{}",
        r.out
    );
    assert_eq!(origin("acme/default/copy2"), "acme/default/copy@tuesday");
    let done = c.hsfs(&["flatten", "acme/default/copy2"]).ok();
    assert!(done.has(": done ("), "{}", done.out);
    assert_eq!(origin("acme/default/copy2"), serde_json::Value::Null);
    let r = c.hsfs(&["get", "all", "acme/default/copy2"]).ok();
    assert!(r.has("copy2"), "{}", r.out);

    // Deleted from the oldest clone on. A filesystem whose deleted
    // snapshot isn't freed yet waits for the metadata server.
    c.hsfs(&["snapshot-destroy", "acme/default/copy@tuesday"])
        .ok();
    let r = c.hsfs(&["destroy", "acme/default/copy"]);
    assert!(
        r.code == 1 && r.has("(in_use)") && r.has("tuesday (a metadata server frees it)"),
        "{}",
        r.out
    );
    let destroy = |fs: &str| {
        wait_for(
            &format!("{fs} destroyed once its snapshot is freed"),
            120,
            || (c.hsfs(&["destroy", fs]).code == 0).then_some(()),
        );
    };
    destroy("acme/default/copy");
    c.hsfs(&["snapshot-destroy", "acme/default/home@monday"])
        .ok();
    destroy("acme/default/home");
    // The flattened clone stands alone, and goes too.
    let left = c.hsfs(&["list", "-t", "filesystem", "acme"]).ok();
    assert!(
        !left.has("home")
            && !left
                .out
                .split_whitespace()
                .any(|w| w == "acme/default/copy")
            && left.has("acme/default/copy2"),
        "{}",
        left.out
    );
    c.hsfs(&["destroy", "acme/default/copy2"]).ok();
    let left = c.hsfs(&["list", "-t", "filesystem", "acme"]).ok();
    assert!(!left.has("copy"), "{}", left.out);
}
