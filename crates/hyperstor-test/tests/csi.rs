//! The CSI driver's controller against a cluster (31-csi.md §34.2, §34.3;
//! D393, D397, D400): `hyperstor-csi controller` calls the cluster API
//! with a management client's certificate and serves CSI's Identity and
//! Controller services on a Unix socket, as Kubernetes' sidecars call
//! them. Volumes are made in the StorageClass's project and pool, a
//! retried `CreateVolume` finds the volume it made, and deleted volumes go
//! to the trash.

use hyperstor_csi::pb;
use hyperstor_csi::pb::controller_client::ControllerClient;
use hyperstor_csi::pb::identity_client::IdentityClient;
use hyperstor_test::*;
use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use tonic::Code;

/// The id a `... made (id N)` line names first.
fn made_id(r: &Run) -> String {
    let at = r.out.find("(id ").unwrap_or_else(|| panic!("{}", r.out));
    r.out[at + 4..].split(')').next().unwrap().to_string()
}

struct Driver(Child);

impl Drop for Driver {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn mount() -> pb::VolumeCapability {
    pb::VolumeCapability {
        access_mode: Some(pb::volume_capability::AccessMode {
            mode: pb::volume_capability::access_mode::Mode::SingleNodeWriter as i32,
        }),
        access_type: Some(pb::volume_capability::AccessType::Mount(
            pb::volume_capability::MountVolume {
                fs_type: "ext4".into(),
                ..Default::default()
            },
        )),
    }
}

#[test]
fn the_controller_makes_finds_expands_and_deletes_volumes() {
    let c = Cluster::all_in_one("csi", 3);
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    let ident = c.identity(hyperstor_pki::Role::Mgmt, "k8s-test", false);
    let socket = c.scratch.path("csi/csi.sock");
    let _driver = Driver(
        Command::new(bin_dir().join("hyperstor-csi"))
            .args([
                "controller",
                "--endpoint",
                &format!("unix://{}", socket.display()),
                "--api",
                &c.api,
                "--identity",
                ident.to_str().unwrap(),
                "--cluster-id",
                "kind-1",
            ])
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_for("the CSI socket", 20, || socket.exists().then_some(()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ch = hyperstor_csi::connect(&socket).await.unwrap();
        let info = IdentityClient::new(ch.clone())
            .get_plugin_info(pb::GetPluginInfoRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(info.name, "csi.hyperstor.io");
        let mut ctl = ControllerClient::new(ch);
        let class: HashMap<String, String> = [
            ("pool".to_string(), "1".to_string()),
            ("project".to_string(), ml.clone()),
        ]
        .into();
        let create = |name: &str, size: i64| pb::CreateVolumeRequest {
            name: name.into(),
            capacity_range: Some(pb::CapacityRange {
                required_bytes: size,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount()],
            parameters: class.clone(),
            ..Default::default()
        };

        // Made in the class's project, rounded up to a block, with an id
        // derived from the cluster and the name (D397).
        let v = ctl
            .create_volume(create("pvc-1", (64 << 20) + 1))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(v.capacity_bytes, (64 << 20) + 4096);
        assert_eq!(v.volume_id, hyperstor_csi::id::volume_id("kind-1", "pvc-1"));
        let listed = c.ctl(&["volumes"]).ok();
        assert!(
            listed.has(&v.volume_id) && listed.has("pvc-1"),
            "{}",
            listed.out
        );
        let ours = c.ctl(&["volumes", "--json"]).ok();
        assert!(ours.has(&format!("\"project\":{ml}")), "{}", ours.out);

        // A retry finds it; the same name of another size is refused.
        let again = ctl
            .create_volume(create("pvc-1", 64 << 20))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(again.volume_id, v.volume_id);
        let e = ctl
            .create_volume(create("pvc-1", 1 << 30))
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::AlreadyExists, "{e:?}");

        // Pages of the volumes, one at a time.
        let w = ctl
            .create_volume(create("pvc-2", 32 << 20))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        let mut seen = vec![];
        let mut token = String::new();
        loop {
            let page = ctl
                .list_volumes(pb::ListVolumesRequest {
                    max_entries: 1,
                    starting_token: token,
                })
                .await
                .unwrap()
                .into_inner();
            assert!(page.entries.len() <= 1);
            seen.extend(
                page.entries
                    .into_iter()
                    .map(|e| e.volume.unwrap().volume_id),
            );
            if page.next_token.is_empty() {
                break;
            }
            token = page.next_token;
        }
        seen.sort();
        let mut want = vec![v.volume_id.clone(), w.volume_id.clone()];
        want.sort();
        assert_eq!(seen, want);

        // Expanded through the API; a filesystem grows on the node.
        let grown = ctl
            .controller_expand_volume(pb::ControllerExpandVolumeRequest {
                volume_id: v.volume_id.clone(),
                capacity_range: Some(pb::CapacityRange {
                    required_bytes: 128 << 20,
                    limit_bytes: 0,
                }),
                volume_capability: Some(mount()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(grown.capacity_bytes, 128 << 20);
        assert!(grown.node_expansion_required);
        assert!(
            c.ctl(&["volumes", "--json"])
                .ok()
                .has(&format!("\"size\":\"{}\"", 128u64 << 20)),
            "64-bit sizes are strings in the API's JSON"
        );

        // Published: the node attaches it when it stages it.
        let p = ctl
            .controller_publish_volume(pb::ControllerPublishVolumeRequest {
                volume_id: v.volume_id.clone(),
                node_id: "node-a".into(),
                volume_capability: Some(mount()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            p.publish_context.get("host").map(String::as_str),
            Some("node-a")
        );
        let e = ctl
            .controller_publish_volume(pb::ControllerPublishVolumeRequest {
                volume_id: hyperstor_csi::id::volume_id("kind-1", "none"),
                node_id: "node-a".into(),
                volume_capability: Some(mount()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::NotFound);

        // Deleted to the trash (D400), and deleted again is no error.
        for _ in 0..2 {
            ctl.delete_volume(pb::DeleteVolumeRequest {
                volume_id: v.volume_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        assert!(!c.ctl(&["volumes"]).ok().has(&v.volume_id));
        assert!(c.ctl(&["trash", "list"]).ok().has(&v.volume_id));
    });
}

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

/// A node plugin, run as root: stopped, and whatever is still mounted
/// under the scratch root unmounted, when dropped, so a failed test leaves
/// nothing behind.
struct NodePlugin {
    child: Child,
    socket: std::path::PathBuf,
    root: std::path::PathBuf,
}

impl NodePlugin {
    fn start(c: &Cluster, node: &str) -> NodePlugin {
        let socket = c.scratch.path(&format!("csi-{node}/csi.sock"));
        let child = Command::new("sudo")
            .arg("-n")
            .arg(bin_dir().join("hyperstor-csi"))
            .args([
                "node",
                "--endpoint",
                &format!("unix://{}", socket.display()),
                "--node-id",
                node,
                "--meta",
                &c.map,
            ])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        wait_for("the node plugin's socket", 20, || {
            socket.exists().then_some(())
        });
        // Kubernetes' sidecars run as root; this test doesn't.
        must(&["chmod", "666", socket.to_str().unwrap()]);
        NodePlugin {
            child,
            socket,
            root: c.scratch.path(""),
        }
    }
}

impl Drop for NodePlugin {
    fn drop(&mut self) {
        // To the plugin, not to sudo: sudo relays no signal sent from its
        // command's process group, which this test's `sudo kill` is in.
        let _ = sudo(&["pkill", "-TERM", "-P", &self.child.id().to_string()]);
        let _ = self.child.wait();
        let info = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
        let mut under: Vec<_> = hyperstor_csi::host::parse_mountinfo(&info)
            .into_iter()
            .filter(|m| m.target.starts_with(&self.root))
            .map(|m| m.target)
            .collect();
        under.sort();
        for t in under.iter().rev() {
            let _ = sudo(&["umount", "-l", t.to_str().unwrap()]);
        }
    }
}

fn capability(block: bool, fs: &str, read_only: bool) -> pb::VolumeCapability {
    use pb::volume_capability::{AccessMode, AccessType, BlockVolume, MountVolume, access_mode};
    pb::VolumeCapability {
        access_mode: Some(AccessMode {
            mode: if read_only {
                access_mode::Mode::SingleNodeReaderOnly
            } else {
                access_mode::Mode::SingleNodeWriter
            } as i32,
        }),
        access_type: Some(if block {
            AccessType::Block(BlockVolume {})
        } else {
            AccessType::Mount(MountVolume {
                fs_type: fs.into(),
                ..Default::default()
            })
        }),
    }
}

/// The node plugin (31-csi.md §34.4, D399) on ublk devices: a volume
/// staged as ext4 (made on first use), published read-write and read-only,
/// its use reported, grown online, refused an unstage while published,
/// taken over by another node's plugin with its data, an xfs volume grown,
/// a raw block volume written through its published device, and a volume
/// a non-CSI holder serves refused. Needs root (through `sudo -n`) and the
/// `ublk_drv` module, so it runs only with `HS_UBLK=1`.
#[test]
fn the_node_plugin_stages_publishes_grows_and_hands_over_volumes() {
    use pb::node_client::NodeClient;
    if std::env::var("HS_UBLK").is_err() {
        eprintln!("skipped: set HS_UBLK=1 (needs sudo -n and the ublk_drv module)");
        return;
    }
    let c = Cluster::all_in_one("csinode", 3);
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    let ident = c.identity(hyperstor_pki::Role::Mgmt, "k8s-test", false);
    let ctl_socket = c.scratch.path("csi/csi.sock");
    let _driver = Driver(
        Command::new(bin_dir().join("hyperstor-csi"))
            .args([
                "controller",
                "--endpoint",
                &format!("unix://{}", ctl_socket.display()),
                "--api",
                &c.api,
                "--identity",
                ident.to_str().unwrap(),
                "--cluster-id",
                "kind-1",
            ])
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_for("the CSI socket", 20, || ctl_socket.exists().then_some(()));
    let n1 = NodePlugin::start(&c, "n1");
    let n2 = NodePlugin::start(&c, "n2");
    let path = |p: &str| c.scratch.path(p).to_str().unwrap().to_string();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut ctl = ControllerClient::new(hyperstor_csi::connect(&ctl_socket).await.unwrap());
        let mut node1 = NodeClient::new(hyperstor_csi::connect(&n1.socket).await.unwrap());
        let mut node2 = NodeClient::new(hyperstor_csi::connect(&n2.socket).await.unwrap());
        let info = node1
            .node_get_info(pb::NodeGetInfoRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(info.node_id, "n1");
        let class: HashMap<String, String> = [
            ("pool".to_string(), "1".to_string()),
            ("project".to_string(), ml.clone()),
        ]
        .into();
        let mut create = async |name: &str, bytes: i64, block: bool, fs: &str| {
            ctl.create_volume(pb::CreateVolumeRequest {
                name: name.into(),
                capacity_range: Some(pb::CapacityRange {
                    required_bytes: bytes,
                    limit_bytes: 0,
                }),
                volume_capabilities: vec![capability(block, fs, false)],
                parameters: class.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap()
            .volume_id
        };
        let a = create("pvc-a", 256 << 20, false, "ext4").await;
        let x = create("pvc-x", 512 << 20, false, "xfs").await;
        let b = create("pvc-b", 256 << 20, true, "").await;
        let foreign = create("pvc-vm", 256 << 20, true, "").await;
        let stage = |id: &str, at: &str, block: bool, fs: &str| pb::NodeStageVolumeRequest {
            volume_id: id.into(),
            staging_target_path: at.into(),
            volume_capability: Some(capability(block, fs, false)),
            ..Default::default()
        };
        let publish = |id: &str, at: &str, to: &str, block: bool, fs: &str, ro: bool| {
            pb::NodePublishVolumeRequest {
                volume_id: id.into(),
                staging_target_path: at.into(),
                target_path: to.into(),
                volume_capability: Some(capability(block, fs, ro)),
                readonly: ro,
                ..Default::default()
            }
        };
        let unpublish = |id: &str, to: &str| pb::NodeUnpublishVolumeRequest {
            volume_id: id.into(),
            target_path: to.into(),
        };
        let unstage = |id: &str, at: &str| pb::NodeUnstageVolumeRequest {
            volume_id: id.into(),
            staging_target_path: at.into(),
        };
        let stats = |id: &str, at: &str| pb::NodeGetVolumeStatsRequest {
            volume_id: id.into(),
            volume_path: at.into(),
            ..Default::default()
        };
        let expand = |id: &str, at: &str, bytes: i64| pb::NodeExpandVolumeRequest {
            volume_id: id.into(),
            volume_path: at.into(),
            capacity_range: Some(pb::CapacityRange {
                required_bytes: bytes,
                limit_bytes: 0,
            }),
            ..Default::default()
        };

        // Staged as ext4, made on first use; a retry is no error.
        let (sa, t1, t2) = (
            path("n1/staging/a"),
            path("n1/pods/p1/a"),
            path("n1/pods/p2/a"),
        );
        node1
            .node_stage_volume(stage(&a, &sa, false, "ext4"))
            .await
            .unwrap();
        node1
            .node_stage_volume(stage(&a, &sa, false, "ext4"))
            .await
            .unwrap();
        assert_eq!(must(&["findmnt", "-n", "-o", "FSTYPE", &sa]).trim(), "ext4");
        // Published read-write and read-only.
        node1
            .node_publish_volume(publish(&a, &sa, &t1, false, "ext4", false))
            .await
            .unwrap();
        node1
            .node_publish_volume(publish(&a, &sa, &t1, false, "ext4", false))
            .await
            .unwrap();
        node1
            .node_publish_volume(publish(&a, &sa, &t2, false, "ext4", true))
            .await
            .unwrap();
        let file = format!("{t1}/hello");
        must(&["sh", "-c", &format!("echo kept > {file} && sync")]);
        assert_eq!(must(&["cat", &format!("{t2}/hello")]).trim(), "kept");
        let (ok, out) = sudo(&["touch", &format!("{t2}/no")]);
        assert!(!ok && out.contains("Read-only file system"), "{out}");
        // Its use, by bytes and inodes, and served.
        let s = node1
            .node_get_volume_stats(stats(&a, &t1))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(s.usage.len(), 2, "{s:?}");
        let before = s.usage[0].total;
        assert!(before > 200 << 20 && before <= 256 << 20, "{s:?}");
        assert!(!s.volume_condition.unwrap().abnormal);
        // Grown: by the controller, then online on the node.
        ctl.controller_expand_volume(pb::ControllerExpandVolumeRequest {
            volume_id: a.clone(),
            capacity_range: Some(pb::CapacityRange {
                required_bytes: 512 << 20,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
        let r = node1
            .node_expand_volume(expand(&a, &t1, 512 << 20))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(r.capacity_bytes, 512 << 20);
        let s = node1
            .node_get_volume_stats(stats(&a, &t1))
            .await
            .unwrap()
            .into_inner();
        assert!(s.usage[0].total > before + (200 << 20), "grown: {s:?}");
        // Pods' mounts go before the staging one.
        let e = node1
            .node_unstage_volume(unstage(&a, &sa))
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::FailedPrecondition, "{e}");
        node1
            .node_unpublish_volume(unpublish(&a, &t1))
            .await
            .unwrap();
        node1
            .node_unpublish_volume(unpublish(&a, &t1))
            .await
            .unwrap();
        node1
            .node_unpublish_volume(unpublish(&a, &t2))
            .await
            .unwrap();
        assert!(!std::path::Path::new(&t1).exists(), "the target is removed");

        // Node n1 is lost with the volume staged: n2's plugin takes it
        // (its lease is labelled csi:n1), with its data.
        let sa2 = path("n2/staging/a");
        node2
            .node_stage_volume(stage(&a, &sa2, false, "ext4"))
            .await
            .unwrap();
        assert_eq!(must(&["cat", &format!("{sa2}/hello")]).trim(), "kept");
        // n1 cleans up after it lost the volume.
        node1.node_unstage_volume(unstage(&a, &sa)).await.unwrap();
        node2.node_unstage_volume(unstage(&a, &sa2)).await.unwrap();
        node2.node_unstage_volume(unstage(&a, &sa2)).await.unwrap();

        // xfs, grown online.
        let sx = path("n2/staging/x");
        node2
            .node_stage_volume(stage(&x, &sx, false, "xfs"))
            .await
            .unwrap();
        assert_eq!(must(&["findmnt", "-n", "-o", "FSTYPE", &sx]).trim(), "xfs");
        ctl.controller_expand_volume(pb::ControllerExpandVolumeRequest {
            volume_id: x.clone(),
            capacity_range: Some(pb::CapacityRange {
                required_bytes: 1 << 30,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
        node2
            .node_expand_volume(expand(&x, &sx, 1 << 30))
            .await
            .unwrap();
        let size: u64 = must(&["findmnt", "-n", "-b", "-o", "SIZE", &sx])
            .trim()
            .parse()
            .unwrap();
        assert!(size > 900 << 20, "xfs grown to {size}");
        node2.node_unstage_volume(unstage(&x, &sx)).await.unwrap();

        // A raw block volume, written and read through its published device.
        let (sb, tb) = (path("n2/staging/b"), path("n2/pods/p3/b"));
        node2
            .node_stage_volume(stage(&b, &sb, true, ""))
            .await
            .unwrap();
        node2
            .node_publish_volume(publish(&b, &sb, &tb, true, "", false))
            .await
            .unwrap();
        assert_eq!(
            must(&["blockdev", "--getsize64", &tb]).trim(),
            (256u64 << 20).to_string()
        );
        let data: Vec<u8> = (0..1 << 20)
            .map(|i: u32| (i as u8).wrapping_mul(29) ^ 3)
            .collect();
        let src = c.scratch.path("block-data");
        std::fs::write(&src, &data).unwrap();
        must(&[
            "dd",
            &format!("if={}", src.display()),
            &format!("of={tb}"),
            "bs=1M",
            "seek=3",
            "oflag=direct",
            "status=none",
        ]);
        let back = c.scratch.path("block-back");
        must(&[
            "dd",
            &format!("if={tb}"),
            &format!("of={}", back.display()),
            "bs=1M",
            "skip=3",
            "count=1",
            "iflag=direct",
            "status=none",
        ]);
        must(&["chmod", "a+r", back.to_str().unwrap()]);
        assert!(std::fs::read(&back).unwrap() == data, "read back differs");
        let s = node2
            .node_get_volume_stats(stats(&b, &tb))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(s.usage.len(), 1);
        assert_eq!(s.usage[0].total, 256 << 20);
        let e = node2
            .node_unstage_volume(unstage(&b, &sb))
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::FailedPrecondition, "{e}");
        node2
            .node_unpublish_volume(unpublish(&b, &tb))
            .await
            .unwrap();
        node2.node_unstage_volume(unstage(&b, &sb)).await.unwrap();

        // Served by hyperstor-ublk (lease label "ublk"): refused, named.
        let mut served = Command::new("sudo")
            .arg("-n")
            .arg(bin_dir().join("hyperstor-ublk"))
            .args(["attach", "--meta", &c.map, "--id", &foreign])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufRead::read_line(
            &mut std::io::BufReader::new(served.stdout.take().unwrap()),
            &mut line,
        )
        .unwrap();
        assert!(line.contains("/dev/ublkb"), "{line}");
        let e = node1
            .node_stage_volume(stage(&foreign, &path("n1/staging/vm"), true, ""))
            .await
            .unwrap_err();
        must(&["kill", "-TERM", &served.id().to_string()]);
        assert!(served.wait().unwrap().success());
        assert_eq!(e.code(), Code::FailedPrecondition, "{e}");
        assert!(e.message().contains("\"ublk\""), "{e}");
        // A volume that isn't there.
        let gone = hyperstor_csi::id::volume_id("kind-1", "pvc-none");
        let e = node1
            .node_stage_volume(stage(&gone, &path("n1/staging/none"), true, ""))
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::NotFound, "{e}");
    });
    // Nothing left attached.
    let l = c.ctl(&["volumes"]).ok();
    assert!(
        l.out
            .lines()
            .filter(|x| x.contains("pvc-"))
            .all(|x| x.ends_with(" -")),
        "{}",
        l.out
    );
    drop(n1);
    drop(n2);
}
