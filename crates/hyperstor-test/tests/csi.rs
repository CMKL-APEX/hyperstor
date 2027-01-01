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

/// A node plugin, run as root: whatever is still mounted under the scratch
/// root is unmounted, and the plugin stopped, when dropped, so a failed test leaves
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
        // Unmounted first: the plugin, stopping, waits for its devices to
        // be closed.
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
        // To the plugin, not to sudo: sudo relays no signal sent from its
        // command's process group, which this test's `sudo kill` is in.
        let _ = sudo(&["pkill", "-TERM", "-P", &self.child.id().to_string()]);
        let _ = self.child.wait();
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

type Data = std::collections::BTreeMap<String, String>;
/// Nodes (name to uid), and Secrets (name to data).
type KubeState = (Data, std::collections::BTreeMap<String, Data>);

/// Kubernetes as the controller's node identities see it (D402): Nodes
/// and one namespace's Secrets, in memory.
#[derive(Clone, Default)]
struct FakeKube(std::sync::Arc<std::sync::Mutex<KubeState>>);

impl hyperstor_csi::identities::Kube for FakeKube {
    async fn nodes(&self) -> Result<Vec<(String, String)>, String> {
        Ok(self.0.lock().unwrap().0.clone().into_iter().collect())
    }
    async fn node_uid(&self, name: &str) -> Result<Option<String>, String> {
        Ok(self.0.lock().unwrap().0.get(name).cloned())
    }
    async fn secrets(&self) -> Result<std::collections::BTreeMap<String, Data>, String> {
        Ok(self.0.lock().unwrap().1.clone())
    }
    async fn secret(&self, name: &str) -> Result<Option<Data>, String> {
        Ok(self.0.lock().unwrap().1.get(name).cloned())
    }
    async fn put_secret(&self, name: &str, data: Data) -> Result<(), String> {
        self.0.lock().unwrap().1.insert(name.to_string(), data);
        Ok(())
    }
    async fn delete_secret(&self, name: &str) -> Result<(), String> {
        self.0.lock().unwrap().1.remove(name);
        Ok(())
    }
}

/// D402, D597, D598 (31-csi.md §34.6): the controller, as a management
/// client bound to a realm and let make host tokens, gives each Node a
/// token in its Secret; a node's plugin joins with it as a host bound to
/// the controller's realm; the controller then takes the token out of
/// the Secret, leaving the Node's uid. A Node gone has its host revoked
/// and its Secret deleted; made again under the same name, it joins anew
/// with a certificate issued after the revocation.
#[test]
fn the_controller_gives_each_node_its_own_host_identity() {
    use hyperstor_csi::identities::{TOKEN_KEY, UID_KEY, reconcile, secret_name};
    let c = Cluster::all_in_one("csiids", 1);
    c.ctl(&["status", "--wait", "60"]).ok();
    c.ctl(&["realm", "create", "--name", "acme"]).ok();
    let ident = c.identity(hyperstor_pki::Role::Mgmt, "k8s-ids", false);
    c.ctl(&["realm", "client", "--client", "k8s-ids", "--realm", "acme"])
        .ok();
    c.ctl(&[
        "realm",
        "client-tokens",
        "--client",
        "k8s-ids",
        "--role",
        "host",
    ])
    .ok();
    let api = hyperstor_csi::api::ClusterApi::new(
        &c.api,
        &hyperstor_csi::client::Files::read(&ident).unwrap(),
    )
    .unwrap();
    let k = FakeKube::default();
    let set_node = |n: &str, uid: Option<&str>| {
        let mut g = k.0.lock().unwrap();
        match uid {
            Some(u) => g.0.insert(n.to_string(), u.to_string()),
            None => g.0.remove(n),
        };
    };
    let secret = |n: &str| k.0.lock().unwrap().1.get(&secret_name(n)).cloned();
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let hosts_of_acme = || {
        let l: serde_json::Value =
            serde_json::from_str(&c.ctl(&["realm", "list", "--json"]).ok().out).unwrap();
        l["realms"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == "acme")
            .map(|r| r["hosts"].to_string())
            .unwrap_or_default()
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let apis = vec![c.api.clone()];
    set_node("node-a", Some("uid-1"));
    set_node("node-b", Some("uid-2"));
    rt.block_on(async {
        let p = reconcile(&k, &api, now()).await.unwrap();
        assert_eq!(p.tokens, ["node-a", "node-b"], "{p:?}");
        // A second pass leaves live tokens be.
        let p = reconcile(&k, &api, now()).await.unwrap();
        assert!(p.tokens.is_empty(), "{p:?}");
        assert_eq!(secret("node-a").unwrap()[UID_KEY], "uid-1");

        let dir = c.scratch.path("node-a/pki");
        hyperstor_csi::join::ensure(&dir, "node-a", &apis, &k)
            .await
            .unwrap();
        let cert = std::fs::read_to_string(dir.join("host.crt")).unwrap();
        let who = hyperstor_pki::identity_in(&cert).unwrap();
        assert_eq!(
            (who.role, who.id.as_str()),
            (hyperstor_pki::Role::Host, "node-a")
        );
        assert!(hosts_of_acme().contains("node-a"), "{}", hosts_of_acme());
        // Not yet due.
        assert!(!hyperstor_csi::join::renew(&dir, &apis).await.unwrap());

        let p = reconcile(&k, &api, now()).await.unwrap();
        assert_eq!(p.deleted, ["node-a"], "{p:?}");
        assert_eq!(
            secret("node-a").unwrap(),
            std::collections::BTreeMap::from([(UID_KEY.to_string(), "uid-1".to_string())])
        );
        assert!(secret("node-b").unwrap().contains_key(TOKEN_KEY));

        // node-a goes: its host is revoked and its Secret deleted.
        set_node("node-a", None);
        let p = reconcile(&k, &api, now()).await.unwrap();
        assert_eq!(p.revoked, ["node-a"], "{p:?}");
        assert!(secret("node-a").is_none());
        let certs: serde_json::Value =
            serde_json::from_str(&c.ctl(&["cert", "list", "--json"]).ok().out).unwrap();
        let revoked_at = certs["revoked"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["serial"].as_str().unwrap().ends_with("/host/node-a"))
            .map(|x| x["revoked_unix"].as_str().unwrap().parse::<u64>().unwrap())
            .expect("node-a's host isn't on the revocation list");
        std::thread::sleep(std::time::Duration::from_secs(2));

        // Made again under the same name: a new machine joins anew.
        set_node("node-a", Some("uid-3"));
        let p = reconcile(&k, &api, now()).await.unwrap();
        assert_eq!(p.tokens, ["node-a"], "{p:?}");
        assert_eq!(secret("node-a").unwrap()[UID_KEY], "uid-3");
        let dir = c.scratch.path("node-a2/pki");
        hyperstor_csi::join::ensure(&dir, "node-a", &apis, &k)
            .await
            .unwrap();
        let cert = std::fs::read_to_string(dir.join("host.crt")).unwrap();
        let end = hyperstor_pki::not_after(&cert)
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let issued = end - u64::from(hyperstor_pki::LEAF_DAYS) * 86400;
        assert!(issued > revoked_at, "issued {issued}, revoked {revoked_at}");
        let p = reconcile(&k, &api, now()).await.unwrap();
        assert_eq!(p.deleted, ["node-a"], "{p:?}");
        assert!(p.revoked.is_empty(), "{p:?}");
    });
}

struct MemStore {
    put: std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    fails: std::sync::atomic::AtomicBool,
}

impl hyperstor_csi::client::Store for &MemStore {
    async fn put(&self, data: std::collections::BTreeMap<String, String>) -> Result<(), String> {
        if self.fails.load(std::sync::atomic::Ordering::Relaxed) {
            return Err("no store".into());
        }
        self.put.lock().unwrap().push(data);
        Ok(())
    }
}

/// The controller renews its management certificate and keeps the new one
/// in its Secret before it uses it (D599), and takes in files another put
/// there.
#[test]
fn the_controller_renews_its_certificate() {
    use hyperstor_csi::api::{Api as _, ClusterApi};
    use hyperstor_csi::client::{Did, Files, Keeper};
    use std::sync::atomic::Ordering::Relaxed;
    let c = Cluster::all_in_one("csirenew", 1);
    // Issued for a day, so due at once.
    let dir = c.identity(hyperstor_pki::Role::Mgmt, "k8s-test", false);
    let first = Files::read(&dir).unwrap();
    let store = MemStore {
        put: Default::default(),
        fails: true.into(),
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // Nothing listens on the first: the calls go on to the second.
        let api = ClusterApi::new(&format!("127.0.0.1:1,{}", c.api), &first).unwrap();
        // Not kept: the old one stays in use, and the next try waits.
        let mut k = Keeper::new(&dir, first.clone(), Some(&store));
        assert!(k.look(&api).await.is_err());
        api.list_volumes(0).await.unwrap();
        assert_eq!(k.look(&api).await, Ok(Did::Nothing));

        store.fails.store(false, Relaxed);
        let mut k = Keeper::new(&dir, first.clone(), Some(&store));
        assert_eq!(k.look(&api).await, Ok(Did::Renewed));
        api.list_volumes(0).await.unwrap();
        let kept = store.put.lock().unwrap().pop().unwrap();
        assert!(kept["admin.crt"] != first.cert && kept["admin.key"] != first.key);
        assert!(kept["root.crt"] == first.root);
        assert!(!hyperstor_pki::due_for_renewal(
            &kept["admin.crt"],
            hyperstor_pki::LEAF_DAYS
        ));
        let who = hyperstor_pki::identity_in(&kept["admin.crt"]).unwrap();
        assert!(who.role == hyperstor_pki::Role::Mgmt && who.id == "k8s-test");
        // The mounted files are still the old ones: the new stays in use.
        assert_eq!(k.look(&api).await, Ok(Did::Nothing));

        // Half replaced: refused, the one in use kept. Then the Secret as
        // it was kept: nothing new.
        std::fs::write(dir.join("admin.crt"), &kept["admin.crt"]).unwrap();
        assert!(k.look(&api).await.is_err());
        api.list_volumes(0).await.unwrap();
        std::fs::write(dir.join("admin.key"), &kept["admin.key"]).unwrap();
        assert_eq!(k.look(&api).await, Ok(Did::Nothing));

        // Another certificate put there by hand; no store renews it.
        let other = c.identity(hyperstor_pki::Role::Mgmt, "k8s-other", false);
        for f in ["admin.crt", "admin.key"] {
            std::fs::copy(other.join(f), dir.join(f)).unwrap();
        }
        let mut k: Keeper<&MemStore> = Keeper::new(&dir, first.clone(), None);
        assert_eq!(k.look(&api).await, Ok(Did::Reread));
        api.list_volumes(0).await.unwrap();
        assert_eq!(k.look(&api).await, Ok(Did::Nothing));
    });
}

/// The specs of csi-sanity the driver doesn't meet, and why.
const SANITY_SKIPPED: [&str; 1] = [
    // The controller publishes without asking Kubernetes for the Node: the
    // attach is the node plugin's (31-csi.md §34.4).
    "should fail when the node does not exist",
];

/// The specs that stage a volume, which need ublk devices.
const SANITY_UBLK: [&str; 6] = [
    "volume lifecycle",
    "Node Service should (work|be idempotent)",
    "should remove target path",
    "should fail when volume does not exist on the specified path",
    "should work if node-expand is called after node-publish",
    "already mounted at a different target path",
];

/// Kubernetes' own conformance suite for CSI drivers (csi-test's
/// `csi-sanity`, 31-csi.md §34.8) against the controller and a node
/// plugin, for filesystem and raw block volumes. `HS_CSI_SANITY` is the
/// suite's binary; `HS_CSI_SANITY_REQUIRED` refuses to go without. What
/// stages volumes runs only with `HS_UBLK=1`, as root.
#[test]
fn csi_sanity_passes_on_both_services() {
    let Ok(sanity) = std::env::var("HS_CSI_SANITY") else {
        assert!(
            std::env::var("HS_CSI_SANITY_REQUIRED").is_err(),
            "HS_CSI_SANITY isn't set"
        );
        eprintln!("skipped: set HS_CSI_SANITY to csi-test's csi-sanity");
        return;
    };
    let ublk = std::env::var("HS_UBLK").is_ok();
    let c = Cluster::all_in_one("csisanity", 3);
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    let ident = c.identity(hyperstor_pki::Role::Mgmt, "k8s-test", false);
    let path = |p: &str| c.scratch.path(p).to_str().unwrap().to_string();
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
    // Root's plugin with ublk; else one that only answers.
    let (_root, _plain, node_socket) = if ublk {
        let n = NodePlugin::start(&c, "n1");
        let s = n.socket.clone();
        (Some(n), None, s)
    } else {
        let s = c.scratch.path("csi-n1/csi.sock");
        let d = Driver(
            Command::new(bin_dir().join("hyperstor-csi"))
                .args(["node", "--endpoint", &format!("unix://{}", s.display())])
                .args(["--node-id", "n1", "--meta", &c.map])
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        wait_for("the node plugin's socket", 20, || s.exists().then_some(()));
        (None, Some(d), s)
    };
    let params = c.scratch.path("sanity.yaml");
    std::fs::write(&params, format!("pool: \"1\"\nproject: \"{ml}\"\n")).unwrap();
    let mut skip = SANITY_SKIPPED.to_vec();
    if !ublk {
        skip.extend(SANITY_UBLK);
    }
    for access in ["mount", "block"] {
        let mut cmd = if ublk {
            let mut s = Command::new("sudo");
            s.args(["-n", &sanity]);
            s
        } else {
            Command::new(&sanity)
        };
        let o = cmd
            .arg(format!("--csi.endpoint=unix://{}", node_socket.display()))
            .arg(format!(
                "--csi.controllerendpoint=unix://{}",
                ctl_socket.display()
            ))
            .arg(format!("--csi.testvolumeparameters={}", params.display()))
            .arg(format!("--csi.testvolumeaccesstype={access}"))
            .arg(format!("--csi.testvolumesize={}", 64 << 20))
            .arg(format!("--csi.testvolumeexpandsize={}", 128 << 20))
            .arg(format!("--csi.mountdir={}", path("sanity-mount")))
            .arg(format!("--csi.stagingdir={}", path("sanity-staging")))
            .arg("--ginkgo.no-color")
            .arg(format!("--ginkgo.skip={}", skip.join("|")))
            .output()
            .expect("csi-sanity");
        let out = String::from_utf8_lossy(&o.stdout);
        let summary = out
            .lines()
            .find(|l| l.contains(" Passed") && l.contains(" Failed"))
            .unwrap_or_default();
        assert!(
            o.status.success(),
            "{access}: {out}\n{}",
            String::from_utf8_lossy(&o.stderr)
        );
        // A suite that skipped everything passes too.
        let passed: usize = summary
            .split('|')
            .find(|p| p.contains("Passed"))
            .and_then(|p| p.split_whitespace().rev().nth(1))
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("{access}: no summary: {out}"));
        assert!(passed >= 30, "{access}: {summary}");
        eprintln!("csi-sanity, {access}: {summary}");
    }
}

/// A controller for Kubernetes cluster `kind-1`, its socket, and the
/// parameters of a StorageClass of project `acme/ml` in pool 1.
fn controller(c: &Cluster) -> (Driver, std::path::PathBuf, HashMap<String, String>) {
    let acme = made_id(&c.ctl(&["tenant", "create", "--name", "acme"]).ok());
    let ml = made_id(
        &c.ctl(&["project", "create", "--tenant", &acme, "--name", "ml"])
            .ok(),
    );
    let ident = c.identity(hyperstor_pki::Role::Mgmt, "k8s-test", false);
    let socket = c.scratch.path("csi/csi.sock");
    let driver = Driver(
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
    let class = [
        ("pool".to_string(), "1".to_string()),
        ("project".to_string(), ml),
    ]
    .into();
    (driver, socket, class)
}

fn source(snapshot: Option<&str>, volume: Option<&str>) -> Option<pb::VolumeContentSource> {
    use pb::volume_content_source::{SnapshotSource, Type, VolumeSource};
    let t = match (snapshot, volume) {
        (Some(s), _) => Type::Snapshot(SnapshotSource {
            snapshot_id: s.into(),
        }),
        (_, Some(v)) => Type::Volume(VolumeSource {
            volume_id: v.into(),
        }),
        _ => return None,
    };
    Some(pb::VolumeContentSource { r#type: Some(t) })
}

fn of_size(
    class: &HashMap<String, String>,
    name: &str,
    bytes: i64,
    fs: &str,
    from: Option<pb::VolumeContentSource>,
) -> pb::CreateVolumeRequest {
    pb::CreateVolumeRequest {
        name: name.into(),
        capacity_range: Some(pb::CapacityRange {
            required_bytes: bytes,
            limit_bytes: 0,
        }),
        volume_capabilities: vec![capability(false, fs, false)],
        parameters: class.clone(),
        volume_content_source: from,
        ..Default::default()
    }
}

/// Snapshots and clones (31-csi.md §34.5, D398, D600): a retried
/// `CreateSnapshot` finds the first; volumes are made from snapshots and
/// from volumes, grown to the size asked; a volume with snapshots isn't
/// deleted, nor a snapshot a live clone reads; once the clones are in the
/// trash their sources go there too, and all of it is purged.
#[test]
fn snapshots_are_taken_once_and_made_into_volumes() {
    let c = Cluster::all_in_one("csisnap", 3);
    let (_driver, socket, class) = controller(&c);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut ctl = ControllerClient::new(hyperstor_csi::connect(&socket).await.unwrap());
        let snapshot = |volume: &str, name: &str| pb::CreateSnapshotRequest {
            source_volume_id: volume.into(),
            name: name.into(),
            ..Default::default()
        };
        let delete = |id: &str| pb::DeleteVolumeRequest {
            volume_id: id.into(),
            ..Default::default()
        };
        let drop_snapshot = |id: &str| pb::DeleteSnapshotRequest {
            snapshot_id: id.into(),
            ..Default::default()
        };
        let mut ids = vec![];
        for name in ["pvc-1", "pvc-2"] {
            let v = ctl
                .create_volume(of_size(&class, name, 64 << 20, "ext4", None))
                .await
                .unwrap();
            ids.push(v.into_inner().volume.unwrap().volume_id);
        }
        let (v, w) = (&ids[0], &ids[1]);

        // Taken once, with its time; the name is no other volume's.
        let first = ctl
            .create_snapshot(snapshot(v, "snapshot-1"))
            .await
            .unwrap()
            .into_inner()
            .snapshot
            .unwrap();
        let again = ctl
            .create_snapshot(snapshot(v, "snapshot-1"))
            .await
            .unwrap()
            .into_inner()
            .snapshot
            .unwrap();
        assert_eq!(first, again);
        assert!(first.ready_to_use && first.size_bytes == 64 << 20);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let taken = first.creation_time.unwrap().seconds;
        assert!((now - taken).abs() < 120, "taken {taken}, now {now}");
        let e = ctl
            .create_snapshot(snapshot(w, "snapshot-1"))
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::AlreadyExists, "{e:?}");
        let sid = first.snapshot_id.clone();
        let all = c.ctl(&["snapshot", "list"]).ok();
        assert!(all.has(v) && all.has("snapshot-1"), "{}", all.out);

        // Restored, and larger; cloned at the source's size.
        let restore = of_size(&class, "pvc-r", 128 << 20, "ext4", source(Some(&sid), None));
        let r = ctl
            .create_volume(restore.clone())
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(r.capacity_bytes, 128 << 20);
        assert_eq!(r.content_source, restore.volume_content_source);
        let retried = ctl
            .create_volume(restore)
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(retried.volume_id, r.volume_id);
        let k = ctl
            .create_volume(of_size(&class, "pvc-k", 0, "ext4", source(None, Some(w))))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(k.capacity_bytes, 64 << 20);
        // The snapshot it was cloned through is the driver's own.
        let listed = ctl
            .list_snapshots(pb::ListSnapshotsRequest::default())
            .await
            .unwrap()
            .into_inner();
        let listed: Vec<_> = listed
            .entries
            .into_iter()
            .map(|e| e.snapshot.unwrap())
            .collect();
        assert_eq!(listed, [first]);

        // Nothing goes under what reads it, and nothing changes.
        for id in [v, w] {
            let e = ctl.delete_volume(delete(id)).await.unwrap_err();
            assert_eq!(e.code(), Code::FailedPrecondition, "{e:?}");
        }
        let e = ctl.delete_snapshot(drop_snapshot(&sid)).await.unwrap_err();
        assert_eq!(e.code(), Code::FailedPrecondition, "{e:?}");

        // The clones in the trash: then their sources may go.
        for id in [&r.volume_id, &k.volume_id] {
            ctl.delete_volume(delete(id)).await.unwrap();
        }
        let e = ctl.delete_volume(delete(v)).await.unwrap_err();
        assert!(e.message().contains("1 snapshots"), "{e:?}");
        for _ in 0..2 {
            ctl.delete_snapshot(drop_snapshot(&sid)).await.unwrap();
        }
        for id in [v, w] {
            ctl.delete_volume(delete(id)).await.unwrap();
        }
    });
    // Purged, each after what reads it: one of a lineage at each scan, a
    // minute apart.
    c.ctl(&["trash", "settings", "--pool", "1", "--grace", "1"])
        .ok();
    wait_for("the trash purged", 240, || {
        (!c.ctl(&["trash", "list"]).ok().has("pvc-")).then_some(())
    });
}

/// A restored volume and a clone mounted beside their source on one node:
/// each has the source's files as they were, in a filesystem grown to its
/// own size, and is written apart from it.
#[test]
fn restored_and_cloned_volumes_mount_beside_their_source() {
    use pb::node_client::NodeClient;
    if std::env::var("HS_UBLK").is_err() {
        eprintln!("skipped: set HS_UBLK=1 (needs sudo -n and the ublk_drv module)");
        return;
    }
    let c = Cluster::all_in_one("csiclone", 3);
    let (_driver, socket, class) = controller(&c);
    let n = NodePlugin::start(&c, "n1");
    let path = |p: &str| c.scratch.path(p).to_str().unwrap().to_string();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut ctl = ControllerClient::new(hyperstor_csi::connect(&socket).await.unwrap());
        let mut node = NodeClient::new(hyperstor_csi::connect(&n.socket).await.unwrap());
        for fs in ["ext4", "xfs"] {
            let mut made = async |name: &str, bytes: i64, from| {
                let name = format!("pvc-{fs}-{name}");
                ctl.create_volume(of_size(&class, &name, bytes, fs, from))
                    .await
                    .unwrap()
                    .into_inner()
                    .volume
                    .unwrap()
                    .volume_id
            };
            let at = |name: &str| path(&format!("staging/{fs}-{name}"));
            let stage = |id: &str, name: &str| pb::NodeStageVolumeRequest {
                volume_id: id.into(),
                staging_target_path: at(name),
                volume_capability: Some(capability(false, fs, false)),
                ..Default::default()
            };
            let write = |name: &str, what: &str| {
                let f = format!("{}/f", at(name));
                must(&["sh", "-c", &format!("echo {what} > {f} && sync")]);
            };
            let read = |name: &str| {
                must(&["cat", &format!("{}/f", at(name))])
                    .trim()
                    .to_string()
            };
            let mib = |name: &str| {
                let out = must(&["df", "-BM", "--output=size", &at(name)]);
                // After its header, `1M-blocks`.
                let n = out.lines().last().unwrap().trim().trim_end_matches('M');
                n.parse::<u64>().unwrap()
            };

            let src = made("src", 512 << 20, None).await;
            node.node_stage_volume(stage(&src, "src")).await.unwrap();
            write("src", "before");
            let sid = ctl
                .create_snapshot(pb::CreateSnapshotRequest {
                    source_volume_id: src.clone(),
                    name: format!("snapshot-{fs}"),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner()
                .snapshot
                .unwrap()
                .snapshot_id;
            write("src", "after");
            let mut made = async |name: &str, bytes: i64, from| {
                let name = format!("pvc-{fs}-{name}");
                ctl.create_volume(of_size(&class, &name, bytes, fs, from))
                    .await
                    .unwrap()
                    .into_inner()
                    .volume
                    .unwrap()
                    .volume_id
            };
            let restored = made("restored", 1 << 30, source(Some(&sid), None)).await;
            let cloned = made("cloned", 0, source(None, Some(&src))).await;
            // Twice: a retry is no error.
            for (id, name) in [(&restored, "restored"), (&cloned, "cloned")] {
                for _ in 0..2 {
                    node.node_stage_volume(stage(id, name)).await.unwrap();
                }
            }
            assert_eq!(read("restored"), "before", "{fs}");
            assert_eq!(read("cloned"), "after", "{fs}");
            assert!(mib("src") < 513 && mib("cloned") < 513, "{fs}");
            assert!(mib("restored") > 850, "{fs}: {} MiB", mib("restored"));
            write("restored", "apart");
            write("cloned", "too");
            assert_eq!(read("src"), "after", "{fs}");
            for (id, name) in [(&cloned, "cloned"), (&restored, "restored"), (&src, "src")] {
                node.node_unstage_volume(pb::NodeUnstageVolumeRequest {
                    volume_id: id.clone(),
                    staging_target_path: at(name),
                })
                .await
                .unwrap();
            }
        }
    });
}
