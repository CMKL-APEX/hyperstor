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
