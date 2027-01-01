//! The node plugin's bookkeeping against a model (31-csi.md §34.4): random
//! stages, publishes, unpublishes, unstages and expansions, as the kubelet
//! makes them, each retried until it succeeds and some repeated after,
//! on a fake host whose every step may fail before it acts. After each
//! call that succeeds, the host must hold exactly what the model says:
//! each staged volume attached once, its filesystem made once and mounted
//! at its staging path, each published target mounted as asked, nothing
//! else.

use hyperstor_csi::controller::Plugin;
use hyperstor_csi::node::{AttachError, Host, Node, Stats};
use hyperstor_csi::pb;
use hyperstor_csi::pb::node_server::Node as _;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tonic::{Code, Request};

#[derive(Debug, Clone, PartialEq)]
struct M {
    source: PathBuf,
    ro: bool,
}

#[derive(Default)]
struct State {
    rng: Option<StdRng>,
    /// Percent of steps that fail.
    faults: u32,
    /// Volume → its device number while attached.
    attached: HashMap<u128, u32>,
    next_dev: u32,
    /// Filesystems on volumes, and how often each was made.
    fs: HashMap<u128, String>,
    made: HashMap<u128, u32>,
    size: HashMap<u128, u64>,
    /// How much of the volume its filesystem takes up.
    fs_size: HashMap<u128, u64>,
    /// Volumes held by something other than a node plugin.
    foreign: BTreeSet<u128>,
    mounts: BTreeMap<PathBuf, M>,
    /// Paths that exist (targets made by mount and bind).
    paths: BTreeSet<PathBuf>,
}

struct Fake(Mutex<State>);

struct Dev(u128, u32);

impl Fake {
    fn fail(&self, what: &str) -> Result<(), String> {
        let mut s = self.0.lock().unwrap();
        let f = s.faults;
        if s.rng.as_mut().unwrap().random_range(0..100) < f {
            return Err(format!("injected: {what}"));
        }
        Ok(())
    }

    fn volume_of(s: &State, dev: &Path) -> Option<u128> {
        let n: u32 = dev.to_str()?.strip_prefix("/dev/fake")?.parse().ok()?;
        s.attached.iter().find(|(_, d)| **d == n).map(|(v, _)| *v)
    }
}

impl Host for Fake {
    type Dev = Dev;

    fn attach(&self, id: u128) -> Result<Dev, AttachError> {
        self.fail("attach").map_err(AttachError::Other)?;
        let mut s = self.0.lock().unwrap();
        if s.foreign.contains(&id) {
            return Err(AttachError::Held("vhost:n1".into()));
        }
        assert!(
            !s.attached.contains_key(&id),
            "{id:x} attached twice on one node"
        );
        s.next_dev += 1;
        let n = s.next_dev;
        s.attached.insert(id, n);
        s.size.entry(id).or_insert(1 << 30);
        Ok(Dev(id, n))
    }

    fn detach(&self, d: Dev) -> Result<(), String> {
        let mut s = self.0.lock().unwrap();
        assert_eq!(s.attached.remove(&d.0), Some(d.1));
        let dev = PathBuf::from(format!("/dev/fake{}", d.1));
        assert!(
            !s.mounts.values().any(|m| m.source == dev),
            "detached while mounted"
        );
        Ok(())
    }

    fn path(&self, d: &Dev) -> PathBuf {
        PathBuf::from(format!("/dev/fake{}", d.1))
    }

    fn failed(&self, _: &Dev) -> Option<String> {
        None
    }

    fn size(&self, dev: &Path) -> Result<u64, String> {
        self.fail("size")?;
        let s = self.0.lock().unwrap();
        let v = Fake::volume_of(&s, dev).ok_or("no such device")?;
        Ok(s.size[&v])
    }

    fn fs_type(&self, dev: &Path) -> Result<Option<String>, String> {
        self.fail("blkid")?;
        let s = self.0.lock().unwrap();
        let v = Fake::volume_of(&s, dev).ok_or("no such device")?;
        Ok(s.fs.get(&v).cloned())
    }

    fn fs_size(&self, dev: &Path) -> Result<u64, String> {
        self.fail("blkid")?;
        let s = self.0.lock().unwrap();
        let v = Fake::volume_of(&s, dev).ok_or("no such device")?;
        Ok(s.fs_size[&v])
    }

    fn mkfs(&self, dev: &Path, fs: &str) -> Result<(), String> {
        self.fail("mkfs")?;
        let mut s = self.0.lock().unwrap();
        let v = Fake::volume_of(&s, dev).ok_or("no such device")?;
        assert!(
            !s.mounts.values().any(|m| m.source == dev),
            "mkfs on a mounted device"
        );
        s.fs.insert(v, fs.into());
        let size = s.size[&v];
        s.fs_size.insert(v, size);
        *s.made.entry(v).or_default() += 1;
        Ok(())
    }

    fn mounted(&self, target: &Path) -> Result<bool, String> {
        self.fail("mountinfo")?;
        Ok(self.0.lock().unwrap().mounts.contains_key(target))
    }

    fn mounts_of(&self, dev: &Path) -> Result<Vec<PathBuf>, String> {
        self.fail("mountinfo")?;
        let s = self.0.lock().unwrap();
        Ok(s.mounts
            .iter()
            .filter(|(_, m)| m.source == dev)
            .map(|(t, _)| t.clone())
            .collect())
    }

    fn mount(&self, dev: &Path, target: &Path, fs: &str, _: &[String]) -> Result<(), String> {
        self.fail("mount")?;
        let mut s = self.0.lock().unwrap();
        let v = Fake::volume_of(&s, dev).ok_or("no such device")?;
        if s.fs.get(&v).map(String::as_str) != Some(fs) {
            return Err(format!("wrong fs type {fs}"));
        }
        assert!(!s.mounts.contains_key(target), "mounted twice");
        s.paths.insert(target.into());
        s.mounts.insert(
            target.into(),
            M {
                source: dev.into(),
                ro: false,
            },
        );
        Ok(())
    }

    fn bind(&self, src: &Path, target: &Path, ro: bool, device: bool) -> Result<(), String> {
        self.fail("bind")?;
        let mut s = self.0.lock().unwrap();
        // A bind of a mounted directory shows its device as source.
        let source = if device {
            Fake::volume_of(&s, src).ok_or("no such device")?;
            src.to_path_buf()
        } else {
            s.mounts
                .get(src)
                .ok_or("source not mounted")?
                .source
                .clone()
        };
        assert!(!s.mounts.contains_key(target), "bound twice");
        s.paths.insert(target.into());
        s.mounts.insert(target.into(), M { source, ro });
        Ok(())
    }

    fn unmount(&self, target: &Path) -> Result<(), String> {
        self.fail("umount")?;
        let mut s = self.0.lock().unwrap();
        s.mounts.remove(target).ok_or("not mounted")?;
        Ok(())
    }

    fn remove(&self, target: &Path) -> Result<(), String> {
        self.fail("remove")?;
        let mut s = self.0.lock().unwrap();
        assert!(!s.mounts.contains_key(target), "removed a mount point");
        s.paths.remove(target);
        Ok(())
    }

    fn grow(&self, dev: &Path, at: &Path, _: &str) -> Result<(), String> {
        self.fail("grow")?;
        let mut s = self.0.lock().unwrap();
        assert!(s.mounts.contains_key(at), "grown while not mounted");
        let v = Fake::volume_of(&s, dev).ok_or("no such device")?;
        let size = s.size[&v];
        s.fs_size.insert(v, size);
        Ok(())
    }

    fn stats(&self, path: &Path, _: bool) -> Result<Option<Stats>, String> {
        self.fail("statvfs")?;
        let s = self.0.lock().unwrap();
        Ok(s.mounts.get(path).map(|_| Stats {
            bytes_total: 1,
            ..Stats::default()
        }))
    }
}

/// What the kubelet has done, per volume.
#[derive(Debug, Default, Clone)]
struct Vol {
    staged: bool,
    block: bool,
    /// Published targets → read-only.
    published: BTreeMap<u8, bool>,
}

fn cap(block: bool, ro: bool) -> pb::VolumeCapability {
    use pb::volume_capability::{AccessMode, AccessType, BlockVolume, MountVolume, access_mode};
    pb::VolumeCapability {
        access_mode: Some(AccessMode {
            mode: if ro {
                access_mode::Mode::SingleNodeReaderOnly
            } else {
                access_mode::Mode::SingleNodeWriter
            } as i32,
        }),
        access_type: Some(if block {
            AccessType::Block(BlockVolume {})
        } else {
            AccessType::Mount(MountVolume {
                fs_type: "xfs".into(),
                mount_flags: vec![],
                volume_mount_group: String::new(),
            })
        }),
    }
}

fn staging(v: usize) -> String {
    format!("/kubelet/staging/v{v}")
}

fn target(v: usize, t: u8) -> String {
    format!("/kubelet/pods/p{t}/v{v}")
}

/// A fault the fake injected, which a retry gets past; anything else (a
/// panic in the fake comes back as `INTERNAL`) fails the test.
fn injected(e: &tonic::Status) -> bool {
    matches!(e.code(), Code::Internal | Code::Unavailable) && e.message().contains("injected: ")
}

/// Calls `f` until it succeeds (at most 200 times: a fault rate below
/// one half ends sooner).
async fn retried<T>(mut f: impl AsyncFnMut() -> Result<T, tonic::Status>) -> T {
    let mut last = None;
    for _ in 0..200 {
        match f().await {
            Ok(t) => return t,
            Err(e) => {
                assert!(injected(&e), "only injected faults: {e}");
                last = Some(e);
            }
        }
    }
    panic!("never succeeded: {last:?}")
}

fn check(node: &Node<Fake>, fake: &Fake, ids: &[u128], model: &[Vol]) {
    let s = fake.0.lock().unwrap();
    let mut want_mounts = BTreeMap::new();
    for (v, m) in model.iter().enumerate() {
        let id = ids[v];
        assert_eq!(
            s.attached.contains_key(&id),
            m.staged,
            "volume {v} attached"
        );
        if !m.staged {
            assert!(m.published.is_empty());
            continue;
        }
        let dev = PathBuf::from(format!("/dev/fake{}", s.attached[&id]));
        if !m.block {
            want_mounts.insert(
                PathBuf::from(staging(v)),
                M {
                    source: dev.clone(),
                    ro: false,
                },
            );
            assert_eq!(
                s.made.get(&id),
                Some(&1),
                "volume {v}'s filesystem made once"
            );
        }
        for (t, ro) in &m.published {
            want_mounts.insert(
                PathBuf::from(target(v, *t)),
                M {
                    source: dev.clone(),
                    ro: *ro,
                },
            );
        }
    }
    assert_eq!(s.mounts, want_mounts);
    let staged: Vec<u128> = node.staged().into_iter().map(|(id, _)| id).collect();
    let mut want: Vec<u128> = (0..model.len())
        .filter(|v| model[*v].staged)
        .map(|v| ids[v])
        .collect();
    want.sort();
    assert_eq!(staged, want);
}

async fn run(seed: u64, faults: u32) {
    let mut rng = StdRng::seed_from_u64(seed);
    let fake = Fake(Mutex::new(State {
        rng: Some(StdRng::seed_from_u64(seed ^ 0x5eed)),
        faults,
        ..State::default()
    }));
    let ids: Vec<u128> = (0..4)
        .map(|v| {
            u128::from_str_radix(&hyperstor_csi::id::volume_id("model", &format!("v{v}")), 16)
                .unwrap()
        })
        .collect();
    // Volume 3 is a VM's disk: never staged.
    fake.0.lock().unwrap().foreign.insert(ids[3]);
    let node = Node::new(Plugin::default(), "n1".into(), fake);
    let fake = node.host.clone();
    let mut model = vec![Vol::default(); 3];
    let hex = |v: usize| format!("{:032x}", ids[v]);
    for _ in 0..200 {
        let v = rng.random_range(0..3usize);
        let again = rng.random_range(0..4) == 0;
        let m = model[v].clone();
        match rng.random_range(0..6) {
            // Stage, as a block device or xfs, the first time.
            0 => {
                let block = if m.staged {
                    m.block
                } else {
                    rng.random_bool(0.3)
                };
                let req = || pb::NodeStageVolumeRequest {
                    volume_id: hex(v),
                    staging_target_path: staging(v),
                    volume_capability: Some(cap(block, false)),
                    ..Default::default()
                };
                for _ in 0..1 + again as u32 {
                    retried(async || node.node_stage_volume(Request::new(req())).await).await;
                }
                model[v].staged = true;
                model[v].block = block;
                // Grown while it was nowhere, its filesystem follows as it
                // is staged (a restored volume's, 31-csi.md §34.5).
                if !block {
                    let s = fake.0.lock().unwrap();
                    assert_eq!(s.fs_size[&ids[v]], s.size[&ids[v]], "seed {seed}");
                }
            }
            // Unstage: refused while published.
            1 => {
                let req = || pb::NodeUnstageVolumeRequest {
                    volume_id: hex(v),
                    staging_target_path: staging(v),
                };
                if m.staged && !m.published.is_empty() {
                    let e = loop {
                        match node.node_unstage_volume(Request::new(req())).await {
                            Err(e) if injected(&e) => {
                                continue;
                            }
                            r => break r.unwrap_err(),
                        }
                    };
                    assert_eq!(e.code(), Code::FailedPrecondition, "{e}");
                    check(&node, &fake, &ids, &model);
                    continue;
                }
                for _ in 0..1 + again as u32 {
                    retried(async || node.node_unstage_volume(Request::new(req())).await).await;
                }
                model[v] = Vol::default();
            }
            // Publish to one of two pods, maybe read-only.
            2 | 3 => {
                let t = rng.random_range(0..2u8);
                let ro = m.published.get(&t).copied().unwrap_or(rng.random_bool(0.3));
                let req = || pb::NodePublishVolumeRequest {
                    volume_id: hex(v),
                    staging_target_path: staging(v),
                    target_path: target(v, t),
                    volume_capability: Some(cap(m.block, ro)),
                    readonly: ro,
                    ..Default::default()
                };
                if !m.staged {
                    let e = loop {
                        match node.node_publish_volume(Request::new(req())).await {
                            Err(e) if injected(&e) => {
                                continue;
                            }
                            r => break r.unwrap_err(),
                        }
                    };
                    assert_eq!(e.code(), Code::FailedPrecondition, "{e}");
                    continue;
                }
                for _ in 0..1 + again as u32 {
                    retried(async || node.node_publish_volume(Request::new(req())).await).await;
                }
                model[v].published.insert(t, ro);
            }
            // Unpublish, published or not.
            4 => {
                let t = rng.random_range(0..2u8);
                let req = || pb::NodeUnpublishVolumeRequest {
                    volume_id: hex(v),
                    target_path: target(v, t),
                };
                for _ in 0..1 + again as u32 {
                    retried(async || node.node_unpublish_volume(Request::new(req())).await).await;
                }
                model[v].published.remove(&t);
                assert!(
                    !fake
                        .0
                        .lock()
                        .unwrap()
                        .paths
                        .contains(Path::new(&target(v, t))),
                    "the target path is removed"
                );
            }
            // Grown by the controller, then on the node.
            _ => {
                if !m.staged {
                    if let Some(z) = fake.0.lock().unwrap().size.get_mut(&ids[v]) {
                        *z += 1 << 30;
                    }
                    continue;
                }
                let size = {
                    let mut s = fake.0.lock().unwrap();
                    let z = s.size.get_mut(&ids[v]).unwrap();
                    *z += 1 << 30;
                    *z
                };
                let req = || pb::NodeExpandVolumeRequest {
                    volume_id: hex(v),
                    volume_path: staging(v),
                    capacity_range: Some(pb::CapacityRange {
                        required_bytes: size as i64,
                        limit_bytes: 0,
                    }),
                    ..Default::default()
                };
                let r = retried(async || node.node_expand_volume(Request::new(req())).await).await;
                assert_eq!(r.into_inner().capacity_bytes, size as i64);
            }
        }
        check(&node, &fake, &ids, &model);
    }
    // A volume held by a VM is refused, naming its holder.
    let req = pb::NodeStageVolumeRequest {
        volume_id: hex(3),
        staging_target_path: staging(3),
        volume_capability: Some(cap(false, false)),
        ..Default::default()
    };
    fake.0.lock().unwrap().faults = 0;
    let e = node.node_stage_volume(Request::new(req)).await.unwrap_err();
    assert_eq!(e.code(), Code::FailedPrecondition);
    assert!(e.message().contains("vhost:n1"), "{e}");
}

#[tokio::test]
async fn stages_and_publishes_retried_through_failures_match_the_model() {
    for seed in 0..40 {
        run(seed, 0).await;
        run(seed, 20).await;
    }
}

/// A second call for a volume while one runs is `ABORTED` (CSI 1.11), and
/// the volume is free again once the first ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_call_for_a_volume_in_flight_is_aborted() {
    struct Slow(Fake);
    impl Host for Slow {
        type Dev = Dev;
        fn attach(&self, id: u128) -> Result<Dev, AttachError> {
            std::thread::sleep(std::time::Duration::from_millis(300));
            self.0.attach(id)
        }
        fn detach(&self, d: Dev) -> Result<(), String> {
            self.0.detach(d)
        }
        fn path(&self, d: &Dev) -> PathBuf {
            self.0.path(d)
        }
        fn failed(&self, d: &Dev) -> Option<String> {
            self.0.failed(d)
        }
        fn size(&self, d: &Path) -> Result<u64, String> {
            self.0.size(d)
        }
        fn fs_type(&self, d: &Path) -> Result<Option<String>, String> {
            self.0.fs_type(d)
        }
        fn mkfs(&self, d: &Path, f: &str) -> Result<(), String> {
            self.0.mkfs(d, f)
        }
        fn fs_size(&self, d: &Path) -> Result<u64, String> {
            self.0.fs_size(d)
        }
        fn mounted(&self, t: &Path) -> Result<bool, String> {
            self.0.mounted(t)
        }
        fn mounts_of(&self, d: &Path) -> Result<Vec<PathBuf>, String> {
            self.0.mounts_of(d)
        }
        fn mount(&self, d: &Path, t: &Path, f: &str, o: &[String]) -> Result<(), String> {
            self.0.mount(d, t, f, o)
        }
        fn bind(&self, s: &Path, t: &Path, ro: bool, d: bool) -> Result<(), String> {
            self.0.bind(s, t, ro, d)
        }
        fn unmount(&self, t: &Path) -> Result<(), String> {
            self.0.unmount(t)
        }
        fn remove(&self, t: &Path) -> Result<(), String> {
            self.0.remove(t)
        }
        fn grow(&self, d: &Path, a: &Path, f: &str) -> Result<(), String> {
            self.0.grow(d, a, f)
        }
        fn stats(&self, p: &Path, d: bool) -> Result<Option<Stats>, String> {
            self.0.stats(p, d)
        }
    }
    let fake = Fake(Mutex::new(State {
        rng: Some(StdRng::seed_from_u64(1)),
        ..State::default()
    }));
    let node = std::sync::Arc::new(Node::new(Plugin::default(), "n1".into(), Slow(fake)));
    let req = || pb::NodeStageVolumeRequest {
        volume_id: hyperstor_csi::id::volume_id("k", "a"),
        staging_target_path: "/s".into(),
        volume_capability: Some(cap(true, false)),
        ..Default::default()
    };
    let n2 = node.clone();
    let first = tokio::spawn(async move { n2.node_stage_volume(Request::new(req())).await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let e = node
        .node_stage_volume(Request::new(req()))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::Aborted, "{e}");
    first.await.unwrap().unwrap();
    node.node_stage_volume(Request::new(req())).await.unwrap();
    assert_eq!(node.staged().len(), 1);
}

/// A ReadWriteOncePod volume (`SINGLE_NODE_SINGLE_WRITER`) is published at
/// one target at a time (CSI 1.11), a retry of that one being fine; a
/// ReadWriteOnce volume at several.
#[tokio::test]
async fn a_volume_for_one_pod_is_published_once() {
    use pb::volume_capability::access_mode::Mode;
    for block in [false, true] {
        for (mode, several) in [
            (Mode::SingleNodeSingleWriter, false),
            (Mode::SingleNodeWriter, true),
        ] {
            let fake = Fake(Mutex::new(State {
                rng: Some(StdRng::seed_from_u64(1)),
                ..State::default()
            }));
            let node = Node::new(Plugin::default(), "n1".into(), fake);
            let id = hyperstor_csi::id::volume_id("k", "a");
            let mut c = cap(block, false);
            c.access_mode.as_mut().unwrap().mode = mode as i32;
            node.node_stage_volume(Request::new(pb::NodeStageVolumeRequest {
                volume_id: id.clone(),
                staging_target_path: "/s".into(),
                volume_capability: Some(c.clone()),
                ..Default::default()
            }))
            .await
            .unwrap();
            let publish = |t: &str| {
                node.node_publish_volume(Request::new(pb::NodePublishVolumeRequest {
                    volume_id: id.clone(),
                    staging_target_path: "/s".into(),
                    target_path: t.into(),
                    volume_capability: Some(c.clone()),
                    ..Default::default()
                }))
            };
            publish("/pod-1").await.unwrap();
            publish("/pod-1").await.unwrap();
            let second = publish("/pod-2").await;
            if several {
                second.unwrap();
                continue;
            }
            assert_eq!(second.unwrap_err().code(), Code::FailedPrecondition);
            node.node_unpublish_volume(Request::new(pb::NodeUnpublishVolumeRequest {
                volume_id: id.clone(),
                target_path: "/pod-1".into(),
            }))
            .await
            .unwrap();
            publish("/pod-2").await.unwrap();
        }
    }
}
