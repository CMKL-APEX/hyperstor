//! The controller's idempotency against a model (31-csi.md §34.8): random
//! `CreateVolume`, `DeleteVolume` and `ControllerExpandVolume` calls, each
//! retried as Kubernetes' sidecars do while the cluster API fails some
//! calls before acting and loses the answers of others after. Whatever
//! was lost, the volumes are what the calls that succeeded made them: one
//! per name, of the size asked, gone once deleted. And so for snapshots,
//! and volumes made from them and from volumes (§34.5).

use hyperstor_csi::api::{Api, ApiError, NewClone, NewVolume, Snap, Vol};
use hyperstor_csi::controller::{BLOCK, Controller};
use hyperstor_csi::pb;
use hyperstor_csi::pb::controller_server::Controller as _;
use rand::{RngExt, SeedableRng};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tonic::{Code, Request};

/// The cluster API, in memory, failing as told.
#[derive(Default)]
struct Fake {
    vols: Mutex<BTreeMap<String, Vol>>,
    /// Each volume's snapshots not in the trash, by epoch.
    snaps: Mutex<BTreeMap<(String, u64), Snap>>,
    /// The snapshot each clone reads through, in the trash or not.
    clones: Mutex<BTreeMap<String, (String, u64)>>,
    trash: Mutex<BTreeSet<String>>,
    epoch: Mutex<u64>,
    rng: Mutex<Option<rand::rngs::StdRng>>,
    /// Out of 100: calls failed before acting, and answers lost after.
    fail_before: u32,
    lose_after: u32,
}

impl Fake {
    fn new(seed: u64, fail_before: u32, lose_after: u32) -> Arc<Fake> {
        Arc::new(Fake {
            rng: Mutex::new(Some(rand::rngs::StdRng::seed_from_u64(seed))),
            fail_before,
            lose_after,
            ..Default::default()
        })
    }

    /// Whether a live clone reads through snapshots `of` picks.
    fn read_by_live(&self, of: impl Fn(&(String, u64)) -> bool) -> bool {
        let vols = self.vols.lock().unwrap();
        self.clones
            .lock()
            .unwrap()
            .iter()
            .any(|(c, s)| of(s) && vols.contains_key(c))
    }

    /// Whether the next call fails before acting, or loses its answer.
    fn faults(&self) -> (bool, bool) {
        let mut r = self.rng.lock().unwrap();
        let r = r.as_mut().unwrap();
        (
            r.random_range(0..100) < self.fail_before,
            r.random_range(0..100) < self.lose_after,
        )
    }
}

fn lost() -> ApiError {
    ApiError::Unavailable("the answer was lost".into())
}

impl Api for Fake {
    async fn create_volume(&self, v: NewVolume) -> Result<Vol, ApiError> {
        let (before, after) = self.faults();
        if before {
            return Err(lost());
        }
        let mut vols = self.vols.lock().unwrap();
        if vols.contains_key(&v.id) {
            return Err(ApiError::AlreadyExists(format!("volume {}", v.id)));
        }
        let made = Vol {
            id: v.id.clone(),
            pool: if v.pool == 0 { 1 } else { v.pool },
            size: v.size,
            name: v.name,
        };
        vols.insert(v.id, made.clone());
        if after { Err(lost()) } else { Ok(made) }
    }

    async fn delete_volume(&self, id: &str) -> Result<(), ApiError> {
        let (before, after) = self.faults();
        if before {
            return Err(lost());
        }
        if self.read_by_live(|(v, _)| v == id) {
            return Err(ApiError::Precondition("in use".into()));
        }
        let gone = self.vols.lock().unwrap().remove(id).is_none();
        if !gone {
            // Its snapshots go with it: none may be a VolumeSnapshot's.
            self.snaps.lock().unwrap().retain(|(v, _), s| {
                assert!(
                    v != id || s.name.starts_with("csi-clone-"),
                    "{s:?} went with its volume"
                );
                v != id
            });
            if self.clones.lock().unwrap().contains_key(id) {
                self.trash.lock().unwrap().insert(id.into());
            }
        }
        if after {
            Err(lost())
        } else if gone {
            Err(ApiError::NotFound(format!("volume {id}")))
        } else {
            Ok(())
        }
    }

    async fn expand_volume(&self, id: &str, size: u64) -> Result<Vol, ApiError> {
        let (before, after) = self.faults();
        if before {
            return Err(lost());
        }
        let mut vols = self.vols.lock().unwrap();
        let Some(v) = vols.get_mut(id) else {
            return Err(ApiError::NotFound(format!("volume {id}")));
        };
        if size < v.size {
            return Err(ApiError::Invalid("smaller".into()));
        }
        v.size = size;
        let v = v.clone();
        if after { Err(lost()) } else { Ok(v) }
    }

    async fn list_volumes(&self, _pool: u32) -> Result<Vec<Vol>, ApiError> {
        let (before, _) = self.faults();
        if before {
            return Err(lost());
        }
        Ok(self.vols.lock().unwrap().values().cloned().collect())
    }

    async fn list_trashed(&self) -> Result<Vec<String>, ApiError> {
        let (before, _) = self.faults();
        if before {
            return Err(lost());
        }
        Ok(self.trash.lock().unwrap().iter().cloned().collect())
    }

    async fn create_snapshot(&self, volume: &str, name: &str) -> Result<Snap, ApiError> {
        let (before, after) = self.faults();
        if before {
            return Err(lost());
        }
        if !self.vols.lock().unwrap().contains_key(volume) {
            return Err(ApiError::NotFound(format!("volume {volume}")));
        }
        let mut snaps = self.snaps.lock().unwrap();
        let have = snaps
            .values()
            .find(|s| s.volume == volume && s.name == name)
            .cloned();
        let s = have.unwrap_or_else(|| {
            let mut e = self.epoch.lock().unwrap();
            *e += 1;
            let s = Snap {
                volume: volume.into(),
                epoch: *e,
                name: name.into(),
                taken_unix: 1_800_000_000 + *e,
            };
            snaps.insert((volume.into(), *e), s.clone());
            s
        });
        if after { Err(lost()) } else { Ok(s) }
    }

    async fn delete_snapshot(&self, volume: &str, epoch: u64) -> Result<(), ApiError> {
        let (before, after) = self.faults();
        if before {
            return Err(lost());
        }
        if self.read_by_live(|s| s.0 == volume && s.1 == epoch) {
            return Err(ApiError::Precondition("in use".into()));
        }
        let key = (volume.to_string(), epoch);
        let gone = self.snaps.lock().unwrap().remove(&key).is_none();
        if after {
            Err(lost())
        } else if gone {
            Err(ApiError::NotFound(format!("snapshot {volume}@{epoch}")))
        } else {
            Ok(())
        }
    }

    async fn list_snapshots(&self, volume: Option<&str>) -> Result<Vec<Snap>, ApiError> {
        let (before, _) = self.faults();
        if before {
            return Err(lost());
        }
        if let Some(v) = volume
            && !self.vols.lock().unwrap().contains_key(v)
        {
            return Err(ApiError::NotFound(format!("volume {v}")));
        }
        let snaps = self.snaps.lock().unwrap();
        Ok(snaps
            .values()
            .filter(|s| volume.is_none_or(|v| v == s.volume))
            .cloned()
            .collect())
    }

    async fn clone_volume(&self, c: NewClone) -> Result<Vol, ApiError> {
        let (before, after) = self.faults();
        if before {
            return Err(lost());
        }
        let key = (c.volume.clone(), c.epoch);
        if !self.snaps.lock().unwrap().contains_key(&key) {
            return Err(ApiError::NotFound(format!("{key:?}")));
        }
        let mut vols = self.vols.lock().unwrap();
        if vols.contains_key(&c.id) || self.trash.lock().unwrap().contains(&c.id) {
            return Err(ApiError::AlreadyExists(format!("volume {}", c.id)));
        }
        let made = Vol {
            id: c.id.clone(),
            name: c.name,
            ..vols[&c.volume].clone()
        };
        vols.insert(c.id.clone(), made.clone());
        self.clones.lock().unwrap().insert(c.id, key);
        if after { Err(lost()) } else { Ok(made) }
    }

    async fn pool_free(&self, _pool: u32) -> Result<Option<u64>, ApiError> {
        Ok(Some(1 << 40))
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

fn create(name: &str, size: u64) -> pb::CreateVolumeRequest {
    pb::CreateVolumeRequest {
        name: name.into(),
        capacity_range: Some(pb::CapacityRange {
            required_bytes: size as i64,
            limit_bytes: 0,
        }),
        volume_capabilities: vec![mount()],
        ..Default::default()
    }
}

/// Calls `f` until it answers anything but `UNAVAILABLE`, as a sidecar
/// retries.
async fn retried<T, F, Fut>(mut f: F) -> Result<T, tonic::Status>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    for _ in 0..1000 {
        match f().await {
            Err(s) if s.code() == Code::Unavailable || s.code() == Code::Aborted => continue,
            r => return r.map(|r| r.into_inner()),
        }
    }
    panic!("never answered");
}

async fn run(seed: u64, fail_before: u32, lose_after: u32) {
    let fake = Fake::new(seed ^ 0x5eed, fail_before, lose_after);
    let c = Controller::new(fake.clone(), "k8s-model".into());
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    // The model: each name's volume and its size.
    let mut model: BTreeMap<String, (String, u64)> = BTreeMap::new();
    for _ in 0..300 {
        let name = format!("pvc-{}", rng.random_range(0..8u32));
        match rng.random_range(0..3u32) {
            0 => {
                let size = rng.random_range(1..64u64) * (1 << 20) + rng.random_range(0..BLOCK);
                let r = retried(|| c.create_volume(Request::new(create(&name, size)))).await;
                let rounded = size.div_ceil(BLOCK) * BLOCK;
                match model.get(&name) {
                    // A new volume, of the size asked, rounded to a block.
                    None => {
                        let v = r.expect("create").volume.unwrap();
                        assert_eq!(v.capacity_bytes as u64, rounded);
                        model.insert(name, (v.volume_id, rounded));
                    }
                    // The same name again: the same volume if it is large
                    // enough, else ALREADY_EXISTS.
                    Some((id, have)) => match r {
                        Ok(v) => {
                            let v = v.volume.unwrap();
                            assert_eq!(&v.volume_id, id);
                            assert!(*have >= size, "{have} for {size}");
                        }
                        Err(s) => {
                            assert_eq!(s.code(), Code::AlreadyExists, "{s:?}");
                            assert!(*have < size);
                        }
                    },
                }
            }
            1 => {
                let id = model
                    .get(&name)
                    .map(|(id, _)| id.clone())
                    .unwrap_or_else(|| hyperstor_csi::id::volume_id("k8s-model", &name));
                retried(|| {
                    c.delete_volume(Request::new(pb::DeleteVolumeRequest {
                        volume_id: id.clone(),
                        secrets: Default::default(),
                    }))
                })
                .await
                .expect("delete");
                model.remove(&name);
            }
            _ => {
                let size = rng.random_range(1..96u64) * (1 << 20);
                let id = model
                    .get(&name)
                    .map(|(id, _)| id.clone())
                    .unwrap_or_else(|| hyperstor_csi::id::volume_id("k8s-model", &name));
                let r = retried(|| {
                    c.controller_expand_volume(Request::new(pb::ControllerExpandVolumeRequest {
                        volume_id: id.clone(),
                        capacity_range: Some(pb::CapacityRange {
                            required_bytes: size as i64,
                            limit_bytes: 0,
                        }),
                        volume_capability: Some(mount()),
                        ..Default::default()
                    }))
                })
                .await;
                match model.get_mut(&name) {
                    None => assert_eq!(r.unwrap_err().code(), Code::NotFound),
                    Some((_, have)) => {
                        let r = r.expect("expand");
                        // Never shrunk; grown to what was asked.
                        *have = (*have).max(size);
                        assert_eq!(r.capacity_bytes as u64, *have);
                        assert!(r.node_expansion_required);
                    }
                }
            }
        }
        // The cluster holds exactly the model's volumes.
        let vols = fake.vols.lock().unwrap();
        assert_eq!(vols.len(), model.len(), "seed {seed}");
        for (name, (id, size)) in &model {
            let v = vols
                .get(id)
                .unwrap_or_else(|| panic!("seed {seed}: {name} lost"));
            assert_eq!((&v.name, v.size), (name, *size), "seed {seed}");
        }
    }
}

#[tokio::test]
async fn retries_with_lost_answers_keep_one_volume_per_name() {
    for seed in 0..40 {
        run(seed, 0, 0).await;
        run(seed, 20, 30).await;
    }
}

/// An expansion names the size it wants (CSI 1.11): without one a small
/// volume isn't grown to the default size.
#[tokio::test]
async fn an_expansion_without_a_size_is_refused() {
    let fake = Fake::new(1, 0, 0);
    let c = Controller::new(fake.clone(), "k8s-model".into());
    c.create_volume(Request::new(create("pvc-1", 4 << 20)))
        .await
        .unwrap();
    for range in [None, Some(pb::CapacityRange::default())] {
        let e = c
            .controller_expand_volume(Request::new(pb::ControllerExpandVolumeRequest {
                volume_id: hyperstor_csi::id::volume_id("k8s-model", "pvc-1"),
                capacity_range: range,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(e.code(), Code::InvalidArgument, "{e}");
    }
    let vols = fake.vols.lock().unwrap();
    assert!(vols.values().all(|v| v.size == 4 << 20));
}

fn from_snapshot(id: &str) -> Option<pb::VolumeContentSource> {
    use pb::volume_content_source::{SnapshotSource, Type};
    Some(pb::VolumeContentSource {
        r#type: Some(Type::Snapshot(SnapshotSource {
            snapshot_id: id.into(),
        })),
    })
}

fn from_volume(id: &str) -> Option<pb::VolumeContentSource> {
    use pb::volume_content_source::{Type, VolumeSource};
    Some(pb::VolumeContentSource {
        r#type: Some(Type::Volume(VolumeSource {
            volume_id: id.into(),
        })),
    })
}

/// A volume of the snapshots' model.
#[derive(Debug, Clone)]
struct Made {
    id: String,
    size: u64,
    /// The volume it reads through, and the VolumeSnapshot if it came from
    /// one.
    source: Option<(String, Option<String>)>,
}

/// Random snapshots, restores, clones and deletes, each retried through
/// failures, against a model: one snapshot per name, gone once deleted;
/// a clone of the size asked, never below its source's; nothing deleted
/// under a live reader; and once the clones are purged and the sweep has
/// run, none of the driver's own snapshots left.
async fn run_snapshots(seed: u64, fail_before: u32, lose_after: u32) {
    const MIB: u64 = 1 << 20;
    let fake = Fake::new(seed ^ 0x5eed, fail_before, lose_after);
    let c = Controller::new(fake.clone(), "k8s-model".into());
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    let mut vols: BTreeMap<String, Made> = BTreeMap::new();
    // Each snapshot's name → its id and volume.
    let mut snaps: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut next = 0;
    for _ in 0..200 {
        let pick = |rng: &mut rand::rngs::StdRng, n: usize| rng.random_range(0..n.max(1));
        let vol = vols.values().nth(pick(&mut rng, vols.len())).cloned();
        let snap = snaps
            .iter()
            .nth(pick(&mut rng, snaps.len()))
            .map(|(n, (i, v))| (n.clone(), i.clone(), v.clone()));
        next += 1;
        let size = rng.random_range(1..64u64) * MIB;
        match rng.random_range(0..8u32) {
            0 => {
                let name = format!("pvc-{next}");
                let v = retried(|| c.create_volume(Request::new(create(&name, size))))
                    .await
                    .unwrap()
                    .volume
                    .unwrap();
                let id = v.volume_id;
                vols.insert(
                    id.clone(),
                    Made {
                        id,
                        size,
                        source: None,
                    },
                );
            }
            // Snapshots, and the same name again.
            1 | 2 => {
                let Some(v) = vol else { continue };
                let name = match (&snap, rng.random_bool(0.3)) {
                    (Some((n, ..)), true) => n.clone(),
                    _ => format!("snapshot-{next}"),
                };
                let r = retried(|| {
                    c.create_snapshot(Request::new(pb::CreateSnapshotRequest {
                        source_volume_id: v.id.clone(),
                        name: name.clone(),
                        ..Default::default()
                    }))
                })
                .await;
                match snaps.get(&name) {
                    Some((_, of)) if *of != v.id => {
                        assert_eq!(r.unwrap_err().code(), Code::AlreadyExists);
                    }
                    had => {
                        let s = r.unwrap().snapshot.unwrap();
                        assert!(s.ready_to_use && s.creation_time.unwrap().seconds > 0);
                        assert_eq!((&s.source_volume_id, s.size_bytes as u64), (&v.id, v.size));
                        if let Some((id, _)) = had {
                            assert_eq!(&s.snapshot_id, id, "one per name");
                        }
                        snaps.insert(name, (s.snapshot_id, v.id));
                    }
                }
            }
            // Restored from a snapshot, or cloned from a volume.
            3 | 4 => {
                let (of, sid) = match (rng.random_bool(0.5), &snap, &vol) {
                    (true, Some((_, id, v)), _) => (v.clone(), Some(id.clone())),
                    (_, _, Some(v)) => (v.id.clone(), None),
                    _ => continue,
                };
                // None asked: the source's.
                let asked = if rng.random_bool(0.3) { 0 } else { size };
                let mut req = create(&format!("pvc-{next}"), asked);
                req.volume_content_source = match &sid {
                    Some(s) => from_snapshot(s),
                    None => from_volume(&of),
                };
                let mut id = None;
                // And asked for again.
                for _ in 0..2 {
                    let v = retried(|| c.create_volume(Request::new(req.clone())))
                        .await
                        .unwrap()
                        .volume
                        .unwrap();
                    assert_eq!(v.capacity_bytes as u64, vols[&of].size.max(asked));
                    assert_eq!(v.content_source, req.volume_content_source);
                    assert!(id.as_ref().is_none_or(|i| *i == v.volume_id));
                    id = Some(v.volume_id);
                }
                let id = id.unwrap();
                let size = vols[&of].size.max(asked);
                let source = Some((of, sid));
                vols.insert(id.clone(), Made { id, size, source });
            }
            5 => {
                let Some(v) = vol else { continue };
                let r = retried(|| {
                    c.delete_volume(Request::new(pb::DeleteVolumeRequest {
                        volume_id: v.id.clone(),
                        ..Default::default()
                    }))
                })
                .await;
                let read = vols
                    .values()
                    .any(|x| x.source.as_ref().is_some_and(|(of, _)| *of == v.id));
                if read || snaps.values().any(|(_, of)| *of == v.id) {
                    assert_eq!(r.unwrap_err().code(), Code::FailedPrecondition);
                } else {
                    r.unwrap();
                    vols.remove(&v.id);
                }
            }
            6 => {
                let Some((name, id, _)) = snap else { continue };
                let r = retried(|| {
                    c.delete_snapshot(Request::new(pb::DeleteSnapshotRequest {
                        snapshot_id: id.clone(),
                        ..Default::default()
                    }))
                })
                .await;
                let of = Some(id);
                if vols
                    .values()
                    .any(|x| x.source.as_ref().is_some_and(|(_, s)| *s == of))
                {
                    assert_eq!(r.unwrap_err().code(), Code::FailedPrecondition);
                } else {
                    r.unwrap();
                    snaps.remove(&name);
                }
            }
            // The trash purged, or the sweep run.
            _ => {
                if rng.random_bool(0.5) {
                    let gone = std::mem::take(&mut *fake.trash.lock().unwrap());
                    fake.clones.lock().unwrap().retain(|c, _| !gone.contains(c));
                } else {
                    let _ = c.sweep().await;
                }
            }
        }
        // Listed: exactly the model's, a page at a time.
        let mut listed = BTreeSet::new();
        let mut token = String::new();
        loop {
            let r = retried(|| {
                c.list_snapshots(Request::new(pb::ListSnapshotsRequest {
                    max_entries: 3,
                    starting_token: token.clone(),
                    ..Default::default()
                }))
            })
            .await
            .unwrap();
            assert!(r.entries.len() <= 3);
            for e in r.entries {
                assert!(listed.insert(e.snapshot.unwrap().snapshot_id), "twice");
            }
            if r.next_token.is_empty() {
                break;
            }
            token = r.next_token;
        }
        let want: BTreeSet<_> = snaps.values().map(|(id, _)| id.clone()).collect();
        assert_eq!(listed, want, "seed {seed}");
        let have = fake.vols.lock().unwrap();
        assert_eq!(have.len(), vols.len(), "seed {seed}");
        for v in vols.values() {
            assert_eq!(have[&v.id].size, v.size, "seed {seed}");
        }
    }
    // What the live clones are read through is left, and no more.
    let gone = std::mem::take(&mut *fake.trash.lock().unwrap());
    fake.clones.lock().unwrap().retain(|c, _| !gone.contains(c));
    while c.sweep().await.is_err() {}
    while !matches!(c.sweep().await, Ok(0)) {}
    let own: BTreeSet<_> = fake
        .snaps
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, s)| s.name.starts_with("csi-clone-"))
        .map(|(k, _)| k.clone())
        .collect();
    let read: BTreeSet<_> = fake.clones.lock().unwrap().values().cloned().collect();
    assert!(own.is_subset(&read), "seed {seed}: {own:?} left");
}

#[tokio::test]
async fn snapshots_and_clones_retried_through_lost_answers_match_the_model() {
    for seed in 0..40 {
        run_snapshots(seed, 0, 0).await;
        run_snapshots(seed, 20, 30).await;
    }
}

/// What can't be made from a source is refused, and changes nothing.
#[tokio::test]
async fn a_source_that_is_missing_elsewhere_or_too_large_is_refused() {
    let fake = Fake::new(1, 0, 0);
    let c = Controller::new(fake.clone(), "k8s-model".into());
    let v = c
        .create_volume(Request::new(create("pvc-1", 8 << 20)))
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap()
        .volume_id;
    let ask = async |source, limit: i64, pool: Option<&str>| {
        let mut r = create("pvc-2", 0);
        r.volume_content_source = source;
        r.capacity_range.as_mut().unwrap().limit_bytes = limit;
        if let Some(p) = pool {
            r.parameters.insert("pool".into(), p.into());
        }
        c.create_volume(Request::new(r)).await.unwrap_err().code()
    };
    let none = hyperstor_csi::id::volume_id("k8s-model", "none");
    assert_eq!(ask(from_volume(&none), 0, None).await, Code::NotFound);
    assert_eq!(
        ask(from_snapshot("nonsense"), 0, None).await,
        Code::NotFound
    );
    let missing = format!("{v}@99");
    assert_eq!(ask(from_snapshot(&missing), 0, None).await, Code::NotFound);
    assert_eq!(ask(from_volume(&v), 4 << 20, None).await, Code::OutOfRange);
    assert_eq!(
        ask(from_volume(&v), 0, Some("2")).await,
        Code::InvalidArgument
    );
    assert_eq!(fake.vols.lock().unwrap().len(), 1);
    assert!(fake.snaps.lock().unwrap().is_empty());
}
