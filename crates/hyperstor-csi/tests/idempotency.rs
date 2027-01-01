//! The controller's idempotency against a model (31-csi.md §34.8): random
//! `CreateVolume`, `DeleteVolume` and `ControllerExpandVolume` calls, each
//! retried as Kubernetes' sidecars do while the cluster API fails some
//! calls before acting and loses the answers of others after. Whatever
//! was lost, the volumes are what the calls that succeeded made them: one
//! per name, of the size asked, gone once deleted.

use hyperstor_csi::api::{Api, ApiError, NewVolume, Vol};
use hyperstor_csi::controller::{BLOCK, Controller};
use hyperstor_csi::pb;
use hyperstor_csi::pb::controller_server::Controller as _;
use rand::{RngExt, SeedableRng};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tonic::{Code, Request};

/// The cluster API, in memory, failing as told.
struct Fake {
    vols: Mutex<BTreeMap<String, Vol>>,
    rng: Mutex<rand::rngs::StdRng>,
    /// Out of 100: calls failed before acting, and answers lost after.
    fail_before: u32,
    lose_after: u32,
}

impl Fake {
    /// Whether the next call fails before acting, or loses its answer.
    fn faults(&self) -> (bool, bool) {
        let mut r = self.rng.lock().unwrap();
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
        let gone = self.vols.lock().unwrap().remove(id).is_none();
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
    let fake = Arc::new(Fake {
        vols: Mutex::new(BTreeMap::new()),
        rng: Mutex::new(rand::rngs::StdRng::seed_from_u64(seed ^ 0x5eed)),
        fail_before,
        lose_after,
    });
    let c = Controller {
        api: fake.clone(),
        cluster: "k8s-model".into(),
    };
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
    let fake = Arc::new(Fake {
        vols: Mutex::new(BTreeMap::new()),
        rng: Mutex::new(rand::rngs::StdRng::seed_from_u64(1)),
        fail_before: 0,
        lose_after: 0,
    });
    let c = Controller {
        api: fake.clone(),
        cluster: "k8s-model".into(),
    };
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
