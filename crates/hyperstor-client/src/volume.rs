//! Volumes (06-metadata.md §4.2, 04-decisions.md D77): a header object per volume
//! and directory objects per pool, in the `.meta` pool, changed by
//! compare-and-set on the header's version (01-implementation-notes.md I68).
//!
//! - **Header** `h/{id}` (32 hex digits): attributes `v` (the version, a
//!   decimal number), `hdr` (the encoded [`Volume`]), `by` (who created
//!   it: a token that recognises a retried create) and, while the volume
//!   is attached, `lease` (its holder, kept by the header's primary:
//!   06-metadata.md §9).
//! - **Directory** `d/{pool}/{shard}`: the pool's volumes in 64 shards by
//!   id, one key–value entry per volume (its id, big-endian).
//!
//! A volume is identified by a 128-bit id, chosen by the caller (glidex:
//! its disk's UUID) or drawn at random; its name is shown, not unique.

use crate::{BLOCK, Client, ClientError, NS_META, Route, cache, random_u64};
use hyperstor_codec::{Dec, Enc};
use hyperstor_map::META_POOL;
use hyperstor_proto::{
    Code, LEASE_EXPIRES, LEASE_LOST, LEASE_RENEW_EVERY, LEASE_RENEWED, LEASE_RW, Looked, Msg,
    WATCH_QUIESCE, WireOp, WireRef,
};
use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Directory shards per pool.
pub const DIR_SHARDS: u128 = 64;

const VER: &[u8] = b"v";
const HDR: &[u8] = b"hdr";
const BY: &[u8] = b"by";
/// The lease holder's attribute: [`encode_holder`].
pub const LEASE_ATTR: &[u8] = b"lease";
/// How long a standby delegate's writes wait for its promotion before
/// they fail (D381): above glidex's own limits for a migration's switch.
pub const STANDBY_HOLD: Duration = Duration::from_secs(30);
/// The lease's delegates (D33, D151): [`encode_delegates`]. Kept apart
/// from [`LEASE_ATTR`], which stays the same for the lease's life, so a
/// holder can assert it holds the lease whatever its delegates.
pub const DELEGATES_ATTR: &[u8] = b"lease.delegates";

/// A volume's lease holder, as its header records it (06-metadata.md §9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    /// The lease's identity (D150), which every request under the lease
    /// carries.
    pub lease: u64,
    /// The client instance it was taken by.
    pub instance: u64,
    pub mode: u8,
    /// Who holds it, as the holder said (D153).
    pub label: String,
}

/// The `lease` attribute: the lease's identity, the holder's instance,
/// the mode and the label.
pub fn encode_holder(h: &Holder) -> Vec<u8> {
    let mut e = Enc::new();
    e.u64(h.lease).u64(h.instance).u8(h.mode).str(&h.label);
    e.into_vec()
}

/// A `lease` attribute; one written before identities (D150), an
/// instance and a mode, reads as a lease whose identity is the instance.
pub fn decode_holder(b: &[u8]) -> Option<Holder> {
    let mut d = Dec::new(b);
    let h = if b.len() == 9 {
        let i = d.u64().ok()?;
        Holder {
            lease: i,
            instance: i,
            mode: d.u8().ok()?,
            label: String::new(),
        }
    } else {
        Holder {
            lease: d.u64().ok()?,
            instance: d.u64().ok()?,
            mode: d.u8().ok()?,
            label: d.str().ok()?.to_string(),
        }
    };
    d.finish().ok()?;
    Some(h)
}

pub fn encode_delegates(delegates: &[u64]) -> Vec<u8> {
    let mut e = Enc::new();
    e.seq(delegates, |e, d| {
        e.u64(*d);
    });
    e.into_vec()
}

pub fn decode_delegates(b: &[u8]) -> Vec<u64> {
    let mut d = Dec::new(b);
    d.seq(8, |d| d.u64())
        .ok()
        .filter(|_| d.finish().is_ok())
        .unwrap_or_default()
}

/// A header's version, from its attributes (0: none).
pub fn header_version(attrs: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>) -> u64 {
    attrs
        .get(VER)
        .and_then(|v| std::str::from_utf8(v).ok()?.parse().ok())
        .unwrap_or(0)
}

/// Whether a header says its volume is being deleted.
pub fn header_deleting(attrs: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>) -> bool {
    let Some(h) = attrs.get(HDR) else {
        return false;
    };
    // Format, pool, size, lineage, then the state.
    h.len() > 1 + 4 + 8 + 16 && (h[0] == 1 || h[0] == 2) && h[1 + 4 + 8 + 16] != 0
}

/// The tenant a header names (D258); 0 for none, or one that doesn't
/// decode. Storage nodes read it to check a host's realms (D259).
pub fn header_tenant(attrs: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>) -> u32 {
    let l = Looked {
        size: 0,
        attrs: attrs.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        kv: Vec::new(),
        kv_bytes: None,
    };
    decode(0, &l).map_or(0, |v| v.tenant)
}

/// The project a header names (D300); 0 for none, or one that doesn't
/// decode. Storage nodes find a moved project's tenant by it (D303).
pub fn header_project(attrs: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>) -> u32 {
    let l = Looked {
        size: 0,
        attrs: attrs.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        kv: Vec::new(),
        kv_bytes: None,
    };
    decode(0, &l).map_or(0, |v| v.project)
}

/// The name of volume `id`'s header object.
pub fn header_key(id: u128) -> Vec<u8> {
    format!("h/{id:032x}").into_bytes()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VolumeState {
    Active,
    /// Being deleted: its data is going, and it can't be attached.
    Deleting,
    /// In the trash (04-decisions.md D54): its data stays until it is purged
    /// or restored; it isn't listed and can't be attached (storage nodes
    /// grant no lease on a header that isn't active).
    Trashed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Volume {
    pub id: u128,
    /// The data pool.
    pub pool: u32,
    pub size: u64,
    /// Where its chunks are placed (04-decisions.md D21): its own id, or its
    /// parent's lineage for a clone.
    pub lineage: u128,
    pub state: VolumeState,
    pub name: String,
    /// The header's version: every change bumps it.
    pub version: u64,
    /// The identity of the lease it is attached under (D150): the
    /// holder's.
    pub holder: Option<u64>,
    /// The identities that act under the holder's lease (D33, D151).
    pub delegates: Vec<u64>,
    /// The holder's label (D153).
    pub holder_label: Option<String>,
    /// The epoch writes go to now (D10): each snapshot takes the epoch it
    /// was, and moves this on.
    pub head_epoch: u64,
    /// Its branch in the lineage (D21): 0 for a volume created as such, a
    /// new one for a clone or after a rollback.
    pub branch: u32,
    /// The branches it reads through, parent first: each (branch, epoch)
    /// a clone or rollback was cut from (08-engine.md §7.2).
    pub chain: Vec<(u32, u64)>,
    pub snapshots: Vec<Snapshot>,
    /// Epochs of its own branch a reset in place dropped (D106), both ends
    /// included: reads skip them until their versions are deleted.
    pub skip: Vec<(u64, u64)>,
    /// A random value of its lineage, shared by its clones, for the read
    /// cache (D102): a volume recreated with the same id has a new one.
    /// 0, in a header written before it, turns the cache off.
    pub incarnation: u64,
    /// When it went to the trash (Unix seconds), while [`VolumeState::Trashed`].
    pub trashed_unix: u64,
    /// Its tenant (D61, D258): its project's when it names one, else its
    /// lineage's, which clones and copies take; 0 for none, in realm
    /// `default`.
    pub tenant: u32,
    /// Its project (20-tenants.md §24.9, D300); 0: its tenant's default
    /// project. A clone may name another than its parent's.
    pub project: u32,
}

/// A snapshot of a volume (10-volumes.md §10.3): the volume as it was at
/// `epoch` of `branch` (its branch when taken).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub branch: u32,
    pub epoch: u64,
    pub name: String,
    /// The consistency group it was taken in; 0 if none.
    pub group: u128,
    /// Being deleted: its versions are being merged.
    pub deleting: bool,
    /// The chain below its branch when it was taken: what it reads through
    /// after its own branch.
    pub chain: Vec<(u32, u64)>,
    /// When it went to the trash (Unix seconds); 0: it isn't there.
    pub trashed_unix: u64,
    /// When it was taken (Unix seconds), by the clock of who took it; 0:
    /// unknown, in a header written before it was recorded.
    pub taken_unix: u64,
}

impl Volume {
    /// The layers a read at the head goes through, as (branch, oldest,
    /// newest epoch): its own branch up to the head epoch, less what a
    /// reset skips, then its chain.
    pub fn layers(&self) -> Vec<(u32, u64, u64)> {
        let mut out = Vec::new();
        let mut skips: Vec<(u64, u64)> = self
            .skip
            .iter()
            .copied()
            .filter(|(lo, hi)| lo <= hi)
            .collect();
        skips.sort_unstable_by(|a, b| b.cmp(a));
        let mut hi = Some(self.head_epoch);
        for (lo, top) in skips {
            let Some(h) = hi else { break };
            if top < h {
                out.push((self.branch, top + 1, h));
            }
            hi = lo.checked_sub(1);
        }
        if let Some(h) = hi {
            out.push((self.branch, 0, h));
        }
        out.extend(self.chain.iter().map(|(b, e)| (*b, 0, *e)));
        out
    }

    /// The layers a read of snapshot `s` goes through.
    pub fn snapshot_layers(&self, s: &Snapshot) -> Vec<(u32, u64, u64)> {
        std::iter::once((s.branch, 0, s.epoch))
            .chain(s.chain.iter().map(|(b, e)| (*b, 0, *e)))
            .collect()
    }

    pub fn snapshot(&self, epoch: u64) -> Option<&Snapshot> {
        self.snapshots.iter().find(|s| s.epoch == epoch)
    }
}

pub(crate) fn dir_key(pool: u32, id: u128) -> Vec<u8> {
    format!("d/{pool}/{:02}", id % DIR_SHARDS).into_bytes()
}

/// A header: format 2 adds epochs, branches and snapshots (HS4); a format
/// 1 header reads as branch 0 at epoch 0, with none.
fn encode(v: &Volume) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(2)
        .u32(v.pool)
        .u64(v.size)
        .u128(v.lineage)
        .u8(match v.state {
            VolumeState::Active => 0,
            VolumeState::Deleting => 1,
            VolumeState::Trashed => 2,
        })
        .str(&v.name);
    e.u64(v.head_epoch).u32(v.branch);
    e.seq(&v.chain, |e, (b, ep)| {
        e.u32(*b).u64(*ep);
    });
    e.seq(&v.snapshots, |e, s| {
        e.u32(s.branch)
            .u64(s.epoch)
            .str(&s.name)
            .u128(s.group)
            .bool(s.deleting);
        e.seq(&s.chain, |e, (b, ep)| {
            e.u32(*b).u64(*ep);
        });
    });
    e.seq(&v.skip, |e, (lo, hi)| {
        e.u64(*lo).u64(*hi);
    });
    e.u64(v.incarnation);
    // The trash (D54): when the volume went, and each trashed snapshot's
    // epoch and time. Older readers stop before these.
    e.u64(v.trashed_unix);
    let trashed: Vec<(u64, u64)> = v
        .snapshots
        .iter()
        .filter(|s| s.trashed_unix != 0)
        .map(|s| (s.epoch, s.trashed_unix))
        .collect();
    e.seq(&trashed, |e, (ep, t)| {
        e.u64(*ep).u64(*t);
    });
    // Its tenant (D258), then its project (D300). Older readers stop
    // before each.
    e.u32(v.tenant);
    e.u32(v.project);
    // When each snapshot was taken, by its epoch.
    let taken: Vec<(u64, u64)> = v
        .snapshots
        .iter()
        .filter(|s| s.taken_unix != 0)
        .map(|s| (s.epoch, s.taken_unix))
        .collect();
    e.seq(&taken, |e, (ep, t)| {
        e.u64(*ep).u64(*t);
    });
    e.into_vec()
}

pub(crate) fn attr<'a>(l: &'a Looked, name: &[u8]) -> Option<&'a [u8]> {
    l.attrs
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_slice())
}

fn decode(id: u128, l: &Looked) -> Result<Volume, ClientError> {
    let bad = |what: &str| ClientError::BadVolume(format!("header of {id:032x}: {what}"));
    let version = attr(l, VER)
        .and_then(|v| std::str::from_utf8(v).ok()?.parse().ok())
        .ok_or_else(|| bad("no version"))?;
    let mut d = Dec::new(attr(l, HDR).ok_or_else(|| bad("no header"))?);
    let fmt = d.u8().map_err(|e| bad(&e.to_string()))?;
    if fmt != 1 && fmt != 2 {
        return Err(bad(&format!("format {fmt}")));
    }
    let v = (|| {
        let mut v = Volume {
            id,
            pool: d.u32()?,
            size: d.u64()?,
            lineage: d.u128()?,
            state: match d.u8()? {
                0 => VolumeState::Active,
                2 => VolumeState::Trashed,
                _ => VolumeState::Deleting,
            },
            name: d.str()?.to_string(),
            version,
            holder: attr(l, LEASE_ATTR).and_then(|h| decode_holder(h).map(|h| h.lease)),
            delegates: attr(l, DELEGATES_ATTR).map_or_else(Vec::new, decode_delegates),
            holder_label: attr(l, LEASE_ATTR).and_then(|h| decode_holder(h).map(|h| h.label)),
            head_epoch: 0,
            branch: 0,
            chain: Vec::new(),
            snapshots: Vec::new(),
            skip: Vec::new(),
            incarnation: 0,
            trashed_unix: 0,
            tenant: 0,
            project: 0,
        };
        if fmt == 2 {
            v.head_epoch = d.u64()?;
            v.branch = d.u32()?;
            v.chain = d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?;
            v.snapshots = d.seq(4 + 8 + 4 + 16 + 1 + 4, |d| {
                Ok(Snapshot {
                    branch: d.u32()?,
                    epoch: d.u64()?,
                    name: d.str()?.to_string(),
                    group: d.u128()?,
                    deleting: d.bool()?,
                    chain: d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?,
                    trashed_unix: 0,
                    taken_unix: 0,
                })
            })?;
            v.skip = d.seq(16, |d| Ok((d.u64()?, d.u64()?)))?;
            if d.remaining() > 0 {
                v.incarnation = d.u64()?;
            }
            if d.remaining() > 0 {
                v.trashed_unix = d.u64()?;
                for (ep, t) in d.seq(16, |d| Ok((d.u64()?, d.u64()?)))? {
                    if let Some(s) = v.snapshots.iter_mut().find(|s| s.epoch == ep) {
                        s.trashed_unix = t;
                    }
                }
            }
            if d.remaining() > 0 {
                v.tenant = d.u32()?;
            }
            if d.remaining() > 0 {
                v.project = d.u32()?;
            }
            if d.remaining() > 0 {
                for (ep, t) in d.seq(16, |d| Ok((d.u64()?, d.u64()?)))? {
                    if let Some(s) = v.snapshots.iter_mut().find(|s| s.epoch == ep) {
                        s.taken_unix = t;
                    }
                }
            }
        }
        Ok::<_, hyperstor_codec::DecodeError>(v)
    })()
    .map_err(|e| bad(&e.to_string()))?;
    Ok(v)
}

/// Replace a header at version `from` with `v` (whose version is next).
pub(crate) fn cas(from: u64, v: &Volume) -> Vec<WireOp> {
    vec![
        WireOp::AssertAttr {
            name: VER.to_vec(),
            value: Some(from.to_string().into_bytes()),
        },
        WireOp::SetAttr(VER.to_vec(), v.version.to_string().into_bytes()),
        WireOp::SetAttr(HDR.to_vec(), encode(v)),
    ]
}

pub(crate) fn conflict(e: &ClientError) -> bool {
    matches!(
        e,
        ClientError::Server {
            code: Code::Conflict,
            ..
        }
    )
}

impl Client {
    /// Creates a volume of `size` bytes (whole blocks) in data pool `pool`,
    /// with `id`, or a random one. A retry after an unknown outcome (the
    /// first attempt was applied, but its answer lost) is recognised by
    /// the creation token.
    pub async fn create_volume(
        &self,
        pool: u32,
        size: u64,
        id: Option<u128>,
        name: &str,
    ) -> Result<Volume, ClientError> {
        self.create_volume_for(pool, size, id, name, 0).await
    }

    /// [`Self::create_volume`], for `tenant` (D258; 0: none).
    pub async fn create_volume_for(
        &self,
        pool: u32,
        size: u64,
        id: Option<u128>,
        name: &str,
        tenant: u32,
    ) -> Result<Volume, ClientError> {
        self.create_volume_in(pool, size, id, name, tenant, 0).await
    }

    /// [`Self::create_volume_for`], in `project` of `tenant` (D300; 0:
    /// the tenant's default project).
    pub async fn create_volume_in(
        &self,
        pool: u32,
        size: u64,
        id: Option<u128>,
        name: &str,
        tenant: u32,
        project: u32,
    ) -> Result<Volume, ClientError> {
        let map = self.map();
        if pool == META_POOL || !map.pools.contains_key(&pool) {
            return Err(ClientError::NoPool(pool));
        }
        if size == 0 || !size.is_multiple_of(4096) {
            return Err(ClientError::BadVolume(
                "the size must be a positive multiple of 4096".into(),
            ));
        }
        let id = id.unwrap_or_else(|| (u128::from(random_u64()) << 64) | u128::from(random_u64()));
        let v = Volume {
            id,
            pool,
            size,
            lineage: id,
            state: VolumeState::Active,
            name: name.to_string(),
            version: 1,
            holder: None,
            delegates: Vec::new(),
            holder_label: None,
            head_epoch: 1,
            branch: 0,
            chain: Vec::new(),
            snapshots: Vec::new(),
            skip: Vec::new(),
            incarnation: random_u64() | 1,
            trashed_unix: 0,
            tenant,
            project,
        };
        self.put_new(&v).await?;
        Ok(v)
    }

    /// Writes a new volume's header, then its directory entry. A retry
    /// after an unknown outcome is recognised by the creation token.
    pub(crate) async fn put_new(&self, v: &Volume) -> Result<(), ClientError> {
        let (id, pool) = (v.id, v.pool);
        let token = format!("{:016x}{:016x}", self.instance, random_u64()).into_bytes();
        let ops = [
            WireOp::AssertAbsent,
            WireOp::SetAttr(VER.to_vec(), b"1".to_vec()),
            WireOp::SetAttr(HDR.to_vec(), encode(v)),
            WireOp::SetAttr(BY.to_vec(), token.clone()),
        ];
        match self.exec(META_POOL, NS_META, &header_key(id), &ops).await {
            Ok(()) => {}
            Err(e) if conflict(&e) => {
                let mine = self
                    .lookup(META_POOL, NS_META, &header_key(id), b"", None, 0)
                    .await?
                    .is_some_and(|l| attr(&l, BY) == Some(token.as_slice()));
                if !mine {
                    return Err(ClientError::VolumeExists(id));
                }
            }
            Err(e) => return Err(e),
        }
        // Listed once it has a header: a create that stops here leaves a
        // volume that works but isn't listed until created again.
        self.exec(
            META_POOL,
            NS_META,
            &dir_key(pool, id),
            &[
                WireOp::Touch,
                WireOp::KvPut(id.to_be_bytes().to_vec(), Vec::new()),
            ],
        )
        .await?;
        Ok(())
    }

    /// The volume `id`, if it exists.
    pub async fn volume(&self, id: u128) -> Result<Option<Volume>, ClientError> {
        match self
            .lookup(META_POOL, NS_META, &header_key(id), b"", None, 0)
            .await?
        {
            Some(l) => decode(id, &l).map(Some),
            None => Ok(None),
        }
    }

    /// Every volume of data pool `pool`, in id order within each directory
    /// shard.
    pub async fn list_volumes(&self, pool: u32) -> Result<Vec<Volume>, ClientError> {
        const PAGE: u32 = 1000;
        let mut out = Vec::new();
        for shard in 0..DIR_SHARDS {
            let key = dir_key(pool, shard);
            let mut from = Vec::new();
            loop {
                let Some(l) = self
                    .lookup(META_POOL, NS_META, &key, &from, None, PAGE)
                    .await?
                else {
                    break;
                };
                for (k, _) in &l.kv {
                    let Ok(b) = <[u8; 16]>::try_from(k.as_slice()) else {
                        continue;
                    };
                    let id = u128::from_be_bytes(b);
                    // A directory entry whose header is gone: a delete that
                    // stopped half-way. Not listed.
                    if let Some(v) = self.volume(id).await? {
                        out.push(v);
                    }
                }
                match l.kv.last() {
                    Some((k, _)) if l.kv.len() == PAGE as usize => {
                        from = k.clone();
                        from.push(0);
                    }
                    _ => break,
                }
            }
        }
        Ok(out)
    }

    /// Grows a volume to `size` bytes (whole blocks). Shrinking is refused
    /// (03-overview.md §1); the same size changes nothing.
    pub async fn expand_volume(&self, id: u128, size: u64) -> Result<Volume, ClientError> {
        if !size.is_multiple_of(4096) {
            return Err(ClientError::BadVolume(
                "the size must be a multiple of 4096".into(),
            ));
        }
        for _ in 0..10 {
            let v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
            if v.state != VolumeState::Active {
                return Err(ClientError::NoVolume(id));
            }
            if size < v.size {
                return Err(ClientError::Shrink {
                    have: v.size,
                    want: size,
                });
            }
            if size == v.size {
                return Ok(v);
            }
            let new = Volume {
                size,
                version: v.version + 1,
                ..v.clone()
            };
            match self
                .exec(META_POOL, NS_META, &header_key(id), &cas(v.version, &new))
                .await
            {
                Ok(()) => return Ok(new),
                // Changed meanwhile (or our own retry applied): look again.
                Err(e) if conflict(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(ClientError::BadVolume(format!(
            "volume {id:032x} kept changing"
        )))
    }

    /// Deletes a volume: marks it deleting, deletes its data, then its
    /// directory entry and header. A delete that stops half-way is resumed
    /// by deleting it again. An attached volume is refused: detach it, or
    /// take it over, first.
    pub async fn delete_volume(self: &Rc<Self>, id: u128) -> Result<(), ClientError> {
        let v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
        self.delete_held(v, None).await
    }

    /// Deletes a volume even if attached (04-decisions.md D80): preempts the
    /// holder first, which blocklists it, and deletes the volume holding
    /// its lease, so no write of the old holder's lands meanwhile.
    pub async fn force_delete_volume(self: &Rc<Self>, id: u128) -> Result<(), ClientError> {
        let v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
        if v.state != VolumeState::Active {
            // Being deleted: no lease is granted; finish the delete.
            return self.delete_held(v, None).await;
        }
        let held = self.preempt(id).await?;
        let v = held.volume();
        let r = self.delete_held(v, Some(&held)).await;
        // Renewals stop; the header goes with the volume.
        held.lost.set(true);
        self.attached.borrow_mut().remove(&id);
        r
    }

    /// Deletes `v`, which has no holder, or is held through `held`: from
    /// active, from the trash, or a delete that stopped half-way.
    pub(crate) async fn delete_held(
        self: &Rc<Self>,
        mut v: Volume,
        held: Option<&Attached>,
    ) -> Result<(), ClientError> {
        let id = v.id;
        let me = held.map(|h| h.lease);
        let mut tries = 0;
        while v.state != VolumeState::Deleting {
            tries += 1;
            if tries > 10 {
                return Err(ClientError::BadVolume(format!(
                    "volume {id:032x} kept changing"
                )));
            }
            if v.holder.is_some() && v.holder != me {
                return Err(ClientError::VolumeAttached(id));
            }
            // Not while another volume's branch reads one of its branches.
            let (own, branches) = self.own_branches(&v).await?;
            for b in branches.iter().filter(|b| b.volume != id) {
                if let Some((_, e)) = b.chain.iter().find(|(x, _)| own.contains(x))
                    && self.branch_reads(b).await?
                {
                    return Err(ClientError::SnapshotInUse(*e));
                }
            }
            let new = Volume {
                state: VolumeState::Deleting,
                version: v.version + 1,
                ..v.clone()
            };
            // Decided by the header's primary, as leases are: no lease is
            // granted once it is deleting, and it isn't marked while held.
            let mut ops = cas(v.version, &new);
            ops.insert(
                0,
                WireOp::AssertAttr {
                    name: LEASE_ATTR.to_vec(),
                    value: held.map(|h| h.holder_attr()),
                },
            );
            match self.exec(META_POOL, NS_META, &header_key(id), &ops).await {
                Ok(()) => v = new,
                Err(e) if conflict(&e) => {
                    v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
                }
                Err(e) => return Err(e),
            }
        }
        // The data: every version of every chunk in each branch it owns,
        // a few chunks at a time. A chunk never written has none.
        let (own, _) = self.own_branches(&v).await?;
        let chunk = u64::from(
            self.map()
                .pools
                .get(&v.pool)
                .ok_or(ClientError::NoPool(v.pool))?
                .chunk_size,
        );
        let chunks = v.size.div_ceil(chunk);
        for b in &own {
            let mut next = 0;
            while next < chunks {
                let batch: Vec<_> = (next..(next + 32).min(chunks))
                    .map(|c| {
                        let (me, b) = (self.clone(), *b);
                        hyperstor_reactor::spawn(async move {
                            me.drop_versions(v.pool, v.lineage, c, b, 0, u64::MAX).await
                        })
                    })
                    .collect();
                for x in batch {
                    x.await?;
                }
                next += 32;
            }
        }
        for b in own.iter().filter(|b| **b != 0) {
            self.forget_branch(v.lineage, *b).await?;
        }
        self.exec(
            META_POOL,
            NS_META,
            &dir_key(v.pool, id),
            &[WireOp::Touch, WireOp::KvDel(id.to_be_bytes().to_vec())],
        )
        .await?;
        let gone = [
            WireOp::AssertAttr {
                name: VER.to_vec(),
                value: Some(v.version.to_string().into_bytes()),
            },
            WireOp::Delete,
        ];
        match self.exec(META_POOL, NS_META, &header_key(id), &gone).await {
            Ok(()) => Ok(()),
            // Our own retry already deleted it.
            Err(e) if conflict(&e) && self.volume(id).await?.is_none() => Ok(()),
            Err(e) => Err(e),
        }
    }
}

/// A volume attached through a [`Client`]: it holds the volume's `rw`
/// lease (06-metadata.md §9), which the client renews every second (D75),
/// and does I/O within the volume. Once the lease is lost (taken over,
/// its identity fenced, or this client blocklisted), I/O fails with
/// [`ClientError::LeaseLost`]. Dropped without [`Attached::detach`], its
/// renewals stop: the lease runs out, and another instance must
/// [`Client::take_over`].
///
/// A delegate ([`Client::delegate`]) is the same handle acting under
/// another client's lease (D33): it renews nothing, and is lost when its
/// identity is fenced or the holder no longer lists it.
/// One block of a reference a leased volume's read came through (D505).
#[derive(Debug, Clone, Copy)]
struct CachedRef {
    domain: u64,
    content: [u8; 32],
    offset: u8,
    crc: u32,
    /// The volume's (branch, head epoch, incarnation) it was read under.
    at: (u32, u64, u64),
}

/// Blocks a handle keeps references of: 64 Ki blocks, 256 MiB of a
/// volume's deduplicated data, in about 4 MiB.
const REF_CACHE_BLOCKS: usize = 1 << 16;

pub struct Attached {
    client: Rc<Client>,
    volume: RefCell<Volume>,
    /// The identity every request carries (D150): the lease's, or this
    /// delegate's.
    lease: u64,
    /// A delegate's handle, not the holder's; false once promoted.
    delegate: Cell<bool>,
    /// A delegate waiting to be promoted, a live migration's target
    /// (D350): it writes nothing until [`Attached::promote`].
    standby: Cell<bool>,
    /// How long a write waits for that promotion before it fails (D381).
    standby_hold: Cell<Duration>,
    /// The identities a promotion fences (D351), kept from the first try
    /// so that a promotion tried again still knows the old holder (I421).
    promote_fence: RefCell<Vec<u64>>,
    /// The old holder and its delegates, after a promotion: writes wait
    /// until this client's map has them blocklisted (I421), so no write of
    /// the old holder's can land after one of this handle's.
    fencing: RefCell<Vec<u64>>,
    /// The holder's delegates, as last recorded (D151).
    delegates: RefCell<Vec<u64>>,
    /// The label the lease was taken with (D153).
    label: RefCell<String>,
    pub(crate) lost: Cell<bool>,
    /// Quiesced for a snapshot: writes wait (D103).
    paused: Cell<bool>,
    /// Writes in flight, which a quiesce waits for.
    inflight: Cell<u32>,
    /// For the read cache (D102): the version each block was last read
    /// from, when that version can't change (not the head).
    known: RefCell<HashMap<(u64, u64), (u32, u64)>>,
    /// References its reads came through (dedup, D505), by (chunk, block):
    /// read from the content object at once next time, with no trip to
    /// the primary. Nobody else changes a leased volume, so only this
    /// handle's own writes drop them; each is kept with the version of
    /// the volume read through, and used only under that one.
    refs: RefCell<HashMap<(u64, u64), CachedRef>>,
    /// Bumped as each write starts and ends: a read that saw a write
    /// doesn't record where its blocks came from.
    writes: Cell<u64>,
}

impl Attached {
    /// The volume, as of the last renewal that saw its header change.
    pub fn volume(&self) -> Volume {
        self.volume.borrow().clone()
    }

    /// Whether the lease is lost (or given up).
    pub fn lost(&self) -> bool {
        self.lost.get()
    }

    fn usable(&self, off: u64, len: u64) -> Result<Volume, ClientError> {
        let v = self.volume();
        if self.lost.get() {
            return Err(ClientError::LeaseLost(v.id));
        }
        if off.checked_add(len).is_none_or(|end| end > v.size) {
            return Err(ClientError::BadVolume(format!(
                "{len} bytes at {off} are past the end of volume {:032x}",
                v.id
            )));
        }
        Ok(v)
    }

    /// The identity this handle's requests carry (D150): for the holder,
    /// the lease's; for a delegate, its own.
    pub fn lease(&self) -> u64 {
        self.lease
    }

    /// The label the lease was taken with (D153).
    pub fn label(&self) -> String {
        self.label.borrow().clone()
    }

    /// The label a delegate takes the lease with when promoted (D350).
    pub fn label_mut(&self) -> std::cell::RefMut<'_, String> {
        self.label.borrow_mut()
    }

    /// Whether this is a delegate's handle ([`Client::delegate`]).
    pub fn is_delegate(&self) -> bool {
        self.delegate.get()
    }

    /// Whether this delegate waits to be promoted and writes nothing
    /// (D350).
    pub fn is_standby(&self) -> bool {
        self.standby.get()
    }

    /// Makes this delegate's handle a standby one, which refuses writes
    /// until promoted (D350): a live migration's target, whose guest
    /// isn't running yet. Refused for a holder.
    pub fn set_standby(&self) -> Result<(), ClientError> {
        if !self.delegate.get() {
            return Err(ClientError::BadVolume(
                "only a delegate waits to be promoted".into(),
            ));
        }
        self.standby.set(true);
        Ok(())
    }

    /// How long a write to a standby delegate waits for its promotion
    /// before it fails (D381; [`STANDBY_HOLD`] unless set; zero: at once,
    /// as before D381).
    pub fn set_standby_hold(&self, hold: Duration) {
        self.standby_hold.set(hold);
    }

    /// Holds a write while this handle is a standby delegate (D381): a
    /// live migration's guest resumes on the target before glidex promotes
    /// it, and its writes run once it is promoted. Fails once the hold
    /// runs out or the handle is lost; the write is then refused as before
    /// D381, so no write ever goes out before the promotion (D350).
    async fn wait_promoted(&self, id: u128) -> Result<(), ClientError> {
        if !self.standby.get() {
            return Ok(());
        }
        let until = Instant::now() + self.standby_hold.get();
        while self.standby.get() {
            if self.lost.get() {
                return Err(ClientError::LeaseLost(id));
            }
            if Instant::now() >= until {
                return Err(ClientError::BadVolume(format!(
                    "volume {id:032x}: a delegate waiting for promotion doesn't write (not promoted within {} s)",
                    self.standby_hold.get().as_secs_f64()
                )));
            }
            sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    }

    /// The `lease` attribute this handle's header has while it holds the
    /// lease: what an operation that needs the lease asserts.
    pub(crate) fn holder_attr(&self) -> Vec<u8> {
        encode_holder(&Holder {
            lease: self.lease,
            instance: self.client.instance,
            mode: LEASE_RW,
            label: self.label.borrow().clone(),
        })
    }

    /// A blocklisted client has lost every lease; a fenced identity, this
    /// one (D150).
    fn check<T>(&self, r: Result<T, ClientError>) -> Result<T, ClientError> {
        match &r {
            Err(ClientError::Server {
                code: Code::Blocklisted,
                ..
            }) => self.client.lose_all(),
            Err(ClientError::Server {
                code: Code::Fenced, ..
            }) => self.lose(),
            _ => {}
        }
        r
    }

    /// Marks this lease lost: renewals and I/O stop.
    fn lose(&self) {
        self.lost.set(true);
        if !self.delegate.get() {
            let id = self.volume.borrow().id;
            let mut att = self.client.attached.borrow_mut();
            if att
                .get(&id)
                .and_then(|a| a.upgrade())
                .is_some_and(|a| std::ptr::eq(&*a, self))
            {
                att.remove(&id);
            }
        }
    }

    /// Writes at the head epoch of the volume's branch. While the holder
    /// is quiesced for a snapshot, waits.
    pub async fn write(&self, off: u64, data: Vec<u8>) -> Result<(), ClientError> {
        while self.paused.get() {
            sleep(Duration::from_millis(1)).await;
        }
        let v = self.usable(off, data.len() as u64)?;
        // A migration's target writes nothing before it holds the lease
        // (D350): two writers on one volume are never possible. Its writes
        // wait for the promotion (D381).
        self.wait_promoted(v.id).await?;
        let v = self.usable(off, data.len() as u64)?;
        self.wait_fenced().await?;
        self.inflight.set(self.inflight.get() + 1);
        self.writes.set(self.writes.get() + 1);
        if let Some(blocks) = self.blocks(&v, off, data.len() as u64) {
            let mut known = self.known.borrow_mut();
            let mut refs = self.refs.borrow_mut();
            for b in blocks {
                known.remove(&b);
                refs.remove(&b);
            }
        }
        let r = self
            .client
            .write_under(
                self.lease,
                v.pool,
                v.lineage,
                v.branch,
                v.head_epoch,
                off,
                data,
            )
            .await;
        self.writes.set(self.writes.get() + 1);
        self.inflight.set(self.inflight.get() - 1);
        self.check(r)
    }

    /// Zeroes `[off, off + len)` (whole blocks) at the head epoch of the
    /// volume's branch, as [`Self::write`] writes (D357, D358): with
    /// `fill` (write-zeroes) it reads as zeros after; without (discard) a
    /// block an older snapshot or the clone's parent holds reads as
    /// theirs, and the rest as zeros.
    pub async fn zero(&self, off: u64, len: u64, fill: bool) -> Result<(), ClientError> {
        while self.paused.get() {
            sleep(Duration::from_millis(1)).await;
        }
        let v = self.usable(off, len)?;
        self.wait_promoted(v.id).await?;
        let v = self.usable(off, len)?;
        self.wait_fenced().await?;
        self.inflight.set(self.inflight.get() + 1);
        self.writes.set(self.writes.get() + 1);
        if let Some(blocks) = self.blocks(&v, off, len) {
            let mut known = self.known.borrow_mut();
            let mut refs = self.refs.borrow_mut();
            for b in blocks {
                known.remove(&b);
                refs.remove(&b);
            }
        }
        let r = self
            .client
            .zero_under(
                self.lease,
                v.pool,
                v.lineage,
                v.branch,
                v.head_epoch,
                off,
                len,
                fill,
            )
            .await;
        self.writes.set(self.writes.get() + 1);
        self.inflight.set(self.inflight.get() - 1);
        self.check(r)
    }

    /// After a promotion, waits until the old holder and its delegates are
    /// blocklisted (I421): a write of the old holder's that a storage node
    /// still holds (a full pool's, D183) is refused from then on, so none
    /// lands after one of this handle's. Reads don't wait.
    async fn wait_fenced(&self) -> Result<(), ClientError> {
        loop {
            if self.fencing.borrow().is_empty() {
                return Ok(());
            }
            if self.lost.get() {
                return Err(ClientError::LeaseLost(self.volume.borrow().id));
            }
            let map = self.client.map();
            if self.fencing.borrow().iter().all(|d| map.blocked(*d)) {
                self.fencing.borrow_mut().clear();
                return Ok(());
            }
            sleep(Duration::from_millis(2)).await;
        }
    }

    /// Whether this handle's writes still wait for a promotion's fence
    /// (I421).
    pub fn is_fencing(&self) -> bool {
        !self.fencing.borrow().is_empty()
    }

    /// The (chunk, block in chunk) of each block of `[off, off + len)`;
    /// none if unaligned.
    fn blocks(&self, v: &Volume, off: u64, len: u64) -> Option<Vec<(u64, u64)>> {
        let cs = self.client.map().pools.get(&v.pool)?.chunk_size as u64;
        if !off.is_multiple_of(BLOCK) || !len.is_multiple_of(BLOCK) || !cs.is_multiple_of(BLOCK) {
            return None;
        }
        Some(
            (off / BLOCK..(off + len) / BLOCK)
                .map(|b| (b * BLOCK / cs, b * BLOCK % cs / BLOCK))
                .collect(),
        )
    }

    /// Reads at the head, through the volume's versions and its chain.
    /// Blocks whose version can't change come from the client's read
    /// cache when it has them (D102).
    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        let v = self.usable(off, len)?;
        if let Some(out) = self.through_refs(&v, off, len).await {
            return Ok(out);
        }
        let blocks = self.blocks(&v, off, len).filter(|_| v.incarnation != 0);
        let Some(blocks) = blocks else {
            let r = self
                .client
                .read_at(v.pool, v.lineage, &v.layers(), off, len)
                .await;
            return self.check(r);
        };
        let key = |(chunk, block): (u64, u64), (branch, epoch): (u32, u64)| cache::Key {
            lineage: v.lineage,
            incarnation: v.incarnation,
            branch,
            epoch,
            chunk,
            block,
        };
        if let Some(out) = self.cached(&blocks, &key) {
            return Ok(out);
        }
        let (writes, quiet) = (self.writes.get(), self.inflight.get() == 0);
        let unchanged = |me: &Self| quiet && me.writes.get() == writes && *me.volume.borrow() == v;
        let cacheable = |src: &(u32, u64)| src.0 != u32::MAX && *src != (v.branch, v.head_epoch);
        // Blocks this handle hasn't read may be cached by another volume
        // of the lineage, such as a clone of the same image: ask where they
        // come from first.
        if self
            .client
            .cache
            .borrow()
            .has_lineage(v.lineage, v.incarnation)
        {
            let r = self
                .client
                .read_layers(self.lease, v.pool, v.lineage, &v.layers(), off, len, false)
                .await
                .map(|r| r.1);
            let sources = self.check(r)?;
            if unchanged(self) && sources.iter().all(cacheable) {
                let mut known = self.known.borrow_mut();
                for (b, src) in blocks.iter().zip(&sources) {
                    known.insert(*b, *src);
                }
                drop(known);
                if let Some(out) = self.cached(&blocks, &key) {
                    return Ok(out);
                }
            }
        }
        let r = self
            .client
            .read_layers_refs(self.lease, v.pool, v.lineage, &v.layers(), off, len, true)
            .await;
        let (data, sources, refs) = self.check(r)?;
        if unchanged(self) {
            self.keep_refs(&v, off, len, &refs);
        }
        // Only what no write overlapped, from the header we read through.
        if unchanged(self) {
            let mut known = self.known.borrow_mut();
            let mut cache = self.client.cache.borrow_mut();
            for ((b, src), block) in blocks.iter().zip(&sources).zip(data.chunks(BLOCK as usize)) {
                if !cacheable(src) {
                    known.remove(b);
                    continue;
                }
                known.insert(*b, *src);
                cache.insert(key(*b, *src), block.into());
            }
        }
        Ok(data)
    }

    /// The read, straight from content objects, when every block of it is
    /// a reference this handle has cached under this version of the
    /// volume. None otherwise, or if a content object is gone (a sweep
    /// freed it: the volume no longer refers to it, D505), which drops
    /// the entries for a read through the primary.
    async fn through_refs(&self, v: &Volume, off: u64, len: u64) -> Option<Vec<u8>> {
        let blocks = self.blocks(v, off, len)?;
        let at = (v.branch, v.head_epoch, v.incarnation);
        let wire: Vec<WireRef> = {
            let refs = self.refs.borrow();
            if refs.is_empty() {
                return None;
            }
            let mut wire: Vec<WireRef> = Vec::new();
            for (i, b) in blocks.iter().enumerate() {
                let c = refs.get(b).filter(|c| c.at == at)?;
                match wire.last_mut() {
                    Some(w)
                        if w.at as usize + w.crcs.len() == i
                            && (w.domain, w.content) == (c.domain, c.content)
                            && w.offset as usize + w.crcs.len() == c.offset as usize =>
                    {
                        w.crcs.push(c.crc)
                    }
                    _ => wire.push(WireRef {
                        at: i as u32,
                        domain: c.domain,
                        content: c.content,
                        offset: c.offset,
                        crcs: vec![c.crc],
                    }),
                }
            }
            wire
        };
        let mut out = vec![0u8; len as usize];
        for w in &wire {
            match self.client.read_content(v.pool, w).await {
                Ok(d) => {
                    let a = w.at as usize * BLOCK as usize;
                    out[a..a + d.len()].copy_from_slice(&d);
                }
                Err(_) => {
                    let mut refs = self.refs.borrow_mut();
                    for b in &blocks {
                        refs.remove(b);
                    }
                    return None;
                }
            }
        }
        self.client.ref_hits.set(self.client.ref_hits.get() + 1);
        Some(out)
    }

    /// Caches the references a read of `[off, off + len)` came through
    /// ([`Self::through_refs`]).
    fn keep_refs(&self, v: &Volume, off: u64, len: u64, wire: &[WireRef]) {
        let Some(blocks) = self.blocks(v, off, len) else {
            return;
        };
        let at = (v.branch, v.head_epoch, v.incarnation);
        let mut refs = self.refs.borrow_mut();
        if refs.len() + blocks.len() > REF_CACHE_BLOCKS {
            refs.clear();
        }
        for w in wire {
            for (k, crc) in w.crcs.iter().enumerate() {
                let Some(b) = blocks.get(w.at as usize + k) else {
                    continue;
                };
                refs.insert(
                    *b,
                    CachedRef {
                        domain: w.domain,
                        content: w.content,
                        offset: w.offset + k as u8,
                        crc: *crc,
                        at,
                    },
                );
            }
        }
    }

    /// The blocks, if every one is known and in the cache.
    fn cached(
        &self,
        blocks: &[(u64, u64)],
        key: &dyn Fn((u64, u64), (u32, u64)) -> cache::Key,
    ) -> Option<Vec<u8>> {
        let known = self.known.borrow();
        let srcs: Vec<_> = blocks
            .iter()
            .map(|b| known.get(b).map(|s| key(*b, *s)))
            .collect::<Option<_>>()?;
        let mut cache = self.client.cache.borrow_mut();
        let mut out = Vec::with_capacity(blocks.len() * BLOCK as usize);
        for k in &srcs {
            out.extend_from_slice(&cache.get(k)?);
        }
        Some(out)
    }

    /// Reads the header again (after news from the watch). A changed
    /// header may read through other versions: forget where blocks were.
    async fn refresh(&self) {
        let id = self.volume.borrow().id;
        if let Ok(Some(v)) = self.client.volume(id).await {
            // A delegate acts only while the holder lists it.
            if self.delegate.get() && !v.delegates.contains(&self.lease) {
                self.lose();
            }
            let old = self.volume.replace(v);
            let v = self.volume.borrow();
            if (
                old.branch,
                old.head_epoch,
                &old.chain,
                &old.skip,
                old.incarnation,
            ) != (v.branch, v.head_epoch, &v.chain, &v.skip, v.incarnation)
            {
                self.known.borrow_mut().clear();
            }
        }
    }

    /// Gives the lease up; I/O through this handle fails from now on.
    /// The holder's delegates are fenced first (D151): none of them
    /// writes after the lease is gone. A delegate's handle just stops.
    pub async fn detach(&self) -> Result<(), ClientError> {
        let was_lost = self.lost.get();
        self.lose();
        if self.delegate.get() {
            return Ok(());
        }
        let mut delegates = self.delegates.borrow().clone();
        // A delegate may have been promoted since (D351), a migration's
        // target: fence only those of a lease this handle still holds,
        // never the new holder.
        if !delegates.is_empty() && !was_lost {
            let id = self.volume.borrow().id;
            let still = self
                .client
                .volume(id)
                .await?
                .is_some_and(|v| v.holder == Some(self.lease));
            if !still {
                delegates.clear();
            }
        }
        if !delegates.is_empty() && !was_lost {
            self.client.blocklist(&delegates).await?;
        }
        let key = header_key(self.volume.borrow().id);
        let r = self
            .client
            .to_primary(
                META_POOL,
                Route::Object {
                    ns: NS_META,
                    name: &key,
                },
                self.lease,
                &[],
                &|to, key| Msg::LeaseRelease { to, key },
            )
            .await;
        match r {
            Ok((Msg::LeaseOk { .. }, _)) => Ok(()),
            // Fenced: the lease is gone already.
            Err(ClientError::Server {
                code: Code::Fenced, ..
            }) => Ok(()),
            Ok((m, _)) => Err(unexpected(m)),
            Err(e) => Err(e),
        }
    }

    /// Adds a delegate (D33, D151): an identity that acts under this
    /// lease. Returns it: whoever is given it opens the volume with
    /// [`Client::delegate`]. Delegates renew nothing, and are fenced with
    /// the holder.
    pub async fn add_delegate(&self) -> Result<u64, ClientError> {
        let d = random_u64().max(1);
        let mut list = self.delegates.borrow().clone();
        list.push(d);
        self.set_delegates(list).await?;
        Ok(d)
    }

    /// Removes delegate `d`: fences it first (its requests are refused
    /// from then on), then takes it off the list.
    pub async fn remove_delegate(&self, d: u64) -> Result<(), ClientError> {
        if !self.delegates.borrow().contains(&d) {
            return Ok(());
        }
        self.client.blocklist(&[d]).await?;
        let list = self
            .delegates
            .borrow()
            .iter()
            .copied()
            .filter(|x| *x != d)
            .collect();
        self.set_delegates(list).await
    }

    /// Promotes this delegate to the volume's holder (D350, D351), as a
    /// live migration's target at its switch: the header's primary makes
    /// its identity the lease's, labelled `label`, and drops the old
    /// holder's delegates, so the old holder's renewals fail from then on.
    /// This handle then renews the lease and writes. The old holder's
    /// identity and its other delegates are blocklisted in the background
    /// (D351), off the switch's path: the source stopped its rings and
    /// finished its requests before (D349). Returns the identities being
    /// fenced.
    pub async fn promote(self: &Rc<Self>, label: &str) -> Result<Vec<u64>, ClientError> {
        if !self.delegate.get() {
            return Err(ClientError::BadVolume("only a delegate is promoted".into()));
        }
        if self.lost.get() {
            return Err(ClientError::LeaseLost(self.volume.borrow().id));
        }
        let label = crate::cut_label(label);
        let id = self.volume.borrow().id;
        let v = match self.client.volume(id).await? {
            Some(v) => v,
            None => return Err(ClientError::NoVolume(id)),
        };
        // Tried before, and the reply lost: the header may name this
        // handle already, so the old holder is the one the first try saw.
        if self.promote_fence.borrow().is_empty() {
            let mut fence: Vec<u64> = v.holder.into_iter().collect();
            fence.extend(v.delegates.iter().copied());
            fence.retain(|d| *d != self.lease && *d != 0);
            *self.promote_fence.borrow_mut() = fence;
        }
        self.send_promote(&label, false).await?;
        let fence = self.promote_fence.take();
        *self.fencing.borrow_mut() = fence.clone();
        self.delegate.set(false);
        self.standby.set(false);
        *self.label.borrow_mut() = label;
        self.delegates.borrow_mut().clear();
        let client = self.client.clone();
        client
            .attached
            .borrow_mut()
            .insert(v.id, Rc::downgrade(self));
        if !client.renewing.replace(true) {
            hyperstor_reactor::spawn(client.clone().renew_leases());
        }
        if !fence.is_empty() {
            let ids = fence.clone();
            let me = Rc::downgrade(self);
            // Tried until it is done: this handle's writes wait for it.
            hyperstor_reactor::spawn(async move {
                let mut wait = 10;
                loop {
                    match client.blocklist(&ids).await {
                        Ok(()) => break,
                        Err(e) => eprintln!(
                            "hyperstor-client: volume {:032x}: fencing the old holder after a promotion: {e}; trying again",
                            v.id
                        ),
                    }
                    if me.upgrade().is_none_or(|a| a.lost.get()) {
                        break;
                    }
                    sleep(Duration::from_millis(wait)).await;
                    wait = (wait * 2).min(1000);
                }
            });
        }
        Ok(fence)
    }

    /// Asks the header's primary whether this delegate could be promoted
    /// now, without promoting it (D352): it is still listed, and the
    /// storage node knows promotions. A live migration's target checks it
    /// before the copy starts.
    pub async fn check_promote(&self) -> Result<(), ClientError> {
        if !self.delegate.get() {
            return Err(ClientError::BadVolume("only a delegate is promoted".into()));
        }
        let label = self.label.borrow().clone();
        self.send_promote(&label, true).await
    }

    async fn send_promote(&self, label: &str, dry_run: bool) -> Result<(), ClientError> {
        let id = self.volume.borrow().id;
        let key = header_key(id);
        let r = self
            .client
            .to_primary_from(
                META_POOL,
                Route::Object {
                    ns: NS_META,
                    name: &key,
                },
                self.lease,
                hyperstor_proto::PROMOTE_VERSION,
                &|to, key| Msg::LeasePromote {
                    to,
                    key,
                    label: label.to_string(),
                    dry_run,
                },
            )
            .await;
        match self.check(r) {
            Ok((Msg::LeaseOk { .. }, _)) => Ok(()),
            Ok((Msg::LeaseHeld { label, .. }, _)) => Err(ClientError::BadVolume(format!(
                "volume {id:032x}: {:016x} is no longer a delegate of its holder ({label})",
                self.lease
            ))),
            Ok((m, _)) => Err(unexpected(m)),
            Err(e) => Err(e),
        }
    }

    /// The holder's delegates, as last recorded.
    pub fn delegates(&self) -> Vec<u64> {
        self.delegates.borrow().clone()
    }

    async fn set_delegates(&self, list: Vec<u64>) -> Result<(), ClientError> {
        if self.delegate.get() {
            return Err(ClientError::BadVolume(
                "a delegate can't add delegates".into(),
            ));
        }
        if self.lost.get() {
            return Err(ClientError::LeaseLost(self.volume.borrow().id));
        }
        let key = header_key(self.volume.borrow().id);
        let r = self
            .client
            .to_primary(
                META_POOL,
                Route::Object {
                    ns: NS_META,
                    name: &key,
                },
                self.lease,
                &[],
                &|to, key| Msg::LeaseDelegates {
                    to,
                    key,
                    delegates: list.clone(),
                },
            )
            .await;
        match self.check(r)? {
            (Msg::LeaseOk { .. }, _) => {
                *self.delegates.borrow_mut() = list;
                Ok(())
            }
            (Msg::LeaseHeld { .. }, _) => {
                self.lose();
                Err(ClientError::LeaseLost(self.volume.borrow().id))
            }
            (m, _) => Err(unexpected(m)),
        }
    }
}

fn unexpected(m: Msg) -> ClientError {
    ClientError::Rpc(crate::RpcError::Protocol(format!("unexpected {m:?}")))
}

/// How [`Client::attach_as`] takes a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Take {
    /// [`Client::attach`].
    Attach,
    /// [`Client::take_over`].
    TakeOver,
    /// [`Client::preempt`].
    Preempt,
}

impl Client {
    /// Releases `lease` on volume `id`'s header, as [`Attached::detach`]
    /// does, for a lease no attachment of this client holds (a trashed
    /// volume's). A lease that is already gone is no error.
    pub(crate) async fn release_lease(&self, id: u128, lease: u64) -> Result<(), ClientError> {
        let key = header_key(id);
        let r = self
            .to_primary(
                META_POOL,
                Route::Object {
                    ns: NS_META,
                    name: &key,
                },
                lease,
                &[],
                &|to, key| Msg::LeaseRelease { to, key },
            )
            .await;
        match r {
            Ok((Msg::LeaseOk { .. }, _)) => Ok(()),
            Err(ClientError::Server {
                code: Code::Fenced, ..
            }) => Ok(()),
            Ok((m, _)) => Err(unexpected(m)),
            Err(e) => Err(e),
        }
    }

    /// Attaches volume `id` read-write: takes its lease, refused with
    /// [`ClientError::LeaseHeld`] while another instance holds it.
    pub async fn attach(self: &Rc<Self>, id: u128) -> Result<Rc<Attached>, ClientError> {
        self.attach_as(id, Take::Attach, &self.lease_label()).await
    }

    /// [`Self::attach`], [`Self::take_over`] or [`Self::preempt`], with
    /// `label` recorded with the lease instead of this client's (D153).
    pub async fn attach_as(
        self: &Rc<Self>,
        id: u128,
        how: Take,
        label: &str,
    ) -> Result<Rc<Attached>, ClientError> {
        let label = crate::cut_label(label);
        match how {
            Take::Attach => self.acquire(id, false, label).await,
            Take::TakeOver => self.take(id, false, label).await,
            Take::Preempt => self.take(id, true, label).await,
        }
    }

    /// Takes over the renewal of a lease another client of this process
    /// holds (`lease`, on volume `id`, taken with `label`), without asking
    /// the volume's header for a new one (04-decisions.md D291): for a
    /// service that moves a volume between its reactors, each with its own
    /// client of the same instance. The header must name `lease` as its
    /// holder's. The other client's handle must be dropped (not detached)
    /// once this returns; until then both renew it, which the header's
    /// primary takes as one holder.
    pub async fn adopt(
        self: &Rc<Self>,
        id: u128,
        lease: u64,
        label: &str,
    ) -> Result<Rc<Attached>, ClientError> {
        let v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
        if lease == 0 || v.holder != Some(lease) {
            return Err(ClientError::LeaseLost(id));
        }
        // Its delegates, which its detach fences (D151): a disk moved to
        // another reactor keeps them.
        let delegates = v.delegates.clone();
        let a = Rc::new(Attached {
            client: self.clone(),
            volume: RefCell::new(v),
            lease,
            delegate: Cell::new(false),
            standby: Cell::new(false),
            standby_hold: Cell::new(STANDBY_HOLD),
            promote_fence: RefCell::new(Vec::new()),
            fencing: RefCell::new(Vec::new()),
            delegates: RefCell::new(delegates),
            label: RefCell::new(crate::cut_label(label)),
            lost: Cell::new(false),
            paused: Cell::new(false),
            inflight: Cell::new(0),
            known: RefCell::new(HashMap::new()),
            refs: RefCell::new(HashMap::new()),
            writes: Cell::new(0),
        });
        self.attached.borrow_mut().insert(id, Rc::downgrade(&a));
        hyperstor_reactor::spawn(self.clone().watch(Rc::downgrade(&a)));
        if !self.renewing.replace(true) {
            hyperstor_reactor::spawn(self.clone().renew_leases());
        }
        Ok(a)
    }

    /// Attaches volume `id` whose holder has died or is cut off
    /// (06-metadata.md §9, a forced takeover): waits until the holder's lease
    /// has expired (up to 4 s after its last renewal, D75), blocklists it,
    /// then takes the lease. The old holder's requests are refused from
    /// then on. A holder that keeps renewing is left alone:
    /// [`ClientError::LeaseHeld`].
    pub async fn take_over(self: &Rc<Self>, id: u128) -> Result<Rc<Attached>, ClientError> {
        self.attach_as(id, Take::TakeOver, &self.lease_label())
            .await
    }

    /// Attaches volume `id` from a live holder (an operator's preemption):
    /// blocklists the holder first, so its renewals and I/O are refused,
    /// then waits for its lease to expire and takes it.
    pub async fn preempt(self: &Rc<Self>, id: u128) -> Result<Rc<Attached>, ClientError> {
        self.attach_as(id, Take::Preempt, &self.lease_label()).await
    }

    /// Opens volume `id` as delegate `lease` of its holder (D33, D151):
    /// I/O under the holder's lease, which this client doesn't renew. The
    /// holder gave `lease` out ([`Attached::add_delegate`]); refused unless
    /// the header lists it. Lost once it is fenced or no longer listed.
    pub async fn delegate(
        self: &Rc<Self>,
        id: u128,
        lease: u64,
    ) -> Result<Rc<Attached>, ClientError> {
        let v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
        if lease == 0 || v.holder.is_none() || !v.delegates.contains(&lease) {
            return Err(ClientError::BadVolume(format!(
                "{lease:016x} is not a delegate of volume {id:032x}'s holder"
            )));
        }
        let a = Rc::new(Attached {
            client: self.clone(),
            volume: RefCell::new(v),
            lease,
            delegate: Cell::new(true),
            standby: Cell::new(false),
            standby_hold: Cell::new(STANDBY_HOLD),
            promote_fence: RefCell::new(Vec::new()),
            fencing: RefCell::new(Vec::new()),
            delegates: RefCell::new(Vec::new()),
            label: RefCell::new(String::new()),
            lost: Cell::new(false),
            paused: Cell::new(false),
            inflight: Cell::new(0),
            known: RefCell::new(HashMap::new()),
            refs: RefCell::new(HashMap::new()),
            writes: Cell::new(0),
        });
        // Quiesces for snapshots as the holder does.
        hyperstor_reactor::spawn(self.clone().watch(Rc::downgrade(&a)));
        Ok(a)
    }

    async fn take(
        self: &Rc<Self>,
        id: u128,
        preempt: bool,
        label: String,
    ) -> Result<Rc<Attached>, ClientError> {
        let t = Instant::now();
        let mut blocked: Option<Vec<u64>> = None;
        loop {
            match self.acquire(id, true, label.clone()).await {
                Err(ClientError::LeaseHeld {
                    holder,
                    delegates,
                    remaining_ms,
                    label: theirs,
                }) => {
                    // The lease's identity and its delegates', not this
                    // holder's client: its other volumes go on (D150).
                    let ids: Vec<u64> = std::iter::once(holder).chain(delegates.clone()).collect();
                    if (remaining_ms == 0 || preempt) && blocked.as_ref() != Some(&ids) {
                        self.blocklist(&ids).await?;
                        blocked = Some(ids);
                    } else if t.elapsed() > 3 * LEASE_EXPIRES {
                        return Err(ClientError::LeaseHeld {
                            holder,
                            delegates,
                            remaining_ms,
                            label: theirs,
                        });
                    } else {
                        let ms = u64::from(remaining_ms).clamp(10, 1000);
                        sleep(Duration::from_millis(ms)).await;
                    }
                }
                r => return r,
            }
        }
    }

    /// Blocklists client instances or lease identities (06-metadata.md §9,
    /// D150): returns once every storage node refuses them, and this
    /// client's map has the entries.
    pub async fn blocklist(&self, ids: &[u64]) -> Result<(), ClientError> {
        let msg = Msg::Blocklist { ids: ids.to_vec() };
        match self.call_meta(&msg).await? {
            (Msg::BlocklistOk { map_epoch }, _) => {
                while self.map().epoch < map_epoch {
                    self.refresh_map().await?;
                    if self.map().epoch < map_epoch {
                        sleep(Duration::from_millis(10)).await;
                    }
                }
                Ok(())
            }
            (Msg::Error { code, detail, .. }, _) => Err(ClientError::Server { code, detail }),
            (m, _) => Err(unexpected(m)),
        }
    }

    /// Closes epochs before `epoch` to writes of file chunks of `lineage`
    /// in `branch` (a filesystem snapshot's write floor, D508): returns
    /// once every storage node refuses them, and this client's map has
    /// the floor. Only metadata servers and the map service may.
    pub async fn fs_floor(
        &self,
        lineage: u128,
        branch: u32,
        epoch: u64,
    ) -> Result<(), ClientError> {
        let msg = Msg::FsFloor {
            lineage,
            branch,
            epoch,
        };
        match self.call_meta(&msg).await? {
            (Msg::FsFloorOk { map_epoch }, _) => {
                while self.map().epoch < map_epoch {
                    self.refresh_map().await?;
                    if self.map().epoch < map_epoch {
                        sleep(Duration::from_millis(10)).await;
                    }
                }
                Ok(())
            }
            (Msg::Error { code, detail, .. }, _) => Err(ClientError::Server { code, detail }),
            (m, _) => Err(unexpected(m)),
        }
    }

    async fn acquire(
        self: &Rc<Self>,
        id: u128,
        takeover: bool,
        label: String,
    ) -> Result<Rc<Attached>, ClientError> {
        let key = header_key(id);
        // Each attach its own identity (D150).
        let lease = random_u64().max(1);
        let reply = self
            .to_primary(
                META_POOL,
                Route::Object {
                    ns: NS_META,
                    name: &key,
                },
                lease,
                &[],
                &|to, key| Msg::Lease {
                    to,
                    key,
                    mode: LEASE_RW,
                    takeover,
                    label: label.clone(),
                },
            )
            .await;
        match reply {
            Ok((Msg::LeaseOk { .. }, _)) => {}
            Ok((
                Msg::LeaseHeld {
                    holder,
                    delegates,
                    remaining_ms,
                    label,
                },
                _,
            )) => {
                return Err(ClientError::LeaseHeld {
                    holder,
                    delegates,
                    remaining_ms,
                    label,
                });
            }
            Ok((m, _)) => return Err(unexpected(m)),
            Err(ClientError::Server {
                code: Code::NotFound,
                ..
            }) => return Err(ClientError::NoVolume(id)),
            Err(e) => return Err(e),
        }
        let v = self.volume(id).await?.ok_or(ClientError::NoVolume(id))?;
        let a = Rc::new(Attached {
            client: self.clone(),
            volume: RefCell::new(v),
            lease,
            delegate: Cell::new(false),
            standby: Cell::new(false),
            standby_hold: Cell::new(STANDBY_HOLD),
            promote_fence: RefCell::new(Vec::new()),
            fencing: RefCell::new(Vec::new()),
            delegates: RefCell::new(Vec::new()),
            label: RefCell::new(label.clone()),
            lost: Cell::new(false),
            paused: Cell::new(false),
            inflight: Cell::new(0),
            known: RefCell::new(HashMap::new()),
            refs: RefCell::new(HashMap::new()),
            writes: Cell::new(0),
        });
        self.attached.borrow_mut().insert(id, Rc::downgrade(&a));
        hyperstor_reactor::spawn(self.clone().watch(Rc::downgrade(&a)));
        if !self.renewing.replace(true) {
            hyperstor_reactor::spawn(self.clone().renew_leases());
        }
        Ok(a)
    }

    /// Keeps a watch on an attached volume's header (D103) until it is
    /// detached or lost: reads the header again on news, and quiesces for
    /// a snapshot (stops writing, drains, tells the primary, and resumes at
    /// the new epoch once the snapshot is taken or abandoned).
    async fn watch(self: Rc<Self>, a: std::rc::Weak<Attached>) {
        loop {
            let Some(at) = a.upgrade().filter(|at| !at.lost.get()) else {
                return;
            };
            let (id, version, lease) = {
                let v = at.volume.borrow();
                (v.id, v.version, at.lease)
            };
            drop(at);
            let key = header_key(id);
            let route = Route::Object {
                ns: NS_META,
                name: &key,
            };
            let r = self
                .to_primary(META_POOL, route, lease, &[], &|to, key| Msg::Watch {
                    to,
                    key,
                    version,
                })
                .await;
            let Some(at) = a.upgrade().filter(|at| !at.lost.get()) else {
                return;
            };
            match r {
                Ok((
                    Msg::WatchOk {
                        event: WATCH_QUIESCE,
                        token,
                    },
                    _,
                )) => {
                    at.paused.set(true);
                    while at.inflight.get() > 0 {
                        sleep(Duration::from_millis(1)).await;
                    }
                    let _ =
                        self.to_primary(META_POOL, route, at.lease, &[], &|to, key| {
                            Msg::Quiesced { to, key, token }
                        })
                        .await;
                    at.refresh().await;
                    at.paused.set(false);
                }
                Ok((Msg::WatchOk { .. }, _)) => at.refresh().await,
                _ => sleep(Duration::from_millis(200)).await,
            }
        }
    }

    /// Marks every attached volume's lease lost.
    fn lose_all(&self) {
        for a in self
            .attached
            .borrow_mut()
            .drain()
            .filter_map(|(_, a)| a.upgrade())
        {
            a.lost.set(true);
        }
    }

    /// Renews every attached volume's lease each second (D75): one message
    /// to each `.meta` primary, for all the headers it serves. A lease the
    /// primary says is lost is marked so; a header whose version changed
    /// (grown) is read again. Stops when nothing is attached.
    async fn renew_leases(self: Rc<Self>) {
        loop {
            sleep(LEASE_RENEW_EVERY).await;
            let live: Vec<Rc<Attached>> = {
                let mut att = self.attached.borrow_mut();
                att.retain(|_, a| a.upgrade().is_some_and(|a| !a.lost.get()));
                att.values().filter_map(|a| a.upgrade()).collect()
            };
            if live.is_empty() {
                self.renewing.set(false);
                return;
            }
            let map = self.map();
            let Some(meta) = map.pools.get(&META_POOL) else {
                continue;
            };
            let mut by_primary: HashMap<std::net::SocketAddr, Vec<(Rc<Attached>, u32, u64)>> =
                HashMap::new();
            for a in live {
                let pg = meta.pg_of_key(NS_META, &header_key(a.volume.borrow().id));
                if let Some(info) = map.pg(META_POOL, pg)
                    && let Some(addr) = info.primary().and_then(|d| self.addr_of(&map, d))
                {
                    by_primary
                        .entry(addr)
                        .or_default()
                        .push((a, pg, info.epoch));
                }
            }
            let mut retry = false;
            for (addr, group) in by_primary {
                let leases = group
                    .iter()
                    .map(|(a, pg, e)| (*pg, *e, header_key(a.volume.borrow().id), a.lease))
                    .collect();
                let msg = Msg::LeaseRenew {
                    pool: META_POOL,
                    map_epoch: map.epoch,
                    leases,
                };
                let reply = match self.conn(addr).await {
                    Ok(c) => c.call(&msg, &[]).await.ok(),
                    Err(_) => None,
                };
                match reply {
                    Some((Msg::LeaseRenewOk { results }, _)) if results.len() == group.len() => {
                        for ((a, _, _), (r, version)) in group.into_iter().zip(results) {
                            match r {
                                LEASE_RENEWED if version > a.volume.borrow().version => {
                                    let me = self.clone();
                                    hyperstor_reactor::spawn(async move {
                                        let id = a.volume.borrow().id;
                                        if let Ok(Some(v)) = me.volume(id).await {
                                            *a.volume.borrow_mut() = v;
                                        }
                                    });
                                }
                                LEASE_RENEWED => {}
                                LEASE_LOST => a.lose(),
                                _ => retry = true,
                            }
                        }
                    }
                    Some((
                        Msg::Error {
                            code: Code::Blocklisted,
                            ..
                        },
                        _,
                    )) => self.lose_all(),
                    _ => retry = true,
                }
            }
            if retry {
                let _ = self.refresh_map().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads at the head skip what resets dropped (D106) until it is
    /// trimmed, then go through the chain.
    #[test]
    fn layers_skip_what_a_reset_dropped() {
        let mut v = Volume {
            id: 1,
            pool: 1,
            size: 4096,
            lineage: 1,
            state: VolumeState::Active,
            name: String::new(),
            version: 1,
            holder: None,
            delegates: Vec::new(),
            holder_label: None,
            head_epoch: 9,
            branch: 2,
            chain: vec![(0, 3)],
            snapshots: Vec::new(),
            skip: Vec::new(),
            incarnation: 0,
            trashed_unix: 0,
            tenant: 0,
            project: 0,
        };
        assert_eq!(v.layers(), vec![(2, 0, 9), (0, 0, 3)]);
        // Reset to 3 at head 5, then to 6 at head 8.
        v.skip = vec![(4, 5), (7, 8)];
        assert_eq!(v.layers(), vec![(2, 9, 9), (2, 6, 6), (2, 0, 3), (0, 0, 3)]);
        // A reset right after a snapshot: nothing between.
        v.skip = vec![(9, 8)];
        assert_eq!(v.layers()[0], (2, 0, 9));
    }

    #[test]
    fn headers_round_trip() {
        let v = Volume {
            id: 7,
            pool: 1,
            size: 1 << 30,
            lineage: 7,
            state: VolumeState::Deleting,
            name: "disk-a".into(),
            version: 3,
            holder: Some(9),
            delegates: vec![4, 6],
            holder_label: Some("vhost:n1".into()),
            head_epoch: 5,
            branch: 2,
            chain: vec![(0, 3)],
            snapshots: vec![Snapshot {
                branch: 2,
                epoch: 4,
                name: "s".into(),
                group: 0,
                deleting: false,
                chain: vec![(0, 3)],
                trashed_unix: 0,
                taken_unix: 0,
            }],
            skip: vec![(2, 3)],
            incarnation: 11,
            trashed_unix: 0,
            tenant: 5,
            project: 12,
        };
        let l = Looked {
            size: 0,
            attrs: vec![
                (VER.to_vec(), b"3".to_vec()),
                (HDR.to_vec(), encode(&v)),
                (
                    LEASE_ATTR.to_vec(),
                    encode_holder(&Holder {
                        lease: 9,
                        instance: 8,
                        mode: LEASE_RW,
                        label: "vhost:n1".into(),
                    }),
                ),
                (DELEGATES_ATTR.to_vec(), encode_delegates(&[4, 6])),
            ],
            kv: vec![],
            kv_bytes: None,
        };
        assert_eq!(decode(7, &l).unwrap(), v);
        // When snapshots were taken comes last (none here: a 4-byte
        // count), after the project (4 bytes), after the tenant (4 bytes),
        // after the trash's fields: 8 bytes of the volume's time, then the
        // trashed snapshots (none here: a 4-byte count).
        let mut h = encode(&v);
        let mut taken = v.clone();
        taken.snapshots[0].taken_unix = 1_800_000_000;
        let mut lk = l.clone();
        lk.attrs[1].1 = encode(&taken);
        assert_eq!(decode(7, &lk).unwrap(), taken);
        // A header from before those times reads with none.
        h.truncate(h.len() - 4);
        lk.attrs[1].1 = h.clone();
        assert_eq!(decode(7, &lk).unwrap(), v);
        let (project_len, trash_len) = (4, 8 + 4);
        let tenant_len = 4 + project_len;
        let v0 = Volume {
            tenant: 0,
            project: 0,
            ..v.clone()
        };
        // A header from before projects reads as project 0 (D300)...
        let mut old = l.clone();
        old.attrs[1].1 = h[..h.len() - project_len].to_vec();
        assert_eq!(
            decode(7, &old).unwrap(),
            Volume {
                project: 0,
                ..v.clone()
            }
        );
        // ...from before tenants as tenant 0 (D258)...
        old.attrs[1].1 = h[..h.len() - tenant_len].to_vec();
        assert_eq!(decode(7, &old).unwrap(), v0);
        // ...from before the trash as not in it...
        old.attrs[1].1 = h[..h.len() - tenant_len - trash_len].to_vec();
        assert_eq!(decode(7, &old).unwrap(), v0);
        // ...and from before incarnations, with none.
        old.attrs[1].1 = h[..h.len() - tenant_len - trash_len - 8].to_vec();
        assert_eq!(
            decode(7, &old).unwrap(),
            Volume {
                incarnation: 0,
                ..v0.clone()
            }
        );
        // In the trash: the volume's time, and its trashed snapshots'.
        let mut t = v.clone();
        t.state = VolumeState::Trashed;
        t.trashed_unix = 1_800_000_000;
        t.snapshots[0].trashed_unix = 1_800_000_100;
        let mut lt = l.clone();
        lt.attrs[1].1 = encode(&t);
        assert_eq!(decode(7, &lt).unwrap(), t);
        let attrs: std::collections::BTreeMap<_, _> = lt.attrs.iter().cloned().collect();
        assert!(
            header_deleting(&attrs),
            "storage nodes grant a trashed volume no lease"
        );
        let attrs: std::collections::BTreeMap<_, _> = l.attrs.iter().cloned().collect();
        assert_eq!(header_version(&attrs), 3);
        assert!(header_deleting(&attrs));
        let active = Volume {
            state: VolumeState::Active,
            ..v.clone()
        };
        let attrs = [(HDR.to_vec(), encode(&active))].into_iter().collect();
        assert!(!header_deleting(&attrs));
        let h = Holder {
            lease: 9,
            instance: 8,
            mode: LEASE_RW,
            label: "tool".into(),
        };
        assert_eq!(decode_holder(&encode_holder(&h)), Some(h));
        // Written before identities (D150): the instance is the identity.
        let mut old = 5u64.to_le_bytes().to_vec();
        old.push(LEASE_RW);
        assert_eq!(
            decode_holder(&old),
            Some(Holder {
                lease: 5,
                instance: 5,
                mode: LEASE_RW,
                label: String::new(),
            })
        );
        assert_eq!(decode_holder(b"short"), None);
        assert_eq!(decode_delegates(&encode_delegates(&[1, 2])), vec![1, 2]);
        assert_eq!(decode_delegates(b"bad"), Vec::<u64>::new());
        assert!(decode(7, &Looked::default()).is_err());
        assert_eq!(dir_key(1, 65), b"d/1/01".to_vec());
        assert_eq!(
            header_key(255),
            b"h/000000000000000000000000000000ff".to_vec()
        );
    }
}
