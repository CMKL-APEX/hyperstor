//! Dedup's pass (34-dedup.md §37.10.3, DD1): each PG's primary, in pools
//! with dedup on, finds its cold volume chunks' 64 KiB units, hashes each
//! under its domain's key, asks the primary of the content object's PG
//! what it knows of it, stores the content object the second time a unit
//! is seen, and converts units whose content object exists to references,
//! in one list per chunk version on the revision it hashed.
//!
//! As built in DD1 (I609): domains are tenants (D492's default); the
//! cold-tracking table and the content PGs' candidates are kept in memory,
//! so a node that restarts starts its clocks and candidates again (the
//! design keeps both in the PG's key–value table); and a candidate isn't
//! told to convert when another unit stores its content: it converts at
//! its own PG's next pass, when its lookup answers `present`.

use crate::{ReadKind, ShardState, Spans};
use hyperstor_engine::{EngineError, Namespace, ObjKey};
use hyperstor_proto::{DEDUP_NEW, DEDUP_PRESENT, DEDUP_SEEN, Msg, Target, WireOp};
use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Blocks of a unit: 64 KiB (D496).
const UNIT: usize = 16 * 4096;
/// Candidates a content PG's primary keeps in memory, at most; the oldest
/// half go when full (about 64 bytes each).
const MAX_CANDIDATES: usize = 1 << 20;
/// How fast a pass reads its device: as deep scrub's default (D224).
const RATE_MIB: u64 = 64;
/// Ids per lookup.
const BATCH: usize = 256;

/// (pool, content object name) → where the unit was and when.
type Candidates = HashMap<(u32, Vec<u8>), (u64, Instant)>;

/// A node's dedup state.
#[derive(Default)]
pub(crate) struct State {
    /// Head chunk versions: the revision last seen and when it was first
    /// seen at it, to tell when one has held for `cold-after` (D503).
    seen: RefCell<HashMap<ObjKey, (u64, Instant)>>,
    /// Content ids recorded by lookups this node answered as a content
    /// PG's primary: (pool, content object name) → where the unit was
    /// ([`unit_at`]) and when.
    candidates: RefCell<Candidates>,
    /// A volume branch's domain: its volume's tenant (D492).
    domains: RefCell<HashMap<(u128, u32), Option<u64>>>,
    /// Domain keys, as read from `.meta`.
    keys: RefCell<HashMap<u64, [u8; 32]>>,
    /// Units converted to references, content objects stored, and lists
    /// a write aborted, by this node's passes.
    pub converted: Cell<u64>,
    pub stored: Cell<u64>,
    pub aborted: Cell<u64>,
}

/// The `.meta` object that holds domain `domain`'s key (§37.10.1): read
/// and written by the cluster's services alone.
pub(crate) fn key_name(domain: u64) -> Vec<u8> {
    format!("dedup/key/{domain:016x}").into_bytes()
}

/// Where a unit is, for a content PG's candidates: a hash of its chunk
/// version's key and its place, so a unit looked up again isn't taken for
/// another of the same bytes.
fn unit_at(key: &ObjKey, unit: usize) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |b: &[u8]| {
        for x in b {
            h = (h ^ u64::from(*x)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    eat(&key.pool.to_le_bytes());
    eat(&key.name);
    eat(&key.version.to_le_bytes());
    eat(&(unit as u64).to_le_bytes());
    h
}

/// A volume chunk version's name parts: lineage, chunk, branch.
fn chunk_of(name: &[u8]) -> Option<(u128, u64, u32)> {
    let lineage = u128::from_be_bytes(name.get(..16)?.try_into().ok()?);
    let chunk = u64::from_be_bytes(name.get(16..24)?.try_into().ok()?);
    let branch = match name.len() {
        24 => 0,
        28 => u32::from_be_bytes(name[24..28].try_into().ok()?),
        _ => return None,
    };
    Some((lineage, chunk, branch))
}

/// The units of a chunk version's data `buf` worth hashing: whole units
/// whose blocks are all mapped (`runs`, its mapped blocks), not all
/// zeros. References aren't mapped blocks, so units already converted
/// are left out.
fn units(buf: &[u8], runs: &[(u64, u64)]) -> Vec<usize> {
    let held = |lb: u64| runs.iter().any(|(s, n)| *s <= lb && lb < s + n);
    (0..buf.len() / UNIT)
        .filter(|u| {
            let lb = (u * 16) as u64;
            (lb..lb + 16).all(held) && buf[u * UNIT..(u + 1) * UNIT].iter().any(|b| *b != 0)
        })
        .collect()
}

impl ShardState {
    /// Runs the pass over the PGs this device is primary of, in each pool
    /// with dedup on, again and again: every quarter of the pool's
    /// `cold-after`, between a second and ten.
    pub(crate) async fn dedup_passes(self: Rc<Self>) {
        loop {
            let pools: Vec<(u32, u32)> = self
                .map()
                .pools
                .values()
                .filter_map(|p| p.dedup.map(|c| (p.id, c)))
                .collect();
            // A pool turned on is noticed within this.
            let mut wait = Duration::from_secs(10);
            for &(pool, cold) in &pools {
                self.allow_references().await;
                self.dedup_pool(pool, Duration::from_secs(cold.into()))
                    .await;
                wait = wait.min(Duration::from_secs((cold / 4).into()));
            }
            sleep(wait.max(Duration::from_secs(1))).await;
        }
    }

    /// Lets this device hold references (format 7), once a pool with
    /// dedup on has its PGs here: the superblock's flag, then the shard.
    /// Only on format 6's layout (§37.10.7).
    async fn allow_references(&self) {
        let mut sh = self.shard.get_mut().await;
        if sh.has_references() || !sh.has_child_crcs() {
            return;
        }
        match hyperstor_engine::enable_references(&self.dev) {
            Ok(_) => {
                sh.allow_references();
                self.format.set(7);
                eprintln!(
                    "hyperstord: device {}: format 7, for dedup's references",
                    self.me
                );
            }
            Err(e) => eprintln!(
                "hyperstord: device {}: not made format 7 for dedup: {e}",
                self.me
            ),
        }
    }

    /// One pass over the PGs of `pool` this device is primary of.
    async fn dedup_pool(&self, pool: u32, cold: Duration) {
        if !self.shard.get().await.has_references() {
            return;
        }
        let map = self.map();
        let pgs: Vec<u32> = map
            .pgs
            .iter()
            .filter(|((p, _), info)| *p == pool && info.primary() == Some(self.me))
            .map(|((_, pg), _)| *pg)
            .collect();
        for pg in pgs {
            self.dedup_pg(pool, pg, cold).await;
        }
    }

    /// The pass over one PG: its volume chunk versions, cold ones hashed,
    /// looked up and converted.
    async fn dedup_pg(&self, pool: u32, pg: u32, cold: Duration) {
        let keys: Vec<ObjKey> = self
            .shard
            .get()
            .await
            .list_pg(pool, pg)
            .into_iter()
            .filter(|k| k.ns == Namespace::Vol)
            .collect();
        // The newest version of each chunk's branch is its head; the
        // others are snapshots', which never change.
        let mut heads: HashMap<&[u8], u64> = HashMap::new();
        for k in &keys {
            let h = heads.entry(&k.name).or_default();
            *h = (*h).max(k.version);
        }
        let now = Instant::now();
        for k in &keys {
            let Some(rev) = self.shard.get().await.stat(k).map(|s| s.revision) else {
                continue;
            };
            if heads.get(k.name.as_slice()) == Some(&k.version) {
                let mut seen = self.dedup.seen.borrow_mut();
                let at = seen.entry(k.clone()).or_insert((rev, now));
                if at.0 != rev {
                    *at = (rev, now);
                }
                if now.duration_since(at.1) < cold {
                    continue;
                }
            }
            self.dedup_chunk(k).await;
        }
        // What this PG no longer holds is forgotten.
        let held: std::collections::HashSet<&ObjKey> = keys.iter().collect();
        self.dedup
            .seen
            .borrow_mut()
            .retain(|k, _| (k.pool, k.pg) != (pool, pg) || held.contains(k));
    }

    /// Hashes one cold chunk version's units, looks them up, stores the
    /// content of those seen before, and converts those whose content
    /// object exists, in one list on the revision read.
    async fn dedup_chunk(&self, key: &ObjKey) {
        let Some((lineage, chunk, branch)) = chunk_of(&key.name) else {
            return;
        };
        let Some(domain) = self.dedup_domain(lineage, branch).await else {
            return;
        };
        let Some(dkey) = self.dedup_key(domain).await else {
            return;
        };
        let mut got = None;
        let r = async {
            let (mut plan, buf) = self
                .device_read_planned(ReadKind::Background, &Spans::off(), |sh| {
                    let st = sh.stat(key).ok_or(EngineError::NotFound)?;
                    got = Some((st.revision, sh.held_runs(key).ok_or(EngineError::NotFound)?));
                    sh.read_begin(key, 0, st.size.div_ceil(4096) * 4096)
                })
                .await?;
            plan.take_references();
            plan.finish(buf)
        }
        .await;
        let (Ok(buf), Some((rev, runs))) = (r, got) else {
            return;
        };
        // Paced as deep scrub reads (D224).
        sleep(Duration::from_micros(
            buf.len() as u64 * 1_000_000 / (RATE_MIB << 20),
        ))
        .await;
        let units = units(&buf, &runs);
        if units.is_empty() {
            return;
        }
        let ids: Vec<[u8; 32]> = units
            .iter()
            .map(|u| *blake3::keyed_hash(&dkey, &buf[u * UNIT..(u + 1) * UNIT]).as_bytes())
            .collect();
        let asked: Vec<([u8; 32], u64)> = ids
            .iter()
            .zip(&units)
            .map(|(id, u)| (*id, unit_at(key, *u)))
            .collect();
        let answers = self.dedup_lookup(key.pool, domain, &asked).await;
        let mut ops = vec![WireOp::AssertRevision(rev)];
        for ((u, id), a) in units.iter().zip(&ids).zip(answers) {
            let data = &buf[u * UNIT..(u + 1) * UNIT];
            match a {
                Some(DEDUP_PRESENT) => {}
                Some(DEDUP_SEEN) => {
                    let name = hyperstor_engine::cas_name(domain, id);
                    let stored = self
                        .client
                        .write_object(key.pool, hyperstor_proto::NS_CAS, &name, 0, data, None)
                        .await;
                    if stored.is_err() {
                        continue;
                    }
                    self.dedup.stored.set(self.dedup.stored.get() + 1);
                }
                _ => continue,
            }
            ops.push(WireOp::Refer {
                off: (u * UNIT) as u64,
                domain,
                content: *id,
                offset: 0,
                crcs: hyperstor_proto::block_crcs(data),
            });
        }
        if ops.len() == 1 {
            return;
        }
        let n = ops.len() as u64 - 1;
        match self
            .client
            .exec_chunk(key.pool, lineage, chunk, branch, key.version, &ops)
            .await
        {
            Ok(()) => self.dedup.converted.set(self.dedup.converted.get() + n),
            // A write since the read: the next pass tries again.
            Err(_) => self.dedup.aborted.set(self.dedup.aborted.get() + 1),
        }
    }

    /// What the content PGs' primaries know of `ids` of `domain` in
    /// `pool`, in order; None for an id whose primary didn't answer.
    async fn dedup_lookup(
        &self,
        pool: u32,
        domain: u64,
        ids: &[([u8; 32], u64)],
    ) -> Vec<Option<u8>> {
        let map = self.map();
        let Some(p) = map.pools.get(&pool) else {
            return vec![None; ids.len()];
        };
        let mut by_pg: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        for (i, (id, _)) in ids.iter().enumerate() {
            let name = hyperstor_engine::cas_name(domain, id);
            by_pg
                .entry(p.pg_of_key(hyperstor_proto::NS_CAS, &name))
                .or_default()
                .push(i);
        }
        let mut out = vec![None; ids.len()];
        for (pg, at) in by_pg {
            let Some(info) = map.pg(pool, pg) else {
                continue;
            };
            let Some(addr) = info.primary().and_then(|d| map.device_addr(d)) else {
                continue;
            };
            let Ok(conn) = self.peer(addr).await else {
                continue;
            };
            for part in at.chunks(BATCH) {
                let ask = Msg::DedupLookup {
                    to: Target {
                        pool,
                        pg,
                        map_epoch: map.epoch,
                        pg_epoch: info.epoch,
                        lease: 0,
                    },
                    domain,
                    ids: part.iter().map(|i| ids[*i]).collect(),
                };
                if let Ok((Msg::DedupLookupOk { answers }, _)) = conn.call(&ask, &[]).await
                    && answers.len() == part.len()
                {
                    for (i, a) in part.iter().zip(answers) {
                        out[*i] = Some(a);
                    }
                }
            }
        }
        out
    }

    /// The answer to a [`Msg::DedupLookup`] at a content PG's primary:
    /// `present` if the content object is here, `seen` if a lookup
    /// recorded it before, else `new`, now recorded.
    pub(crate) async fn dedup_answer(
        &self,
        to: Target,
        domain: u64,
        ids: Vec<([u8; 32], u64)>,
    ) -> Msg {
        if let Err(m) = self.check(&to, true).await {
            return m;
        }
        let pg_count = self.map().pools.get(&to.pool).map(|p| p.pg_count);
        // After the check's awaits: a commit may be in flight (I613).
        let sh = self.shard.get().await;
        let mut cands = self.dedup.candidates.borrow_mut();
        let now = Instant::now();
        let answers = ids
            .iter()
            .map(|(id, at)| {
                let name = hyperstor_engine::cas_name(domain, id);
                let here = pg_count.and_then(|_| {
                    self.map()
                        .pools
                        .get(&to.pool)
                        .map(|p| p.pg_of_key(hyperstor_proto::NS_CAS, &name))
                }) == Some(to.pg);
                if !here {
                    return DEDUP_NEW;
                }
                let okey = ObjKey::new(to.pool, to.pg, Namespace::Cas, name.clone(), 0);
                if sh.stat(&okey).is_some() {
                    return DEDUP_PRESENT;
                }
                match cands.get(&(to.pool, name.clone())) {
                    Some((was, _)) if was != at => DEDUP_SEEN,
                    _ => {
                        cands.insert((to.pool, name), (*at, now));
                        DEDUP_NEW
                    }
                }
            })
            .collect();
        if cands.len() > MAX_CANDIDATES {
            let mut ages: Vec<Instant> = cands.values().map(|(_, t)| *t).collect();
            ages.sort_unstable();
            let cut = ages[ages.len() / 2];
            cands.retain(|_, (_, t)| *t > cut);
        }
        Msg::DedupLookupOk { answers }
    }

    /// The domain of a volume chunk's branch: its volume's tenant (D492);
    /// None if its volume is gone or can't be read now.
    async fn dedup_domain(&self, lineage: u128, branch: u32) -> Option<u64> {
        if let Some(d) = self.dedup.domains.borrow().get(&(lineage, branch)) {
            return *d;
        }
        let volume = match self.client.branches(lineage).await {
            Ok(b) => b.iter().find(|b| b.branch == branch).map(|b| b.volume),
            Err(_) => return None,
        };
        // A lineage's first volume is its branch 0, with the lineage's id.
        let volume = volume.or((branch == 0).then_some(lineage))?;
        let d = match self.client.volume(volume).await {
            Ok(v) => v.map(|v| u64::from(v.tenant)),
            Err(_) => return None,
        };
        self.dedup.domains.borrow_mut().insert((lineage, branch), d);
        d
    }

    /// Domain `domain`'s key, from `.meta`: made at random by the first
    /// node that needs it (§37.10.1), the others reading it.
    async fn dedup_key(&self, domain: u64) -> Option<[u8; 32]> {
        if let Some(k) = self.dedup.keys.borrow().get(&domain) {
            return Some(*k);
        }
        let name = key_name(domain);
        let meta = hyperstor_meta::META_POOL;
        let ns = Namespace::Meta as u8;
        let read = async || -> Option<[u8; 32]> {
            let l = self
                .client
                .lookup(meta, ns, &name, b"", None, 0)
                .await
                .ok()??;
            let (_, v) = l.attrs.iter().find(|(k, _)| k == b"k")?;
            v.as_slice().try_into().ok()
        };
        let key = match read().await {
            Some(k) => k,
            None => {
                let mut k = [0u8; 32];
                for c in k.chunks_mut(8) {
                    c.copy_from_slice(&hyperstor_client::random_u64().to_le_bytes());
                }
                // One node's key wins; the others read it.
                let _ = self
                    .client
                    .exec(
                        meta,
                        ns,
                        &name,
                        &[
                            WireOp::AssertAbsent,
                            WireOp::SetAttr(b"k".to_vec(), k.to_vec()),
                        ],
                    )
                    .await;
                read().await?
            }
        };
        self.dedup.keys.borrow_mut().insert(domain, key);
        Some(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units_are_whole_mapped_and_not_zeros() {
        let mut buf = vec![0u8; 4 * UNIT];
        buf[UNIT] = 1; // unit 1
        buf[2 * UNIT + 5] = 1; // unit 2, with a hole below
        buf[3 * UNIT] = 1; // unit 3
        let runs = [(0, 32), (33, 31)];
        assert_eq!(units(&buf, &runs), vec![1, 3], "zeros and holes left");
        assert_eq!(
            chunk_of(
                &[
                    [7u8; 16].as_slice(),
                    &9u64.to_be_bytes(),
                    &3u32.to_be_bytes()
                ]
                .concat()
            ),
            Some((u128::from_be_bytes([7; 16]), 9, 3))
        );
    }
}
