//! The in-memory index and the logged form of operations.
//!
//! A commit turns each [`crate::Op`] into resolved operations ([`ROp`]):
//! physical block numbers and checksums decided, nothing left to choose.
//! The log records resolved operations, and both a commit and recovery
//! apply them with [`Index::apply`], so replay reproduces exactly the
//! state the commit produced.

pub use crate::blockmap::{BlockMap, DensePolicy, Loc, Run};
use crate::types::ObjKey;
use hyperstor_codec::{Dec, DecodeError, Enc};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Object {
    pub size: u64,
    pub revision: u64,
    /// Logical to physical blocks, as runs or a dense map (D43).
    pub blocks: BlockMap,
    pub attrs: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Change it through [`Object::kv_put`] and [`Object::kv_del`], which
    /// keep [`Object::kv_bytes`].
    pub kv: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The key–value table's keys and values, in bytes, kept as it
    /// changes so a range's size is known without a scan
    /// (25-kv-ranges.md §28.2). Never stored: rebuilt as the table is
    /// read.
    pub kv_bytes: u64,
}

impl Object {
    pub fn kv_put(&mut self, k: Vec<u8>, v: Vec<u8>) {
        let (kl, vl) = (k.len() as u64, v.len() as u64);
        if let Some(old) = self.kv.insert(k, v) {
            self.kv_bytes -= kl + old.len() as u64;
        }
        self.kv_bytes += kl + vl;
    }

    pub fn kv_del(&mut self, k: &[u8]) {
        if let Some(old) = self.kv.remove(k) {
            self.kv_bytes -= (k.len() + old.len()) as u64;
        }
    }

    pub fn block_count(&self) -> u64 {
        self.blocks.block_count()
    }

    pub fn lookup(&self, lb: u64) -> Loc {
        self.blocks.lookup(lb)
    }

    /// [`Object::lookup`] of each block of `[lb, lb + n)`.
    pub fn lookup_range(&self, lb: u64, n: u64) -> Vec<Loc> {
        self.blocks.lookup_range(lb, n)
    }

    /// True if every block of `[lb, lb + n)` is mapped.
    pub fn all_mapped(&self, lb: u64, n: u64) -> bool {
        self.blocks.all_mapped(lb, n)
    }

    /// Removes the mappings of `[lb, lb + n)` and returns the physical
    /// extents they held.
    pub fn unmap(&mut self, lb: u64, n: u64) -> Vec<(u64, u64)> {
        self.blocks.unmap(lb, n)
    }
}

/// An in-place write ([`ROp::Deferred`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredWrite {
    pub lb: u64,
    pub data: Vec<u8>,
    pub crcs: Vec<u32>,
    /// The physical blocks at the time; empty in records written before
    /// they were logged.
    pub pbs: Vec<u64>,
}

/// A resolved operation, as logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ROp {
    /// Removes the object and frees its blocks.
    Delete,
    SetSize(u64),
    /// Maps `[lb, lb + crcs.len())` to physical blocks from `pblock`; any
    /// earlier mapping of those blocks is freed.
    Map {
        lb: u64,
        pblock: u64,
        crcs: Vec<u32>,
    },
    /// Overwrites mapped blocks in place; the data is in the log until
    /// applied (spec/08-engine.md §7.3). Boxed: rare, and the largest.
    Deferred(Box<DeferredWrite>),
    Unmap {
        lb: u64,
        n: u64,
    },
    SetAttr(Vec<u8>, Vec<u8>),
    RmAttr(Vec<u8>),
    KvPut(Vec<u8>, Vec<u8>),
    KvDel(Vec<u8>),
    KvDelRange(Vec<u8>, Vec<u8>),
    /// Sets the revision; ends every list that leaves the object existing.
    SetRevision(u64),
    /// Removes the mappings of blocks another object has taken over
    /// ([`crate::Op::Absorb`]), without freeing them.
    Forget {
        lb: u64,
        n: u64,
    },
    /// Moves object `src` here whole ([`crate::Op::Take`]), freeing what
    /// this object mapped before; nothing if `src` is gone.
    Take(ObjKey),
    /// Drops every entry of object number `n` from the shard's tree and
    /// frees their blocks (HS22): logged before a delete of an object in
    /// the tree, so replay drops its entries even when the checkpoint no
    /// longer has the object.
    Drop(u64),
    /// The object's number in the shard's tree from here on (HS22): logged
    /// at the start of each of its lists and before an op that creates
    /// it, so replay gives it the number it had, whatever incarnation of
    /// it a fuzzy checkpoint holds.
    Number(u64),
    /// Makes `[lb, lb + r.crcs.len())` read from a content object; what it
    /// mapped is freed (format 7, [`crate::Op::Refer`]). Boxed: rare.
    Ref {
        lb: u64,
        r: Box<crate::Reference>,
    },
}

/// One list's resolved operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RList {
    pub key: ObjKey,
    pub ops: Vec<ROp>,
}

/// Side effects of applying resolved operations.
#[derive(Debug, Default)]
pub struct Effects {
    /// Physical extents no longer referenced.
    pub freed: Vec<(u64, u64)>,
    /// In-place writes still to do: physical block -> 4 KiB of data.
    /// Freeing a block cancels its pending write.
    pub pending: BTreeMap<u64, Box<[u8]>>,
    /// Pending writes replay found no mapping for, at the block the record
    /// names: kept only if some object maps the block with the data's
    /// checksum once replay ends ([`Index::settle_tentative`]).
    pub tentative: BTreeSet<u64>,
}

impl Effects {
    fn free(&mut self, extents: Vec<(u64, u64)>) {
        for (pb, n) in extents {
            let cancel: Vec<u64> = self.pending.range(pb..pb + n).map(|(&k, _)| k).collect();
            for k in cancel {
                self.pending.remove(&k);
                self.tentative.remove(&k);
            }
            self.freed.push((pb, n));
        }
    }
}

/// The shard's index of objects.
#[derive(Debug, Default, Clone)]
pub struct Index {
    pub objects: BTreeMap<ObjKey, Object>,
    /// When block maps switch representation (not part of the content).
    pub policy: DensePolicy,
    /// What dense block maps count from: 0, or the shard's data start on a
    /// device that stores block numbers relative to it (D270).
    pub base: u64,
    /// Where checkpoint pages start (D105): a page holds the objects from
    /// its bound up to the next; the first page starts before every key
    /// and has no bound.
    pub bounds: BTreeSet<ObjKey>,
    /// Pages changed since the checkpoint that wrote them began, by their
    /// bound; `first_dirty` for the first page.
    pub dirty: BTreeSet<ObjKey>,
    pub first_dirty: bool,
    /// On a device formatted for the on-device index (HS22): the shard's
    /// block-map tree, which new objects' block maps go into, and the
    /// number the next object gets (D435). Numbers are never reused.
    pub tree: Option<crate::tree::SharedTree>,
    pub next_number: u64,
    /// On a device with metadata trees (HS22 X3, D439): the tree every
    /// metadata change is written through to, one entry per record,
    /// attribute and key–value pair (D440).
    pub meta: Option<crate::tree::SharedMeta>,
    /// Per PG, how many references were added or moved into its objects
    /// since the shard opened (`ROp::Ref`, which `Refer` and `Absorb`
    /// log, and `ROp::Take`): a dedup sweep scanning a PG in slices starts
    /// it again if this changed under it (D576). Not part of the content.
    pub ref_moves: BTreeMap<(u32, u32), u64>,
}

impl PartialEq for Index {
    fn eq(&self, other: &Self) -> bool {
        self.objects == other.objects
    }
}

impl Eq for Index {}

impl Index {
    /// Applies one resolved list.
    pub fn apply(&mut self, list: &RList, fx: &mut Effects) {
        for op in &list.ops {
            self.apply_op(&list.key, op, fx);
        }
    }

    /// The start of the page that holds `key`.
    pub fn page_of(&self, key: &ObjKey) -> Option<&ObjKey> {
        self.bounds.range(..=key).next_back()
    }

    fn touch(&mut self, key: &ObjKey) {
        match self.page_of(key) {
            None => self.first_dirty = true,
            Some(p) if !self.dirty.contains(p) => {
                let p = p.clone();
                self.dirty.insert(p);
            }
            Some(_) => {}
        }
    }

    /// Marks a page (by its bound) to be written by the next checkpoint.
    pub fn mark(&mut self, page: Option<ObjKey>) {
        match page {
            None => self.first_dirty = true,
            Some(p) => {
                self.dirty.insert(p);
            }
        }
    }

    /// The changed pages, in key order; none are marked after.
    pub fn take_dirty(&mut self) -> Vec<Option<ObjKey>> {
        let first = std::mem::take(&mut self.first_dirty).then_some(None);
        first
            .into_iter()
            .chain(std::mem::take(&mut self.dirty).into_iter().map(Some))
            .collect()
    }

    /// Applies one resolved operation to the object `key`, writing it
    /// through to the metadata tree if the shard has one.
    pub fn apply_op(&mut self, key: &ObjKey, op: &ROp, fx: &mut Effects) {
        if matches!(op, ROp::Ref { .. } | ROp::Take(_)) {
            *self.ref_moves.entry((key.pool, key.pg)).or_default() += 1;
        }
        self.apply_op_inner(key, op, fx);
        if self.meta.is_some() {
            self.meta_apply(key, op);
        }
    }

    fn apply_op_inner(&mut self, key: &ObjKey, op: &ROp, fx: &mut Effects) {
        let (policy, base) = (self.policy, self.base);
        self.touch(key);
        {
            if let ROp::Number(n) = op {
                let Some(t) = self.tree.clone() else {
                    return;
                };
                let r = crate::tree::TreeRef {
                    number: *n,
                    tree: Some(t),
                };
                match self.objects.get_mut(key) {
                    Some(o) => o.blocks = BlockMap::Tree(r),
                    None => {
                        self.objects.insert(
                            key.clone(),
                            Object {
                                blocks: BlockMap::Tree(r),
                                ..Default::default()
                            },
                        );
                    }
                }
                self.next_number = self.next_number.max(n + 1);
                return;
            }
            if let ROp::Drop(n) = op {
                if let Some(t) = &self.tree {
                    fx.free(t.run(|m| m.unmap(*n, 0, crate::tree::mapleaf::MAX_BLOCK + 1)));
                }
                return;
            }
            if let ROp::Delete = op {
                if let Some(mut o) = self.objects.remove(key) {
                    fx.free(o.blocks.clear());
                }
                return;
            }
            if let ROp::Take(src) = op {
                if let Some(o) = self.objects.remove(src) {
                    self.touch(src);
                    if let Some(mut old) = self.objects.insert(key.clone(), o) {
                        fx.free(old.blocks.clear());
                    }
                }
                return;
            }
            if !self.objects.contains_key(key) {
                let mut o = Object::default();
                if let Some(t) = &self.tree {
                    o.blocks = BlockMap::Tree(crate::tree::TreeRef {
                        number: self.next_number,
                        tree: Some(t.clone()),
                    });
                    self.next_number += 1;
                }
                self.objects.insert(key.clone(), o);
            }
            let o = self.objects.get_mut(key).expect("inserted above");
            match op {
                ROp::Delete | ROp::Take(_) | ROp::Drop(_) | ROp::Number(_) => unreachable!(),
                ROp::SetSize(s) => o.size = *s,
                ROp::Map { lb, pblock, crcs } => {
                    // Replayed over a fuzzy checkpoint that already has
                    // this mapping, the blocks it maps aren't freed (that
                    // would cancel their pending writes).
                    let (lo, hi) = (*pblock, pblock + crcs.len() as u64);
                    let mut freed = o.blocks.replace(*lb, *pblock, crcs);
                    if freed.iter().any(|&(s, n)| s < hi && lo < s + n) {
                        freed = freed
                            .into_iter()
                            .flat_map(|(s, n)| {
                                let e = s + n;
                                [(s, e.min(lo)), (s.max(hi), e)]
                            })
                            .filter(|(s, e)| s < e)
                            .map(|(s, e)| (s, e - s))
                            .collect();
                    }
                    fx.free(freed);
                    o.blocks.rebalance(&policy, base, crcs.len() as u64);
                }
                ROp::Deferred(w) => {
                    let DeferredWrite {
                        lb,
                        data,
                        crcs,
                        pbs,
                    } = &**w;
                    // At run time every target block is mapped. Replaying
                    // over a fuzzy checkpoint may find holes: the block was
                    // trimmed later, or moved to another object by an
                    // absorb. The write is kept at the block the record
                    // names, tentatively: whether it still belongs there is
                    // known once replay ends.
                    // A record names the blocks it wrote; one written
                    // before it named them goes to whatever block the
                    // object maps.
                    for (i, crc) in crcs.iter().enumerate() {
                        let b = lb + i as u64;
                        let blk = &data[i * crate::BLOCK..(i + 1) * crate::BLOCK];
                        let now = match o.lookup(b) {
                            Loc::Mapped { pblock, .. } => Some(pblock),
                            Loc::Hole | Loc::Ref(_) => None,
                        };
                        match (now, pbs.get(i)) {
                            (Some(pb), None) => {
                                o.blocks.set_crcs(b, &[*crc]);
                                fx.pending.insert(pb, blk.into());
                            }
                            (Some(pb), Some(&was)) if pb == was => {
                                o.blocks.set_crcs(b, &[*crc]);
                                fx.pending.insert(pb, blk.into());
                                fx.tentative.remove(&pb);
                            }
                            (_, Some(&was)) => {
                                fx.pending.insert(was, blk.into());
                                fx.tentative.insert(was);
                            }
                            (None, None) => {}
                        }
                    }
                }
                ROp::Unmap { lb, n } => {
                    let freed = o.unmap(*lb, *n);
                    fx.free(freed);
                    o.blocks.rebalance(&policy, base, *n);
                }
                ROp::SetAttr(k, v) => {
                    o.attrs.insert(k.clone(), v.clone());
                }
                ROp::RmAttr(k) => {
                    o.attrs.remove(k);
                }
                ROp::KvPut(k, v) => o.kv_put(k.clone(), v.clone()),
                ROp::KvDel(k) => o.kv_del(k),
                ROp::KvDelRange(a, b) => {
                    if a < b {
                        let keys: Vec<Vec<u8>> =
                            o.kv.range(a.clone()..b.clone())
                                .map(|(k, _)| k.clone())
                                .collect();
                        for k in keys {
                            o.kv_del(&k);
                        }
                    }
                }
                ROp::SetRevision(r) => o.revision = *r,
                ROp::Forget { lb, n } => {
                    // Now another object's: not freed.
                    o.blocks.forget(*lb, *n);
                    o.blocks.rebalance(&policy, base, *n);
                }
                ROp::Ref { lb, r } => match o.blocks.refer(*lb, (**r).clone()) {
                    Ok(freed) => fx.free(freed),
                    // A shard takes a reference only into its tree (format
                    // 7), and logs none otherwise.
                    Err(e) => unreachable!("{e}"),
                },
            }
        }
    }

    /// Drops the tentative pending writes whose block no object maps with
    /// the data's checksum: the block was freed, or reused for other data.
    /// One that matches belongs to the object the block moved to.
    pub fn settle_tentative(&self, fx: &mut Effects) {
        if fx.tentative.is_empty() {
            return;
        }
        let mut found: BTreeMap<u64, u32> = BTreeMap::new();
        for o in self.objects.values() {
            for (_, pb, crcs) in o.blocks.runs() {
                for (pb, crc) in fx
                    .tentative
                    .range(pb..pb + crcs.len() as u64)
                    .map(|&t| (t, crcs[(t - pb) as usize]))
                {
                    found.insert(pb, crc);
                }
            }
        }
        for pb in std::mem::take(&mut fx.tentative) {
            let keep = fx
                .pending
                .get(&pb)
                .is_some_and(|d| found.get(&pb) == Some(&hyperstor_codec::crc32c(d)));
            if !keep {
                fx.pending.remove(&pb);
            }
        }
    }

    /// The number of object `key`'s entries in the shard's tree, if it has
    /// any (HS22).
    pub fn number_of(&self, key: &ObjKey) -> Option<u64> {
        match &self.objects.get(key)?.blocks {
            BlockMap::Tree(t) => Some(t.number),
            _ => None,
        }
    }

    /// Gives every object's block map in a tree, and objects made from now
    /// on, the shard's tree.
    pub fn attach(&mut self, tree: crate::tree::SharedTree, next_number: u64) {
        for o in self.objects.values_mut() {
            if let BlockMap::Tree(t) = &mut o.blocks {
                t.tree = Some(tree.clone());
            }
        }
        self.tree = Some(tree);
        self.next_number = next_number;
    }

    /// Makes every dense block map count from `base` (D270).
    pub fn rebase(&mut self, base: u64) {
        self.base = base;
        for o in self.objects.values_mut() {
            o.blocks.rebase(base);
        }
    }

    /// Every physical extent in use.
    pub fn used_extents(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.objects.values().flat_map(|o| o.blocks.extents())
    }

    pub fn encode(&self, e: &mut Enc) {
        e.u64(self.objects.len() as u64);
        for (k, o) in &self.objects {
            encode_object(k, o, e);
        }
    }

    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let n = d.u64()?;
        let mut objects = BTreeMap::new();
        for _ in 0..n {
            let (k, o) = decode_object(d, 0)?;
            objects.insert(k, o);
        }
        Ok(Self {
            objects,
            ..Default::default()
        })
    }
}

/// The metadata tree's keys (D440): the object's key, encoded so no
/// object's prefix is another's, then a kind and a name.
pub mod meta_keys {
    use crate::types::ObjKey;
    use hyperstor_codec::Enc;

    pub const RECORD: u8 = 0;
    pub const ATTR: u8 = 1;
    pub const KV: u8 = 2;

    pub fn prefix(k: &ObjKey) -> Vec<u8> {
        let mut e = Enc::new();
        k.encode(&mut e);
        e.into_vec()
    }

    pub fn key(k: &ObjKey, kind: u8, name: &[u8]) -> Vec<u8> {
        let mut out = prefix(k);
        out.push(kind);
        out.extend_from_slice(name);
        out
    }

    /// Every key of object `k`: `[prefix, end)`.
    pub fn end(k: &ObjKey) -> Vec<u8> {
        let mut out = prefix(k);
        out.push(0xff);
        out
    }
}

/// An object's record in the metadata tree: size, revision, number.
pub fn meta_record(o: &Object) -> Vec<u8> {
    let number = match &o.blocks {
        BlockMap::Tree(t) => t.number,
        _ => 0,
    };
    let mut e = Enc::new();
    e.u64(o.size).u64(o.revision).u64(number);
    e.into_vec()
}

impl Index {
    /// Object `key`'s entries in the metadata tree, in key order: its
    /// record, attributes and key–value entries.
    pub fn meta_entries(&self, key: &ObjKey) -> Vec<(Vec<u8>, Vec<u8>)> {
        let Some(o) = self.objects.get(key) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(1 + o.attrs.len() + o.kv.len());
        out.push((meta_keys::key(key, meta_keys::RECORD, &[]), meta_record(o)));
        for (a, v) in &o.attrs {
            out.push((meta_keys::key(key, meta_keys::ATTR, a), v.clone()));
        }
        for (k, v) in &o.kv {
            out.push((meta_keys::key(key, meta_keys::KV, k), v.clone()));
        }
        out
    }

    /// Writes object `key` whole into the metadata tree, replacing what
    /// it held there: its record, attributes and key–value entries.
    pub fn meta_rewrite(&self, key: &ObjKey) {
        let Some(m) = &self.meta else { return };
        let Some(o) = self.objects.get(key) else {
            return;
        };
        m.run(|t| {
            t.delete_range(&meta_keys::prefix(key), &meta_keys::end(key))?;
            t.put(
                &meta_keys::key(key, meta_keys::RECORD, &[]),
                &meta_record(o),
            )?;
            for (a, v) in &o.attrs {
                t.put(&meta_keys::key(key, meta_keys::ATTR, a), v)?;
            }
            for (k, v) in &o.kv {
                t.put(&meta_keys::key(key, meta_keys::KV, k), v)?;
            }
            Ok(())
        });
    }

    /// Writes one op's effect on object `key` through to the metadata tree.
    fn meta_apply(&self, key: &ObjKey, op: &ROp) {
        let Some(m) = &self.meta else { return };
        match op {
            ROp::Delete => m.run(|t| t.delete_range(&meta_keys::prefix(key), &meta_keys::end(key))),
            ROp::Take(src) => {
                m.run(|t| t.delete_range(&meta_keys::prefix(src), &meta_keys::end(src)));
                self.meta_rewrite(key);
            }
            ROp::SetAttr(a, v) => m.run(|t| t.put(&meta_keys::key(key, meta_keys::ATTR, a), v)),
            ROp::RmAttr(a) => m.run(|t| t.delete(&meta_keys::key(key, meta_keys::ATTR, a))),
            ROp::KvPut(k, v) => m.run(|t| t.put(&meta_keys::key(key, meta_keys::KV, k), v)),
            ROp::KvDel(k) => m.run(|t| t.delete(&meta_keys::key(key, meta_keys::KV, k))),
            ROp::KvDelRange(a, b) => {
                if a < b {
                    m.run(|t| {
                        t.delete_range(
                            &meta_keys::key(key, meta_keys::KV, a),
                            &meta_keys::key(key, meta_keys::KV, b),
                        )
                    })
                }
            }
            // Block maps are the block-map tree's.
            ROp::Drop(_)
            | ROp::Ref { .. }
            | ROp::Map { .. }
            | ROp::Unmap { .. }
            | ROp::Forget { .. }
            | ROp::Deferred(_) => {}
            // The record: size, revision and number. An object in a tree
            // is made by its `Number` (D435), which writes its record.
            ROp::Number(_) | ROp::SetSize(_) | ROp::SetRevision(_) => {
                if let Some(o) = self.objects.get(key) {
                    let rec = meta_record(o);
                    m.run(|t| t.put(&meta_keys::key(key, meta_keys::RECORD, &[]), &rec));
                }
            }
        }
    }
}

/// Encodes one object with its key (checkpoints write objects one by one).
pub fn encode_object(k: &ObjKey, o: &Object, e: &mut Enc) {
    k.encode(e);
    e.u64(o.size).u64(o.revision);
    match &o.blocks {
        BlockMap::Runs(m) => {
            e.u8(0).u32(m.len() as u32);
            for (lb, r) in m {
                e.u64(*lb).u64(r.pblock).u32(r.crcs.len() as u32);
                for c in &r.crcs {
                    e.u32(*c);
                }
            }
        }
        BlockMap::Dense(v, _) => {
            e.u8(1).u32(v.len() as u32);
            for slot in v {
                e.u64(*slot);
            }
        }
        // Its blocks are in the shard's tree, under its number (D435).
        BlockMap::Tree(t) => {
            e.u8(2).u64(t.number);
        }
    }
    e.u32(o.attrs.len() as u32);
    for (k, v) in &o.attrs {
        e.bytes(k).bytes(v);
    }
    e.u64(o.kv.len() as u64);
    for (k, v) in &o.kv {
        e.bytes(k).bytes(v);
    }
}

/// Decodes one object; its dense block map, if any, counts from `base`.
pub fn decode_object(d: &mut Dec<'_>, base: u64) -> Result<(ObjKey, Object), DecodeError> {
    let k = ObjKey::decode(d)?;
    let mut o = Object {
        size: d.u64()?,
        revision: d.u64()?,
        ..Default::default()
    };
    o.blocks = match d.u8()? {
        0 => {
            let mut m = BTreeMap::new();
            for _ in 0..d.u32()? {
                let lb = d.u64()?;
                let pblock = d.u64()?;
                let crcs = d.seq(4, |d| d.u32())?;
                m.insert(lb, Run { pblock, crcs });
            }
            BlockMap::Runs(m)
        }
        1 => BlockMap::Dense(d.seq(8, |d| d.u64())?, base),
        // Attached to the shard's tree once loaded ([`Index::attach`]).
        2 => BlockMap::Tree(crate::tree::TreeRef {
            number: d.u64()?,
            tree: None,
        }),
        v => {
            return Err(DecodeError::Invalid {
                field: "block map",
                value: v as u64,
            });
        }
    };
    let na = d.u32()?;
    for _ in 0..na {
        o.attrs.insert(d.bytes()?.to_vec(), d.bytes()?.to_vec());
    }
    let nk = d.u64()?;
    for _ in 0..nk {
        o.kv_put(d.bytes()?.to_vec(), d.bytes()?.to_vec());
    }
    Ok((k, o))
}

impl ROp {
    pub fn encode(&self, e: &mut Enc) {
        match self {
            ROp::Delete => {
                e.u8(1);
            }
            ROp::SetSize(s) => {
                e.u8(2).u64(*s);
            }
            ROp::Map { lb, pblock, crcs } => {
                e.u8(3).u64(*lb).u64(*pblock).seq(crcs, |e, c| {
                    e.u32(*c);
                });
            }
            ROp::Deferred(w) => {
                let DeferredWrite {
                    lb,
                    data,
                    crcs,
                    pbs,
                } = &**w;
                e.u8(13).u64(*lb).bytes(data).seq(crcs, |e, c| {
                    e.u32(*c);
                });
                e.seq(pbs, |e, p| {
                    e.u64(*p);
                });
            }
            ROp::Unmap { lb, n } => {
                e.u8(5).u64(*lb).u64(*n);
            }
            ROp::SetAttr(k, v) => {
                e.u8(6).bytes(k).bytes(v);
            }
            ROp::RmAttr(k) => {
                e.u8(7).bytes(k);
            }
            ROp::KvPut(k, v) => {
                e.u8(8).bytes(k).bytes(v);
            }
            ROp::KvDel(k) => {
                e.u8(9).bytes(k);
            }
            ROp::KvDelRange(a, b) => {
                e.u8(10).bytes(a).bytes(b);
            }
            ROp::SetRevision(r) => {
                e.u8(11).u64(*r);
            }
            ROp::Forget { lb, n } => {
                e.u8(12).u64(*lb).u64(*n);
            }
            ROp::Take(src) => {
                e.u8(14);
                src.encode(e);
            }
            ROp::Drop(n) => {
                e.u8(15).u64(*n);
            }
            ROp::Number(n) => {
                e.u8(16).u64(*n);
            }
            ROp::Ref { lb, r } => {
                e.u8(17)
                    .u64(*lb)
                    .u64(r.domain)
                    .raw(&r.content)
                    .u8(r.offset)
                    .seq(&r.crcs[..], |e, c| {
                        e.u32(*c);
                    });
            }
        }
    }

    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        Ok(match d.u8()? {
            1 => ROp::Delete,
            2 => ROp::SetSize(d.u64()?),
            3 => ROp::Map {
                lb: d.u64()?,
                pblock: d.u64()?,
                crcs: d.seq(4, |d| d.u32())?,
            },
            t @ (4 | 13) => {
                let lb = d.u64()?;
                let data = d.bytes()?.to_vec();
                let crcs = d.seq(4, |d| d.u32())?;
                let pbs = if t == 13 {
                    d.seq(8, |d| d.u64())?
                } else {
                    Vec::new()
                };
                if data.len() != crcs.len() * crate::BLOCK || (t == 13 && pbs.len() != crcs.len()) {
                    return Err(DecodeError::Invalid {
                        field: "deferred length",
                        value: data.len() as u64,
                    });
                }
                ROp::Deferred(Box::new(DeferredWrite {
                    lb,
                    data,
                    crcs,
                    pbs,
                }))
            }
            5 => ROp::Unmap {
                lb: d.u64()?,
                n: d.u64()?,
            },
            6 => ROp::SetAttr(d.bytes()?.to_vec(), d.bytes()?.to_vec()),
            7 => ROp::RmAttr(d.bytes()?.to_vec()),
            8 => ROp::KvPut(d.bytes()?.to_vec(), d.bytes()?.to_vec()),
            9 => ROp::KvDel(d.bytes()?.to_vec()),
            10 => ROp::KvDelRange(d.bytes()?.to_vec(), d.bytes()?.to_vec()),
            11 => ROp::SetRevision(d.u64()?),
            12 => ROp::Forget {
                lb: d.u64()?,
                n: d.u64()?,
            },
            14 => ROp::Take(ObjKey::decode(d)?),
            15 => ROp::Drop(d.u64()?),
            16 => ROp::Number(d.u64()?),
            17 => {
                let lb = d.u64()?;
                let domain = d.u64()?;
                let content: [u8; 32] = d.raw(32)?.try_into().expect("32 bytes");
                let offset = d.u8()?;
                let crcs = d.seq(4, |d| d.u32())?;
                let r = crate::Reference {
                    domain,
                    content,
                    offset,
                    crcs: crate::Crcs::from_slice(&crcs),
                };
                if !r.is_valid() {
                    return Err(DecodeError::Invalid {
                        field: "reference blocks",
                        value: crcs.len() as u64,
                    });
                }
                ROp::Ref { lb, r: Box::new(r) }
            }
            v => {
                return Err(DecodeError::Invalid {
                    field: "resolved op",
                    value: v as u64,
                });
            }
        })
    }
}

impl RList {
    pub fn encode(&self, e: &mut Enc) {
        self.key.encode(e);
        e.u32(self.ops.len() as u32);
        for op in &self.ops {
            op.encode(e);
        }
    }

    pub fn decode(d: &mut Dec<'_>) -> Result<Self, DecodeError> {
        let key = ObjKey::decode(d)?;
        let n = d.u32()?;
        let mut ops = Vec::new();
        for _ in 0..n {
            ops.push(ROp::decode(d)?);
        }
        Ok(Self { key, ops })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Namespace;

    fn key() -> ObjKey {
        ObjKey::new(1, 2, Namespace::Internal, b"k".to_vec(), 0)
    }

    #[test]
    fn map_unmap_split() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        let l = RList {
            key: key(),
            ops: vec![
                ROp::Map {
                    lb: 0,
                    pblock: 100,
                    crcs: vec![1, 2, 3, 4],
                },
                ROp::SetRevision(5),
            ],
        };
        idx.apply(&l, &mut fx);
        let o = idx.objects.get(&key()).unwrap();
        assert_eq!(
            o.lookup(2),
            Loc::Mapped {
                pblock: 102,
                crc: 3
            }
        );
        assert!(o.all_mapped(0, 4));
        assert!(!o.all_mapped(0, 5));
        // Remap the middle two blocks.
        idx.apply(
            &RList {
                key: key(),
                ops: vec![ROp::Map {
                    lb: 1,
                    pblock: 200,
                    crcs: vec![9, 9],
                }],
            },
            &mut fx,
        );
        assert_eq!(fx.freed, vec![(101, 2)]);
        let o = idx.objects.get(&key()).unwrap();
        assert_eq!(
            o.lookup(0),
            Loc::Mapped {
                pblock: 100,
                crc: 1
            }
        );
        assert_eq!(
            o.lookup(2),
            Loc::Mapped {
                pblock: 201,
                crc: 9
            }
        );
        assert_eq!(
            o.lookup(3),
            Loc::Mapped {
                pblock: 103,
                crc: 4
            }
        );
        assert_eq!(o.block_count(), 4);
    }

    #[test]
    fn deferred_then_free_cancels_pending() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        idx.apply(
            &RList {
                key: key(),
                ops: vec![ROp::Map {
                    lb: 0,
                    pblock: 10,
                    crcs: vec![0, 0],
                }],
            },
            &mut fx,
        );
        idx.apply(
            &RList {
                key: key(),
                ops: vec![ROp::Deferred(Box::new(DeferredWrite {
                    lb: 1,
                    data: vec![7; crate::BLOCK],
                    crcs: vec![42],
                    pbs: vec![11],
                }))],
            },
            &mut fx,
        );
        assert!(fx.pending.contains_key(&11));
        idx.apply(
            &RList {
                key: key(),
                ops: vec![ROp::Unmap { lb: 0, n: u64::MAX }],
            },
            &mut fx,
        );
        assert!(fx.pending.is_empty(), "freeing cancels the in-place write");
    }

    fn map(lb: u64, pblock: u64, crcs: Vec<u32>) -> ROp {
        ROp::Map { lb, pblock, crcs }
    }

    fn deferred(lb: u64, byte: u8, pb: u64) -> ROp {
        let data = vec![byte; crate::BLOCK];
        ROp::Deferred(Box::new(DeferredWrite {
            lb,
            crcs: vec![hyperstor_codec::crc32c(&data)],
            data,
            pbs: vec![pb],
        }))
    }

    fn other() -> ObjKey {
        ObjKey::new(1, 1, Namespace::Vol, b"other".to_vec(), 0)
    }

    fn crc_of(idx: &Index, k: &ObjKey, lb: u64) -> Loc {
        idx.objects.get(k).map_or(Loc::Hole, |o| o.lookup(lb))
    }

    /// Replaying over a fuzzy checkpoint written after an absorb moved a
    /// block (01-implementation-notes.md I149): the source no longer maps it,
    /// so the deferred write waits; the block's new owner maps it with the
    /// write's checksum, so it is kept.
    #[test]
    fn a_deferred_write_follows_its_block_to_another_object() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        let d = deferred(9, 7, 72);
        let ROp::Deferred(w) = &d else { unreachable!() };
        let crc = w.crcs[0];
        // The checkpoint: `other` already holds block 72 with the new crc.
        idx.apply_op(&other(), &map(9, 72, vec![crc]), &mut fx);
        // Replay: the deferred write on key(), then the absorb.
        idx.apply_op(&key(), &d, &mut fx);
        assert!(fx.tentative.contains(&72));
        idx.apply_op(&key(), &ROp::Forget { lb: 9, n: 1 }, &mut fx);
        idx.apply_op(&other(), &map(9, 72, vec![crc]), &mut fx);
        assert!(
            fx.pending.contains_key(&72),
            "mapping a block again doesn't free it"
        );
        idx.settle_tentative(&mut fx);
        assert_eq!(fx.pending[&72][0], 7, "the write is kept");
        assert!(fx.tentative.is_empty());
    }

    /// A deferred write whose block was remapped later: the checkpoint
    /// maps the logical block elsewhere, so neither its crc nor the new
    /// block's data change; the old block was freed, so the write goes.
    #[test]
    fn a_deferred_write_to_a_block_since_remapped_is_dropped() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        idx.apply_op(&key(), &map(10, 184, vec![5]), &mut fx);
        idx.apply_op(&key(), &deferred(10, 7, 126), &mut fx);
        assert_eq!(
            crc_of(&idx, &key(), 10),
            Loc::Mapped {
                pblock: 184,
                crc: 5
            }
        );
        assert!(!fx.pending.contains_key(&184));
        idx.apply_op(&key(), &map(10, 184, vec![5]), &mut fx);
        idx.settle_tentative(&mut fx);
        assert!(fx.pending.is_empty(), "block 126 belongs to no one");
        // Reused for other data by another object: dropped too.
        idx.apply_op(&key(), &deferred(10, 7, 126), &mut fx);
        idx.apply_op(&other(), &map(0, 126, vec![99]), &mut fx);
        idx.settle_tentative(&mut fx);
        assert!(fx.pending.is_empty(), "block 126 holds other data now");
    }

    /// A record from before deferred writes named their blocks replays as
    /// it did: onto whatever block the object maps, skipping holes.
    #[test]
    fn an_old_deferred_record_goes_where_the_object_maps() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        idx.apply_op(&key(), &map(0, 40, vec![1]), &mut fx);
        let old = ROp::Deferred(Box::new(DeferredWrite {
            lb: 0,
            data: vec![3; 2 * crate::BLOCK],
            crcs: vec![8, 9],
            pbs: Vec::new(),
        }));
        idx.apply_op(&key(), &old, &mut fx);
        assert_eq!(crc_of(&idx, &key(), 0), Loc::Mapped { pblock: 40, crc: 8 });
        assert_eq!(fx.pending.keys().copied().collect::<Vec<_>>(), vec![40]);
        assert!(fx.tentative.is_empty());
        let mut e = Enc::new();
        old.encode(&mut e);
        assert_eq!(e.as_slice()[0], 13, "written with its blocks");
        let mut b = e.into_vec();
        // Tag 4: a record written before the blocks, without them.
        b[0] = 4;
        b.truncate(b.len() - 4);
        assert_eq!(ROp::decode(&mut Dec::new(&b)).unwrap(), old);
    }

    /// Changing an object marks its page for the next checkpoint (D105).
    #[test]
    fn changes_mark_their_page() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        let k = |n: &[u8]| ObjKey::new(1, 1, Namespace::Vol, n.to_vec(), 0);
        idx.bounds.insert(k(b"m"));
        idx.apply_op(&k(b"a"), &ROp::SetSize(1), &mut fx);
        idx.apply_op(&k(b"m"), &ROp::SetSize(1), &mut fx);
        idx.apply_op(&k(b"z"), &ROp::SetSize(1), &mut fx);
        assert_eq!(idx.take_dirty(), vec![None, Some(k(b"m"))]);
        assert_eq!(idx.take_dirty(), Vec::<Option<ObjKey>>::new());
    }

    #[test]
    fn encode_round_trip() {
        let mut idx = Index::default();
        let mut fx = Effects::default();
        let l = RList {
            key: key(),
            ops: vec![
                ROp::Map {
                    lb: 3,
                    pblock: 7,
                    crcs: vec![1, 2],
                },
                ROp::SetSize(20000),
                ROp::SetAttr(b"a".to_vec(), b"b".to_vec()),
                ROp::KvPut(b"x".to_vec(), b"y".to_vec()),
                ROp::KvPut(b"z".to_vec(), b"w".to_vec()),
                ROp::KvDelRange(b"y".to_vec(), b"zz".to_vec()),
                ROp::SetRevision(3),
            ],
        };
        let mut e = Enc::new();
        l.encode(&mut e);
        let back = RList::decode(&mut Dec::new(e.as_slice())).unwrap();
        assert_eq!(back, l);
        idx.apply(&l, &mut fx);
        assert_eq!(idx.objects[&key()].kv.len(), 1);
        let mut e = Enc::new();
        idx.encode(&mut e);
        let back = Index::decode(&mut Dec::new(e.as_slice())).unwrap();
        assert_eq!(back, idx);
    }
}
