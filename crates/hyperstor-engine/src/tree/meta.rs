//! The metadata tree (08-engine.md §7.6, D416, D419, D439–D441; HS22 X3):
//! a copy-on-write B+tree of byte keys and values, holding each object's
//! record, attributes and key–value entries, one entry each.
//!
//! Pages are slotted: a 2-byte slot per entry from the front of the page,
//! the entries from the back.
//!
//! | Page | Entry |
//! |---|---|
//! | [`Kind::MetaLeaf`] | key length u16, key, then a tag u8: 0 and the value's length u16 and bytes, 1 and the value's length u64 and first overflow page u64, or (with child checksums) 2 and those and the first page's checksum u32 |
//! | [`Kind::SlottedInner`] | key length u16, key, child page u64, and with child checksums the child's checksum u32; entry `i` covers keys from its own to the next's, the first from every key below |
//! | [`Kind::Overflow`] | next page u64 (0 at the end), bytes here u16, with child checksums the next page's checksum u32, bytes |
//!
//! With child checksums (D452), every link carries the checksum the page
//! it names was sealed with: inner nodes' are recorded when a checkpoint
//! seals the pages it changed from the leaves up; overflow pages, written
//! once, are sealed as they are written, last first.
//!
//! Values over [`INLINE`] bytes go to overflow pages, written once and
//! dropped whole when replaced (D441). Inner nodes leave the `BUFFERED`
//! flag clear: the Bε-tree's messages come later (D416).

use super::cow::{Cow, PageAlloc};
use super::page::{self, HEADER, Header, Kind, PAGE, PAYLOAD};
use crate::{BlockDev, EngineError};
use std::sync::Arc;

/// The longest key: two entries always fit a page.
pub const MAX_KEY: usize = 1900;
/// Values longer go to overflow pages.
pub const INLINE: usize = 1024;
/// Bytes of a value an overflow page holds.
const fn over_data(crcs: bool) -> usize {
    PAYLOAD - if crcs { 14 } else { 10 }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Val {
    Inline(Vec<u8>),
    /// In overflow pages from `first`, whose checksum `crc` is where links
    /// keep them.
    Over {
        len: u64,
        first: u64,
        crc: Option<u32>,
    },
}

#[derive(Debug, Clone)]
struct Entry {
    key: Vec<u8>,
    val: Val,
}

impl Entry {
    fn size(&self) -> usize {
        2 + 2
            + self.key.len()
            + 1
            + match &self.val {
                Val::Inline(v) => 2 + v.len(),
                Val::Over { crc: None, .. } => 16,
                Val::Over { crc: Some(_), .. } => 20,
            }
    }
}

fn inner_size(k: &[u8], crcs: bool) -> usize {
    2 + 2 + k.len() + 8 + if crcs { 4 } else { 0 }
}

/// What a checkpoint leaves to record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MetaRoot {
    pub tree: u64,
    pub height: u8,
    pub generation: u32,
    /// Whether links carry the checksums of the pages they name (D452).
    /// Not encoded with the root; the shard's superblock says it.
    pub child_crcs: bool,
    /// The checksum the top page was sealed with, where known.
    pub crc: Option<u32>,
}

/// An inner entry: first key, child page, and the child's checksum (0
/// until sealed, and where links don't keep them).
type InnerEntry = (Vec<u8>, u64, u32);

/// A key and its value.
pub type Pair = (Vec<u8>, Vec<u8>);

/// A descent: the inner steps, the leaf, and the next leaf's first key.
type Descent = (Vec<Step>, u64, Option<Vec<u8>>);

#[derive(Clone, Copy)]
struct Step {
    pno: u64,
    idx: usize,
}

pub struct MetaTree {
    cow: Cow,
    root: u64,
    height: u8,
    child_crcs: bool,
    root_crc: Option<u32>,
}

fn u16_at(p: &[u8], at: usize) -> usize {
    u16::from_le_bytes([p[at], p[at + 1]]) as usize
}

fn u64_at(p: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(p[at..at + 8].try_into().unwrap())
}

fn u32_at(p: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(p[at..at + 4].try_into().unwrap())
}

fn read_leaf(p: &[u8], pno: u64) -> Result<Vec<Entry>, EngineError> {
    let h = page::parse(p, pno)?;
    if h.kind != Kind::MetaLeaf {
        return Err(EngineError::Corrupt(format!(
            "metadata page {pno}: a {:?} where a leaf belongs",
            h.kind
        )));
    }
    let bad = || EngineError::Corrupt(format!("metadata leaf {pno}: entries overrun the page"));
    let mut out = Vec::with_capacity(h.count as usize);
    for i in 0..h.count as usize {
        let at = u16_at(p, HEADER + 2 * i);
        if at + 3 > PAGE {
            return Err(bad());
        }
        let kl = u16_at(p, at);
        let key = p.get(at + 2..at + 2 + kl).ok_or_else(bad)?.to_vec();
        let t = at + 2 + kl;
        let val = match p.get(t).ok_or_else(bad)? {
            0 => {
                let vl = u16_at(p, t + 1);
                Val::Inline(p.get(t + 3..t + 3 + vl).ok_or_else(bad)?.to_vec())
            }
            1 => {
                p.get(t + 1..t + 17).ok_or_else(bad)?;
                Val::Over {
                    len: u64_at(p, t + 1),
                    first: u64_at(p, t + 9),
                    crc: None,
                }
            }
            2 => {
                p.get(t + 1..t + 21).ok_or_else(bad)?;
                Val::Over {
                    len: u64_at(p, t + 1),
                    first: u64_at(p, t + 9),
                    crc: Some(u32_at(p, t + 17)),
                }
            }
            v => {
                return Err(EngineError::Corrupt(format!(
                    "metadata leaf {pno}: value tag {v}"
                )));
            }
        };
        out.push(Entry { key, val });
    }
    if out.windows(2).any(|w| w[0].key >= w[1].key) {
        return Err(EngineError::Corrupt(format!(
            "metadata leaf {pno}: keys out of order"
        )));
    }
    Ok(out)
}

fn write_leaf(buf: &mut [u8], generation: u32, entries: &[Entry]) {
    buf.fill(0);
    Header::new(Kind::MetaLeaf, 0, entries.len() as u16, generation).put(buf);
    let mut end = PAGE;
    for (i, e) in entries.iter().enumerate() {
        let n = e.size() - 2;
        end -= n;
        let mut at = end;
        buf[at..at + 2].copy_from_slice(&(e.key.len() as u16).to_le_bytes());
        at += 2;
        buf[at..at + e.key.len()].copy_from_slice(&e.key);
        at += e.key.len();
        match &e.val {
            Val::Inline(v) => {
                buf[at] = 0;
                buf[at + 1..at + 3].copy_from_slice(&(v.len() as u16).to_le_bytes());
                buf[at + 3..at + 3 + v.len()].copy_from_slice(v);
            }
            Val::Over { len, first, crc } => {
                buf[at] = if crc.is_some() { 2 } else { 1 };
                buf[at + 1..at + 9].copy_from_slice(&len.to_le_bytes());
                buf[at + 9..at + 17].copy_from_slice(&first.to_le_bytes());
                if let Some(c) = crc {
                    buf[at + 17..at + 21].copy_from_slice(&c.to_le_bytes());
                }
            }
        }
        buf[HEADER + 2 * i..HEADER + 2 * i + 2].copy_from_slice(&(end as u16).to_le_bytes());
    }
    assert!(
        HEADER + 2 * entries.len() <= end,
        "a metadata leaf overflowed"
    );
}

fn read_inner(p: &[u8], pno: u64, level: u8, crcs: bool) -> Result<Vec<InnerEntry>, EngineError> {
    let h = page::parse(p, pno)?;
    if h.kind != Kind::SlottedInner || h.level != level || h.count == 0 {
        return Err(EngineError::Corrupt(format!(
            "metadata page {pno}: a {:?} at level {} with {} entries where an inner node of level {level} belongs",
            h.kind, h.level, h.count
        )));
    }
    let mut out = Vec::with_capacity(h.count as usize);
    for i in 0..h.count as usize {
        let at = u16_at(p, HEADER + 2 * i);
        let kl = u16_at(p, at);
        let bad = || EngineError::Corrupt(format!("metadata page {pno}: entries overrun"));
        let key = p.get(at + 2..at + 2 + kl).ok_or_else(bad)?.to_vec();
        p.get(at + 2 + kl..at + 2 + kl + inner_size(&[], crcs) - 4)
            .ok_or_else(bad)?;
        let crc = if crcs { u32_at(p, at + 10 + kl) } else { 0 };
        out.push((key, u64_at(p, at + 2 + kl), crc));
    }
    Ok(out)
}

fn write_inner(buf: &mut [u8], level: u8, generation: u32, entries: &[InnerEntry], crcs: bool) {
    buf.fill(0);
    Header::new(Kind::SlottedInner, level, entries.len() as u16, generation).put(buf);
    let mut end = PAGE;
    for (i, (k, child, crc)) in entries.iter().enumerate() {
        end -= inner_size(k, crcs) - 2;
        buf[end..end + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
        buf[end + 2..end + 2 + k.len()].copy_from_slice(k);
        buf[end + 2 + k.len()..end + 10 + k.len()].copy_from_slice(&child.to_le_bytes());
        if crcs {
            buf[end + 10 + k.len()..end + 14 + k.len()].copy_from_slice(&crc.to_le_bytes());
        }
        buf[HEADER + 2 * i..HEADER + 2 * i + 2].copy_from_slice(&(end as u16).to_le_bytes());
    }
    assert!(
        HEADER + 2 * entries.len() <= end,
        "a metadata inner node overflowed"
    );
}

/// The entry of `entries` whose range holds `key`.
/// Entry `i`'s key on a slotted page (leaf or inner), read in place.
fn slot_key(p: &[u8], i: usize, pno: u64) -> Result<(usize, &[u8]), EngineError> {
    let at = u16_at(p, HEADER + 2 * i);
    let bad = || EngineError::Corrupt(format!("metadata page {pno}: entries overrun the page"));
    if at + 2 > PAGE {
        return Err(bad());
    }
    let kl = u16_at(p, at);
    Ok((at, p.get(at + 2..at + 2 + kl).ok_or_else(bad)?))
}

/// An inner entry found: its index, child, the child's checksum where
/// links keep them, and the next entry's key.
type Found = (usize, u64, Option<u32>, Option<Vec<u8>>);

/// The inner entry whose range holds `key`, searched on the page: its
/// index, child, the child's checksum where links keep them, and the next
/// entry's key (the end of its range).
fn inner_search(
    p: &[u8],
    count: usize,
    key: &[u8],
    pno: u64,
    crcs: bool,
) -> Result<Found, EngineError> {
    // The first entry whose key is above `key`, less one.
    let (mut lo, mut hi) = (0, count);
    while lo < hi {
        let mid = (lo + hi) / 2;
        if slot_key(p, mid, pno)?.1 <= key {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let idx = lo.saturating_sub(1);
    let (at, k) = slot_key(p, idx, pno)?;
    if at + inner_size(k, crcs) - 2 > PAGE {
        return Err(EngineError::Corrupt(format!(
            "metadata page {pno}: entries overrun the page"
        )));
    }
    let child = u64_at(p, at + 2 + k.len());
    let crc = crcs.then(|| u32_at(p, at + 10 + k.len()));
    let next = if idx + 1 < count {
        Some(slot_key(p, idx + 1, pno)?.1.to_vec())
    } else {
        None
    };
    Ok((idx, child, crc, next))
}

/// Where `key`'s entry starts on a leaf page, if it has one.
fn leaf_search(p: &[u8], count: usize, key: &[u8], pno: u64) -> Result<Option<usize>, EngineError> {
    let (mut lo, mut hi) = (0, count);
    while lo < hi {
        let mid = (lo + hi) / 2;
        let (at, k) = slot_key(p, mid, pno)?;
        match k.cmp(key) {
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
            std::cmp::Ordering::Equal => return Ok(Some(at)),
        }
    }
    Ok(None)
}

/// Cuts `items` into pieces each at most a page's payload by `size`.
fn split_by<T: Clone>(items: Vec<T>, size: impl Fn(&T) -> usize) -> Vec<Vec<T>> {
    let total: usize = items.iter().map(&size).sum();
    if total <= PAYLOAD {
        return vec![items];
    }
    let parts = total.div_ceil(PAYLOAD * 3 / 4).max(2);
    let target = total / parts;
    let mut out: Vec<Vec<T>> = Vec::new();
    let (mut cur, mut bytes) = (Vec::new(), 0);
    for it in items {
        let n = size(&it);
        if bytes + n > PAYLOAD && !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
            bytes = 0;
        }
        cur.push(it);
        bytes += n;
        if bytes >= target {
            out.push(std::mem::take(&mut cur));
            bytes = 0;
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

impl MetaTree {
    pub fn open(
        dev: Arc<dyn BlockDev>,
        seed: u32,
        alloc: Box<dyn PageAlloc>,
        frames: usize,
        root: MetaRoot,
    ) -> Self {
        MetaTree {
            cow: Cow::new(dev, seed, alloc, frames, root.generation),
            root: root.tree,
            height: root.height,
            child_crcs: root.child_crcs,
            root_crc: root.crc,
        }
    }

    /// The top page's checksum, to check it against where links keep them.
    fn want_root(&self) -> Option<u32> {
        self.root_crc.filter(|_| self.child_crcs)
    }

    fn descend(&mut self, key: &[u8]) -> Result<Descent, EngineError> {
        let mut path = Vec::with_capacity(self.height as usize);
        let (mut pno, mut hi) = (self.root, None);
        let mut want = self.want_root();
        for level in (1..=self.height).rev() {
            // Searched on the page: nothing copied or decoded.
            let f = self.cow.read_sealed(pno, want)?;
            let p = self.cow.pool.page(f);
            let h = page::parse(p, pno)?;
            if h.kind != Kind::SlottedInner || h.level != level || h.count == 0 {
                return Err(EngineError::Corrupt(format!(
                    "metadata page {pno}: a {:?} at level {} with {} entries where an inner node of level {level} belongs",
                    h.kind, h.level, h.count
                )));
            }
            let (idx, child, crc, next) =
                inner_search(p, h.count as usize, key, pno, self.child_crcs)?;
            if next.is_some() {
                hi = next;
            }
            path.push(Step { pno, idx });
            pno = child;
            want = crc;
        }
        // The leaf, checked against its parent's record; the caller reads
        // it next, from the cache.
        self.cow.read_sealed(pno, want)?;
        Ok((path, pno, hi))
    }

    /// Points the entry `path.last()` names at `child` instead, in place,
    /// for a page copied this interval; up to the root as pages above
    /// are copied in turn.
    fn repoint(&mut self, path: &[Step], child: u64) -> Result<(), EngineError> {
        let Some((step, up)) = path.split_last() else {
            self.root = child;
            return Ok(());
        };
        let generation = self.cow.generation;
        let (pno, f) = self.cow.writable(step.pno)?;
        let pg = self.cow.pool.page_mut(f);
        let (at, k) = slot_key(pg, step.idx, pno)?;
        let c = at + 2 + k.len();
        pg[c..c + 8].copy_from_slice(&child.to_le_bytes());
        pg[12..16].copy_from_slice(&generation.to_le_bytes());
        if pno != step.pno {
            self.repoint(up, pno)?;
        }
        Ok(())
    }

    /// Replaces an inline value of the same length in place, the leaf's
    /// entries and layout unchanged: what rewriting an object's record
    /// (size, revision) on every write is. `false` where it can't.
    fn put_in_place(&mut self, key: &[u8], value: &[u8]) -> Result<bool, EngineError> {
        if self.root == 0 {
            return Ok(false);
        }
        let (path, leaf, _) = self.descend(key)?;
        let f = self.cow.read(leaf)?;
        let p = self.cow.pool.page(f);
        let h = page::parse(p, leaf)?;
        if h.kind != Kind::MetaLeaf {
            return Ok(false);
        }
        let Some(at) = leaf_search(p, h.count as usize, key, leaf)? else {
            return Ok(false);
        };
        let t = at + 2 + key.len();
        if p.get(t) != Some(&0) || t + 3 + value.len() > PAGE || u16_at(p, t + 1) != value.len() {
            return Ok(false);
        }
        let generation = self.cow.generation;
        let (pno, nf) = self.cow.writable(leaf)?;
        let pg = self.cow.pool.page_mut(nf);
        pg[t + 3..t + 3 + value.len()].copy_from_slice(value);
        pg[12..16].copy_from_slice(&generation.to_le_bytes());
        if pno != leaf {
            self.repoint(&path, pno)?;
        }
        Ok(true)
    }

    fn leaf(&mut self, pno: u64) -> Result<Vec<Entry>, EngineError> {
        let p = self.cow.copy_of(pno)?;
        read_leaf(&p, pno)
    }

    fn value(&mut self, v: &Val) -> Result<Vec<u8>, EngineError> {
        match v {
            Val::Inline(b) => Ok(b.clone()),
            Val::Over { len, first, crc } => {
                let crcs = crc.is_some();
                let mut out = Vec::with_capacity(*len as usize);
                let (mut pno, mut want) = (*first, *crc);
                while pno != 0 {
                    let p = self.cow.copy_sealed(pno, want)?;
                    let h = page::parse(&p, pno)?;
                    if h.kind != Kind::Overflow {
                        return Err(EngineError::Corrupt(format!(
                            "metadata page {pno}: a {:?} in a value's chain",
                            h.kind
                        )));
                    }
                    let n = u16_at(&p, HEADER + 8).min(over_data(crcs));
                    let data = PAYLOAD - over_data(crcs);
                    out.extend_from_slice(&p[HEADER + data..HEADER + data + n]);
                    pno = u64_at(&p, HEADER);
                    want = crcs.then(|| u32_at(&p, HEADER + 10));
                }
                if out.len() as u64 != *len {
                    return Err(EngineError::Corrupt(format!(
                        "a metadata value's chain holds {} bytes, not {len}",
                        out.len()
                    )));
                }
                Ok(out)
            }
        }
    }

    /// The overflow pages of a value, read to find them, each with the
    /// checksum the link to it records where links keep them.
    fn chain(&mut self, v: &Val) -> Result<Vec<(u64, Option<u32>)>, EngineError> {
        let mut out = Vec::new();
        if let Val::Over { first, crc, .. } = v {
            let (mut pno, mut want) = (*first, *crc);
            while pno != 0 {
                out.push((pno, want));
                let p = self.cow.copy_sealed(pno, want)?;
                pno = u64_at(&p, HEADER);
                want = crc.map(|_| u32_at(&p, HEADER + 10));
            }
        }
        Ok(out)
    }

    fn drop_value(&mut self, v: &Val) -> Result<(), EngineError> {
        for (p, _) in self.chain(v)? {
            self.cow.drop_page(p);
        }
        Ok(())
    }

    fn store_value(&mut self, key: &[u8], value: &[u8]) -> Result<Val, EngineError> {
        if value.len() <= INLINE && key.len() + value.len() <= MAX_KEY {
            return Ok(Val::Inline(value.to_vec()));
        }
        let generation = self.cow.generation;
        let crcs = self.child_crcs;
        let (mut next, mut next_crc) = (0u64, 0u32);
        let data = PAYLOAD - over_data(crcs);
        // Last piece first, so each page names the one after it, and with
        // child checksums the checksum it was sealed with: written once,
        // a page is sealed as it is written.
        let pieces: Vec<&[u8]> = value.chunks(over_data(crcs)).collect();
        for piece in pieces.iter().rev() {
            let (pno, f) = self.cow.new_page()?;
            let pg = self.cow.pool.page_mut(f);
            Header::new(Kind::Overflow, 0, 0, generation).put(pg);
            pg[HEADER..HEADER + 8].copy_from_slice(&next.to_le_bytes());
            pg[HEADER + 8..HEADER + 10].copy_from_slice(&(piece.len() as u16).to_le_bytes());
            if crcs {
                pg[HEADER + 10..HEADER + 14].copy_from_slice(&next_crc.to_le_bytes());
            }
            pg[HEADER + data..HEADER + data + piece.len()].copy_from_slice(piece);
            if crcs {
                next_crc = self.cow.pool.seal(f);
            }
            next = pno;
        }
        Ok(Val::Over {
            len: value.len() as u64,
            first: next,
            crc: crcs.then_some(next_crc),
        })
    }

    /// The value under `key`.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        if self.root == 0 {
            return Ok(None);
        }
        let (_, leaf, _) = self.descend(key)?;
        // An inline value is read from the page as it is.
        {
            let f = self.cow.read(leaf)?;
            let p = self.cow.pool.page(f);
            let h = page::parse(p, leaf)?;
            if h.kind == Kind::MetaLeaf {
                let Some(at) = leaf_search(p, h.count as usize, key, leaf)? else {
                    return Ok(None);
                };
                let t = at + 2 + key.len();
                if p.get(t) == Some(&0) {
                    let vl = u16_at(p, t + 1);
                    let v = p.get(t + 3..t + 3 + vl).ok_or_else(|| {
                        EngineError::Corrupt(format!(
                            "metadata leaf {leaf}: entries overrun the page"
                        ))
                    })?;
                    return Ok(Some(v.to_vec()));
                }
            }
        }
        let entries = self.leaf(leaf)?;
        match entries.binary_search_by(|e| e.key.as_slice().cmp(key)) {
            Ok(i) => Ok(Some(self.value(&entries[i].val.clone())?)),
            Err(_) => Ok(None),
        }
    }

    /// Sets `key` to `value`.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), EngineError> {
        if key.len() > MAX_KEY {
            return Err(EngineError::Corrupt(format!(
                "a metadata key of {} bytes, over {MAX_KEY}",
                key.len()
            )));
        }
        if value.len() <= INLINE
            && key.len() + value.len() <= MAX_KEY
            && self.put_in_place(key, value)?
        {
            return Ok(());
        }
        let val = self.store_value(key, value)?;
        let e = Entry {
            key: key.to_vec(),
            val,
        };
        if self.root == 0 {
            let (pno, _) = self.cow.new_page()?;
            self.write_leaf_page(pno, &[e])?;
            self.root = pno;
            self.height = 0;
            return Ok(());
        }
        let (path, leaf, _) = self.descend(key)?;
        let mut entries = self.leaf(leaf)?;
        match entries.binary_search_by(|x| x.key.as_slice().cmp(key)) {
            Ok(i) => {
                let old = std::mem::replace(&mut entries[i], e);
                self.drop_value(&old.val)?;
            }
            Err(i) => entries.insert(i, e),
        }
        self.store_leaf(&path, leaf, entries)
    }

    /// Removes `key`.
    pub fn delete(&mut self, key: &[u8]) -> Result<(), EngineError> {
        self.delete_range(key, &[key, &[0u8][..]].concat())
    }

    /// Removes every key in `[lo, hi)`.
    pub fn delete_range(&mut self, lo: &[u8], hi: &[u8]) -> Result<(), EngineError> {
        let mut from = lo.to_vec();
        while self.root != 0 && from.as_slice() < hi {
            let (path, leaf, next) = self.descend(&from)?;
            let entries = self.leaf(leaf)?;
            let (gone, kept): (Vec<Entry>, Vec<Entry>) = entries
                .into_iter()
                .partition(|e| e.key.as_slice() >= lo && e.key.as_slice() < hi);
            let changed = !gone.is_empty();
            for e in &gone {
                self.drop_value(&e.val)?;
            }
            if changed {
                self.store_leaf(&path, leaf, kept)?;
            }
            match next {
                Some(k) if k.as_slice() < hi => from = k,
                _ => break,
            }
        }
        self.collapse()
    }

    /// Every (key, value) in `[lo, hi)`, in order; `hi` empty for no end.
    pub fn scan(&mut self, lo: &[u8], hi: &[u8]) -> Result<Vec<Pair>, EngineError> {
        let mut out = Vec::new();
        if self.root == 0 {
            return Ok(out);
        }
        let mut from = lo.to_vec();
        loop {
            let (_, leaf, next) = self.descend(&from)?;
            for e in self.leaf(leaf)? {
                if e.key.as_slice() >= lo && (hi.is_empty() || e.key.as_slice() < hi) {
                    let v = self.value(&e.val)?;
                    out.push((e.key, v));
                }
            }
            match next {
                Some(k) if hi.is_empty() || k.as_slice() < hi => from = k,
                _ => break,
            }
        }
        Ok(out)
    }

    fn write_leaf_page(&mut self, pno: u64, entries: &[Entry]) -> Result<(), EngineError> {
        let mut buf = vec![0u8; PAGE];
        write_leaf(&mut buf, self.cow.generation, entries);
        let f = self.cow.read(pno)?;
        self.cow.pool.page_mut(f).copy_from_slice(&buf);
        Ok(())
    }

    fn write_inner_page(
        &mut self,
        pno: u64,
        level: u8,
        entries: &[InnerEntry],
    ) -> Result<(), EngineError> {
        let mut buf = vec![0u8; PAGE];
        write_inner(
            &mut buf,
            level,
            self.cow.generation,
            entries,
            self.child_crcs,
        );
        let f = self.cow.read(pno)?;
        self.cow.pool.page_mut(f).copy_from_slice(&buf);
        Ok(())
    }

    fn store_leaf(
        &mut self,
        path: &[Step],
        leaf: u64,
        entries: Vec<Entry>,
    ) -> Result<(), EngineError> {
        if entries.is_empty() {
            self.cow.drop_page(leaf);
            return self.replace(path, Vec::new());
        }
        let parts = split_by(entries, Entry::size);
        let mut children = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let pno = if i == 0 {
                self.cow.writable(leaf)?.0
            } else {
                self.cow.new_page()?.0
            };
            self.write_leaf_page(pno, part)?;
            // Its checksum is recorded when it is sealed.
            children.push((part[0].key.clone(), pno, 0));
        }
        self.replace(path, children)
    }

    /// Replaces the child entry `path.last()` points at with `children`,
    /// copying the path up to the root.
    fn replace(&mut self, path: &[Step], children: Vec<InnerEntry>) -> Result<(), EngineError> {
        let crcs = self.child_crcs;
        let Some((step, up)) = path.split_last() else {
            match children.len() {
                0 => {
                    self.root = 0;
                    self.height = 0;
                }
                1 => {
                    self.root = children[0].1;
                    self.root_crc = Some(children[0].2);
                }
                _ => {
                    let mut level = self.height + 1;
                    let mut nodes = children;
                    while nodes.len() > 1 {
                        let mut ups = Vec::new();
                        for part in split_by(nodes, |(k, _, _)| inner_size(k, crcs)) {
                            let (pno, _) = self.cow.new_page()?;
                            self.write_inner_page(pno, level, &part)?;
                            ups.push((part[0].0.clone(), pno, 0));
                        }
                        nodes = ups;
                        level += 1;
                    }
                    self.root = nodes[0].1;
                    self.height = level - 1;
                }
            }
            return Ok(());
        };
        let (pno, _) = self.cow.writable(step.pno)?;
        let p = self.cow.copy_of(pno)?;
        let level = page::parse(&p, pno)?.level;
        let mut entries = read_inner(&p, pno, level, crcs)?;
        let lower = entries[step.idx].0.clone();
        let mut children = children;
        if let Some(first) = children.first_mut() {
            // The entry keeps its lower bound.
            if lower < first.0 {
                first.0 = lower;
            }
        }
        entries.splice(step.idx..=step.idx, children);
        if entries.is_empty() {
            self.cow.drop_page(pno);
            return self.replace(up, Vec::new());
        }
        let parts = split_by(entries, |(k, _, _)| inner_size(k, crcs));
        let mut out = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let p = if i == 0 { pno } else { self.cow.new_page()?.0 };
            self.write_inner_page(p, level, part)?;
            out.push((part[0].0.clone(), p, 0));
        }
        self.replace(up, out)
    }

    fn collapse(&mut self) -> Result<(), EngineError> {
        while self.height > 0 {
            let p = self.cow.copy_of(self.root)?;
            let entries = read_inner(&p, self.root, self.height, self.child_crcs)?;
            if entries.len() != 1 {
                break;
            }
            self.cow.drop_page(self.root);
            self.root = entries[0].1;
            self.root_crc = Some(entries[0].2);
            self.height -= 1;
        }
        Ok(())
    }

    pub fn root(&self) -> MetaRoot {
        MetaRoot {
            tree: self.root,
            height: self.height,
            generation: self.cow.generation,
            child_crcs: self.child_crcs,
            crc: self.root_crc,
        }
    }

    /// Writes every changed page and makes them durable; the caller
    /// records the root, then calls [`MetaTree::durable`].
    pub fn checkpoint(&mut self) -> Result<MetaRoot, EngineError> {
        self.seal_tree();
        self.cow.checkpoint()?;
        Ok(self.root())
    }

    /// With child checksums (D452), seals the pages changed this interval
    /// from the leaves up, each inner node recording its children's
    /// before it is sealed, and keeps the top page's. Every changed
    /// page's parent changed too, so only changed pages are visited;
    /// overflow pages were sealed when written.
    fn seal_tree(&mut self) {
        if !self.child_crcs || self.root == 0 || !self.cow.is_fresh(self.root) {
            return;
        }
        self.root_crc = Some(self.seal_page(self.root, self.height));
    }

    fn seal_page(&mut self, pno: u64, level: u8) -> u32 {
        // Pages changed this interval are dirty, so cached until written.
        let cached = "a page written this interval is cached";
        if level > 0 {
            let f = self.cow.read(pno).expect(cached);
            let n = self.cow.pool.header(f).expect(cached).count as usize;
            for i in 0..n {
                let f = self.cow.read(pno).expect(cached);
                let (at, k) = slot_key(self.cow.pool.page(f), i, pno).expect(cached);
                let c = at + 2 + k.len();
                let child = u64_at(self.cow.pool.page(f), c);
                if self.cow.is_fresh(child) {
                    let crc = self.seal_page(child, level - 1);
                    let f = self.cow.read(pno).expect(cached);
                    self.cow.pool.page_mut(f)[c + 8..c + 12].copy_from_slice(&crc.to_le_bytes());
                }
            }
        }
        let f = self.cow.read(pno).expect(cached);
        self.cow.pool.seal(f)
    }

    /// Sets the page cache's size, in pages (D442).
    pub fn set_cache(&mut self, frames: usize) {
        self.cow.pool.set_capacity(frames);
    }

    /// Whether dirty pages call for a checkpoint (D442).
    pub fn pressure(&self) -> bool {
        self.cow.pressure()
    }

    /// The page cache's counters, and pages cached and dirty.
    pub fn cache(&self) -> (super::pool::PoolStats, usize, usize) {
        let (cached, dirty) = self.cow.pool.cached();
        (self.cow.pool.stats(), cached, dirty)
    }

    /// Ends a checkpoint interval without writing (D444): the root to
    /// record and the pages to write before it is.
    pub fn stage(&mut self) -> (MetaRoot, Vec<(u64, crate::WriteBuf)>) {
        self.seal_tree();
        let w = self.cow.stage();
        (self.root(), w)
    }

    /// The pages [`Self::stage`] gave out are written: evictable again.
    pub fn written(&mut self) {
        self.cow.written();
    }

    pub fn durable(&mut self) {
        self.cow.durable();
    }

    /// Pages replaced since the last durable checkpoint, which it names.
    pub fn held_pages(&self) -> Vec<u64> {
        self.cow.held().collect()
    }

    /// Reads no index page from the device while `on` (D462).
    pub fn set_no_reads(&mut self, on: bool) {
        self.cow.pool.set_no_reads(on);
    }

    /// Whether any page was missed while reads were off (D462).
    pub fn has_misses(&self) -> bool {
        self.cow.pool.has_misses()
    }

    /// Pages missed while reads were off (D462).
    pub fn take_misses(&mut self) -> Vec<(u64, Option<u32>)> {
        self.cow.pool.take_misses()
    }

    /// Takes in a page read elsewhere ([`super::pool::Pool::insert_read`]).
    pub fn insert_read(
        &mut self,
        pno: u64,
        bytes: &[u8],
        want: Option<u32>,
    ) -> Result<bool, EngineError> {
        self.cow.pool.insert_read(pno, bytes, want)
    }

    /// Pages replaced or dropped since the last checkpoint (I536).
    pub fn retired_pages(&self) -> Vec<u64> {
        self.cow.retired_pages().to_vec()
    }

    /// Every page the tree uses: inner nodes, leaves and value chains.
    pub fn pages(&mut self) -> Result<Vec<u64>, EngineError> {
        Ok(self.links()?.into_iter().map(|(p, _)| p).collect())
    }

    /// Every page the tree uses, each with the checksum the link to it
    /// records where links keep them (D452): what deep scrub checks each
    /// page on the device against. Inner nodes and leaves are read,
    /// checked, to find their children and value chains.
    pub fn links(&mut self) -> Result<Vec<(u64, Option<u32>)>, EngineError> {
        let mut out = Vec::new();
        let crcs = self.child_crcs;
        let mut stack = if self.root == 0 {
            Vec::new()
        } else {
            vec![(self.root, self.want_root(), self.height)]
        };
        while let Some((pno, want, level)) = stack.pop() {
            out.push((pno, want));
            let p = self.cow.copy_sealed(pno, want)?;
            if level == 0 {
                for e in read_leaf(&p, pno)? {
                    out.extend(self.chain(&e.val)?);
                }
                continue;
            }
            for (_, child, crc) in read_inner(&p, pno, level, crcs)? {
                stack.push((child, crcs.then_some(crc), level - 1));
            }
        }
        Ok(out)
    }

    /// The tree's inner pages, read, and its leaves, named, each with the
    /// checksum the link to it records where links keep them: deep scrub's
    /// list at the start of a pass, which reads only inner pages (kept in
    /// the cache, D411). Value chains are found as scrub reads the leaves
    /// ([`MetaTree::check_on_device`]).
    pub fn links_shallow(&mut self) -> Result<Vec<(u64, Option<u32>)>, EngineError> {
        let mut out = Vec::new();
        let crcs = self.child_crcs;
        let mut stack = if self.root == 0 {
            Vec::new()
        } else {
            vec![(self.root, self.want_root(), self.height)]
        };
        while let Some((pno, want, level)) = stack.pop() {
            out.push((pno, want));
            if level == 0 {
                continue;
            }
            let p = self.cow.copy_sealed(pno, want)?;
            for (_, child, crc) in read_inner(&p, pno, level, crcs)? {
                stack.push((child, crcs.then_some(crc), level - 1));
            }
        }
        Ok(out)
    }

    /// The value-chain pages leaf `leaf` names, each with the checksum
    /// its link records, the leaf and chains read checked (from the cache
    /// where it holds them): what deep scrub looks a chain page up in.
    pub fn chains_of(
        &mut self,
        leaf: u64,
        want: Option<u32>,
    ) -> Result<Vec<(u64, Option<u32>)>, EngineError> {
        let p = self.cow.copy_sealed(leaf, want)?;
        // Its number may have gone to another kind of page since: it then
        // names no chain.
        if page::parse(&p, leaf)?.kind != Kind::MetaLeaf {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for e in read_leaf(&p, leaf)? {
            out.extend(self.chain(&e.val)?);
        }
        Ok(out)
    }

    /// Page `pno` as it is on the device, checked against its own checksum
    /// and `want` (D452): deep scrub's read, past the cache. Returns the
    /// pages it links to that [`MetaTree::links_shallow`] leaves out: a
    /// leaf's values' first overflow pages, an overflow page's next, each
    /// with its checksum where links keep them. A page changed since the
    /// last checkpoint isn't on the device yet: its links are read from
    /// the cache, since the pages they name (an object's values, say,
    /// under a record rewritten on every write) may be.
    pub fn check_on_device(
        &mut self,
        pno: u64,
        want: Option<u32>,
    ) -> Result<Vec<(u64, Option<u32>)>, EngineError> {
        let p = match self.cow.check_on_device(pno, want)? {
            Some(p) => p[..PAGE].to_vec(),
            None => self.cow.copy_of(pno)?,
        };
        let p = &p[..];
        let crcs = self.child_crcs;
        Ok(match page::parse(p, pno)?.kind {
            Kind::MetaLeaf => read_leaf(p, pno)?
                .into_iter()
                .filter_map(|e| match e.val {
                    Val::Over { first, crc, .. } if first != 0 => Some((first, crc)),
                    _ => None,
                })
                .collect(),
            Kind::Overflow => match u64_at(p, HEADER) {
                0 => Vec::new(),
                next => vec![(next, crcs.then(|| u32_at(p, HEADER + 10)))],
            },
            _ => Vec::new(),
        })
    }

    /// Writes page `pno` back to its place from the cache, if the cache
    /// holds it as its parent names it (D453); whether it did.
    pub fn rewrite(&mut self, pno: u64, want: Option<u32>) -> Result<bool, EngineError> {
        self.cow.rewrite(pno, want)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemDev;
    use std::cell::RefCell;
    use std::collections::{BTreeMap, BTreeSet};
    use std::rc::Rc;

    const PAGES: std::ops::Range<u64> = 16..20_000;

    struct Alloc(Rc<RefCell<BTreeSet<u64>>>);

    impl PageAlloc for Alloc {
        fn alloc(&mut self) -> Result<u64, EngineError> {
            self.0
                .borrow_mut()
                .pop_first()
                .ok_or_else(|| EngineError::Io(std::io::Error::other("out of pages")))
        }
        fn free(&mut self, pno: u64) {
            assert!(self.0.borrow_mut().insert(pno), "page {pno} freed twice");
        }
    }

    fn rng(seed: u64) -> impl FnMut(u64) -> u64 {
        let mut x = seed;
        move |m| {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1442695040888963407);
            (x >> 33) % m
        }
    }

    fn key(r: &mut impl FnMut(u64) -> u64) -> Vec<u8> {
        // Keys sharing prefixes, of very different lengths.
        let mut k = format!("obj{}/", r(6)).into_bytes();
        let n = if r(20) == 0 { 300 + r(1500) } else { r(30) };
        k.extend((0..n).map(|i| b'a' + ((i * 7 + r(3)) % 26) as u8));
        k
    }

    fn value(r: &mut impl FnMut(u64) -> u64) -> Vec<u8> {
        let n = match r(10) {
            0 => 1025 + r(20_000),
            1 => 0,
            _ => r(200),
        };
        (0..n)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(n as u8))
            .collect()
    }

    /// Random puts, deletes and range deletes of keys and values of every
    /// size, with checkpoints and crashes (one inside a checkpoint whose
    /// root was never recorded), against a sorted map; no page lost or
    /// used twice.
    #[test]
    fn the_metadata_tree_matches_a_model_across_crashes() {
        let seeds: u64 = std::env::var("HS_TREE_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);
        for seed in 1..=seeds {
            run(seed, 3000, false);
        }
    }

    /// The same with child checksums (D452): inner nodes, leaves and
    /// overflow pages read back after a crash are the ones their links name.
    #[test]
    fn a_metadata_tree_with_child_checksums_matches_a_model_across_crashes() {
        let seeds: u64 = std::env::var("HS_TREE_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);
        for seed in 1..=seeds {
            run(seed, 3000, true);
        }
    }

    /// A value's overflow page whose last write was lost leaves an older
    /// overflow page of the tree in its place, sealed for that place:
    /// without child checksums the value reads with the old bytes, with
    /// them it is refused (D452).
    #[test]
    fn a_stale_overflow_page_is_refused_with_child_checksums() {
        for child_crcs in [false, true] {
            let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
            let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
            let open =
                |root| MetaTree::open(dev.clone(), 11, Box::new(Alloc(free.clone())), 64, root);
            let mut t = open(MetaRoot {
                child_crcs,
                ..Default::default()
            });
            let old = vec![1u8; 3 * INLINE];
            t.put(b"v", &old).unwrap();
            t.checkpoint().unwrap();
            t.durable();
            let chain: Vec<u64> = t.links().unwrap().into_iter().map(|l| l.0).collect();
            let image: BTreeMap<u64, Vec<u8>> = chain
                .iter()
                .map(|&p| {
                    let mut b = vec![0u8; PAGE];
                    dev.read(p * PAGE as u64, &mut b).unwrap();
                    (p, b)
                })
                .collect();
            // Replaced twice: the first value's pages are freed once the
            // checkpoint after it is durable, then taken again, lowest
            // first.
            t.put(b"v", &vec![2u8; 3 * INLINE]).unwrap();
            t.checkpoint().unwrap();
            t.durable();
            let new = vec![3u8; 3 * INLINE];
            t.put(b"v", &new).unwrap();
            t.checkpoint().unwrap();
            t.durable();
            let new_root = t.root();
            let reused: Vec<u64> = t
                .links()
                .unwrap()
                .into_iter()
                .map(|l| l.0)
                .filter(|p| {
                    image
                        .get(p)
                        .is_some_and(|b| page::parse(b, *p).is_ok_and(|h| h.kind == Kind::Overflow))
                })
                .collect();
            let p = *reused.first().expect("an overflow page taken again");
            // That page's last write was lost.
            dev.write(p * PAGE as u64, &image[&p]).unwrap();
            drop(t);
            let mut t = open(new_root);
            let r = t.get(b"v");
            if child_crcs {
                assert!(
                    matches!(&r, Err(EngineError::Corrupt(m)) if m.contains("not the page its parent names")),
                    "{r:?}"
                );
            } else {
                assert_ne!(r.unwrap().as_deref(), Some(&new[..]), "read as if current");
            }
        }
    }

    fn run(seed: u64, steps: usize, child_crcs: bool) {
        let mut r = rng(seed);
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
        let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
        let open = |free: &Rc<RefCell<BTreeSet<u64>>>, root| {
            MetaTree::open(dev.clone(), 11, Box::new(Alloc(free.clone())), 8192, root)
        };
        let start = MetaRoot {
            child_crcs,
            ..Default::default()
        };
        let mut t = open(&free, start);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut durable = (start, BTreeMap::new());
        let (mut crashes, mut checkpoints) = (0, 0);
        for step in 0..steps {
            match r(12) {
                0..=5 => {
                    let (k, v) = (key(&mut r), value(&mut r));
                    t.put(&k, &v).unwrap();
                    model.insert(k, v);
                }
                // An existing key, a new value of its length: an object's
                // record rewritten, in place.
                10 | 11 => {
                    if let Some((k, v)) = model.iter().nth(r(model.len().max(1) as u64) as usize) {
                        let k = k.clone();
                        let v: Vec<u8> = (0..v.len()).map(|_| r(256) as u8).collect();
                        t.put(&k, &v).unwrap();
                        assert_eq!(
                            t.get(&k).unwrap().as_ref(),
                            Some(&v),
                            "seed {seed} step {step}"
                        );
                        model.insert(k, v);
                    }
                }
                6 | 7 => {
                    let k = match model.keys().nth(r(model.len().max(1) as u64) as usize) {
                        Some(k) if r(4) > 0 => k.clone(),
                        _ => key(&mut r),
                    };
                    t.delete(&k).unwrap();
                    model.remove(&k);
                }
                _ => {
                    let (a, b) = (key(&mut r), key(&mut r));
                    let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                    t.delete_range(&lo, &hi).unwrap();
                    model.retain(|k, _| k < &lo || k >= &hi);
                }
            }
            if r(20) == 0 {
                let k = match model.keys().nth(r(model.len().max(1) as u64) as usize) {
                    Some(k) if r(2) == 0 => k.clone(),
                    _ => key(&mut r),
                };
                assert_eq!(
                    t.get(&k).unwrap(),
                    model.get(&k).cloned(),
                    "seed {seed} step {step}"
                );
            }
            match r(100) {
                0..=2 => {
                    let root = t.checkpoint().unwrap();
                    durable = (root, model.clone());
                    t.durable();
                    checkpoints += 1;
                    let used: BTreeSet<u64> = t.pages().unwrap().into_iter().collect();
                    let f = free.borrow();
                    assert!(
                        used.is_disjoint(&f),
                        "seed {seed} step {step}: a page in use is free"
                    );
                    assert_eq!(
                        used.len() + f.len(),
                        PAGES.count(),
                        "seed {seed} step {step}: pages leaked"
                    );
                }
                3 => {
                    if r(2) == 0 {
                        t.checkpoint().unwrap();
                    }
                    drop(t);
                    let scratch = Rc::new(RefCell::new(BTreeSet::new()));
                    let used: BTreeSet<u64> = open(&scratch, durable.0)
                        .pages()
                        .unwrap()
                        .into_iter()
                        .collect();
                    *free.borrow_mut() = PAGES.filter(|p| !used.contains(p)).collect();
                    t = open(&free, durable.0);
                    model = durable.1.clone();
                    crashes += 1;
                    let all: BTreeMap<Vec<u8>, Vec<u8>> =
                        t.scan(&[], &[]).unwrap().into_iter().collect();
                    assert_eq!(all, model, "seed {seed} step {step} after a crash");
                }
                _ => {}
            }
        }
        let all: BTreeMap<Vec<u8>, Vec<u8>> = t.scan(&[], &[]).unwrap().into_iter().collect();
        assert_eq!(all, model, "seed {seed} at the end");
        assert!(checkpoints > 20 && crashes > 10, "{checkpoints} {crashes}");
    }
}
