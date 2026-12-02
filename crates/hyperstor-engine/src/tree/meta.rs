//! The metadata tree (08-engine.md §7.6, D416, D419, D439–D441; HS22 X3):
//! a copy-on-write B+tree of byte keys and values, holding each object's
//! record, attributes and key–value entries, one entry each.
//!
//! Pages are slotted: a 2-byte slot per entry from the front of the page,
//! the entries from the back.
//!
//! | Page | Entry |
//! |---|---|
//! | [`Kind::MetaLeaf`] | key length u16, key, then a tag u8: 0 and the value's length u16 and bytes, or 1 and the value's length u64 and first overflow page u64 |
//! | [`Kind::SlottedInner`] | key length u16, key, child page u64; entry `i` covers keys from its own to the next's, the first from every key below |
//! | [`Kind::Overflow`] | next page u64 (0 at the end), bytes here u16, bytes |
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
const OVER_DATA: usize = PAYLOAD - 10;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Val {
    Inline(Vec<u8>),
    Over { len: u64, first: u64 },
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
                Val::Over { .. } => 16,
            }
    }
}

fn inner_size(k: &[u8]) -> usize {
    2 + 2 + k.len() + 8
}

/// What a checkpoint leaves to record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MetaRoot {
    pub tree: u64,
    pub height: u8,
    pub generation: u32,
}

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
}

fn u16_at(p: &[u8], at: usize) -> usize {
    u16::from_le_bytes([p[at], p[at + 1]]) as usize
}

fn u64_at(p: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(p[at..at + 8].try_into().unwrap())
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
            Val::Over { len, first } => {
                buf[at] = 1;
                buf[at + 1..at + 9].copy_from_slice(&len.to_le_bytes());
                buf[at + 9..at + 17].copy_from_slice(&first.to_le_bytes());
            }
        }
        buf[HEADER + 2 * i..HEADER + 2 * i + 2].copy_from_slice(&(end as u16).to_le_bytes());
    }
    assert!(
        HEADER + 2 * entries.len() <= end,
        "a metadata leaf overflowed"
    );
}

fn read_inner(p: &[u8], pno: u64, level: u8) -> Result<Vec<(Vec<u8>, u64)>, EngineError> {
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
        let key = p
            .get(at + 2..at + 2 + kl)
            .ok_or_else(|| EngineError::Corrupt(format!("metadata page {pno}: entries overrun")))?
            .to_vec();
        out.push((key, u64_at(p, at + 2 + kl)));
    }
    Ok(out)
}

fn write_inner(buf: &mut [u8], level: u8, generation: u32, entries: &[(Vec<u8>, u64)]) {
    buf.fill(0);
    Header::new(Kind::SlottedInner, level, entries.len() as u16, generation).put(buf);
    let mut end = PAGE;
    for (i, (k, child)) in entries.iter().enumerate() {
        end -= 2 + k.len() + 8;
        buf[end..end + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
        buf[end + 2..end + 2 + k.len()].copy_from_slice(k);
        buf[end + 2 + k.len()..end + 10 + k.len()].copy_from_slice(&child.to_le_bytes());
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

/// The inner entry whose range holds `key`, searched on the page: its
/// index, child and the next entry's key (the end of its range).
fn inner_search(
    p: &[u8],
    count: usize,
    key: &[u8],
    pno: u64,
) -> Result<(usize, u64, Option<Vec<u8>>), EngineError> {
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
    let child = u64_at(p, at + 2 + k.len());
    let next = if idx + 1 < count {
        Some(slot_key(p, idx + 1, pno)?.1.to_vec())
    } else {
        None
    };
    Ok((idx, child, next))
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
        }
    }

    fn descend(&mut self, key: &[u8]) -> Result<Descent, EngineError> {
        let mut path = Vec::with_capacity(self.height as usize);
        let (mut pno, mut hi) = (self.root, None);
        for level in (1..=self.height).rev() {
            // Searched on the page: nothing copied or decoded.
            let f = self.cow.read(pno)?;
            let p = self.cow.pool.page(f);
            let h = page::parse(p, pno)?;
            if h.kind != Kind::SlottedInner || h.level != level || h.count == 0 {
                return Err(EngineError::Corrupt(format!(
                    "metadata page {pno}: a {:?} at level {} with {} entries where an inner node of level {level} belongs",
                    h.kind, h.level, h.count
                )));
            }
            let (idx, child, next) = inner_search(p, h.count as usize, key, pno)?;
            if next.is_some() {
                hi = next;
            }
            path.push(Step { pno, idx });
            pno = child;
        }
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
            Val::Over { len, first } => {
                let mut out = Vec::with_capacity(*len as usize);
                let mut pno = *first;
                while pno != 0 {
                    let p = self.cow.copy_of(pno)?;
                    let h = page::parse(&p, pno)?;
                    if h.kind != Kind::Overflow {
                        return Err(EngineError::Corrupt(format!(
                            "metadata page {pno}: a {:?} in a value's chain",
                            h.kind
                        )));
                    }
                    let n = u16_at(&p, HEADER + 8).min(OVER_DATA);
                    out.extend_from_slice(&p[HEADER + 10..HEADER + 10 + n]);
                    pno = u64_at(&p, HEADER);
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

    /// The overflow pages of a value, read to find them.
    fn chain(&mut self, v: &Val) -> Result<Vec<u64>, EngineError> {
        let mut out = Vec::new();
        if let Val::Over { first, .. } = v {
            let mut pno = *first;
            while pno != 0 {
                out.push(pno);
                let p = self.cow.copy_of(pno)?;
                pno = u64_at(&p, HEADER);
            }
        }
        Ok(out)
    }

    fn drop_value(&mut self, v: &Val) -> Result<(), EngineError> {
        for p in self.chain(v)? {
            self.cow.drop_page(p);
        }
        Ok(())
    }

    fn store_value(&mut self, key: &[u8], value: &[u8]) -> Result<Val, EngineError> {
        if value.len() <= INLINE && key.len() + value.len() <= MAX_KEY {
            return Ok(Val::Inline(value.to_vec()));
        }
        let generation = self.cow.generation;
        let mut next = 0u64;
        // Last piece first, so each page names the one after it.
        let pieces: Vec<&[u8]> = value.chunks(OVER_DATA).collect();
        for piece in pieces.iter().rev() {
            let (pno, f) = self.cow.new_page()?;
            let pg = self.cow.pool.page_mut(f);
            Header::new(Kind::Overflow, 0, 0, generation).put(pg);
            pg[HEADER..HEADER + 8].copy_from_slice(&next.to_le_bytes());
            pg[HEADER + 8..HEADER + 10].copy_from_slice(&(piece.len() as u16).to_le_bytes());
            pg[HEADER + 10..HEADER + 10 + piece.len()].copy_from_slice(piece);
            next = pno;
        }
        Ok(Val::Over {
            len: value.len() as u64,
            first: next,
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
        entries: &[(Vec<u8>, u64)],
    ) -> Result<(), EngineError> {
        let mut buf = vec![0u8; PAGE];
        write_inner(&mut buf, level, self.cow.generation, entries);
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
            children.push((part[0].key.clone(), pno));
        }
        self.replace(path, children)
    }

    /// Replaces the child entry `path.last()` points at with `children`,
    /// copying the path up to the root.
    fn replace(&mut self, path: &[Step], children: Vec<(Vec<u8>, u64)>) -> Result<(), EngineError> {
        let Some((step, up)) = path.split_last() else {
            match children.len() {
                0 => {
                    self.root = 0;
                    self.height = 0;
                }
                1 => self.root = children[0].1,
                _ => {
                    let mut level = self.height + 1;
                    let mut nodes = children;
                    while nodes.len() > 1 {
                        let mut ups = Vec::new();
                        for part in split_by(nodes, |(k, _)| inner_size(k)) {
                            let (pno, _) = self.cow.new_page()?;
                            self.write_inner_page(pno, level, &part)?;
                            ups.push((part[0].0.clone(), pno));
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
        let mut entries = read_inner(&p, pno, level)?;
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
        let parts = split_by(entries, |(k, _)| inner_size(k));
        let mut out = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let p = if i == 0 { pno } else { self.cow.new_page()?.0 };
            self.write_inner_page(p, level, part)?;
            out.push((part[0].0.clone(), p));
        }
        self.replace(up, out)
    }

    fn collapse(&mut self) -> Result<(), EngineError> {
        while self.height > 0 {
            let p = self.cow.copy_of(self.root)?;
            let entries = read_inner(&p, self.root, self.height)?;
            if entries.len() != 1 {
                break;
            }
            self.cow.drop_page(self.root);
            self.root = entries[0].1;
            self.height -= 1;
        }
        Ok(())
    }

    pub fn root(&self) -> MetaRoot {
        MetaRoot {
            tree: self.root,
            height: self.height,
            generation: self.cow.generation,
        }
    }

    /// Writes every changed page and makes them durable; the caller
    /// records the root, then calls [`MetaTree::durable`].
    pub fn checkpoint(&mut self) -> Result<MetaRoot, EngineError> {
        self.cow.checkpoint()?;
        Ok(self.root())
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
    pub fn stage(&mut self) -> (MetaRoot, Vec<(u64, crate::AlignedBuf)>) {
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

    /// Every page the tree uses: inner nodes, leaves and value chains.
    pub fn pages(&mut self) -> Result<Vec<u64>, EngineError> {
        let mut out = Vec::new();
        let mut stack = if self.root == 0 {
            Vec::new()
        } else {
            vec![(self.root, self.height)]
        };
        while let Some((pno, level)) = stack.pop() {
            out.push(pno);
            let p = self.cow.copy_of(pno)?;
            if level == 0 {
                for e in read_leaf(&p, pno)? {
                    out.extend(self.chain(&e.val)?);
                }
                continue;
            }
            for (_, child) in read_inner(&p, pno, level)? {
                stack.push((child, level - 1));
            }
        }
        Ok(out)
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
            run(seed, 3000);
        }
    }

    fn run(seed: u64, steps: usize) {
        let mut r = rng(seed);
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(PAGES.end * PAGE as u64));
        let free = Rc::new(RefCell::new(PAGES.collect::<BTreeSet<u64>>()));
        let open = |free: &Rc<RefCell<BTreeSet<u64>>>, root| {
            MetaTree::open(dev.clone(), 11, Box::new(Alloc(free.clone())), 8192, root)
        };
        let mut t = open(&free, MetaRoot::default());
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut durable = (MetaRoot::default(), BTreeMap::new());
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
