//! The space volumes use (20-tenants.md §24.4, D335–D339): what each
//! primary finds in its PGs' chunk versions every 30 s, sent as
//! [`crate::Msg::PgSpace`], and the heads the map service sends back for
//! the walk to lay the versions over.
//!
//! A chunk's versions are laid over each other as a volume's head reads
//! them (08-engine.md §7.2): for each block, the newest version holding it
//! in the first layer that has one. A block a head reads from a branch its
//! own volume owns is a *head* block; every other block a version holds
//! is held only by snapshots (blocks newer versions override, or that
//! only a clone reads through). A clone's shared blocks stay its parent's
//! (D336).
//!
//! File chunks are laid over the same way, for filesystems' heads
//! (29-hsfs.md §32.12, D556), with one more rule: a cut (a truncate, a
//! punched hole, a reclaimed file) hides from the head the versions under
//! its epoch that a snapshot keeps. Each file's fence records its cuts
//! ([`Cut`], D565), and the walk passes those of each head's own branch.

use hyperstor_codec::{Dec, DecodeError, Enc};
use std::collections::HashMap;

/// What one branch of a lineage holds in one PG: its versions' blocks, and
/// those of them its volume's head reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BranchBlocks {
    pub lineage: u128,
    pub branch: u32,
    pub blocks: u64,
    pub head: u64,
}

/// A volume's head as the walk lays versions for it: the layers it reads
/// (`(branch, oldest, newest epoch)`, first first) and the branches its
/// volume owns.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Head {
    pub layers: Vec<(u32, u64, u64)>,
    pub owned: Vec<u32>,
}

impl Head {
    /// The head of a lineage nothing was cloned from or rolled back: its
    /// first volume's, on branch 0, reading every epoch. What the walk
    /// takes for a lineage the map service didn't name.
    pub fn simple() -> Head {
        Head {
            layers: vec![(0, 0, u64::MAX)],
            owned: vec![0],
        }
    }
}

/// The heads of every lineage that isn't simple, by lineage.
pub type Heads = HashMap<u128, Vec<Head>>;

/// A PG's branches, as a primary reports them.
pub type PgBranches = (u32, u32, Vec<BranchBlocks>);

pub fn encode_report(pgs: &[PgBranches]) -> Vec<u8> {
    let mut e = Enc::new();
    e.seq(pgs, |e, (pool, pg, b)| {
        e.u32(*pool).u32(*pg).seq(b, |e, b| {
            e.u128(b.lineage).u32(b.branch).u64(b.blocks).u64(b.head);
        });
    });
    e.into_vec()
}

pub fn decode_report(buf: &[u8]) -> Result<Vec<PgBranches>, DecodeError> {
    let mut d = Dec::new(buf);
    let r = d.seq(12, |d| {
        Ok((
            d.u32()?,
            d.u32()?,
            d.seq(36, |d| {
                Ok(BranchBlocks {
                    lineage: d.u128()?,
                    branch: d.u32()?,
                    blocks: d.u64()?,
                    head: d.u64()?,
                })
            })?,
        ))
    })?;
    d.finish()?;
    Ok(r)
}

pub fn encode_heads(heads: &[(u128, Vec<Head>)]) -> Vec<u8> {
    let mut e = Enc::new();
    e.seq(heads, |e, (l, hs)| {
        e.u128(*l).seq(hs, |e, h| {
            e.seq(&h.layers, |e, (b, lo, hi)| {
                e.u32(*b).u64(*lo).u64(*hi);
            });
            e.seq(&h.owned, |e, b| {
                e.u32(*b);
            });
        });
    });
    e.into_vec()
}

pub fn decode_heads(buf: &[u8]) -> Result<Heads, DecodeError> {
    let mut d = Dec::new(buf);
    let r = d.seq(20, |d| {
        Ok((
            d.u128()?,
            d.seq(8, |d| {
                Ok(Head {
                    layers: d.seq(20, |d| Ok((d.u32()?, d.u64()?, d.u64()?)))?,
                    owned: d.seq(4, |d| d.u32())?,
                })
            })?,
        ))
    })?;
    d.finish()?;
    Ok(r.into_iter().collect())
}

/// A cut a file's fence recorded (D565): the head reads the file's chunk
/// versions under `epoch` as zeros in `[from, end)`, bytes of the file
/// (`end` [`crate::FENCE_TO_END`] for a truncate). Versions at `epoch` or
/// later were dropped there by the fence itself (D483); those under it
/// are kept for snapshots, and the inode's masks hide them (D508).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cut {
    pub epoch: u64,
    pub from: u64,
    pub end: u64,
}

/// The fence's attribute that holds its cuts ([`encode_cuts`]).
pub const CUTS_ATTR: &[u8] = b"cuts";

/// The most cuts a fence keeps: past it the oldest epoch's go, and what
/// they hid counts as the head's until a snapshot's delete frees it, as
/// if never cut. An inode keeps at most 1,024 masks for the whole file
/// (29-hsfs.md §32.4); a fence sees one slot of one segment's.
pub const CUTS_MAX: usize = 64;

pub fn encode_cuts(cuts: &[Cut]) -> Vec<u8> {
    let mut e = Enc::new();
    e.u8(1).seq(cuts, |e, c| {
        e.u64(c.epoch).u64(c.from).u64(c.end);
    });
    e.into_vec()
}

/// A fence's cuts; none for an attribute of an unknown version, which
/// counts as uncut.
pub fn decode_cuts(buf: &[u8]) -> Vec<Cut> {
    let mut d = Dec::new(buf);
    let mut read = || -> Result<Vec<Cut>, DecodeError> {
        if d.u8()? != 1 {
            return Ok(Vec::new());
        }
        let v = d.seq(24, |d| {
            Ok(Cut {
                epoch: d.u64()?,
                from: d.u64()?,
                end: d.u64()?,
            })
        })?;
        d.finish()?;
        Ok(v)
    };
    read().unwrap_or_default()
}

/// Adds `c` to `cuts`: one that hides no less (an epoch as new or newer,
/// over as much) makes it nothing new; it drops those it hides no less
/// than, and joins one of its epoch it meets. Past [`CUTS_MAX`], the
/// oldest epoch's go first.
pub fn add_cut(cuts: &mut Vec<Cut>, mut c: Cut) {
    let covers = |a: &Cut, b: &Cut| a.epoch >= b.epoch && a.from <= b.from && a.end >= b.end;
    if c.from >= c.end || cuts.iter().any(|o| covers(o, &c)) {
        return;
    }
    loop {
        let before = cuts.len();
        cuts.retain(|o| {
            if covers(&c, o) {
                return false;
            }
            if o.epoch == c.epoch && o.from <= c.end && c.from <= o.end {
                c.from = c.from.min(o.from);
                c.end = c.end.max(o.end);
                return false;
            }
            true
        });
        if cuts.len() == before {
            break;
        }
    }
    cuts.push(c);
    cuts.sort_by_key(|o| (std::cmp::Reverse(o.epoch), o.from));
    cuts.truncate(CUTS_MAX);
    cuts.sort_by_key(|o| (o.from, o.epoch));
}

/// Blocks of one chunk a head reads as zeros in versions under an epoch:
/// `(epoch, first block, past the last)`, from its fence's [`Cut`]s.
pub type Hide = (u64, u64, u64);

/// The blocks of the chunk at `start`, `size` bytes, that `cuts` hide
/// whole, as [`Hide`]s; a block a cut's edge splits is still read in part.
pub fn hides(cuts: &[Cut], start: u64, size: u64, block: u64, out: &mut Vec<Hide>) {
    out.clear();
    let end = start.saturating_add(size);
    for c in cuts {
        let (from, to) = (c.from.max(start), c.end.min(end));
        if from >= to {
            continue;
        }
        let lo = (from - start).div_ceil(block);
        let hi = (to - start) / block;
        if lo < hi {
            out.push((c.epoch, lo, hi));
        }
    }
}

/// One version of a chunk: its branch, epoch and logical blocks as a bit
/// set (bit `b % 64` of word `b / 64` for block `b`).
#[derive(Debug, Clone, Default)]
pub struct Version {
    pub branch: u32,
    pub epoch: u64,
    pub bits: Vec<u64>,
}

/// Blocks in a bit set.
pub fn count(bits: &[u64]) -> u64 {
    bits.iter().map(|w| u64::from(w.count_ones())).sum()
}

/// Whether one of `heads` reads a lone version of `branch` at `epoch`
/// from a branch its volume owns: a head that reads it at all reads
/// every block of it, as no other version comes first.
pub fn lone_read(heads: &[Head], branch: u32, epoch: u64) -> bool {
    heads.iter().any(|h| {
        h.owned.contains(&branch)
            && h.layers
                .iter()
                .any(|&(br, lo, hi)| br == branch && (lo..=hi).contains(&epoch))
    })
}

/// Lays one chunk's versions (any order, every branch) over each other for
/// `heads`, and adds each branch's blocks and head blocks to `out`, by
/// branch. `hidden[i]`, if there, is what head `i` reads as zeros
/// ([`Hide`]): a version's blocks there under its epoch are neither read
/// nor stop older ones being looked at (they too are under it).
/// `scratch` is reused between chunks.
pub fn overlay(
    versions: &[Version],
    heads: &[Head],
    hidden: &[Vec<Hide>],
    out: &mut HashMap<u32, (u64, u64)>,
    scratch: &mut Overlay,
) {
    let cut = hidden.iter().any(|h| !h.is_empty());
    if let [v] = versions
        && !cut
    {
        let n = count(&v.bits);
        let e = out.entry(v.branch).or_default();
        e.0 += n;
        if lone_read(heads, v.branch, v.epoch) {
            e.1 += n;
        }
        return;
    }
    let n = versions.len();
    let words = versions.iter().map(|v| v.bits.len()).max().unwrap_or(0);
    if scratch.seen.len() < n {
        scratch.seen.resize(n, Vec::new());
    }
    for s in &mut scratch.seen[..n] {
        s.clear();
        s.resize(words, 0);
    }
    // Newest first within a branch.
    scratch.order.clear();
    scratch.order.extend(0..n);
    scratch.order.sort_unstable_by(|&a, &b| {
        (versions[a].branch, versions[b].epoch).cmp(&(versions[b].branch, versions[a].epoch))
    });
    for (hi_, h) in heads.iter().enumerate() {
        let hides = hidden.get(hi_).map_or(&[][..], |h| &h[..]);
        scratch.covered.clear();
        scratch.covered.resize(words, 0);
        for &(br, lo, hi) in &h.layers {
            let own = h.owned.contains(&br);
            for &i in &scratch.order {
                let v = &versions[i];
                if v.branch != br || v.epoch < lo || v.epoch > hi {
                    continue;
                }
                scratch.shown.clear();
                scratch.shown.extend_from_slice(&v.bits);
                for &(epoch, from, to) in hides {
                    if v.epoch < epoch {
                        clear(&mut scratch.shown, from, to);
                    }
                }
                for (w, &b) in scratch.shown.iter().enumerate() {
                    if own {
                        scratch.seen[i][w] |= b & !scratch.covered[w];
                    }
                    scratch.covered[w] |= b;
                }
            }
        }
    }
    for (i, v) in versions.iter().enumerate() {
        let e = out.entry(v.branch).or_default();
        e.0 += count(&v.bits);
        e.1 += count(&scratch.seen[i]);
    }
}

/// Clears blocks `[from, to)` of a bit set.
fn clear(bits: &mut [u64], from: u64, to: u64) {
    let to = to.min(bits.len() as u64 * 64);
    let mut b = from;
    while b < to {
        let (w, i) = ((b / 64) as usize, b % 64);
        let n = (64 - i).min(to - b);
        let m = if n == 64 {
            u64::MAX
        } else {
            ((1u64 << n) - 1) << i
        };
        bits[w] &= !m;
        b += n;
    }
}

/// [`overlay`]'s reusable buffers.
#[derive(Debug, Default)]
pub struct Overlay {
    seen: Vec<Vec<u64>>,
    order: Vec<usize>,
    covered: Vec<u64>,
    shown: Vec<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::SmallRng};

    fn set(v: &[bool]) -> Vec<u64> {
        let mut out = vec![0u64; v.len().div_ceil(64)];
        for (i, &b) in v.iter().enumerate() {
            if b {
                out[i / 64] |= 1 << (i % 64);
            }
        }
        // As a block map gives it: no longer than its last block needs.
        while out.last() == Some(&0) {
            out.pop();
        }
        out
    }

    /// The overlay against reading each block as 08-engine.md §7.2 says.
    #[test]
    fn overlay_counts_what_each_owner_s_head_reads() {
        let mut rng = SmallRng::seed_from_u64(2);
        let mut s = Overlay::default();
        for _ in 0..3000 {
            let n = rng.random_range(1..8);
            let versions: Vec<Version> = (0..n)
                .map(|i| Version {
                    branch: rng.random_range(0..3),
                    epoch: i as u64 * 2 + rng.random_range(0..2),
                    bits: set(&(0..rng.random_range(1..130))
                        .map(|_| rng.random_bool(0.3))
                        .collect::<Vec<_>>()),
                })
                .collect();
            let heads: Vec<Head> = (0..rng.random_range(1..3))
                .map(|_| {
                    let mut layers = Vec::new();
                    for _ in 0..rng.random_range(1..4) {
                        let lo = rng.random_range(0..10);
                        layers.push((rng.random_range(0..3), lo, lo + rng.random_range(0..10)));
                    }
                    Head {
                        layers,
                        owned: (0..3).filter(|_| rng.random_bool(0.4)).collect(),
                    }
                })
                .collect();
            // Some heads read some blocks of older versions as zeros.
            let hidden: Vec<Vec<Hide>> = heads
                .iter()
                .map(|_| {
                    (0..rng.random_range(0..3))
                        .map(|_| {
                            let lo = rng.random_range(0..130);
                            (rng.random_range(0..16), lo, rng.random_range(lo..=130))
                        })
                        .collect()
                })
                .collect();
            let mut got = HashMap::new();
            overlay(&versions, &heads, &hidden, &mut got, &mut s);
            // Each block: which version each head reads it from.
            let mut seen = vec![vec![false; 130]; n];
            #[allow(clippy::needless_range_loop)]
            for (hn, h) in heads.iter().enumerate() {
                for b in 0..130 {
                    'found: for &(br, lo, hi) in &h.layers {
                        let mut best: Option<usize> = None;
                        for (i, v) in versions.iter().enumerate() {
                            let gone = hidden[hn]
                                .iter()
                                .any(|&(e, f, t)| v.epoch < e && (f..t).contains(&(b as u64)));
                            if v.branch == br
                                && !gone
                                && (lo..=hi).contains(&v.epoch)
                                && v.bits.get(b / 64).is_some_and(|w| w >> (b % 64) & 1 == 1)
                                && best.is_none_or(|j| versions[j].epoch < v.epoch)
                            {
                                best = Some(i);
                            }
                        }
                        if let Some(i) = best {
                            if h.owned.contains(&br) {
                                seen[i][b] = true;
                            }
                            break 'found;
                        }
                    }
                }
            }
            let mut want: HashMap<u32, (u64, u64)> = HashMap::new();
            for (i, v) in versions.iter().enumerate() {
                let e = want.entry(v.branch).or_default();
                e.0 += count(&v.bits);
                e.1 += seen[i].iter().filter(|x| **x).count() as u64;
            }
            assert_eq!(got, want, "{versions:?} {heads:?}");
        }
    }

    /// Cuts merged as an inode's masks are (29-hsfs.md §32.4): one that
    /// hides no less wins, those of one epoch that meet join; at most
    /// [`CUTS_MAX`], newest epochs kept; and the blocks a chunk's cuts
    /// hide whole.
    #[test]
    fn cuts_merge_round_trip_and_hide_whole_blocks() {
        let c = |epoch, from, end| Cut { epoch, from, end };
        let mut v = Vec::new();
        add_cut(&mut v, c(5, 100, 200));
        add_cut(&mut v, c(4, 120, 150));
        assert_eq!(v, [c(5, 100, 200)]);
        add_cut(&mut v, c(5, 200, 300));
        assert_eq!(v, [c(5, 100, 300)]);
        add_cut(&mut v, c(7, 0, 1000));
        assert_eq!(v, [c(7, 0, 1000)]);
        add_cut(&mut v, c(9, 10, 10));
        assert_eq!(v, [c(7, 0, 1000)]);
        let mut many = Vec::new();
        for i in 0..CUTS_MAX as u64 + 5 {
            add_cut(&mut many, c(i + 1, i * 10, i * 10 + 5));
        }
        assert_eq!(many.len(), CUTS_MAX);
        assert!(many.iter().all(|x| x.epoch > 5));
        assert_eq!(decode_cuts(&encode_cuts(&many)), many);
        assert!(decode_cuts(&[2, 0, 0]).is_empty());
        assert!(decode_cuts(b"").is_empty());
        let mut h = Vec::new();
        // A chunk of 64 KiB at 1 MiB: a cut from 1 MiB + 6 KiB to the end
        // hides blocks 2 to 15 whole.
        hides(
            &[c(3, (1 << 20) + 6144, u64::MAX)],
            1 << 20,
            65536,
            4096,
            &mut h,
        );
        assert_eq!(h, [(3, 2, 16)]);
        hides(&[c(3, 0, 4095)], 0, 65536, 4096, &mut h);
        assert!(h.is_empty());
        hides(&[c(3, 0, 1 << 30)], 1 << 20, 65536, 4096, &mut h);
        assert_eq!(h, [(3, 0, 16)]);
    }

    #[test]
    fn reports_and_heads_round_trip() {
        let pgs = vec![(
            1,
            7,
            vec![BranchBlocks {
                lineage: 5 << 100,
                branch: 2,
                blocks: 9,
                head: 4,
            }],
        )];
        assert_eq!(decode_report(&encode_report(&pgs)).unwrap(), pgs);
        let heads = vec![(
            3u128,
            vec![Head {
                layers: vec![(1, 0, 9), (0, 0, 4)],
                owned: vec![1],
            }],
        )];
        let back = decode_heads(&encode_heads(&heads)).unwrap();
        assert_eq!(back.get(&3), Some(&heads[0].1));
    }
}

/// What `df` shows in a filesystem's mounts (29-hsfs.md §32.12, D561), as
/// the leader works it out every 30 s: its `referenced` bytes, and what is
/// left before the nearest of its `refquota`, each `quota` on it or an
/// ancestor, and its pool's free space; none if nothing limits it that the
/// leader knows of (no limit, and the pool's space not reported).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsRoom {
    pub fs: u128,
    pub referenced: u64,
    pub avail: Option<u64>,
}

impl FsRoom {
    /// Its smallest encoding: an id, a count and a flag.
    pub const MIN_BYTES: usize = 25;

    pub fn encode(&self, e: &mut Enc) {
        e.u128(self.fs).u64(self.referenced);
        match self.avail {
            Some(a) => e.bool(true).u64(a),
            None => e.bool(false),
        };
    }

    pub fn decode(d: &mut Dec) -> Result<FsRoom, DecodeError> {
        Ok(FsRoom {
            fs: d.u128()?,
            referenced: d.u64()?,
            avail: if d.bool()? { Some(d.u64()?) } else { None },
        })
    }
}
