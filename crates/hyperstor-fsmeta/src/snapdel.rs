//! Freeing a deleted snapshot's data (H3; 29-hsfs.md §32.7; D519–D522).
//!
//! A snapshot of epoch `e` is the only reader of each file chunk's
//! versions from just past the next older snapshot kept (`below`) up to
//! `e`: its window. Once it is deleted, those versions are read, if at
//! all, by the readers above it: the newer snapshots kept, and the
//! filesystem as it is, each through its own masks ([`Hidden`]). For each
//! chunk of each file the snapshot holds, [`plan`] says what to do:
//!
//! - **No reader above shows any of them** (the file is gone since, or
//!   masks hide them everywhere): they are dropped.
//! - Otherwise the window is **merged into its newest version** (D104:
//!   blocks move, nothing is copied), and that into the **next newer
//!   version** if every reader above reads that one first.
//!
//! A merge must not show a reader a block its masks hid: blocks of an
//! old version hidden by a mask of epoch `m` would show once moved to a
//! version at `m` or later. A merge across any mask's epoch in the chunk
//! is left undone, the versions kept. A version is merged into only once
//! no write or cut can reach it again: it is below the cut floor
//! ([`Fs::cut_floor`]), and the file has no cut pending.

use hyperstor_client::{Client, ClientError};
use std::rc::Rc;

use crate::attr::{Attr, Hidden, shown};
use crate::data::FileData;
use crate::errno::{Errno, Result};
use crate::snapshot::Snapshot;
use crate::{Fs, keys};
use hyperstor_kv::Scan;

/// Chunks freed at once.
const CHUNKS_AT_ONCE: usize = 32;
/// Inodes read per page of the snapshot's table.
const INODES_PER_PAGE: usize = 64;
/// Times a pending cut is finished before the file is left for later.
const CUT_TRIES: u32 = 4;

/// A reader above the deleted snapshot: the newest epoch it reads (a
/// snapshot's, or [`u64::MAX`] for the filesystem as it is) and its masks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reader {
    pub upto: u64,
    pub hidden: Vec<Hidden>,
}

/// A part of a chunk between masks' edges: from, to, and the oldest
/// epoch shown there ([`shown`]).
type Part = (u64, u64, u64);

/// What to do to one chunk's versions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Delete the versions from `from` to `upto`, both included.
    Drop { from: u64, upto: u64 },
    /// Merge versions `from`, newest first, into version `into`.
    Absorb { into: u64, from: Vec<u64> },
}

/// What frees the versions of a chunk spanning bytes `[span.0, span.1)`
/// of its file only snapshot `epoch` read, once deleted: `versions` are
/// the chunk's (oldest first), `below` the next older snapshot kept,
/// `readers` those above, and `cut_floor` the epoch cuts now remove
/// versions from. See the module's documentation.
pub fn plan(
    versions: &[u64],
    below: Option<u64>,
    epoch: u64,
    readers: &[Reader],
    span: (u64, u64),
    cut_floor: u64,
) -> Vec<Step> {
    let lo = below.map_or(0, |b| b + 1);
    let mine: Vec<u64> = versions
        .iter()
        .copied()
        .filter(|v| (lo..=epoch).contains(v))
        .collect();
    let (Some(&first), Some(&last)) = (mine.first(), mine.last()) else {
        return Vec::new();
    };
    // Each reader's parts of the chunk, each with the oldest epoch shown.
    let parts: Vec<(u64, Vec<Part>)> = readers
        .iter()
        .map(|r| (r.upto, shown(&r.hidden, span.0, span.1)))
        .collect();
    let seen = parts
        .iter()
        .any(|(upto, ps)| ps.iter().any(|(_, _, o)| *o <= last && last <= *upto));
    // The newest of them is the one any part shows first; none shown, no
    // older one is either.
    if !seen {
        return vec![Step::Drop {
            from: lo,
            upto: epoch,
        }];
    }
    // Blocks of `from` hidden from some reader that `into` shows.
    let safe = |from: u64, into: u64| {
        parts
            .iter()
            .all(|(_, ps)| ps.iter().all(|(_, _, o)| !(from < *o && *o <= into)))
    };
    let mut steps = Vec::new();
    let mut left = mine.clone();
    if mine.len() > 1 && last < cut_floor && safe(first, last) {
        steps.push(Step::Absorb {
            into: last,
            from: mine[..mine.len() - 1].iter().rev().copied().collect(),
        });
        left = vec![last];
    }
    let newer = versions.iter().copied().find(|v| *v > epoch);
    if let Some(n) = newer
        && n < cut_floor
        && readers.iter().all(|r| r.upto >= n)
        && safe(left[0], n)
    {
        steps.push(Step::Absorb {
            into: n,
            from: left.iter().rev().copied().collect(),
        });
    }
    steps
}

fn io(what: &str) -> impl Fn(ClientError) -> crate::FsError + '_ {
    move |e| {
        eprintln!("hyperstor-fsmeta: freeing a snapshot's data: {what}: {e}");
        Errno::Io.into()
    }
}

/// Frees the data only deleted snapshot `s` of `fs` kept, through `c`,
/// which must be shown a capability for the filesystem's chunks where
/// pools require them. `go_on` is asked before each file; when it says
/// no (another server took the work over), this stops. Whether it got
/// to the end. Safe to run again, and side by side.
pub async fn free(
    fs: &Fs<'_>,
    c: &Rc<Client>,
    s: &Snapshot,
    who: &str,
    go_on: impl AsyncFnMut() -> Result<bool>,
) -> Result<bool> {
    let below = fs
        .snapshots()
        .await?
        .iter()
        .map(|k| k.epoch)
        .filter(|e| *e < s.epoch)
        .max();
    free_listed(fs, &fs.at_snapshot(s), c, s.epoch, below, who, go_on).await
}

/// [`free`] for the versions of `fs`'s files at epochs above `below` up
/// to `epoch`, the files and their attributes as `listed` has them: a
/// deleted snapshot's view, or a flattened clone's origin's snapshot,
/// whose epoch its copies are under (D532).
pub(crate) async fn free_listed(
    fs: &Fs<'_>,
    listed: &Fs<'_>,
    c: &Rc<Client>,
    epoch: u64,
    below: Option<u64>,
    who: &str,
    mut go_on: impl AsyncFnMut() -> Result<bool>,
) -> Result<bool> {
    let x = listed.begin().await?;
    let mut from = vec![b'i'];
    loop {
        let scan = Scan {
            from: &from,
            to: None,
            prefix: b"i",
            limit: INODES_PER_PAGE,
        };
        let page = x.scan(&listed.table, &scan).await?;
        for r in &page.rows {
            let Some((_, v)) = r.columns.iter().find(|(c, _)| c == keys::ATTR) else {
                continue;
            };
            let Some(ino) = r
                .row
                .get(1..9)
                .map(|b| u64::from_be_bytes(b.try_into().unwrap()))
            else {
                continue;
            };
            let a = Attr::decode(v)?;
            if a.layout.is_none() || a.mark == 0 {
                continue;
            }
            if !go_on().await? {
                return Ok(false);
            }
            free_file(fs, c, epoch, below, ino, &a, who).await?;
        }
        match page.more {
            Some(m) => from = m,
            None => return Ok(true),
        }
    }
}

/// Frees file `ino`'s versions in the window above `below` up to
/// `epoch`, `a` its attributes there.
async fn free_file(
    fs: &Fs<'_>,
    c: &Rc<Client>,
    epoch: u64,
    below: Option<u64>,
    ino: u64,
    a: &Attr,
    who: &str,
) -> Result<()> {
    let Some(layout) = a.layout else {
        return Ok(());
    };
    let Some(data) = FileData::of(&fs.info, ino, &layout) else {
        return Ok(());
    };
    // The file as it is, with no cut pending: every cut from now on
    // removes versions from the cut floor on, which no merge reaches.
    let mut head = None;
    for _ in 0..CUT_TRIES {
        match fs.getattr(ino).await {
            Ok(h) if h.cut.is_some() => fs.fence_cut(c, ino, &h, who).await?,
            Ok(h) => {
                head = Some(Some(h));
                break;
            }
            Err(e) if e == Errno::NoEnt.into() => {
                head = Some(None);
                break;
            }
            Err(e) => return Err(e),
        }
    }
    let Some(head) = head else {
        return Err(Errno::Again.into());
    };
    let floor = fs.cut_floor().await?;
    // Read after the file: a snapshot taken later has no mask at or
    // below the floor that the file lacked.
    let mut readers = Vec::new();
    for k in fs.snapshots().await? {
        if k.epoch <= epoch {
            continue;
        }
        match fs.at_snapshot(&k).getattr(ino).await {
            Ok(o) => readers.push(Reader {
                upto: k.epoch,
                hidden: o.hidden,
            }),
            Err(e) if e == Errno::NoEnt.into() => {}
            Err(e) => return Err(e),
        }
    }
    if let Some(h) = head {
        readers.push(Reader {
            upto: u64::MAX,
            hidden: h.hidden,
        });
    }
    let readers: Rc<[Reader]> = readers.into();
    let size = data.chunk_size();
    let chunks = a.mark.div_ceil(size);
    let mut next = 0;
    while next < chunks {
        let batch: Vec<_> = (next..(next + CHUNKS_AT_ONCE as u64).min(chunks))
            .map(|chunk| {
                let (c, readers) = (c.clone(), readers.clone());
                hyperstor_reactor::spawn(async move {
                    let name = data.chunk_name(chunk);
                    let versions = c
                        .file_versions(data.pool, &name)
                        .await
                        .map_err(io("listing versions"))?;
                    let span = (chunk * size, (chunk + 1) * size);
                    for step in plan(&versions, below, epoch, &readers, span, floor) {
                        match step {
                            Step::Drop { from, upto } => c
                                .drop_file_versions(data.pool, &name, from, upto)
                                .await
                                .map_err(io("dropping versions"))?,
                            Step::Absorb { into, from } => c
                                .absorb_file_versions(data.pool, &name, into, &from)
                                .await
                                .map_err(io("merging versions"))?,
                        }
                    }
                    Ok::<_, crate::FsError>(())
                })
            })
            .collect();
        for b in batch {
            b.await?;
        }
        next += CHUNKS_AT_ONCE as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attr::hide;
    use std::collections::BTreeMap;

    const BLOCK: u64 = 4096;
    const BLOCKS: u64 = 8;

    /// One chunk's versions: epoch → block → value (never 0).
    type Versions = BTreeMap<u64, BTreeMap<u64, u32>>;

    fn view(v: &Versions, upto: u64, hidden: &[Hidden]) -> Vec<u32> {
        (0..BLOCKS)
            .map(|b| {
                let oldest = shown(hidden, b * BLOCK, (b + 1) * BLOCK)[0].2;
                v.range(oldest..=upto)
                    .rev()
                    .find_map(|(_, blocks)| blocks.get(&b).copied())
                    .unwrap_or(0)
            })
            .collect()
    }

    fn apply(v: &mut Versions, steps: &[Step]) {
        for s in steps {
            match s {
                Step::Drop { from, upto } => v.retain(|e, _| !(from..=upto).contains(&e)),
                Step::Absorb { into, from } => {
                    for f in from {
                        let Some(src) = v.remove(f) else { continue };
                        let dst = v.get_mut(into).expect("merged into a version there");
                        for (b, x) in src {
                            dst.entry(b).or_insert(x);
                        }
                    }
                }
            }
        }
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// A file's history of writes, cuts (truncates and punched holes),
    /// snapshots and deletions, against a model of what each reader
    /// reads: every deletion leaves every snapshot kept and the file as
    /// they were, cuts honour the floor, and with no cut, deleting every
    /// snapshot leaves at most the head's version and one older.
    #[test]
    fn deleting_snapshots_keeps_every_reader_and_frees_the_rest() {
        for seed in 1..400u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let mut v = Versions::new();
            let mut head = 0u64;
            let mut masks: Vec<Hidden> = Vec::new();
            let mut live = vec![0u32; BLOCKS as usize];
            // Kept snapshots: epoch, masks and what they read.
            let mut snaps: Vec<(u64, Vec<Hidden>, Vec<u32>)> = Vec::new();
            let mut floor: Option<(u64, u64)> = None;
            let mut cuts = false;
            let mut value = 1u32;
            for _ in 0..60 {
                let cut_floor = match floor {
                    Some((h, f)) if h == head => f,
                    _ => head,
                };
                match rng.below(10) {
                    0..=4 => {
                        let b = rng.below(BLOCKS);
                        v.entry(head).or_default().insert(b, value);
                        live[b as usize] = value;
                        value += 1;
                    }
                    5 => {
                        cuts = true;
                        let f = rng.below(BLOCKS);
                        let t = f + 1 + rng.below(BLOCKS - f);
                        let e = cut_floor;
                        if e > 0 {
                            let h = Hidden {
                                epoch: e,
                                from: f * BLOCK,
                                end: t * BLOCK,
                            };
                            assert!(hide(&mut masks, h));
                        }
                        for (_, blocks) in v.range_mut(e..) {
                            blocks.retain(|b, _| !(f..t).contains(b));
                        }
                        live[f as usize..t as usize].fill(0);
                    }
                    6 | 7 => {
                        snaps.push((head, masks.clone(), live.clone()));
                        head += 1;
                    }
                    _ if !snaps.is_empty() => {
                        let i = rng.below(snaps.len() as u64) as usize;
                        let (epoch, ..) = snaps.remove(i);
                        let below = i.checked_sub(1).map(|j| snaps[j].0);
                        let mut readers: Vec<Reader> = snaps[i..]
                            .iter()
                            .map(|(e, h, _)| Reader {
                                upto: *e,
                                hidden: h.clone(),
                            })
                            .collect();
                        readers.push(Reader {
                            upto: u64::MAX,
                            hidden: masks.clone(),
                        });
                        let versions: Vec<u64> = v.keys().copied().collect();
                        let steps = plan(
                            &versions,
                            below,
                            epoch,
                            &readers,
                            (0, BLOCKS * BLOCK),
                            cut_floor,
                        );
                        apply(&mut v, &steps);
                        let newest = snaps.iter().map(|s| s.0 + 1).max().unwrap_or(0);
                        floor = (newest < head).then_some((head, newest));
                    }
                    _ => {}
                }
                for (e, h, want) in &snaps {
                    assert_eq!(&view(&v, *e, h), want, "seed {seed}: snapshot {e}");
                }
                assert_eq!(view(&v, u64::MAX, &masks), live, "seed {seed}: the file");
            }
            if !cuts {
                while !snaps.is_empty() {
                    let (epoch, ..) = snaps.remove(0);
                    let readers: Vec<Reader> = snaps
                        .iter()
                        .map(|(e, h, _)| Reader {
                            upto: *e,
                            hidden: h.clone(),
                        })
                        .chain([Reader {
                            upto: u64::MAX,
                            hidden: Vec::new(),
                        }])
                        .collect();
                    let versions: Vec<u64> = v.keys().copied().collect();
                    let cut_floor = match floor {
                        Some((h, f)) if h == head => f,
                        _ => head,
                    };
                    let steps = plan(
                        &versions,
                        None,
                        epoch,
                        &readers,
                        (0, BLOCKS * BLOCK),
                        cut_floor,
                    );
                    apply(&mut v, &steps);
                    let newest = snaps.iter().map(|s| s.0 + 1).max().unwrap_or(0);
                    floor = (newest < head).then_some((head, newest));
                    for (e, h, want) in &snaps {
                        assert_eq!(&view(&v, *e, h), want, "seed {seed}: snapshot {e}");
                    }
                    assert_eq!(view(&v, u64::MAX, &[]), live, "seed {seed}");
                }
                assert!(v.len() <= 2, "seed {seed}: {:?} left", v.keys());
            }
        }
    }

    #[test]
    fn plans_by_case() {
        let all = (0, BLOCKS * BLOCK);
        let file = |hidden: Vec<Hidden>| Reader {
            upto: u64::MAX,
            hidden,
        };
        // Nobody reads the file any more: its window goes.
        assert_eq!(
            plan(&[0, 1, 3], None, 1, &[], all, 4),
            vec![Step::Drop { from: 0, upto: 1 }]
        );
        // Read through: merged into the newest of the window, then into
        // the next version, closed.
        assert_eq!(
            plan(&[0, 1, 3], None, 1, &[file(Vec::new())], all, 4),
            vec![
                Step::Absorb {
                    into: 1,
                    from: vec![0]
                },
                Step::Absorb {
                    into: 3,
                    from: vec![1]
                }
            ]
        );
        // The next version still open: left for later.
        assert_eq!(
            plan(&[1, 3], Some(0), 1, &[file(Vec::new())], all, 3),
            Vec::<Step>::new()
        );
        // A snapshot between reads the window first: kept.
        let snap = Reader {
            upto: 2,
            hidden: Vec::new(),
        };
        assert_eq!(
            plan(&[1, 3], Some(0), 1, &[snap, file(Vec::new())], all, 4),
            Vec::<Step>::new()
        );
        // A mask at 2 hides the window from the file, everywhere: dropped.
        let mask = |from, end| Hidden {
            epoch: 2,
            from,
            end,
        };
        assert_eq!(
            plan(&[1, 3], Some(0), 1, &[file(vec![mask(0, 1 << 30)])], all, 4),
            vec![Step::Drop { from: 1, upto: 1 }]
        );
        // Over part of the chunk: merging into 3 would show what it hides.
        assert_eq!(
            plan(&[1, 3], Some(0), 1, &[file(vec![mask(0, BLOCK)])], all, 4),
            Vec::<Step>::new()
        );
    }
}
