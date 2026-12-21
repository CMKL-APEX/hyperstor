//! Crash consistency (spec/04-decisions.md D22): random operation lists against a
//! reference model, with power lost at random device operations, unflushed
//! blocks kept or lost at random (reordered and torn writes), and power
//! lost again during recovery.
//!
//! After each crash, the recovered shard must equal the model after every
//! acknowledged list and some prefix of the lists in flight. Revisions are
//! compared only for acknowledged state, since the model doesn't know the
//! revisions of lists whose commit never returned.
//!
//! The `damaged_*` tests (#241) then make the device lie: a block of the
//! log, a superblock or the data region damaged on the media, a write lost
//! or stored at the wrong block. The shard must refuse to open, or open
//! with every acknowledged change, a damaged block reading as a checksum
//! error and never as other data.

use hyperstor_engine::*;
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use std::collections::BTreeMap;
use std::sync::Arc;

const MAX_BLOCK: u64 = 40;

#[derive(Debug, Clone, Default, PartialEq)]
struct MObj {
    size: u64,
    revision: Option<u64>,
    data: BTreeMap<u64, u8>,
    attrs: BTreeMap<Vec<u8>, Vec<u8>>,
    kv: BTreeMap<Vec<u8>, Vec<u8>>,
}

type Model = BTreeMap<ObjKey, MObj>;

/// Applies a list the way the engine does. Returns false if refused.
fn model_apply(m: &mut Model, l: &OpList, revision: Option<u64>) -> bool {
    let exists = m.contains_key(&l.key);
    for op in &l.ops {
        match op {
            Op::AssertExists if !exists => return false,
            Op::AssertAbsent if exists => return false,
            _ => {}
        }
    }
    let mutates = l.ops.iter().any(|o| {
        !matches!(
            o,
            Op::AssertExists | Op::AssertAbsent | Op::AssertRevision(_)
        )
    });
    if !mutates {
        return true;
    }
    if l.ops
        .iter()
        .any(|o| matches!(o, Op::Absorb(s) | Op::Take(s) if *s == l.key))
    {
        return false;
    }
    let mut alive = exists;
    for op in &l.ops {
        match op {
            Op::AssertExists | Op::AssertAbsent | Op::AssertRevision(_) => continue,
            Op::Delete => {
                m.remove(&l.key);
                alive = false;
                continue;
            }
            Op::Take(src) => {
                if let Some(s) = m.remove(src) {
                    m.insert(l.key.clone(), s);
                    alive = true;
                }
                continue;
            }
            Op::Absorb(src) => {
                alive = true;
                let s = m.remove(src);
                let o = m.entry(l.key.clone()).or_default();
                if let Some(s) = s {
                    for (b, v) in s.data {
                        o.data.entry(b).or_insert(v);
                    }
                    o.size = o.size.max(s.size);
                }
                continue;
            }
            _ => alive = true,
        }
        let o = m.entry(l.key.clone()).or_default();
        match op {
            Op::Touch => {}
            Op::Write { off, data, .. } => {
                let lb = off / BLOCK as u64;
                for (i, c) in data.chunks(BLOCK).enumerate() {
                    o.data.insert(lb + i as u64, c[0]);
                }
                o.size = o.size.max(off + data.len() as u64);
            }
            Op::Zero { off, len } => {
                for b in off / BLOCK as u64..(off + len) / BLOCK as u64 {
                    o.data.remove(&b);
                }
            }
            Op::Truncate(s) => {
                let lb = s.div_ceil(BLOCK as u64);
                o.data.retain(|&b, _| b < lb);
                o.size = *s;
            }
            Op::SetAttr(k, v) => {
                o.attrs.insert(k.clone(), v.clone());
            }
            Op::RmAttr(k) => {
                o.attrs.remove(k);
            }
            Op::KvPut(k, v) => {
                o.kv.insert(k.clone(), v.clone());
            }
            Op::KvDel(k) => {
                o.kv.remove(k);
            }
            Op::KvDelRange(a, b) => {
                o.kv.retain(|k, _| !(k >= a && k < b));
            }
            Op::Refer { off, reference } => {
                let lb = off / BLOCK as u64;
                for i in 0..reference.crcs.len() {
                    let at = reference.offset + i as u8;
                    o.data
                        .insert(lb + i as u64, content_byte(reference.content[0], at));
                }
                let end = off + (reference.crcs.len() * BLOCK) as u64;
                o.size = o.size.max(end);
            }
            _ => unreachable!(),
        }
    }
    debug_assert_eq!(alive, m.contains_key(&l.key));
    if let Some(o) = m.get_mut(&l.key) {
        o.revision = revision;
    }
    true
}

fn keys() -> Vec<ObjKey> {
    (0..6)
        .map(|i| {
            let ns = [Namespace::Vol, Namespace::Kv, Namespace::Meta][i % 3];
            ObjKey::new(
                1,
                (i / 2) as u32,
                ns,
                format!("obj{i}").into_bytes(),
                i as u64 % 2,
            )
        })
        .collect()
}

/// Every byte of block `k` of the unit of content `c` (format 7 runs):
/// each content's blocks differ, and differ from writes' fills only by
/// chance, which the model doesn't mind.
fn content_byte(c: u8, k: u8) -> u8 {
    ((c as u32 * 16 + k as u32) % 255 + 1) as u8
}

/// A conversion of part of a unit to a reference to one of a few
/// contents (dedup, format 7).
fn random_refer(rng: &mut SmallRng) -> Op {
    let c = rng.random_range(1..=4u8);
    let offset = rng.random_range(0..16u8);
    let n = rng.random_range(1..=16 - offset as u64);
    let lb = rng.random_range(0..MAX_BLOCK - n);
    let crcs: Vec<u32> = (0..n)
        .map(|i| hyperstor_codec::crc32c(&[content_byte(c, offset + i as u8); BLOCK]))
        .collect();
    Op::Refer {
        off: lb * BLOCK as u64,
        reference: Reference {
            domain: 3,
            content: [c; 32],
            offset,
            crcs: Crcs::from_slice(&crcs),
        },
    }
}

fn random_list(rng: &mut SmallRng, keys: &[ObjKey]) -> OpList {
    let key = keys[rng.random_range(0..keys.len())].clone();
    let n = rng.random_range(1..4);
    let mut ops = Vec::new();
    for _ in 0..n {
        if REFS.with(|r| r.get()) && rng.random_bool(0.2) {
            ops.push(random_refer(rng));
            continue;
        }
        let op = match rng.random_range(0..100) {
            0..=39 => {
                let blocks = if rng.random_bool(0.6) {
                    rng.random_range(1..4)
                } else {
                    rng.random_range(4..17)
                };
                let off = rng.random_range(0..MAX_BLOCK - blocks) * BLOCK as u64;
                let fill = rng.random_range(1..=255u8);
                // A byte of its own in each block, so a CRC filed under
                // the wrong block doesn't match it; about half the writes
                // come with their CRCs, as writes from the network do (I306).
                let data: Vec<u8> = (0..blocks as usize)
                    .flat_map(|i| [((fill as usize + i) % 255 + 1) as u8; BLOCK])
                    .collect();
                let crcs = rng
                    .random_bool(0.5)
                    .then(|| data.chunks(BLOCK).map(hyperstor_codec::crc32c).collect());
                Op::Write {
                    off,
                    data: data.into(),
                    crcs,
                }
            }
            40..=47 => {
                let b = rng.random_range(0..MAX_BLOCK - 4);
                Op::Zero {
                    off: b * BLOCK as u64,
                    len: rng.random_range(1..5) * BLOCK as u64,
                }
            }
            48..=52 => Op::Truncate(rng.random_range(0..MAX_BLOCK * BLOCK as u64)),
            53..=60 => Op::KvPut(
                vec![rng.random_range(b'a'..=b'h')],
                vec![rng.random(); rng.random_range(0..40)],
            ),
            61..=65 => Op::KvDel(vec![rng.random_range(b'a'..=b'h')]),
            66..=68 => Op::KvDelRange(vec![b'b'], vec![b'e']),
            69..=74 => Op::SetAttr(vec![rng.random_range(b'x'..=b'z')], vec![rng.random()]),
            75..=77 => Op::RmAttr(vec![rng.random_range(b'x'..=b'z')]),
            78..=83 => Op::Delete,
            84..=86 => Op::Touch,
            87..=89 => {
                let i = keys.iter().position(|k| *k == key).unwrap();
                Op::Absorb(keys[(i + rng.random_range(1..keys.len())) % keys.len()].clone())
            }
            // Rare: a list with a `Take` finishes the checkpoint in
            // progress, and crashes during one must stay common.
            90 => {
                let i = keys.iter().position(|k| *k == key).unwrap();
                Op::Take(keys[(i + rng.random_range(1..keys.len())) % keys.len()].clone())
            }
            91..=96 => Op::AssertExists,
            _ => Op::AssertAbsent,
        };
        ops.push(op);
    }
    OpList { key, ops }
}

fn assert_matches(sh: &Shard, m: &Model, check_revisions: bool) -> Result<(), String> {
    let engine_keys: Vec<ObjKey> = sh.index().objects.keys().cloned().collect();
    let model_keys: Vec<ObjKey> = m.keys().cloned().collect();
    if engine_keys != model_keys {
        return Err(format!(
            "keys differ: engine {engine_keys:?} model {model_keys:?}"
        ));
    }
    for (k, o) in m {
        let st = sh.stat(k).unwrap();
        if st.size != o.size {
            return Err(format!("{k:?}: size {} vs model {}", st.size, o.size));
        }
        if check_revisions
            && let Some(r) = o.revision
            && st.revision != r
        {
            return Err(format!("{k:?}: revision {} vs model {r}", st.revision));
        }
        let (mut data, refs) = sh
            .read_referenced(k, 0, MAX_BLOCK * BLOCK as u64)
            .map_err(|e| format!("{k:?}: read failed: {e}"))?;
        // Blocks in content objects read from there, checked against the
        // reference's checksums as a client checks them (D505).
        for (lb, r) in refs {
            REFERENCED.fetch_add(r.crcs.len() as u64, std::sync::atomic::Ordering::Relaxed);
            for (i, crc) in r.crcs.iter().enumerate() {
                let blk = [content_byte(r.content[0], r.offset + i as u8); BLOCK];
                if hyperstor_codec::crc32c(&blk) != *crc {
                    return Err(format!("{k:?}: reference at {lb} names a wrong checksum"));
                }
                let at = (lb as usize + i) * BLOCK;
                data[at..at + BLOCK].copy_from_slice(&blk);
            }
        }
        for b in 0..MAX_BLOCK {
            let want = o.data.get(&b).copied().unwrap_or(0);
            let got = &data[b as usize * BLOCK..(b as usize + 1) * BLOCK];
            if got.iter().any(|&x| x != want) {
                return Err(format!("{k:?}: block {b} is {} not {want}", got[0]));
            }
        }
        if sh.attrs(k).unwrap() != &o.attrs {
            return Err(format!("{k:?}: attrs differ"));
        }
        let kv = sh.kv_scan(k, b"", None, usize::MAX);
        let mkv: Vec<(Vec<u8>, Vec<u8>)> =
            o.kv.iter().map(|(a, b)| (a.clone(), b.clone())).collect();
        if kv != mkv {
            return Err(format!("{k:?}: kv differs"));
        }
        // The byte count kept as the table changes, after overwrites,
        // deletes, ranges, takes and replay (25-kv-ranges.md §28.2).
        let bytes: u64 = o.kv.iter().map(|(a, b)| (a.len() + b.len()) as u64).sum();
        if st.kv_bytes != bytes {
            return Err(format!("{k:?}: kv_bytes {} vs model {bytes}", st.kv_bytes));
        }
    }
    Ok(())
}

/// Crashes that happened while a fuzzy checkpoint was being written.
static MID_CHECKPOINT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Blocks discarded during runs (D275): every open discards freed blocks.
static DISCARDED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Discards a random share of what is ready (D275), as the daemon does
/// between commits. The device zeros what it discards, so a block in use
/// discarded by mistake reads wrong when the model is compared.
fn discard_some(sh: &mut Shard, d: &Arc<dyn BlockDev>, rng: &mut SmallRng) {
    let runs = sh.take_discards(rng.random_range(1..256));
    let ok = runs
        .iter()
        .all(|&(s, n)| d.discard(s * BLOCK as u64, n * BLOCK as u64).is_ok());
    if ok {
        let n: u64 = runs.iter().map(|r| r.1).sum();
        DISCARDED.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        track_discarded(&runs);
    }
    sh.discards_done(&runs, ok);
}

/// Superblocks marked clean (D545), and opens that found one.
static SEALED_CLEAN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CLEAN_OPENS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What [`TRACK`] runs keep of each block: the last time (a count of
/// events) acknowledged state held it, and the last time it was
/// discarded.
#[derive(Default)]
struct Track {
    now: u64,
    used: std::collections::HashMap<u64, u64>,
    discarded: std::collections::HashMap<u64, u64>,
    written: std::collections::HashMap<u64, u64>,
}

/// A device that notes each block written, for [`TRACK`] runs: a block
/// written again after acknowledged state let it go is in use, or was
/// written for something no superblock named before a crash (a commit
/// never acknowledged, a tree page), which D545 leaves to be discarded
/// once written again.
struct TrackDev(Arc<dyn BlockDev>);

fn track_written(off: u64, len: usize) {
    TRACKED.with(|t| {
        let mut t = t.borrow_mut();
        t.now += 1;
        let now = t.now;
        let b = off / BLOCK as u64;
        for b in b..b + (len / BLOCK) as u64 {
            t.written.insert(b, now);
        }
    });
}

impl BlockDev for TrackDev {
    fn len(&self) -> u64 {
        self.0.len()
    }
    fn read(&self, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
        self.0.read(off, buf)
    }
    fn write(&self, off: u64, buf: &[u8]) -> std::io::Result<()> {
        track_written(off, buf.len());
        self.0.write(off, buf)
    }
    fn flush(&self) -> std::io::Result<()> {
        self.0.flush()
    }
    fn write_batch(&self, writes: &[(u64, &[u8])]) -> std::io::Result<()> {
        for (off, buf) in writes {
            track_written(*off, buf.len());
        }
        self.0.write_batch(writes)
    }
    fn read_batch(&self, reads: &mut [(u64, &mut [u8])]) -> std::io::Result<()> {
        self.0.read_batch(reads)
    }
    fn discard(&self, off: u64, len: u64) -> std::io::Result<()> {
        self.0.discard(off, len)
    }
}

/// The device a run uses over `fd`: noting writes in [`TRACK`] runs.
fn dev_of(fd: &Arc<FaultDev>) -> Arc<dyn BlockDev> {
    if TRACK.with(|t| t.get()) {
        Arc::new(TrackDev(fd.clone()))
    } else {
        fd.clone()
    }
}

fn track_discarded(runs: &[(u64, u64)]) {
    if TRACK.with(|t| t.get()) {
        TRACKED.with(|t| {
            let mut t = t.borrow_mut();
            t.now += 1;
            let now = t.now;
            for &(s, n) in runs {
                for b in s..s + n {
                    t.discarded.insert(b, now);
                }
            }
        });
    }
}

/// Notes the blocks acknowledged state holds now.
fn track_used(sh: &Shard) {
    if TRACK.with(|t| t.get()) {
        TRACKED.with(|t| {
            let mut t = t.borrow_mut();
            t.now += 1;
            let now = t.now;
            for (s, n) in sh.index().used_extents() {
                for b in s..s + n {
                    t.used.insert(b, now);
                }
            }
        });
    }
}

/// After a recovery (D545): every discard queued is done, then no free
/// block that acknowledged state held may have gone undiscarded since.
/// A clean superblock's open queues only what the log freed, so this
/// shows nothing freed is lost to it; any other open queues all.
fn check_discarded_once(sh: &mut Shard, d: &Arc<dyn BlockDev>, seed: u64) {
    if !TRACK.with(|t| t.get()) {
        return;
    }
    if sh.opened_clean() {
        CLEAN_OPENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    // What the open's checkpoint freed waits for another superblock:
    // the daemon's discarder names it again once the rest is done.
    for _ in 0..2 {
        loop {
            let runs = sh.take_discards(u64::MAX);
            if runs.is_empty() {
                break;
            }
            for &(s, n) in &runs {
                d.discard(s * BLOCK as u64, n * BLOCK as u64).unwrap();
            }
            track_discarded(&runs);
            sh.discards_done(&runs, true);
        }
        sh.seal_discards(true).unwrap();
    }
    TRACKED.with(|t| {
        let t = t.borrow();
        for (s, n) in sh.free_extents() {
            for b in s..s + n {
                if let Some(&u) = t.used.get(&b) {
                    let gone = t.discarded.get(&b).copied().unwrap_or(0);
                    if t.written.get(&b).is_some_and(|&w| w > u) {
                        continue;
                    }
                    assert!(
                        gone > u,
                        "seed {seed}: block {b} held at {u}, free now, not discarded since \
                         (last {gone}); opened clean: {}",
                        sh.opened_clean()
                    );
                }
            }
        }
    });
    track_used(sh);
}

/// Blocks the model's comparisons read through references (format 7).
static REFERENCED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Commits after which some object's block map was dense.
static DENSE_SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Devices converted to the second shard format during a run, and
/// conversions power loss interrupted (D274).
static UPGRADED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static UPGRADE_CRASHED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CONVERTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CONVERT_CRASHED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    /// Runs check that recovery discards every freed block (D545).
    static TRACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static TRACKED: std::cell::RefCell<Track> = std::cell::RefCell::new(Track::default());
    /// Runs format devices of the first shard format, as before v0.0.8.
    static FIRST_FORMAT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static TREE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Runs format devices of format 7, whose lists convert units to
    /// references (dedup), with [`TREE`].
    static REFS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Recovery sometimes converts the device to the second format, and
    /// power may go out while it does.
    static UPGRADE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Recovery sometimes converts the device to the block-map tree (HS22
    /// X2c), and power may go out while it does.
    static CONVERT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Runs format devices in X2's layout: block maps in a tree, metadata
    /// in paged checkpoints.
    static X2_LAYOUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Runs format devices of format 4: both trees, ranges' checksums in
    /// the table (D434), before D449.
    static FORMAT_4: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FORMAT_5: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The block-map policy each open applies (the dense-map test forces
    /// dense maps for every object with more than one run).
    static POLICY: std::cell::Cell<Option<DensePolicy>> = const { std::cell::Cell::new(None) };
    /// The checkpoint page size of this run (D105): small in most runs, so
    /// checkpoints write some pages and keep others, cut and drop them.
    static PAGE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn open_shard(d: &Arc<dyn BlockDev>) -> Result<Shard, EngineError> {
    open(d).and_then(|(_, mut v)| {
        let mut sh = v.pop().unwrap();
        // Tiny slices: fuzzy checkpoints span many commit rounds, so power
        // is lost in the middle of them.
        // With block maps in a tree, objects are small: smaller slices
        // still.
        sh.set_checkpoint_slice(if TREE.with(|f| f.get()) || CONVERT.with(|c| c.get()) {
            48
        } else {
            1024
        });
        if let Some(b) = PAGE.with(|p| p.get()) {
            sh.set_checkpoint_page(b);
        }
        if let Some(p) = POLICY.with(|p| p.get()) {
            sh.set_dense_policy(p);
        }
        sh.set_discard(true);
        // The smallest page cache (D442): evictions, and checkpoints
        // the dirty pages start, on every run.
        sh.set_index_cache(0);
        if !CONVERT.with(|c| c.get()) {
            assert_eq!(sh.has_tree(), TREE.with(|f| f.get()), "the shard's format");
            assert_eq!(sh.has_references(), REFS.with(|f| f.get()), "format 7");
        }
        match sh.check_tree_space() {
            Ok(()) => Ok(sh),
            // The device failed under the check (power is lost on purpose
            // during some opens): an open that didn't finish.
            Err(e) if e.contains("I/O error") => Err(EngineError::Io(std::io::Error::other(e))),
            Err(e) => panic!("after open: {e}"),
        }
    })
}

/// One run: random batches, a crash at a random point, recovery (possibly
/// crashing again), and comparison with the model. Returns the number of
/// crashes checked.
fn run(seed: u64) -> usize {
    let mut rng = SmallRng::seed_from_u64(seed);
    TRACKED.with(|t| *t.borrow_mut() = Track::default());
    PAGE.with(|p| p.set([None, Some(256), Some(2048)][seed as usize % 3]));
    let keys = keys();
    let len = 1024 * BLOCK as u64;
    let fd = Arc::new(FaultDev::new(len));
    let d: Arc<dyn BlockDev> = dev_of(&fd);
    format(
        &d,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 2,
            shards: 1,
            // Without deferred writes (D38) the tree's records are small: a
            // smaller log, so checkpoints still come often.
            log_blocks: Some(
                if TREE.with(|f| f.get())
                    || X2_LAYOUT.with(|f| f.get())
                    || FORMAT_4.with(|f| f.get())
                    || FORMAT_5.with(|f| f.get())
                {
                    24
                } else {
                    64
                },
            ),
            features: if FIRST_FORMAT.with(|f| f.get()) {
                Features::default()
            } else if REFS.with(|f| f.get()) {
                let mut f = Features::with_tree();
                f.incompat |= INCOMPAT_REFS;
                f
            } else if TREE.with(|f| f.get()) {
                Features::with_tree()
            } else if X2_LAYOUT.with(|f| f.get()) {
                let mut f = Features::current();
                f.incompat |= INCOMPAT_TREE_INDEX;
                f
            } else if FORMAT_4.with(|f| f.get()) {
                let mut f = Features::with_tree();
                f.incompat &= !(INCOMPAT_LEAF_CRCS | INCOMPAT_CHILD_CRCS);
                f
            } else if FORMAT_5.with(|f| f.get()) {
                let mut f = Features::with_tree();
                f.incompat &= !INCOMPAT_CHILD_CRCS;
                f
            } else {
                Features::current()
            },
        },
    )
    .unwrap();
    let mut fd = fd;
    let mut d = d;
    let mut sh = open_shard(&d).unwrap();
    check_discarded_once(&mut sh, &d, seed);
    let mut model: Model = BTreeMap::new();
    let mut crashes = 0;
    for _round in 0..6 {
        let batches = rng.random_range(1..12);
        let crash_mid = rng.random_bool(0.7);
        let mut in_flight: Vec<OpList> = Vec::new();
        for b in 0..batches {
            let batch: Vec<OpList> = (0..rng.random_range(1..6))
                .map(|_| random_list(&mut rng, &keys))
                .collect();
            if crash_mid && b == batches - 1 {
                fd.fail_after(rng.random_range(0..12));
            }
            match sh.commit(batch.clone()) {
                Ok(results) => {
                    for (l, r) in batch.iter().zip(results) {
                        match r {
                            Ok(c) => {
                                let ok = model_apply(&mut model, l, Some(c.revision));
                                assert!(
                                    ok,
                                    "seed {seed}: engine accepted a list the model refuses: {l:?}"
                                );
                            }
                            Err(OpError::AssertFailed { .. }) => {
                                let mut probe = model.clone();
                                assert!(
                                    !model_apply(&mut probe, l, None),
                                    "seed {seed}: engine refused a list the model accepts: {l:?}"
                                );
                            }
                            // Refused whole: the tiny test log bounds a list's size.
                            Err(OpError::TooLarge) => {}
                            Err(e) => panic!("seed {seed}: unexpected {e:?}"),
                        }
                    }
                    if sh.index_stats().dense_objects > 0 {
                        DENSE_SEEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    let armed = crash_mid && b == batches - 1;
                    if !armed && let Err(e) = assert_matches(&sh, &model, true) {
                        panic!(
                            "seed {seed}: diverged before any crash after batch {batch:#?}: {e}"
                        );
                    }
                    track_used(&sh);
                    if rng.random_bool(0.4) {
                        discard_some(&mut sh, &d, &mut rng);
                    }
                    // As the daemon's discarder does once nothing waits
                    // (D545); power may go out in its writes too. Only in
                    // these runs, so the others draw the same numbers.
                    if TRACK.with(|t| t.get()) && rng.random_bool(0.3) {
                        match sh.seal_discards(rng.random_bool(0.7)) {
                            Ok(DiscardSeal::Clean) => {
                                SEALED_CLEAN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                    if sh.stats().pending_blocks > 0 && rng.random_bool(0.3) {
                        // Power may go out here too; the state is then
                        // exactly what was acknowledged.
                        if sh.apply_deferred().is_err() {
                            break;
                        }
                    }
                }
                Err(_) => {
                    in_flight = batch;
                    break;
                }
            }
        }
        if sh.checkpoint_in_progress() {
            MID_CHECKPOINT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // Lists the engine took whole before the crash: a conversion during
        // recovery takes two blocks from the ring (D267).
        let max = sh.max_list_bytes();
        // Power loss: keep a random subset of unflushed blocks.
        let p = rng.random_range(0.0..1.0);
        let img = fd.crash_image(|_| rng.random_bool(p));
        drop(sh);
        fd = Arc::new(FaultDev::from_image(img));
        d = dev_of(&fd);
        // Sometimes lose power again during recovery.
        if rng.random_bool(0.3) {
            fd.fail_after(rng.random_range(0..20));
            if open_shard(&d).is_err() {
                let p = rng.random_range(0.0..1.0);
                let img = fd.crash_image(|_| rng.random_bool(p));
                fd = Arc::new(FaultDev::from_image(img));
                d = dev_of(&fd);
            } else {
                fd.fail_after(u64::MAX);
            }
        }
        // Sometimes convert the device (D274), losing power during it at
        // times: it holds the same changes either way.
        if UPGRADE.with(|u| u.get())
            && !device_info(&d).unwrap().features.shard_v2()
            && rng.random_bool(0.5)
        {
            if rng.random_bool(0.6) {
                fd.fail_after(rng.random_range(0..60));
            }
            let r = upgrade(&d);
            match r {
                Ok((info, _)) => {
                    assert!(info.features.shard_v2());
                    UPGRADED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(_) => {
                    UPGRADE_CRASHED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let p = rng.random_range(0.0..1.0);
                    let img = fd.crash_image(|_| rng.random_bool(p));
                    fd = Arc::new(FaultDev::from_image(img));
                    d = dev_of(&fd);
                }
            }
        }
        if CONVERT.with(|c| c.get())
            && !device_info(&d).unwrap().features.child_crcs()
            && rng.random_bool(0.5)
        {
            if rng.random_bool(0.6) {
                fd.fail_after(rng.random_range(0..80));
            }
            match convert_to_tree(&d) {
                Ok((info, shards)) => {
                    assert!(info.features.tree());
                    assert!(shards.iter().all(|s| s.has_tree() && s.has_child_crcs()));
                    CONVERTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(_) => {
                    CONVERT_CRASHED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let p = rng.random_range(0.0..1.0);
                    let img = fd.crash_image(|_| rng.random_bool(p));
                    fd = Arc::new(FaultDev::from_image(img));
                    d = dev_of(&fd);
                }
            }
        }
        fd.fail_after(u64::MAX);
        sh = open_shard(&d).unwrap_or_else(|e| panic!("seed {seed}: recovery failed: {e}"));
        crashes += 1;
        // Candidates: the acknowledged state, then each prefix of the lists
        // in flight.
        let mut candidates = vec![(model.clone(), true)];
        let mut m = model.clone();
        for l in &in_flight {
            if hyperstor_engine::shard::estimate(l) > max {
                continue; // refused whole by the engine
            }
            model_apply(&mut m, l, None);
            candidates.push((m.clone(), false));
        }
        let mut errors = Vec::new();
        let mut found = None;
        for (i, (c, acked)) in candidates.iter().enumerate() {
            match assert_matches(&sh, c, *acked) {
                Ok(()) => {
                    found = Some(i);
                    break;
                }
                Err(e) => errors.push(e),
            }
        }
        if std::env::var("HS_CRASH_DEBUG").is_ok() {
            eprintln!(
                "seed {seed}: crash_mid {crash_mid}, in flight {} lists: {:?}",
                in_flight.len(),
                in_flight
                    .iter()
                    .map(|l| (
                        String::from_utf8_lossy(&l.key.name).to_string(),
                        l.ops
                            .iter()
                            .map(|o| match o {
                                Op::Write { off, data, .. } =>
                                    format!("W{}+{}", off / 4096, data.len() / 4096),
                                o => format!("{o:?}").chars().take(20).collect(),
                            })
                            .collect::<Vec<_>>()
                    ))
                    .collect::<Vec<_>>()
            );
        }
        let Some(i) = found else {
            panic!("seed {seed}: recovered state matches no candidate: {errors:#?}");
        };
        // Continue from what was recovered; revisions of lists that were in
        // flight are now known from the engine.
        model = candidates[i].0.clone();
        for (k, o) in model.iter_mut() {
            o.revision = Some(sh.stat(k).unwrap().revision);
        }
        fd.fail_after(u64::MAX);
        check_discarded_once(&mut sh, &d, seed);
    }
    crashes
}

fn run_seeds(label: &str) {
    let seeds: u64 = std::env::var("HS_CRASH_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let only: Option<u64> = std::env::var("HS_CRASH_SEED")
        .ok()
        .and_then(|s| s.parse().ok());
    let range = only.map_or(0..seeds, |s| s..s + 1);
    let runs = range.end - range.start;
    let mut crashes = 0;
    for seed in range {
        crashes += run(seed);
    }
    assert!(crashes >= runs as usize);
    let mid = MID_CHECKPOINT.load(std::sync::atomic::Ordering::Relaxed);
    let discarded = DISCARDED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!(
        "{label}: {runs} runs, {crashes} crashes recovered and checked ({mid} so far during a fuzzy checkpoint, {discarded} blocks discarded)"
    );
    if runs >= 100 {
        // With metadata trees (X3) a checkpoint writes no pages and ends
        // in the round it starts: there is no "during". Formats 4 and 5
        // have them from the start (the counter is the process's, so in
        // a full run other tests' crashes hid this).
        let meta_trees =
            TREE.with(|t| t.get()) || FORMAT_4.with(|f| f.get()) || FORMAT_5.with(|f| f.get());
        // Runs that track discards (D545) draw other numbers: the count
        // is the other tests' to check.
        if !meta_trees && !TRACK.with(|t| t.get()) {
            assert!(mid > 50, "crashes during fuzzy checkpoints were exercised");
        }
        assert!(discarded > 0, "freed blocks were discarded");
    }
}

#[test]
fn random_crashes_recover_to_a_consistent_prefix() {
    run_seeds("default block maps");
}

/// The same, with every fragmented object's block map dense (D43), so
/// recovery replays into dense maps and checkpoints carry them.
#[test]
fn random_crashes_with_dense_block_maps() {
    POLICY.with(|p| {
        p.set(Some(DensePolicy {
            disabled: false,
            run_overhead: 1 << 20,
        }))
    });
    run_seeds("dense block maps");
    let seen = DENSE_SEEN.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("commits with dense block maps present: {seen}");
    assert!(seen > 100, "dense maps were exercised");
}

/// Block maps in the on-device tree (HS22 X2a): recovery replays into the
/// tree over the root the last checkpoint recorded, and checkpoints write
/// it with the superblock.
#[test]
fn random_crashes_with_the_block_map_tree() {
    TREE.with(|f| f.set(true));
    run_seeds("block-map tree");
}

/// Dedup DD0 (34-dedup.md §37.10.9): on devices of format 7, lists
/// convert parts of units to references among writes, zeros, truncates,
/// absorbs, takes and deletes; replay and checkpoints keep them, and
/// every read through them gives the model's data.
#[test]
fn random_crashes_with_references_to_content() {
    TREE.with(|f| f.set(true));
    REFS.with(|f| f.set(true));
    run_seeds("references to content");
    let n = REFERENCED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("blocks read through references: {n}");
    assert!(n > 1000, "references were exercised");
}

/// D545: recovery discards every block acknowledged state held and then
/// freed, whether the superblock it opens is clean (only what the log
/// freed is queued) or not (all free space is); and no block in use is
/// discarded (the device zeros discarded blocks, so the model's
/// comparison sees one).
#[test]
fn random_crashes_discard_every_freed_block_once() {
    TRACK.with(|t| t.set(true));
    run_seeds("discarded once");
    let sealed = SEALED_CLEAN.load(std::sync::atomic::Ordering::Relaxed);
    let clean = CLEAN_OPENS.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("superblocks marked clean: {sealed}; opens of a clean one: {clean}");
    assert!(
        sealed > 100 && clean > 50,
        "clean superblocks were exercised"
    );
}

/// The same with block maps and metadata in trees (format 7).
#[test]
fn random_crashes_discard_every_freed_block_once_with_trees() {
    TRACK.with(|t| t.set(true));
    TREE.with(|f| f.set(true));
    REFS.with(|f| f.set(true));
    run_seeds("discarded once, trees");
    let clean = CLEAN_OPENS.load(std::sync::atomic::Ordering::Relaxed);
    assert!(clean > 50, "clean superblocks were exercised");
}

/// HS22 X2c: devices converted to the block-map tree during recovery,
/// power lost at random points of the conversion, with dense block maps
/// so that converting reads them: every change survives either way.
#[test]
fn a_device_converted_to_the_tree_while_power_fails_keeps_every_change() {
    CONVERT.with(|c| c.set(true));
    POLICY.with(|p| {
        p.set(Some(DensePolicy {
            disabled: false,
            run_overhead: 1 << 20,
        }))
    });
    run_seeds("converted to the tree");
    let done = CONVERTED.load(std::sync::atomic::Ordering::Relaxed);
    let crashed = CONVERT_CRASHED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("conversions to the tree: {done} done, {crashed} interrupted by power loss");
    assert!(done > 50 && crashed > 50, "conversions were exercised");
}

/// D451: format-4 devices (ranges' checksums in the table) converted to
/// format 5 during recovery, power lost at random points: every change
/// survives either way.
#[test]
fn a_format_4_device_converted_to_format_5_while_power_fails_keeps_every_change() {
    FORMAT_4.with(|c| c.set(true));
    CONVERT.with(|c| c.set(true));
    run_seeds("format 4 converted");
    let done = CONVERTED.load(std::sync::atomic::Ordering::Relaxed);
    let crashed = CONVERT_CRASHED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("conversions to format 6: {done} done, {crashed} interrupted by power loss");
    assert!(done > 50 && crashed > 50, "conversions were exercised");
}

/// D452: format-5 devices converted to format 6 (new trees whose links
/// carry their pages' checksums) during recovery, power lost at random
/// points: every change survives, and a shard not yet switched opens as
/// format 5.
#[test]
fn a_format_5_device_converted_to_format_6_while_power_fails_keeps_every_change() {
    FORMAT_5.with(|c| c.set(true));
    CONVERT.with(|c| c.set(true));
    run_seeds("format 5 converted");
    let done = CONVERTED.load(std::sync::atomic::Ordering::Relaxed);
    let crashed = CONVERT_CRASHED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("conversions to format 6: {done} done, {crashed} interrupted by power loss");
    assert!(done > 50 && crashed > 50, "conversions were exercised");
}

/// HS22 X3: devices in X2's layout (block maps in a tree, metadata in
/// paged checkpoints) converted to metadata trees during recovery, power
/// lost at random points: every change survives either way.
#[test]
fn a_device_of_x2s_layout_converted_to_metadata_trees_keeps_every_change() {
    X2_LAYOUT.with(|c| c.set(true));
    CONVERT.with(|c| c.set(true));
    run_seeds("X2 layout converted");
    let done = CONVERTED.load(std::sync::atomic::Ordering::Relaxed);
    let crashed = CONVERT_CRASHED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("conversions to metadata trees: {done} done, {crashed} interrupted by power loss");
    assert!(done > 50 && crashed > 50, "conversions were exercised");
}

/// Devices of the first shard format, as every device was before v0.0.8,
/// stay in service until converted (D274).
#[test]
fn random_crashes_on_a_device_of_the_first_format() {
    FIRST_FORMAT.with(|f| f.set(true));
    run_seeds("first format");
}

/// D274: devices of the first format converted during recovery, power lost
/// at random points of the conversion, with dense block maps so that
/// converting repacks them (D270).
#[test]
fn a_device_converted_while_power_fails_keeps_every_change() {
    FIRST_FORMAT.with(|f| f.set(true));
    UPGRADE.with(|u| u.set(true));
    POLICY.with(|p| {
        p.set(Some(DensePolicy {
            disabled: false,
            run_overhead: 1 << 20,
        }))
    });
    run_seeds("converted");
    let done = UPGRADED.load(std::sync::atomic::Ordering::Relaxed);
    let crashed = UPGRADE_CRASHED.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("conversions: {done} done, {crashed} interrupted by power loss");
    assert!(done > 50 && crashed > 50, "conversions were exercised");
}

/// What a device fault did to the reopened shard.
#[derive(Debug, Default)]
struct Outcomes {
    /// Opened with every acknowledged change, every block read back.
    intact: usize,
    /// Opened with every acknowledged change; some block read as a
    /// checksum error.
    detected: usize,
    /// Refused to open.
    refused: usize,
    /// Opened without some acknowledged change: the seeds, and the first
    /// one's differences.
    silent: Vec<u64>,
    first: Option<String>,
}

#[derive(Debug, Clone, Copy)]
enum Damage {
    /// A block of the log ring, damaged on the media.
    LogBlock,
    /// One of the shard's superblock slots or their mirrors.
    ShardSuper,
    /// One of the device's two superblocks.
    DeviceSuper,
    /// A block of the data region: data, or a checkpoint page or directory.
    DataBlock,
    /// A write the device acknowledged and never stored.
    LostWrite,
    /// A write the device stored at another block.
    MisdirectedWrite,
    /// A block of either copy of the last checkpoint's directory (D269).
    CheckpointDirectory,
    /// A block of a checkpoint page, found by scrub before the restart
    /// (D269).
    ScrubbedPage,
    /// A block of a checkpoint page nothing read before the restart.
    CheckpointPage,
}

/// The model's lists applied as the engine answered them.
fn apply_results(
    seed: u64,
    model: &mut Model,
    batch: &[OpList],
    results: Vec<Result<Committed, OpError>>,
) {
    for (l, r) in batch.iter().zip(results) {
        match r {
            Ok(c) => assert!(
                model_apply(model, l, Some(c.revision)),
                "seed {seed}: engine accepted a list the model refuses: {l:?}"
            ),
            Err(OpError::AssertFailed { .. }) => {
                let mut probe = model.clone();
                assert!(
                    !model_apply(&mut probe, l, None),
                    "seed {seed}: engine refused a list the model accepts: {l:?}"
                );
            }
            Err(OpError::TooLarge) => {}
            Err(e) => panic!("seed {seed}: unexpected {e:?}"),
        }
    }
}

/// Whether `sh` holds `m`, reading block by block: a block may read as a
/// checksum error (counted), never as other data. Revisions aren't
/// compared: a damaged device's are not the question.
fn holds(sh: &Shard, m: &Model) -> Result<usize, String> {
    let engine_keys: Vec<ObjKey> = sh.index().objects.keys().cloned().collect();
    let model_keys: Vec<ObjKey> = m.keys().cloned().collect();
    if engine_keys != model_keys {
        return Err(format!(
            "keys differ: engine {engine_keys:?} model {model_keys:?}"
        ));
    }
    let mut bad = 0;
    for (k, o) in m {
        let st = sh.stat(k).unwrap();
        if st.size != o.size {
            return Err(format!("{k:?}: size {} vs model {}", st.size, o.size));
        }
        for b in 0..MAX_BLOCK {
            let want = o.data.get(&b).copied().unwrap_or(0);
            match sh.read(k, b * BLOCK as u64, BLOCK as u64) {
                Ok(d) if d.iter().all(|&x| x == want) => {}
                Ok(d) => return Err(format!("{k:?}: block {b} is {} not {want}", d[0])),
                Err(EngineError::Checksum { .. }) => bad += 1,
                Err(e) => return Err(format!("{k:?}: block {b}: {e}")),
            }
        }
        if sh.attrs(k).unwrap() != &o.attrs {
            return Err(format!("{k:?}: attrs differ"));
        }
        let kv = sh.kv_scan(k, b"", None, usize::MAX);
        let mkv: Vec<(Vec<u8>, Vec<u8>)> =
            o.kv.iter().map(|(a, b)| (a.clone(), b.clone())).collect();
        if kv != mkv {
            return Err(format!("{k:?}: kv differs"));
        }
    }
    Ok(bad)
}

/// One run: random batches on a device that may lose or misdirect one
/// write, a last list (the fence), then a block damaged on the media, and
/// a reopen. The fence is the one list whose loss is allowed: damage to
/// the last record looks like a write torn by a crash, and nothing after
/// it says otherwise. Any other acknowledged list lost is a failure.
fn damaged_run(seed: u64, damage: Damage, out: &mut Outcomes) {
    let mut rng = SmallRng::seed_from_u64(seed);
    PAGE.with(|p| p.set([None, Some(256), Some(2048)][seed as usize % 3]));
    let keys = keys();
    let blocks = 1024u64;
    let fd = Arc::new(FaultDev::new(blocks * BLOCK as u64));
    let d: Arc<dyn BlockDev> = fd.clone();
    format(
        &d,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 2,
            shards: 1,
            log_blocks: Some(64),
            ..Default::default()
        },
    )
    .unwrap();
    let mut sh = open_shard(&d).unwrap();
    let region = sh.region();
    match damage {
        Damage::LostWrite => fd.misstep(rng.random_range(0..200), WriteFault::Lost),
        Damage::MisdirectedWrite => fd.misstep(
            rng.random_range(0..200),
            WriteFault::Misdirected(rng.random_range(0..blocks)),
        ),
        _ => {}
    }
    let mut model: Model = BTreeMap::new();
    for _ in 0..rng.random_range(4..30) {
        let batch: Vec<OpList> = (0..rng.random_range(1..6))
            .map(|_| random_list(&mut rng, &keys))
            .collect();
        let results = sh
            .commit(batch.clone())
            .unwrap_or_else(|e| panic!("seed {seed}: commit failed: {e}"));
        apply_results(seed, &mut model, &batch, results);
    }
    let before_fence = model.clone();
    let fence = OpList {
        key: ObjKey::new(1, 7, Namespace::Meta, b"fence".to_vec(), 0),
        ops: vec![Op::KvPut(b"f".to_vec(), seed.to_le_bytes().to_vec())],
    };
    let results = sh.commit(vec![fence.clone()]).unwrap();
    apply_results(seed, &mut model, &[fence], results);
    // A checkpoint's blocks, for the damage that strikes them: one is
    // written now, so there is one to strike.
    let layout = match damage {
        Damage::CheckpointDirectory | Damage::ScrubbedPage | Damage::CheckpointPage => {
            sh.checkpoint().unwrap();
            let l = sh.checkpoint_layout();
            assert!(
                !l.directory_copy.is_empty(),
                "seed {seed}: a checkpoint writes its directory twice"
            );
            Some(l)
        }
        _ => None,
    };
    let pick = |rng: &mut SmallRng, runs: &[(u64, u64)]| {
        let blocks: Vec<u64> = runs.iter().flat_map(|&(s, n)| s..s + n).collect();
        blocks[rng.random_range(0..blocks.len())]
    };
    if let (Damage::ScrubbedPage, Some(l)) = (damage, &layout) {
        // Damaged on the media while the shard runs; scrub finds it.
        // Its magic, which every page's checksum covers (past the page's
        // length, its last block is neither checked nor read).
        let page = rng.random_range(0..l.pages.len());
        let b = l.pages[page][0].0;
        let mut buf = AlignedBuf::zeroed(BLOCK);
        d.read(b * BLOCK as u64, &mut buf).unwrap();
        buf[rng.random_range(0..8)] ^= rng.random_range(1..=255u8);
        d.write(b * BLOCK as u64, &buf).unwrap();
        let mut found = 0;
        for i in 0..l.pages.len() {
            found += sh.scrub_checkpoint_page(i).unwrap() as usize;
        }
        assert_eq!(found, 1, "seed {seed}: scrub finds the damaged page");
        assert!(!sh.scrub_checkpoint_directory().unwrap());
    }
    let mut img = fd.image();
    let struck = fd.struck();
    drop(sh);
    let hit = match damage {
        Damage::LogBlock => Some(region.start + 2 + rng.random_range(0..region.log_blocks)),
        // A slot or its mirror at the end of the log ring (D267).
        Damage::ShardSuper => Some(
            [0, 1, region.log_blocks, region.log_blocks + 1][rng.random_range(0..4)] + region.start,
        ),
        Damage::DeviceSuper => Some(rng.random_range(0..2)),
        Damage::DataBlock => Some(
            region.start
                + 2
                + region.log_blocks
                + rng.random_range(0..region.blocks - 2 - region.log_blocks),
        ),
        Damage::CheckpointDirectory => {
            let l = layout.as_ref().unwrap();
            let copy = [&l.directory, &l.directory_copy][rng.random_range(0..2)];
            Some(pick(&mut rng, copy))
        }
        Damage::CheckpointPage => {
            let l = layout.as_ref().unwrap();
            let page = rng.random_range(0..l.pages.len());
            Some(pick(&mut rng, &l.pages[page]))
        }
        Damage::LostWrite | Damage::MisdirectedWrite | Damage::ScrubbedPage => None,
    };
    if let Some(b) = hit {
        let at = b as usize * BLOCK + rng.random_range(0..BLOCK);
        img[at] ^= rng.random_range(1..=255u8);
    }
    let fd = Arc::new(FaultDev::from_image(img));
    let d: Arc<dyn BlockDev> = fd.clone();
    let sh = match open_shard(&d) {
        Ok(sh) => sh,
        Err(_) => {
            out.refused += 1;
            return;
        }
    };
    let mut errors = Vec::new();
    for c in [&model, &before_fence] {
        match holds(&sh, c) {
            Ok(0) => {
                out.intact += 1;
                return;
            }
            Ok(_) => {
                out.detected += 1;
                return;
            }
            Err(e) => errors.push(e),
        }
    }
    if std::env::var("HS_CRASH_DEBUG").is_ok() {
        eprintln!(
            "silent: seed {seed} {damage:?} hit {hit:?} struck {struck:?} log {}..{}",
            region.start + 2,
            region.start + 2 + region.log_blocks
        );
    }
    out.silent.push(seed);
    out.first.get_or_insert_with(|| {
        format!(
            "seed {seed}: {damage:?} at block {hit:?}, writes {struck:?}: opened without acknowledged changes: {errors:#?}"
        )
    });
}

fn damaged_seeds(damage: Damage) -> Outcomes {
    let seeds: u64 = std::env::var("HS_CRASH_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let only: Option<u64> = std::env::var("HS_CRASH_SEED")
        .ok()
        .and_then(|s| s.parse().ok());
    let mut out = Outcomes::default();
    for seed in only.map_or(0..seeds, |s| s..s + 1) {
        damaged_run(seed, damage, &mut out);
    }
    eprintln!(
        "{damage:?}: intact {}, detected {}, refused {}, silent {}",
        out.intact,
        out.detected,
        out.refused,
        out.silent.len()
    );
    if let Some(f) = &out.first {
        panic!(
            "{} of {damage:?} lost acknowledged changes silently ({:?}); {f}",
            out.silent.len(),
            out.silent
        );
    }
    out
}

#[test]
fn damaged_log_blocks_never_lose_acknowledged_changes() {
    damaged_seeds(Damage::LogBlock);
}

#[test]
fn a_damaged_shard_superblock_never_loses_acknowledged_changes() {
    damaged_seeds(Damage::ShardSuper);
}

#[test]
fn a_damaged_device_superblock_copy_is_read_past() {
    let out = damaged_seeds(Damage::DeviceSuper);
    assert_eq!(out.refused, 0, "the other copy serves");
}

#[test]
fn damaged_data_and_checkpoint_blocks_never_read_as_other_data() {
    damaged_seeds(Damage::DataBlock);
}

#[test]
fn a_lost_write_never_loses_acknowledged_changes_silently() {
    damaged_seeds(Damage::LostWrite);
}

#[test]
fn a_misdirected_write_never_loses_acknowledged_changes_silently() {
    damaged_seeds(Damage::MisdirectedWrite);
}

/// Either copy of the checkpoint directory serves (D269).
#[test]
fn a_damaged_checkpoint_directory_is_read_from_its_copy() {
    let out = damaged_seeds(Damage::CheckpointDirectory);
    assert_eq!(out.refused, 0, "the other copy serves");
}

/// Scrub reads every page and rewrites a damaged one (D269), so the
/// restart never meets it.
#[test]
fn a_page_damaged_and_scrubbed_never_refuses_the_shard() {
    let out = damaged_seeds(Damage::ScrubbedPage);
    assert_eq!(out.refused, 0, "the page was rewritten before the restart");
}

/// A page damaged after scrub last read it refuses the whole shard
/// (D268), never opens without its objects.
#[test]
fn a_damaged_checkpoint_page_refuses_the_shard_and_loses_nothing_silently() {
    let out = damaged_seeds(Damage::CheckpointPage);
    assert!(out.refused > 0, "a damaged page is noticed");
}

/// Recovering only the PGs in a damaged page's key range is for later
/// (D268); until then, the whole shard is refused.
#[test]
#[ignore = "D268: a damaged checkpoint page refuses the whole shard"]
fn a_damaged_checkpoint_page_never_refuses_the_shard() {
    let out = damaged_seeds(Damage::CheckpointPage);
    assert_eq!(out.refused, 0);
}
