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
//!
//! The sweep (34-dedup.md §37.10.6; D494, D504; DD2): each primary asks
//! the map service's leader for its pools' sweeps, marks the content
//! objects its PGs' reference runs name with the running one, and reports
//! each PG; once a sweep is complete, content PGs' primaries free the
//! content objects whose mark is two or more below it. As built in DD2,
//! sweeps are per pool, for every domain in it, and the pass marks the
//! content it converts to (rather than the content PG at its lookup).
//!
//! Pacing (D546): a chunk version is read once when it turns cold, and
//! again at the same revision only once a round (the pool's
//! `every_hours`), at the pool's rate; a content PG that stores a unit's
//! content asks the candidate's PG to read its chunk again at its next
//! pass (`DedupConvert`), so a first sighting converts without waiting
//! for a round.

use crate::{ReadKind, ShardState, Spans};
use hyperstor_engine::{EngineError, Namespace, ObjKey};
use hyperstor_meta::{DedupSettings, PgInfo};
use hyperstor_proto::{
    Code, Contents as Named, DEDUP_NEW, DEDUP_PRESENT, DEDUP_SEEN, Msg, Target, UndoPace, WireKey,
    WireOp,
};
use hyperstor_reactor::time::sleep;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Objects whose references are listed or compared in one call on the
/// shard, the reactor given up after each (D601).
const REFERRING_SLICE: usize = 64;
/// Content ids past which an answer to [`Msg::Referring`] ends, 40 bytes
/// each.
const REFERRING_ANSWER: usize = 16 * 1024;

/// How often a node sends its reports for a pool's running sweep again
/// (#779, I655): a new leader waits for them at most this long.
fn report_again() -> Duration {
    Duration::from_millis(crate::faults::REPORT_AGAIN_MS.load(std::sync::atomic::Ordering::Relaxed))
}

/// Blocks of a unit: 64 KiB (D496).
const UNIT: usize = 16 * 4096;
/// Candidates a content PG's primary keeps in memory, at most (about 64
/// bytes each): once the newer half fills, the older half goes (#776).
const MAX_CANDIDATES: usize = 1 << 20;
/// Candidates dropped, or checked by a sweep, at a time between yields
/// (#776): a few milliseconds of a reactor at most.
const CANDIDATE_SLICE: usize = 1024;
/// Ids per lookup.
const BATCH: usize = 256;

/// A candidate's key: (pool, content object name).
type CandidateKey = (u32, Vec<u8>);

/// A candidate: where the unit was, when, the pool's running sweep then,
/// and its chunk version (name, version) if the lookup named it, to ask
/// its PG to convert (D546).
type Candidate = (u64, Instant, u64, Option<(Vec<u8>, u64)>);

/// The content PGs' candidates, in two generations (#776). A lookup's
/// answer runs on its connection's task, so no step may go over the whole
/// table: a hash map's growth rehashed every entry in one insert, and
/// evicting by age sorted a million times. Here, ordered maps grow a node
/// at a time; when the young generation reaches half the cap it becomes
/// the old one, and the previous old one is retired: handed back to be
/// freed by a task of its own ([`free_in_slices`]), so it goes whether or
/// not lookups and sweeps keep coming (I652). A candidate
/// refreshed moves to the young generation, so the half dropped is the
/// one no lookup refreshed for longest, as the age sort kept.
/// One generation of [`Candidates`].
type Generation = BTreeMap<CandidateKey, Candidate>;

/// Frees a retired generation [`CANDIDATE_SLICE`] candidates at a time,
/// with a yield between, in a task of its own (I652): freeing half a
/// million at once held a reactor, and made glibc's next large allocation
/// merge every small chunk freed (293 ms measured, #777).
async fn free_in_slices(retired: Generation) {
    let mut it = retired.into_iter();
    while it.by_ref().take(CANDIDATE_SLICE).count() == CANDIDATE_SLICE {
        hyperstor_reactor::yield_now().await;
    }
}

struct Candidates {
    young: BTreeMap<CandidateKey, Candidate>,
    old: BTreeMap<CandidateKey, Candidate>,
    /// The most kept: half in each generation.
    cap: usize,
}

impl Default for Candidates {
    fn default() -> Self {
        Self::with_cap(MAX_CANDIDATES)
    }
}

impl Candidates {
    fn with_cap(cap: usize) -> Self {
        Candidates {
            young: BTreeMap::new(),
            old: BTreeMap::new(),
            cap: cap.max(2),
        }
    }

    fn get(&self, k: &CandidateKey) -> Option<&Candidate> {
        self.young.get(k).or_else(|| self.old.get(k))
    }

    /// Records `k`, in the young generation; retires the old one when the
    /// young is full, and hands it back to be freed in slices.
    #[must_use]
    fn insert(&mut self, k: CandidateKey, v: Candidate) -> Option<Generation> {
        self.old.remove(&k);
        self.young.insert(k, v);
        if self.young.len() < self.cap / 2 {
            return None;
        }
        let young = std::mem::take(&mut self.young);
        let old = std::mem::replace(&mut self.old, young);
        (!old.is_empty()).then_some(old)
    }

    fn remove(&mut self, k: &CandidateKey) -> Option<Candidate> {
        self.young.remove(k).or_else(|| self.old.remove(k))
    }

    /// Candidates kept, retired ones not counted.
    fn len(&self) -> usize {
        self.young.len() + self.old.len()
    }

    /// Checks up to `n` of `pool`'s candidates in one generation (the
    /// young one if `young`), from `from` on, and drops those `keep`
    /// refuses: the last key checked, or `None` once the pool's are done.
    fn retain_slice(
        &mut self,
        young: bool,
        pool: u32,
        from: &std::ops::Bound<CandidateKey>,
        n: usize,
        keep: impl Fn(&Candidate) -> bool,
    ) -> Option<CandidateKey> {
        let g = if young {
            &mut self.young
        } else {
            &mut self.old
        };
        let mut gone = Vec::new();
        let mut last = None;
        for (k, v) in g
            .range((from.clone(), std::ops::Bound::Unbounded))
            .take_while(|(k, _)| k.0 == pool)
            .take(n)
        {
            if !keep(v) {
                gone.push(k.clone());
            }
            last = Some(k);
        }
        let last = last.cloned();
        for k in gone {
            g.remove(&k);
        }
        last
    }
}

/// A content object's attribute: the sweep that last marked it, a
/// big-endian u64; absent counts as 0 (34-dedup.md §37.10.6).
pub(crate) const MARK: &[u8] = b"m";

/// What a sweep's mark or free is counted as writing on each copy, for
/// its pace (D568): about a block of the engine's commit.
const SWEEP_WRITE: u64 = 4096;

/// The pause after a sweep's mark or free (D568): [`SWEEP_WRITE`] on each
/// of `copies`, at `rate_mib` MiB/s.
fn sweep_pause(rate_mib: u16, copies: u8) -> Duration {
    let bytes = SWEEP_WRITE * u64::from(copies.max(1));
    Duration::from_micros(bytes * 1_000_000 / (u64::from(rate_mib.max(1)) << 20))
}

/// How marking a content object went.
#[derive(Debug, PartialEq)]
enum Marked {
    /// It carries the sweep, or a later one.
    Yes,
    /// It doesn't exist.
    Absent,
    /// It couldn't be told now.
    Unknown,
}

/// A node's dedup state.
#[derive(Default)]
pub(crate) struct State {
    /// Head chunk versions: the revision last seen and when it was first
    /// seen at it, to tell when one has held for `cold-after` (D503).
    seen: RefCell<BTreeMap<ObjKey, (u64, Instant)>>,
    /// Chunk versions the pass dealt with whole: the revision and when
    /// (D546). One isn't read again at that revision until its round has
    /// passed, or a [`Msg::DedupConvert`] names it.
    passed: RefCell<BTreeMap<ObjKey, (u64, Instant)>>,
    /// Chunk versions a [`Msg::DedupConvert`] named since the pass last
    /// began reading them: read at the next pass, and not recorded as
    /// passed by a read that began before it came.
    told: RefCell<BTreeSet<ObjKey>>,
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
    /// Chunk versions read again for a [`Msg::DedupConvert`] (D546), and
    /// those skipped as passed this round.
    pub convert_asked: Cell<u64>,
    pub skipped: Cell<u64>,
    /// Each pool's sweeps as last answered: (running, complete).
    sweeps: RefCell<HashMap<u32, (u64, u64)>>,
    /// PGs this node scanned and reported, as reported: (pool, PG) →
    /// (PG epoch, PG count, sweep).
    reported: RefCell<hyperstor_meta::sweeps::Reports>,
    /// What each reported PG measured for its sweep (referenced bytes,
    /// content bytes), sent again with its report (#779).
    reported_bytes: RefCell<HashMap<(u32, u32), (u64, u64)>>,
    /// When each pool's reports for its running sweep were last all sent
    /// again (#779).
    reported_again: RefCell<HashMap<u32, Instant>>,
    /// The last sweep complete each PG's content was freed after.
    freed: RefCell<HashMap<(u32, u32), u64>>,
    /// Of those, what the leader was told (D588), and when each pool's
    /// were last all sent again, as a new leader starts without them.
    freed_told: RefCell<HashMap<(u32, u32), u64>>,
    freed_again: RefCell<HashMap<u32, Instant>>,
    /// Content objects marked, freed, and found missing for a reference
    /// (which must never happen), by this node's sweeps.
    pub marked: Cell<u64>,
    pub freed_objects: Cell<u64>,
    pub dangling: Cell<u64>,
    /// Pools with dedup off: when to ask the leader again whether they are
    /// swept (D555). Asked at every pass while they are, else hourly.
    off_asked: RefCell<HashMap<u32, Instant>>,
    /// When this device last did its part in every pool's sweeps.
    swept_at: Cell<Option<Instant>>,
    /// Bytes `undo` rewrote back into blocks of their own (D555).
    pub undone: Cell<u64>,
    /// What the passes still have to read in each pool with dedup on
    /// (D589).
    backlog: RefCell<BTreeMap<u32, Backlog>>,
}

/// How often at most a pool's PGs are looked through for chunk versions
/// due (D589); a pool with a short `cold-after` is as often as it is
/// passed over, a quarter of that.
const SURVEY_EVERY: Duration = Duration::from_secs(600);

/// How much reading a device's rate is taken over (D589).
const RATE_OVER: Duration = Duration::from_secs(60);

/// What this device's passes still have to read in a pool (D589).
#[derive(Debug, Default)]
struct Backlog {
    /// Bytes due in each PG, as last looked through, less what was read
    /// since.
    due: BTreeMap<u32, u64>,
    /// When they last rose from nothing.
    since: Option<Instant>,
    /// When every PG was last looked through; none before the first time.
    surveyed: Option<Instant>,
    /// Bytes read lately, and the time it took.
    read: (u64, Duration),
}

impl Backlog {
    fn bytes(&self) -> u64 {
        self.due.values().sum()
    }

    /// Notes `bytes` due in `pg`, in place of what was.
    fn set(&mut self, pg: u32, bytes: u64, now: Instant) {
        if bytes == 0 {
            self.due.remove(&pg);
        } else {
            self.due.insert(pg, bytes);
        }
        self.mark(now);
    }

    /// Notes `bytes` of `pg` read, which took `took`. Half the history goes
    /// each time it covers [`RATE_OVER`], so the rate follows the last
    /// minute or two.
    fn took(&mut self, pg: u32, bytes: u64, took: Duration, now: Instant) {
        if let Some(d) = self.due.get_mut(&pg) {
            *d = d.saturating_sub(bytes);
            if *d == 0 {
                self.due.remove(&pg);
            }
        }
        self.read.0 += bytes;
        self.read.1 += took;
        if self.read.1 >= RATE_OVER {
            self.read = (self.read.0 / 2, self.read.1 / 2);
        }
        self.mark(now);
    }

    fn mark(&mut self, now: Instant) {
        if self.due.is_empty() {
            self.since = None;
        } else {
            self.since.get_or_insert(now);
        }
    }

    /// Bytes a second read lately; none before anything was.
    fn rate(&self) -> Option<u64> {
        let secs = self.read.1.as_secs_f64();
        (self.read.0 > 0 && secs > 0.0).then(|| (self.read.0 as f64 / secs).max(1.0) as u64)
    }
}

/// Content objects as (domain, content id).
type Contents = BTreeSet<(u64, [u8; 32])>;

/// How long a pool with dedup off that isn't swept waits before the leader
/// is asked again (D555): a new leader may find content left.
const OFF_ASK_AGAIN: Duration = Duration::from_secs(3600);

/// How often a pass stops between two chunk versions for the pools' sweeps
/// (#792): as often as a device with nothing to pass over looks for them.
const SWEEP_LOOK: Duration = Duration::from_secs(10);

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
    /// `cold-after`, between a second and ten. Each takes the chunk
    /// versions newly cold, those whose round has passed and those a
    /// `DedupConvert` named (D546).
    ///
    /// A pool with dedup off is still swept while the leader says it holds
    /// content objects (D555): asked at each pass while it does, hourly
    /// while it doesn't.
    ///
    /// Every pool's sweep comes before the passes, and again every
    /// [`SWEEP_LOOK`] while one goes on (#792).
    pub(crate) async fn dedup_passes(self: Rc<Self>) {
        loop {
            self.dedup_sweeps().await;
            self.survey_backlogs().await;
            // A pool turned on is noticed within this.
            let mut wait = Duration::from_secs(10);
            for (pool, d) in self.dedup_pools() {
                self.dedup_pool(pool, d).await;
                wait = wait.min(Duration::from_secs((d.cold_after / 4).into()));
            }
            sleep(wait.max(Duration::from_secs(1))).await;
        }
    }

    /// The pools with dedup on, and their settings.
    fn dedup_pools(&self) -> Vec<(u32, DedupSettings)> {
        self.map()
            .pools
            .values()
            .filter_map(|p| p.dedup.map(|d| (p.id, d)))
            .collect()
    }

    /// This device's part in every pool's sweeps, those of pools with
    /// dedup off included while the leader says they are swept.
    ///
    /// Run by the task that runs the passes, between two chunk versions
    /// and never beside one: a sweep may report this device's PGs only
    /// while no conversion of its own is under way (§37.10.6).
    async fn dedup_sweeps(&self) {
        for (pool, _) in self.dedup_pools() {
            self.dedup.off_asked.borrow_mut().remove(&pool);
            self.allow_references().await;
            self.dedup_sweep(pool).await;
        }
        let off: Vec<u32> = self
            .map()
            .pools
            .values()
            .filter(|p| p.dedup.is_none() && p.id != hyperstor_meta::META_POOL)
            .map(|p| p.id)
            .collect();
        let now = Instant::now();
        self.dedup
            .off_asked
            .borrow_mut()
            .retain(|p, _| off.contains(p));
        for pool in off {
            let due = self
                .dedup
                .off_asked
                .borrow()
                .get(&pool)
                .is_none_or(|t| *t <= now);
            if !due {
                continue;
            }
            let swept = self.dedup_sweep(pool).await;
            let next = if swept { now } else { now + OFF_ASK_AGAIN };
            self.dedup.off_asked.borrow_mut().insert(pool, next);
        }
        self.dedup.swept_at.set(Some(Instant::now()));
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
    async fn dedup_pool(&self, pool: u32, d: DedupSettings) {
        if !self.shard.get().await.has_references() {
            return;
        }
        for pg in self.led_pgs(pool) {
            if !self.dedup_pg(pool, pg, d).await {
                return;
            }
        }
    }

    /// The pool's dedup settings as the current map has them: `None` once
    /// dedup is off or the pool is gone. Read before each chunk version,
    /// so a pass stops within one once dedup goes off, and a new rate
    /// applies from the next (#736, D566).
    fn dedup_now(&self, pool: u32) -> Option<DedupSettings> {
        self.map().pools.get(&pool).and_then(|p| p.dedup)
    }

    /// The pass over one PG: its volume chunk versions, cold ones hashed,
    /// looked up and converted; those passed at the same revision this
    /// round skipped (D546). Whether the pass goes on: false once the
    /// pool's dedup is off (#736).
    ///
    /// The PG is listed, and each version's revision read, with the index
    /// pages read through the ring a batch at a time and the reactor given
    /// up every [`crate::Pacer`] slice (#763): in one poll, a pass over a
    /// tree device's PG held its reactor for up to 39 s, past its map
    /// lease. A version whose skip needs no revision isn't read at all
    /// (D572): a head seen within `cold-after`, or a version passed this
    /// round and not named by a `DedupConvert`.
    async fn dedup_pg(&self, pool: u32, pg: u32, d: DedupSettings) -> bool {
        let cold = Duration::from_secs(d.cold_after.into());
        let round = round(d);
        let keys = self.volume_chunks(pool, pg).await;
        let now = Instant::now();
        // Chunk versions due that couldn't be dealt with whole: still due.
        let mut left = 0;
        let mut pacer = crate::Pacer::new();
        for i in 0..keys.len() {
            pacer.pace().await;
            // A pass lasts as long as there is cold data to read, hours at
            // a low rate: the pools' sweeps don't wait for its end (#792).
            let swept = self.dedup.swept_at.get();
            if swept.is_none_or(|t| t.elapsed() >= SWEEP_LOOK) {
                self.dedup_sweeps().await;
                self.survey_backlogs().await;
            }
            let k = &keys[i];
            // A batch's index pages read through the ring together, before
            // its revisions are read one at a time (D462, D464).
            if i % crate::WALK_BATCH == 0 {
                let batch: Vec<&ObjKey> = (i..(i + crate::WALK_BATCH).min(keys.len()))
                    .filter(|&j| {
                        self.passed_over(&keys[j], is_head(&keys, j), now, cold, round)
                            .is_none()
                    })
                    .map(|j| &keys[j])
                    .collect();
                if !batch.is_empty() {
                    self.off_reactor(crate::IndexPath::Dedup, |sh| {
                        for k in &batch {
                            std::hint::black_box(sh.stat(k));
                        }
                    })
                    .await;
                }
            }
            let head = is_head(&keys, i);
            match self.passed_over(k, head, now, cold, round) {
                Some(true) => {
                    self.dedup.skipped.set(self.dedup.skipped.get() + 1);
                    crate::metrics::ShardMetrics::add(&self.metrics.dedup_chunks_skipped, 1);
                    continue;
                }
                Some(false) => continue,
                None => {}
            }
            let Some((rev, size)) = self
                .off_reactor(crate::IndexPath::Dedup, |sh| {
                    sh.stat(k).map(|s| (s.revision, read_size(s.size)))
                })
                .await
            else {
                continue;
            };
            if head {
                let mut seen = self.dedup.seen.borrow_mut();
                let at = seen.entry(k.clone()).or_insert((rev, now));
                if at.0 != rev {
                    *at = (rev, now);
                }
                if now.duration_since(at.1) < cold {
                    continue;
                }
            }
            let passed = self.dedup.passed.borrow().get(k).copied();
            let told = self.dedup.told.borrow_mut().remove(k);
            if !told && passed.is_some_and(|(r, at)| r == rev && now.duration_since(at) < round) {
                self.dedup.skipped.set(self.dedup.skipped.get() + 1);
                crate::metrics::ShardMetrics::add(&self.metrics.dedup_chunks_skipped, 1);
                continue;
            }
            let Some(now_d) = self.dedup_now(pool) else {
                return false;
            };
            let began = Instant::now();
            let whole = self.dedup_chunk(k, now_d.rate_mib).await;
            let done = Instant::now();
            if whole && !self.dedup.told.borrow().contains(k) {
                self.dedup
                    .passed
                    .borrow_mut()
                    .insert(k.clone(), (rev, done));
            } else {
                left += size;
            }
            self.dedup
                .backlog
                .borrow_mut()
                .entry(pool)
                .or_default()
                .took(pg, size, done - began, done);
        }
        self.dedup
            .backlog
            .borrow_mut()
            .entry(pool)
            .or_default()
            .set(pg, left, Instant::now());
        self.forget_gone(pool, pg, &keys).await;
        true
    }

    /// PG `pool`.`pg`'s volume chunk versions, in order, listed a slice at
    /// a time (#770): in one poll, a large PG's listing, with a map of its
    /// heads and the forgetting after a pass, held a pilot device's reactor
    /// for 270–350 ms.
    async fn volume_chunks(&self, pool: u32, pg: u32) -> Vec<ObjKey> {
        let mut keys: Vec<ObjKey> = Vec::new();
        loop {
            let after = keys.last().cloned();
            let slice = self
                .off_reactor(crate::IndexPath::Dedup, |sh| {
                    sh.list_pg_slice(pool, pg, Some(Namespace::Vol), after.as_ref(), PG_SLICE)
                })
                .await;
            let more = slice.len() == PG_SLICE;
            keys.extend(slice);
            if !more {
                return keys;
            }
            hyperstor_reactor::yield_now().await;
        }
    }

    /// Looks through the PGs this device leads of each pool with dedup on
    /// for what its passes still have to read (D589), where that wasn't
    /// done for [`SURVEY_EVERY`]. Beside the passes, which take their PGs
    /// one after another, hours each in a pool just turned on.
    async fn survey_backlogs(&self) {
        let pools = self.dedup_pools();
        self.dedup
            .backlog
            .borrow_mut()
            .retain(|p, _| pools.iter().any(|(x, _)| x == p));
        if !self.shard.get().await.has_references() {
            return;
        }
        for (pool, d) in pools {
            let every = SURVEY_EVERY.min(Duration::from_secs(u64::from(d.cold_after / 4).max(1)));
            let at = self
                .dedup
                .backlog
                .borrow()
                .get(&pool)
                .and_then(|b| b.surveyed);
            if at.is_some_and(|t| t.elapsed() < every) {
                continue;
            }
            let pgs = self.led_pgs(pool);
            for pg in &pgs {
                let bytes = self.due_in(pool, *pg, d).await;
                let mut all = self.dedup.backlog.borrow_mut();
                all.entry(pool).or_default().set(*pg, bytes, Instant::now());
            }
            let now = Instant::now();
            let mut all = self.dedup.backlog.borrow_mut();
            let b = all.entry(pool).or_default();
            b.due.retain(|pg, _| pgs.contains(pg));
            b.mark(now);
            b.surveyed = Some(now);
        }
    }

    /// The bytes of PG `pool`.`pg`'s chunk versions that a pass would read
    /// now ([`due`]), from the index.
    async fn due_in(&self, pool: u32, pg: u32, d: DedupSettings) -> u64 {
        let cold = Duration::from_secs(d.cold_after.into());
        let round = round(d);
        let keys = self.volume_chunks(pool, pg).await;
        let now = Instant::now();
        let mut bytes = 0;
        for from in (0..keys.len()).step_by(crate::WALK_BATCH) {
            let batch: Vec<(usize, &ObjKey)> = (from..(from + crate::WALK_BATCH).min(keys.len()))
                .map(|i| (i, &keys[i]))
                .filter(|(i, k)| {
                    self.passed_over(k, is_head(&keys, *i), now, cold, round)
                        .is_none()
                })
                .collect();
            if batch.is_empty() {
                continue;
            }
            let stats = self
                .off_reactor(crate::IndexPath::Dedup, |sh| {
                    batch
                        .iter()
                        .map(|(_, k)| sh.stat(k).map(|s| (s.revision, read_size(s.size))))
                        .collect::<Vec<_>>()
                })
                .await;
            for ((i, k), stat) in batch.into_iter().zip(stats) {
                let Some((rev, size)) = stat else { continue };
                let (seen, passed) = (self.dedup.seen.borrow(), self.dedup.passed.borrow());
                let seen = is_head(&keys, i).then(|| seen.get(k).copied());
                let passed = passed
                    .get(k)
                    .copied()
                    .filter(|_| !self.dedup.told.borrow().contains(k));
                if due(rev, seen, passed, (now, cold, round)) {
                    bytes += size;
                }
            }
            hyperstor_reactor::yield_now().await;
        }
        bytes
    }

    /// The PGs of `pool` this device is primary of.
    fn led_pgs(&self, pool: u32) -> Vec<u32> {
        self.map()
            .pgs
            .iter()
            .filter(|((p, _), info)| *p == pool && info.primary() == Some(self.me))
            .map(|((_, pg), _)| *pg)
            .collect()
    }

    /// What this device's passes still have to read, for the map service
    /// (D589): none for a pool not looked through yet.
    pub(crate) fn backlogs(&self) -> Vec<hyperstor_proto::PoolBacklog> {
        let all = self.dedup.backlog.borrow();
        self.dedup_pools()
            .into_iter()
            .filter_map(|(pool, d)| {
                let b = all.get(&pool)?;
                b.surveyed?;
                let allowed = f64::from(d.rate_mib.max(1)) * f64::from(1 << 20);
                let second = Duration::from_secs(1);
                let slower = self
                    .governor
                    .stretch(second, f64::from(d.rate_mib))
                    .as_secs_f64();
                Some(hyperstor_proto::PoolBacklog {
                    pool,
                    bytes: b.bytes(),
                    rate: b.rate().unwrap_or_else(|| (allowed / slower) as u64).max(1),
                    since_secs: b.since.map_or(0, |t| t.elapsed().as_secs() as u32),
                })
            })
            .collect()
    }

    /// Forgets what PG `pool`.`pg` no longer holds (`held`, sorted): its
    /// own entries of `seen`, `passed` and `told`, [`PG_SLICE`] at a time
    /// with yields between, not a walk of the device's whole state per PG
    /// (#770).
    async fn forget_gone(&self, pool: u32, pg: u32, held: &[ObjKey]) {
        let s = &self.dedup;
        let from = |after: Option<&ObjKey>| pg_from(pool, pg, after);
        forget_in_slices(
            |after| {
                gone(
                    s.seen.borrow().range(from(after)).map(|(k, _)| k),
                    pool,
                    pg,
                    held,
                )
            },
            |ks| {
                let mut m = s.seen.borrow_mut();
                ks.iter().for_each(|k| _ = m.remove(k));
            },
        )
        .await;
        forget_in_slices(
            |after| {
                gone(
                    s.passed.borrow().range(from(after)).map(|(k, _)| k),
                    pool,
                    pg,
                    held,
                )
            },
            |ks| {
                let mut m = s.passed.borrow_mut();
                ks.iter().for_each(|k| _ = m.remove(k));
            },
        )
        .await;
        forget_in_slices(
            |after| gone(s.told.borrow().range(from(after)), pool, pg, held),
            |ks| {
                let mut m = s.told.borrow_mut();
                ks.iter().for_each(|k| _ = m.remove(k));
            },
        )
        .await;
    }

    /// [`passed_over`] on this device's dedup state.
    fn passed_over(
        &self,
        k: &ObjKey,
        head: bool,
        now: Instant,
        cold: Duration,
        round: Duration,
    ) -> Option<bool> {
        passed_over(
            &self.dedup.seen.borrow(),
            &self.dedup.passed.borrow(),
            &self.dedup.told.borrow(),
            k,
            head,
            (now, cold, round),
        )
    }

    /// Hashes one cold chunk version's units, looks them up, stores the
    /// content of those seen before, and converts those whose content
    /// object exists, in one list on the revision read, reading at
    /// `rate_mib` MiB/s. Whether every unit was dealt with: looked up,
    /// and converted where it could be; if not, the next pass tries again.
    async fn dedup_chunk(&self, key: &ObjKey, rate_mib: u16) -> bool {
        let Some((lineage, chunk, branch)) = chunk_of(&key.name) else {
            return true;
        };
        let Some(domain) = self.dedup_domain(lineage, branch).await else {
            return false;
        };
        let Some(dkey) = self.dedup_key(domain).await else {
            return false;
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
            return false;
        };
        crate::metrics::ShardMetrics::add(&self.metrics.dedup_chunks_read, 1);
        crate::metrics::ShardMetrics::add(&self.metrics.dedup_read_bytes, buf.len() as u64);
        // Paced at the pool's rate (D546), slowed further while the
        // device's latency is high (D573).
        let pause = Duration::from_micros(
            buf.len() as u64 * 1_000_000 / (u64::from(rate_mib.max(1)) << 20),
        );
        sleep(self.governor.stretch(pause, f64::from(rate_mib))).await;
        let units = units(&buf, &runs);
        if units.is_empty() {
            return true;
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
        let answers = self
            .dedup_lookup(key.pool, domain, &asked, (key.name.clone(), key.version))
            .await;
        let whole = answers.iter().all(Option::is_some);
        if !answers
            .iter()
            .any(|a| matches!(a, Some(DEDUP_PRESENT | DEDUP_SEEN)))
        {
            return whole;
        }
        // The content each reference names is marked with the running
        // sweep, as the leader has it now, before the reference is made:
        // so no sweep complete since can have missed it (§37.10.6). This
        // node's own PGs report a sweep only after this list is done.
        let Ok((sweep, ..)) = self
            .client
            .dedup_sweep(key.pool, Vec::new(), Vec::new(), Vec::new())
            .await
        else {
            return false;
        };
        let mut whole = whole;
        let mut ops = vec![WireOp::AssertRevision(rev)];
        for ((u, id), a) in units.iter().zip(&ids).zip(answers) {
            let data = &buf[u * UNIT..(u + 1) * UNIT];
            let name = hyperstor_engine::cas_name(domain, id);
            match a {
                Some(DEDUP_PRESENT) => {
                    if self.mark(key.pool, &name, sweep).await != Marked::Yes {
                        whole = false;
                        continue;
                    }
                }
                Some(DEDUP_SEEN) => {
                    let stored = self
                        .client
                        .exec(
                            key.pool,
                            hyperstor_proto::NS_CAS,
                            &name,
                            &[
                                WireOp::AssertAttrAtMost {
                                    name: MARK.to_vec(),
                                    max: sweep,
                                },
                                WireOp::Write {
                                    off: 0,
                                    data: data.to_vec(),
                                },
                                WireOp::SetAttr(MARK.to_vec(), sweep.to_be_bytes().to_vec()),
                            ],
                        )
                        .await;
                    match stored {
                        Ok(()) => {
                            self.dedup.stored.set(self.dedup.stored.get() + 1);
                            crate::metrics::ShardMetrics::add(
                                &self.metrics.dedup_contents_stored,
                                1,
                            );
                        }
                        // Stored before, and marked by a later sweep.
                        Err(_) if self.mark(key.pool, &name, sweep).await == Marked::Yes => {}
                        Err(_) => {
                            whole = false;
                            continue;
                        }
                    }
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
            return whole;
        }
        let n = ops.len() as u64 - 1;
        match self
            .client
            .exec_chunk(key.pool, lineage, chunk, branch, key.version, &ops)
            .await
        {
            Ok(()) => {
                self.dedup.converted.set(self.dedup.converted.get() + n);
                crate::metrics::ShardMetrics::add(&self.metrics.dedup_units_converted, n);
                whole
            }
            // A write since the read: the next pass tries again.
            Err(_) => {
                self.dedup.aborted.set(self.dedup.aborted.get() + 1);
                false
            }
        }
    }

    /// What the content PGs' primaries know of `ids` of `domain` in
    /// `pool`, in order; None for an id whose primary didn't answer. The
    /// units are chunk version `from`'s, named to primaries that record
    /// it (D546).
    async fn dedup_lookup(
        &self,
        pool: u32,
        domain: u64,
        ids: &[([u8; 32], u64)],
        from: (Vec<u8>, u64),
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
            let from = (conn.version() >= hyperstor_proto::CONVERT_VERSION).then(|| from.clone());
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
                    from: from.clone(),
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
    /// recorded it before, else `new`, now recorded with the chunk
    /// version `from`, if named.
    pub(crate) async fn dedup_answer(
        &self,
        to: Target,
        domain: u64,
        ids: Vec<([u8; 32], u64)>,
        from: Option<(Vec<u8>, u64)>,
    ) -> Msg {
        if let Err(m) = self.check(&to, true).await {
            return m;
        }
        let pg_count = self.map().pools.get(&to.pool).map(|p| p.pg_count);
        let sweep = self.dedup.sweeps.borrow().get(&to.pool).map_or(0, |s| s.0);
        // After the check's awaits: a commit may be in flight (I613). The
        // content objects' index pages read through the ring, not in this
        // reactor's own calls (#763, D462).
        let present: Vec<bool> = self
            .off_reactor(crate::IndexPath::Dedup, |sh| {
                ids.iter()
                    .map(|(id, _)| {
                        let name = hyperstor_engine::cas_name(domain, id);
                        let okey = ObjKey::new(to.pool, to.pg, Namespace::Cas, name, 0);
                        sh.stat(&okey).is_some()
                    })
                    .collect()
            })
            .await;
        let mut cands = self.dedup.candidates.borrow_mut();
        let now = Instant::now();
        let answers = ids
            .iter()
            .zip(present)
            .map(|((id, at), present)| {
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
                if present {
                    return DEDUP_PRESENT;
                }
                match cands.get(&(to.pool, name.clone())) {
                    Some((was, ..)) if was != at => DEDUP_SEEN,
                    _ => {
                        if let Some(retired) =
                            cands.insert((to.pool, name), (*at, now, sweep, from.clone()))
                        {
                            hyperstor_reactor::spawn(free_in_slices(retired));
                        }
                        DEDUP_NEW
                    }
                }
            })
            .collect();
        self.metrics
            .dedup_candidates
            .store(cands.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Msg::DedupLookupOk { answers }
    }

    /// Content object `name` of `pool` was stored here, as its PG's
    /// primary: its candidate, if it named its chunk version, is asked to
    /// convert (34-dedup.md §37.10.3, D546), and is forgotten either way.
    /// A request lost is made good by the candidate's next round.
    pub(crate) async fn dedup_stored(&self, pool: u32, name: Vec<u8>) {
        let Some((_, _, _, Some((chunk, version)))) =
            self.dedup.candidates.borrow_mut().remove(&(pool, name))
        else {
            return;
        };
        let map = self.map();
        let Some(p) = map.pools.get(&pool) else {
            return;
        };
        let pg = p.pg_of_key(hyperstor_placement::NS_VOL, &chunk);
        let Some(info) = map.pg(pool, pg) else {
            return;
        };
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        if info.primary() == Some(self.me) {
            self.dedup_convert(to, chunk, version).await;
            return;
        }
        let Some(addr) = info.primary().and_then(|d| map.device_addr(d)) else {
            return;
        };
        let Ok(conn) = self.peer(addr).await else {
            return;
        };
        if conn.version() >= hyperstor_proto::CONVERT_VERSION {
            let ask = Msg::DedupConvert {
                to,
                name: chunk,
                version,
            };
            let _ = conn.call(&ask, &[]).await;
        }
    }

    /// The answer to a [`Msg::DedupConvert`] at a PG's primary: chunk
    /// version (`name`, `version`) is read again at the next pass, which
    /// hashes it and converts what its lookups find present (D546).
    pub(crate) async fn dedup_convert(&self, to: Target, name: Vec<u8>, version: u64) -> Msg {
        if let Err(m) = self.check(&to, true).await {
            return m;
        }
        let key = ObjKey::new(to.pool, to.pg, Namespace::Vol, name, version);
        self.dedup.passed.borrow_mut().remove(&key);
        if self.dedup.told.borrow_mut().insert(key) {
            self.dedup
                .convert_asked
                .set(self.dedup.convert_asked.get() + 1);
            crate::metrics::ShardMetrics::add(&self.metrics.dedup_chunks_convert, 1);
        }
        Msg::DedupConvertOk
    }

    /// The answer to a [`Msg::DedupUndo`] at PG `to`'s primary (D555,
    /// §37.10.7): its object versions' reference runs rewritten into
    /// blocks of their own, chunk version by chunk version, until about
    /// `max_bytes` are or the pace's time is up (D567), paced at the
    /// pace's rate, else the pool's dedup rate (the default while dedup
    /// is off). A chunk with more referenced bytes than the batch has
    /// left is rewritten in part; the rest waits for the next batch. A
    /// version written meanwhile is left for the next batch. Answers what
    /// was rewritten and what the PG's reference runs still name.
    pub(crate) async fn dedup_undo(
        &self,
        to: Target,
        max_bytes: u64,
        pace: Option<UndoPace>,
    ) -> Msg {
        if let Err(m) = self.check(&to, true).await {
            return m;
        }
        let (pool, pg) = (to.pool, to.pg);
        let kib_s = pace.map_or_else(
            || {
                u32::from(
                    self.map()
                        .pools
                        .get(&pool)
                        .and_then(|p| p.dedup)
                        .map_or(DedupSettings::RATE_MIB, |d| d.rate_mib),
                ) << 10
            },
            |p| p.kib_s.max(1),
        );
        let until = pace
            .filter(|p| p.ms > 0)
            .map(|p| Instant::now() + Duration::from_millis(u64::from(p.ms)));
        let keys: Vec<ObjKey> = self
            .off_reactor(crate::IndexPath::Dedup, |sh| {
                sh.list_pg(pool, pg)
                    .into_iter()
                    .filter(|k| k.ns != Namespace::Cas)
                    .filter(|k| sh.referenced_blocks(k).unwrap_or(0) > 0)
                    .collect()
            })
            .await;
        let mut rewritten = 0u64;
        for key in keys {
            if rewritten + 4096 > max_bytes || until.is_some_and(|u| Instant::now() >= u) {
                break;
            }
            rewritten += self.undo_chunk(&key, kib_s, max_bytes - rewritten).await;
        }
        let left: u64 = self
            .off_reactor(crate::IndexPath::Dedup, |sh| {
                sh.list_pg(pool, pg)
                    .iter()
                    .filter(|k| k.ns != Namespace::Cas)
                    .map(|k| sh.referenced_blocks(k).unwrap_or(0) * 4096)
                    .sum()
            })
            .await;
        self.dedup.undone.set(self.dedup.undone.get() + rewritten);
        Msg::DedupUndoOk { rewritten, left }
    }

    /// Rewrites volume chunk version `key`'s referenced blocks into blocks
    /// of their own, read from their content objects, in one operation list
    /// that asserts the revision read (a write since: nothing, left for
    /// the next batch): from its first referenced block, at most `most`
    /// bytes of them (at least a block), so a small share of the pool's
    /// budget still gets on (D567); paced at `kib_s` KiB/s. The bytes
    /// rewritten.
    async fn undo_chunk(&self, key: &ObjKey, kib_s: u32, most: u64) -> u64 {
        let Some((lineage, chunk, branch)) = chunk_of(&key.name) else {
            return 0;
        };
        let most = most.max(4096) / 4096;
        let mut rev = None;
        let r = async {
            let (mut plan, mut buf) = self
                .device_read_planned(ReadKind::Background, &Spans::off(), |sh| {
                    let st = sh.stat(key).ok_or(EngineError::NotFound)?;
                    rev = Some(st.revision);
                    // Only the part this batch may rewrite is read: from
                    // the first referenced block, at most `most` blocks on.
                    let end = st.size.div_ceil(4096);
                    let from = sh.first_referenced_block(key).unwrap_or(0).min(end);
                    let to = end.min(from + most);
                    sh.read_begin(key, from * 4096, (to - from) * 4096)
                })
                .await?;
            let lb0 = plan.first_block();
            let refs = plan.take_references();
            if !refs.is_empty() {
                self.fill_references(plan.pool(), lb0, &refs, &mut buf)
                    .await?;
            }
            plan.finish(buf).map(|b| (lb0, refs, b))
        }
        .await;
        let (lb0, refs, buf) = match r {
            Ok(r) => r,
            Err(e) => {
                eprintln!(
                    "hyperstord: device {}: dedup undo couldn't read {key:?} ({e}); tried again next round",
                    self.me
                );
                return 0;
            }
        };
        let Some(rev) = rev else { return 0 };
        // Runs next to each other go in one write; no more than `most`
        // blocks in all.
        let mut runs: Vec<(u64, u64)> = Vec::new();
        let mut left = most;
        for (lb, r) in &refs {
            let n = (r.crcs.len() as u64).min(left);
            if n == 0 {
                break;
            }
            left -= n;
            match runs.last_mut() {
                Some((l, c)) if *l + *c == *lb => *c += n,
                _ => runs.push((*lb, n)),
            }
        }
        let mut ops = vec![WireOp::AssertRevision(rev)];
        let mut bytes = 0u64;
        for (lb, n) in runs {
            let at = ((lb - lb0) * 4096) as usize;
            let len = (n * 4096) as usize;
            ops.push(WireOp::Write {
                off: lb * 4096,
                data: buf[at..at + len].to_vec(),
            });
            bytes += n * 4096;
        }
        if bytes == 0 {
            return 0;
        }
        // Slowed further while the device's latency is high (D573).
        let pause = Duration::from_micros(bytes * 1_000_000 / (u64::from(kib_s.max(1)) << 10));
        sleep(self.governor.stretch(pause, kib_s as f64 / 1024.0)).await;
        match self
            .client
            .exec_chunk(key.pool, lineage, chunk, branch, key.version, &ops)
            .await
        {
            Ok(()) => bytes,
            // A write between the read and this one fails the revision's
            // assert: the chunk is read again next round.
            Err(e) => {
                eprintln!(
                    "hyperstord: device {}: dedup undo couldn't rewrite {key:?} ({e}); tried again next round",
                    self.me
                );
                0
            }
        }
    }

    /// This node's part in `pool`'s dedup sweeps (§37.10.6): asks the
    /// leader for them; while one runs, scans each PG it is primary of and
    /// hasn't reported for it, marks the content the PG's references name,
    /// and reports the PG with its bytes (D555); once one is complete,
    /// frees what its content PGs hold that two sweeps in a row left
    /// unmarked.
    ///
    /// For a pool with dedup off, only if the leader says it is swept so
    /// (it still holds content objects, D555); whether it did.
    async fn dedup_sweep(&self, pool: u32) -> bool {
        let on = self
            .map()
            .pools
            .get(&pool)
            .is_some_and(|p| p.dedup.is_some());
        let Some((running, complete, info)) = self.ask_sweeps(pool).await else {
            return false;
        };
        if !on && !info.is_some_and(|i| i.swept_off) {
            return false;
        }
        let mut s = (running, complete);
        self.dedup.sweeps.borrow_mut().insert(pool, s);
        if running == complete {
            // A sweep reported for that isn't running nor complete was
            // abandoned (D587): the next takes its number, and scans anew.
            self.dedup
                .reported
                .borrow_mut()
                .retain(|(p, _), (_, _, n)| *p != pool || *n <= complete);
        }
        if running > complete {
            let mut done = Vec::new();
            let mut bytes = Vec::new();
            // A new leader starts without the PGs' reports (I614), and a
            // PG reported isn't scanned again for the same sweep: its
            // report is sent again, with what it measured, at most every
            // [`report_again`], or the sweep would wait for the PG's next
            // epoch (#779, I655). The leader notes a report twice as once.
            let again = self
                .dedup
                .reported_again
                .borrow()
                .get(&pool)
                .is_none_or(|t| t.elapsed() >= report_again());
            for (pg, epoch, count) in self.primary_pgs(pool) {
                let k = (pool, pg);
                if self.dedup.reported.borrow().get(&k) == Some(&(epoch, count, running)) {
                    let b = self.dedup.reported_bytes.borrow().get(&k).copied();
                    if let Some(b) = b.filter(|_| again) {
                        done.push((pg, epoch, count, running));
                        bytes.push(b);
                    }
                    continue;
                }
                if let Some(b) = self.sweep_pg(pool, pg, epoch, running).await {
                    done.push((pg, epoch, count, running));
                    bytes.push(b);
                }
            }
            if again {
                self.dedup
                    .reported_again
                    .borrow_mut()
                    .insert(pool, Instant::now());
            }
            if !done.is_empty() {
                let Ok((r, c, _)) = self
                    .client
                    .dedup_sweep(pool, done.clone(), bytes.clone(), Vec::new())
                    .await
                else {
                    return true;
                };
                s = (r, c);
                self.dedup.sweeps.borrow_mut().insert(pool, s);
                let mut r = self.dedup.reported.borrow_mut();
                let mut rb = self.dedup.reported_bytes.borrow_mut();
                for ((pg, epoch, count, sweep), b) in done.into_iter().zip(bytes) {
                    r.insert((pool, pg), (epoch, count, sweep));
                    rb.insert((pool, pg), b);
                }
            }
        }
        let complete = s.1;
        let Some(max) = hyperstor_meta::sweeps::free_at_most(complete) else {
            return true;
        };
        for (pg, _, _) in self.primary_pgs(pool) {
            if self.dedup.freed.borrow().get(&(pool, pg)) >= Some(&complete) {
                continue;
            }
            // Asked before each PG, which also tells the leader of the last
            // one: a cancel stops this after the PG it is on (D588), and
            // the next complete sweep frees the rest. Unanswered, the rest
            // waits for the next look.
            let Some((_, now, info)) = self.ask_sweeps(pool).await else {
                break;
            };
            if info.is_some_and(|i| i.free_held == Some(true)) && now == complete {
                break;
            }
            if self.free_pg(pool, pg, max).await {
                self.dedup.freed.borrow_mut().insert((pool, pg), complete);
            }
        }
        if !self.freed_to_tell(pool, false).is_empty() {
            self.ask_sweeps(pool).await;
        }
        // Candidates no lookup refreshed in the last two sweeps, nor in
        // two of the pool's rounds (§37.10.3, D563): a unit is looked up
        // once a round, so a shorter life would drop a unique unit's
        // candidate before its next lookup refreshes it.
        let keep = self
            .map()
            .pools
            .get(&pool)
            .and_then(|p| p.dedup)
            .map_or(Duration::ZERO, candidate_life);
        // A slice at a time, with yields between (#776).
        for young in [true, false] {
            let mut from = std::ops::Bound::Included((pool, Vec::new()));
            loop {
                let last = {
                    let mut c = self.dedup.candidates.borrow_mut();
                    c.retain_slice(young, pool, &from, CANDIDATE_SLICE, |(_, at, sweep, _)| {
                        *sweep + 1 >= complete || at.elapsed() < keep
                    })
                };
                let Some(k) = last else {
                    break;
                };
                from = std::ops::Bound::Excluded(k);
                hyperstor_reactor::yield_now().await;
            }
        }
        let n = self.dedup.candidates.borrow().len();
        self.metrics
            .dedup_candidates
            .store(n as u64, std::sync::atomic::Ordering::Relaxed);
        true
    }

    /// The PGs of `pool` this device freed, each with the complete sweep it
    /// freed for (D588): those the leader wasn't told, or `all`.
    fn freed_to_tell(&self, pool: u32, all: bool) -> Vec<(u32, u64)> {
        let told = self.dedup.freed_told.borrow();
        self.dedup
            .freed
            .borrow()
            .iter()
            .filter(|(k, s)| k.0 == pool && (all || told.get(k) != Some(s)))
            .map(|(k, s)| (k.1, *s))
            .collect()
    }

    /// Asks the leader for `pool`'s sweeps, telling it the PGs freed since
    /// the last ask (D588), and every [`report_again`] all of them: a new
    /// leader starts without them, as without the sweeps' reports (I655).
    async fn ask_sweeps(
        &self,
        pool: u32,
    ) -> Option<(u64, u64, Option<hyperstor_proto::SweptPool>)> {
        let again = self
            .dedup
            .freed_again
            .borrow()
            .get(&pool)
            .is_none_or(|t| t.elapsed() >= report_again());
        let freed = self.freed_to_tell(pool, again);
        let answer = self
            .client
            .dedup_sweep(pool, Vec::new(), Vec::new(), freed.clone())
            .await
            .ok()?;
        if again {
            self.dedup
                .freed_again
                .borrow_mut()
                .insert(pool, Instant::now());
        }
        let mut told = self.dedup.freed_told.borrow_mut();
        for (pg, sweep) in freed {
            told.insert((pool, pg), sweep);
        }
        Some(answer)
    }

    /// The PGs of `pool` this device is primary of, with each one's epoch
    /// and the pool's PG count; none while the pool splits, whose objects
    /// move between PGs (D187).
    fn primary_pgs(&self, pool: u32) -> Vec<(u32, u64, u32)> {
        let map = self.map();
        let Some(p) = map.pools.get(&pool) else {
            return Vec::new();
        };
        if p.split.is_some() {
            return Vec::new();
        }
        map.pgs
            .iter()
            .filter(|((p, _), info)| *p == pool && info.primary() == Some(self.me))
            .map(|((_, pg), info)| (*pg, info.epoch, p.pg_count))
            .collect()
    }

    /// Whether this device is still `pool`'s PG `pg`'s primary at `epoch`.
    fn still_primary(&self, pool: u32, pg: u32, epoch: u64) -> bool {
        self.primary_pgs(pool)
            .iter()
            .any(|(g, e, _)| *g == pg && *e == epoch)
    }

    /// Marks with `sweep` every content object PG `pg`'s reference runs
    /// name, as this device's copy holds them, as of one moment: an
    /// `Absorb` moving references between versions can't pass the scan
    /// ([`Self::scan_pg`], D576).
    /// The PG is peered first, so its members hold what this copy does.
    /// If the PG was scanned whole at `epoch`, as its primary: the bytes
    /// its reference runs name and the bytes of its own content objects,
    /// as the scan found them (D555, §37.10.5).
    async fn sweep_pg(&self, pool: u32, pg: u32, epoch: u64, sweep: u64) -> Option<(u64, u64)> {
        let info = self.map().pg(pool, pg).cloned()?;
        if info.epoch != epoch || !self.peer_pg(pool, pg, &info).await {
            return None;
        }
        // The scan's pages read through the ring a batch at a time first,
        // paced (#763), so the scan finds them cached rather than reading
        // them in this reactor's own calls.
        self.warm_pg(pool, pg, |sh, k| {
            if k.ns == Namespace::Cas {
                std::hint::black_box(sh.stat(k));
            } else {
                std::hint::black_box(sh.referenced_blocks(k));
            }
        })
        .await;
        let (ids, bytes) = self.scan_pg(pool, pg).await;
        let mut gone = BTreeSet::new();
        for (domain, id) in ids {
            let name = hyperstor_engine::cas_name(domain, &id);
            match self.mark(pool, &name, sweep).await {
                Marked::Yes => {}
                Marked::Absent => {
                    self.dedup.dangling.set(self.dedup.dangling.get() + 1);
                    eprintln!(
                        "hyperstord: device {}: PG {pool}.{pg} refers to content object {} that doesn't exist",
                        self.me,
                        hex(&name)
                    );
                    gone.insert((domain, id));
                }
                // Not reported: scanned again at the next pass.
                Marked::Unknown => return None,
            }
        }
        if !gone.is_empty() {
            self.heal_gone(pool, pg, &info, &gone).await;
        }
        // The members' copies name nothing else, or the content only they
        // name would be freed under them (#827, D601).
        if !self.even_references(pool, pg, &info).await {
            return None;
        }
        self.still_primary(pool, pg, epoch).then_some(bytes)
    }

    /// Replaces this copy of each object of a PG that refers to any of
    /// `gone`, content that doesn't exist, with a member's that can be read
    /// whole (#827). Where there is none now, it stays marked damaged, for
    /// scrub.
    async fn heal_gone(&self, pool: u32, pg: u32, info: &PgInfo, gone: &BTreeSet<(u64, [u8; 32])>) {
        let to = Target {
            pool,
            pg,
            map_epoch: self.map().epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        for (key, contents) in self.referring_here(pool, pg).await {
            if !contents.iter().any(|c| gone.contains(c)) {
                continue;
            }
            self.damaged.borrow_mut().insert(key.clone());
            for d in info.acting.iter().copied().filter(|d| *d != self.me) {
                if self
                    .repair_own(to, &key, d, "dedup: its content is gone")
                    .await
                {
                    break;
                }
            }
        }
    }

    /// Every object of a PG here that refers to content objects, and those.
    async fn referring_here(&self, pool: u32, pg: u32) -> Vec<(ObjKey, Named)> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let (part, next) = self.referring_slice(pool, pg, after).await;
            out.extend(part);
            match next {
                Some(k) => after = Some(k),
                None => return out,
            }
            hyperstor_reactor::yield_now().await;
        }
    }

    /// The next [`REFERRING_SLICE`] objects of a PG after `after`: those
    /// that refer to content objects, and the last looked at if more may
    /// follow.
    async fn referring_slice(
        &self,
        pool: u32,
        pg: u32,
        after: Option<ObjKey>,
    ) -> (Vec<(ObjKey, Named)>, Option<ObjKey>) {
        self.off_reactor(crate::IndexPath::Dedup, |sh| {
            let keys = sh.list_pg_slice(pool, pg, None, after.as_ref(), REFERRING_SLICE);
            let next = (keys.len() == REFERRING_SLICE)
                .then(|| keys.last().cloned())
                .flatten();
            let found = keys
                .into_iter()
                .filter(|k| k.ns != Namespace::Cas)
                .filter_map(|k| {
                    let c = sh.referenced(&k).filter(|c| !c.is_empty())?;
                    Some((k, c))
                })
                .collect();
            (found, next)
        })
        .await
    }

    /// This member's answer to [`Msg::Referring`]: from the index, once
    /// every commit queued so far is done.
    pub(crate) async fn referring(&self, to: Target, after: Option<WireKey>) -> (Msg, Vec<u8>) {
        if let Err(m) = self.check(&to, false).await {
            return (m, Vec::new());
        }
        let after = match after.map(|k| crate::engine_key(&to, &k)).transpose() {
            Ok(k) => k,
            Err(_) => {
                return (
                    crate::err(Code::Invalid, &self.map(), "bad namespace"),
                    Vec::new(),
                );
            }
        };
        self.drained().await;
        let (mut out, mut at) = (Vec::new(), after);
        let mut named = 0;
        loop {
            let (part, next) = self.referring_slice(to.pool, to.pg, at).await;
            for (k, c) in part {
                named += c.len();
                out.push((crate::wire_key(&k), c));
            }
            at = next;
            if at.is_none() || named >= REFERRING_ANSWER {
                break;
            }
            hyperstor_reactor::yield_now().await;
        }
        (
            Msg::ReferringOk {
                next: at.as_ref().map(crate::wire_key),
            },
            hyperstor_proto::encode_referring(&out),
        )
    }

    /// A PG's objects of which a member's copy refers to content this copy
    /// doesn't. None for a member from before
    /// [`hyperstor_proto::REFERRING_VERSION`], which can't say: a sweep
    /// doesn't count a PG with such a member ([`Self::even_references`]).
    pub(crate) async fn strays_of(
        &self,
        conn: &hyperstor_client::rpc::Conn,
        to: Target,
    ) -> Result<Vec<ObjKey>, String> {
        let mut out = Vec::new();
        if conn.version() < hyperstor_proto::REFERRING_VERSION {
            return Ok(out);
        }
        let mut after = None;
        loop {
            let (m, p) = conn
                .call_within(&Msg::Referring { to, after }, &[], crate::CALL_TIMEOUT)
                .await
                .map_err(|e| e.to_string())?;
            let Msg::ReferringOk { next } = m else {
                return Err(format!("answered {m:?}"));
            };
            let theirs = hyperstor_proto::decode_referring(&p).map_err(|e| e.to_string())?;
            let theirs: Vec<(ObjKey, Named)> = theirs
                .into_iter()
                .filter_map(|(k, c)| Some((crate::engine_key(&to, &k).ok()?, c)))
                .collect();
            for part in theirs.chunks(REFERRING_SLICE) {
                out.extend(
                    self.off_reactor(crate::IndexPath::Dedup, |sh| {
                        part.iter()
                            .filter(|(k, c)| {
                                // One not here is deleted there next.
                                sh.referenced(k)
                                    .is_some_and(|mine| c.iter().any(|x| !mine.contains(x)))
                            })
                            .map(|(k, _)| k.clone())
                            .collect::<Vec<_>>()
                    })
                    .await,
                );
                hyperstor_reactor::yield_now().await;
            }
            match next {
                Some(k) => after = Some(k),
                None => return Ok(out),
            }
        }
    }

    /// Whether every content object this copy of `key` refers to exists.
    /// If one doesn't, the copy is marked damaged: it must not replace a
    /// member's, which may be the last that can be read (#827). A content
    /// object that can't be asked for now answers false, and marks nothing.
    pub(crate) async fn content_whole(&self, key: &ObjKey) -> bool {
        let named = self
            .off_reactor(crate::IndexPath::Dedup, |sh| sh.referenced(key))
            .await;
        for (domain, id) in named.unwrap_or_default() {
            let name = hyperstor_engine::cas_name(domain, &id);
            match self
                .client
                .lookup(key.pool, hyperstor_proto::NS_CAS, &name, b"", None, 0)
                .await
            {
                Ok(Some(_)) => {}
                Ok(None) => {
                    self.damaged.borrow_mut().insert(key.clone());
                    return false;
                }
                Err(_) => return false,
            }
        }
        true
    }

    /// Makes sure that no acting member's copy in a PG this device is
    /// primary of refers to content this copy doesn't, by replacing such a
    /// copy with this one (#827, D601). A device that was away while
    /// referenced blocks were written again with the same data has such
    /// copies, and digests agree. Looked at twice, as writes and passes go
    /// on. Whether it is so for every member: false too where one can't say
    /// (a build from before protocol 34) or couldn't be asked, so a sweep
    /// waits for it rather than free what that member may need.
    async fn even_references(&self, pool: u32, pg: u32, info: &PgInfo) -> bool {
        let map = self.map();
        let to = Target {
            pool,
            pg,
            map_epoch: map.epoch,
            pg_epoch: info.epoch,
            lease: 0,
        };
        for d in info.acting.iter().copied().filter(|d| *d != self.me) {
            let Some(addr) = self.addr_of(&map, d) else {
                return false;
            };
            let Ok(conn) = self.peer(addr).await else {
                return false;
            };
            if conn.version() < hyperstor_proto::REFERRING_VERSION {
                return false;
            }
            let mut strays: Option<BTreeSet<ObjKey>> = None;
            for look in 0..2 {
                if look > 0 {
                    sleep(Duration::from_millis(200)).await;
                }
                let Ok(now) = self.strays_of(&conn, to).await else {
                    return false;
                };
                let now: BTreeSet<ObjKey> = now.into_iter().collect();
                strays = Some(match strays {
                    None => now,
                    Some(before) => before.intersection(&now).cloned().collect(),
                });
                if strays.as_ref().is_some_and(BTreeSet::is_empty) {
                    break;
                }
            }
            for key in strays.unwrap_or_default() {
                if !self
                    .push_to(to, &key, &[d], "dedup: refers to content no sweep marks")
                    .await
                {
                    return false;
                }
            }
        }
        true
    }

    /// PG `pg`'s scan for a sweep: the content ids its reference runs
    /// name, and the bytes they name and its own content objects hold
    /// (D555). In slices of [`crate::faults::SCAN_SLICE`] keys with a
    /// yield between, so a large PG doesn't hold the reactor (D576). A
    /// reference added or moved into the PG between slices (an `Absorb`
    /// taking an older version's, a `Take`, a `Refer`) could pass the
    /// scan, so the engine counts them per PG: if the count changed, the
    /// scan starts again; after [`SCAN_TRIES`] such tries it is one call,
    /// whole at one moment, as before.
    async fn scan_pg(&self, pool: u32, pg: u32) -> (Contents, (u64, u64)) {
        let slice = crate::faults::SCAN_SLICE
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(1);
        let m = &self.metrics;
        let (scanned, again) = scan_in_slices(
            async || self.shard.get().await.ref_moves(pool, pg),
            async |after: Option<ObjKey>| {
                self.off_reactor(crate::IndexPath::Dedup, |sh| {
                    let keys = sh.list_pg_slice(pool, pg, None, after.as_ref(), slice);
                    let mut s = scan_keys(sh, &keys);
                    s.more = keys.len() == slice;
                    s.last = keys.last().cloned();
                    s.moves = sh.ref_moves(pool, pg);
                    s
                })
                .await
            },
            async || hyperstor_reactor::yield_now().await,
        )
        .await;
        crate::metrics::ShardMetrics::add(&m.dedup_scans_again, again.into());
        if let Some(scanned) = scanned {
            crate::metrics::ShardMetrics::add(&m.dedup_scans_sliced, 1);
            return scanned;
        }
        crate::metrics::ShardMetrics::add(&m.dedup_scans_whole, 1);
        eprintln!(
            "hyperstord: device {}: PG {pool}.{pg}: references moved under {SCAN_TRIES} sliced scans; scanned in one call",
            self.me
        );
        let s = self
            .off_reactor(crate::IndexPath::Dedup, |sh| {
                scan_keys(sh, &sh.list_pg(pool, pg))
            })
            .await;
        (s.ids.into_iter().collect(), s.bytes)
    }

    /// Marks content object `name` of `pool` with `sweep`, unless this
    /// sweep or a later one marked it (D568): a mark only rises, and one
    /// already at `sweep` (another PG naming the same content) isn't
    /// written again. Each mark written is paced at the pool's rate
    /// ([`Self::sweep_pace`]).
    async fn mark(&self, pool: u32, name: &[u8], sweep: u64) -> Marked {
        let ns = hyperstor_proto::NS_CAS;
        let ops = [
            WireOp::AssertExists,
            WireOp::AssertAttrAtMost {
                name: MARK.to_vec(),
                max: sweep.saturating_sub(1),
            },
            WireOp::SetAttr(MARK.to_vec(), sweep.to_be_bytes().to_vec()),
        ];
        if self.client.exec(pool, ns, name, &ops).await.is_ok() {
            self.dedup.marked.set(self.dedup.marked.get() + 1);
            crate::metrics::ShardMetrics::add(&self.metrics.dedup_marks_written, 1);
            sleep(self.sweep_pace(pool)).await;
            return Marked::Yes;
        }
        match self.client.lookup(pool, ns, name, b"", None, 0).await {
            Ok(None) => Marked::Absent,
            Ok(Some(l)) if mark_of(&l.attrs) >= sweep => {
                crate::metrics::ShardMetrics::add(&self.metrics.dedup_marks_unchanged, 1);
                Marked::Yes
            }
            _ => Marked::Unknown,
        }
    }

    /// How long a sweep waits after each mark or free it writes (D568,
    /// #745): about a block on each of the pool's copies, at the pool's
    /// dedup rate a device (the default once dedup is off). Unpaced, a
    /// sweep's marks came in bursts of about 500 MB on a 16-device test
    /// cluster. Slowed further while the device's latency is high (D573).
    fn sweep_pace(&self, pool: u32) -> Duration {
        let map = self.map();
        let Some(p) = map.pools.get(&pool) else {
            return Duration::ZERO;
        };
        // Off, the rate it kept (D570).
        let rate = p
            .dedup
            .map(|d| d.rate_mib)
            .or(p.dedup_off_rate)
            .unwrap_or(DedupSettings::RATE_MIB);
        self.governor
            .stretch(sweep_pause(rate, p.size), f64::from(rate))
    }

    /// Reads PG `pg`'s index pages that `touch` needs for each object
    /// through the ring, [`crate::WALK_BATCH`] objects at a time, the
    /// reactor given up between batches (#763, D462): a call over the
    /// whole PG after this finds them cached, as long as the cache holds
    /// them.
    async fn warm_pg(&self, pool: u32, pg: u32, touch: impl Fn(&hyperstor_engine::Shard, &ObjKey)) {
        let keys = self
            .off_reactor(crate::IndexPath::Dedup, |sh| sh.list_pg(pool, pg))
            .await;
        for batch in keys.chunks(crate::WALK_BATCH) {
            self.off_reactor(crate::IndexPath::Dedup, |sh| {
                for k in batch {
                    touch(sh, k);
                }
            })
            .await;
            hyperstor_reactor::yield_now().await;
        }
    }

    /// Frees the content objects of PG `pg` whose mark is at most `max`:
    /// each deleted only if its mark still is, so a mark made meanwhile
    /// keeps it. Whether every one was dealt with.
    ///
    /// The marks are read a batch at a time through the ring, the reactor
    /// given up between (#763): each delete checks its mark again, so the
    /// list needn't be taken at one moment.
    async fn free_pg(&self, pool: u32, pg: u32, max: u64) -> bool {
        let keys: Vec<ObjKey> = self
            .off_reactor(crate::IndexPath::Dedup, |sh| {
                sh.list_pg(pool, pg)
                    .into_iter()
                    .filter(|k| k.ns == Namespace::Cas)
                    .collect()
            })
            .await;
        let mut gone: Vec<Vec<u8>> = Vec::new();
        for batch in keys.chunks(crate::WALK_BATCH) {
            let marked: Vec<bool> = self
                .off_reactor(crate::IndexPath::Dedup, |sh| {
                    batch
                        .iter()
                        .map(|k| {
                            sh.attrs(k)
                                .and_then(|a| a.get(MARK))
                                .map_or(0, |v| be_u64(v))
                                <= max
                        })
                        .collect()
                })
                .await;
            gone.extend(
                batch
                    .iter()
                    .zip(marked)
                    .filter(|(_, m)| *m)
                    .map(|(k, _)| k.name.clone()),
            );
            hyperstor_reactor::yield_now().await;
        }
        let mut all = true;
        for name in gone {
            let ops = [
                WireOp::AssertExists,
                WireOp::AssertAttrAtMost {
                    name: MARK.to_vec(),
                    max,
                },
                WireOp::Delete,
            ];
            match self
                .client
                .exec(pool, hyperstor_proto::NS_CAS, &name, &ops)
                .await
            {
                Ok(()) => {
                    self.dedup
                        .freed_objects
                        .set(self.dedup.freed_objects.get() + 1);
                    crate::metrics::ShardMetrics::add(&self.metrics.dedup_contents_freed, 1);
                    sleep(self.sweep_pace(pool)).await;
                }
                // Marked since, or gone: either way not to free.
                Err(hyperstor_client::ClientError::Server { .. }) => {}
                Err(_) => all = false,
            }
        }
        all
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

/// A big-endian u64 from up to its last 8 bytes, as
/// [`WireOp::AssertAttrAtMost`] reads one.
fn be_u64(v: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    let n = v.len().min(8);
    b[8 - n..].copy_from_slice(&v[v.len() - n..]);
    u64::from_be_bytes(b)
}

/// A content object's mark among its attributes: 0 if it has none.
fn mark_of(attrs: &[(Vec<u8>, Vec<u8>)]) -> u64 {
    attrs
        .iter()
        .find(|(k, _)| k == MARK)
        .map_or(0, |(_, v)| be_u64(v))
}

/// How long a chunk version passed at a revision isn't read again at it
/// (D546): the pool's round, or `HS_DEDUP_ROUND_MS` in tests.
fn round(d: DedupSettings) -> Duration {
    std::env::var("HS_DEDUP_ROUND_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(u64::from(d.every_hours) * 3600))
}

/// How long a candidate lives without a refresh, sweeps aside (D563):
/// two rounds, and two of the passes' waits (at most 10 s, a quarter of
/// `cold-after`) for the pass that looks it up.
fn candidate_life(d: DedupSettings) -> Duration {
    let pass = Duration::from_secs(10).min(Duration::from_secs(u64::from(d.cold_after / 4)));
    round(d) * 2 + pass * 2
}

/// Bytes as hex, for logs.
fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Keys a PG is listed, and its forgotten entries walked, at a time
/// between yields (#770): a slice of 2048 keys is well under a
/// millisecond of a reactor.
const PG_SLICE: usize = 2048;

/// Sliced scans of a PG a sweep tries before it scans it in one call
/// (D576): each started again because a reference moved into the PG.
const SCAN_TRIES: u32 = 3;

/// One slice of a sweep's scan of a PG (D576).
#[derive(Default)]
struct ScanSlice {
    /// The content ids its keys' reference runs name.
    ids: Vec<(u64, [u8; 32])>,
    /// The bytes those runs name, and the bytes of its content objects.
    bytes: (u64, u64),
    /// Whether the PG may hold more keys, and the last key scanned.
    more: bool,
    last: Option<ObjKey>,
    /// The PG's count of references added or moved, after the slice.
    moves: u64,
}

/// A PG's scan in slices (D576): `moves` reads the PG's count of
/// references added or moved, `slice` scans the keys after one, and
/// `pause` waits between slices. A try whose count changed between its
/// start and any slice's end starts again, up to [`SCAN_TRIES`]. The
/// scan, if a try saw no reference move, and the tries started again.
async fn scan_in_slices(
    moves: impl AsyncFn() -> u64,
    slice: impl AsyncFn(Option<ObjKey>) -> ScanSlice,
    pause: impl AsyncFn(),
) -> (Option<(Contents, (u64, u64))>, u32) {
    let mut again = 0;
    'scan: for _ in 0..SCAN_TRIES {
        let at = moves().await;
        let mut ids = BTreeSet::new();
        let mut bytes = (0, 0);
        let mut after = None;
        loop {
            let s = slice(after).await;
            if s.moves != at {
                again += 1;
                continue 'scan;
            }
            ids.extend(s.ids);
            bytes.0 += s.bytes.0;
            bytes.1 += s.bytes.1;
            if !s.more {
                return (Some((ids, bytes)), again);
            }
            after = s.last;
            pause().await;
        }
    }
    (None, again)
}

/// Scans `keys` of one PG for a sweep: a content object's bytes, or the
/// content ids a version's reference runs name and the bytes they name.
fn scan_keys(sh: &hyperstor_engine::Shard, keys: &[ObjKey]) -> ScanSlice {
    let mut s = ScanSlice::default();
    for k in keys {
        if k.ns == Namespace::Cas {
            s.bytes.1 += sh.stat(k).map_or(0, |st| st.blocks) * 4096;
        } else if let Some(r) = sh.referenced(k) {
            if !r.is_empty() {
                s.bytes.0 += sh.referenced_blocks(k).unwrap_or(0) * 4096;
            }
            s.ids.extend(r);
        }
    }
    s
}

/// Whether `keys[i]` is its chunk's head, its newest version: a PG's keys
/// are sorted, a chunk's versions together and rising, so the head is the
/// last before another chunk's (#770; a map of heads was built in one
/// poll).
fn is_head(keys: &[ObjKey], i: usize) -> bool {
    keys.get(i + 1).is_none_or(|n| n.name != keys[i].name)
}

/// From PG `pool`.`pg`'s first key (`Vol` is the least namespace), or
/// from just after `after`.
fn pg_from(
    pool: u32,
    pg: u32,
    after: Option<&ObjKey>,
) -> (std::ops::Bound<ObjKey>, std::ops::Bound<ObjKey>) {
    use std::ops::Bound;
    let lo = match after {
        Some(k) => Bound::Excluded(k.clone()),
        None => Bound::Included(ObjKey::new(pool, pg, Namespace::Vol, Vec::new(), 0)),
    };
    (lo, Bound::Unbounded)
}

/// Of the next [`PG_SLICE`] keys of `entries` in PG `pool`.`pg`, those
/// `held` (sorted) doesn't hold; and the last key walked while the PG may
/// have more, `None` at its end.
fn gone<'a>(
    entries: impl Iterator<Item = &'a ObjKey>,
    pool: u32,
    pg: u32,
    held: &[ObjKey],
) -> (Vec<ObjKey>, Option<ObjKey>) {
    let mut out = Vec::new();
    let mut last: Option<&ObjKey> = None;
    for (n, k) in entries
        .take_while(|k| k.pool == pool && k.pg == pg)
        .enumerate()
    {
        if n == PG_SLICE {
            return (out, last.cloned());
        }
        if held.binary_search(k).is_err() {
            out.push(k.clone());
        }
        last = Some(k);
    }
    (out, None)
}

/// Walks with `walk` a slice at a time, from where the last slice
/// stopped, dropping what each finds with `forget`, and yields between.
async fn forget_in_slices(
    walk: impl Fn(Option<&ObjKey>) -> (Vec<ObjKey>, Option<ObjKey>),
    forget: impl Fn(&[ObjKey]),
) {
    let mut after: Option<ObjKey> = None;
    loop {
        let (found, next) = walk(after.as_ref());
        forget(&found);
        let Some(next) = next else {
            return;
        };
        after = Some(next);
        hyperstor_reactor::yield_now().await;
    }
}

/// Whether chunk version `k` is passed over at `now` without its revision
/// being read (D572, #763), given when heads were `seen` at a revision,
/// when versions were `passed`, and those `told` to convert since:
/// `Some(false)` for a head seen within `cold`, which can't be cold
/// whatever its revision is; `Some(true)` for a version passed within
/// `round` and not told since, counted as skipped; `None` when the
/// revision decides. So a head written after it was seen is noticed when
/// it would have been cold, and waits `cold` from then; a version written
/// after it was passed is noticed at its next round.
fn passed_over(
    seen: &BTreeMap<ObjKey, (u64, Instant)>,
    passed: &BTreeMap<ObjKey, (u64, Instant)>,
    told: &BTreeSet<ObjKey>,
    k: &ObjKey,
    head: bool,
    (now, cold, round): (Instant, Duration, Duration),
) -> Option<bool> {
    if head
        && seen
            .get(k)
            .is_some_and(|(_, at)| now.duration_since(*at) < cold)
    {
        return Some(false);
    }
    let passed = passed
        .get(k)
        .is_some_and(|(_, at)| now.duration_since(*at) < round);
    (passed && !told.contains(k)).then_some(true)
}

/// The bytes a pass reads of a chunk version of `size` bytes: its blocks
/// from the first to the last, holes and references with them.
fn read_size(size: u64) -> u64 {
    size.div_ceil(4096) * 4096
}

/// Whether a pass at `now` reads a chunk version at revision `rev` (D589):
/// a head only once it was `seen` at that revision `cold` ago (`seen` is
/// None for a snapshot's version, which is always cold); and neither where
/// it was `passed` at it within `round`.
fn due(
    rev: u64,
    seen: Option<Option<(u64, Instant)>>,
    passed: Option<(u64, Instant)>,
    (now, cold, round): (Instant, Duration, Duration),
) -> bool {
    // A head not seen yet is seen now: cold at once only without a wait.
    let warm = seen.is_some_and(|s| match s {
        Some((r, at)) if r == rev => now.duration_since(at) < cold,
        _ => !cold.is_zero(),
    });
    !warm && passed.is_none_or(|(r, at)| r != rev || now.duration_since(at) >= round)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// D589: what counts as still to read is what a pass would read.
    #[test]
    fn due_is_what_a_pass_would_read() {
        let t = Instant::now();
        let s = Duration::from_secs;
        let at = |secs| (t + s(secs), s(100), s(1000));
        // A snapshot's version: cold from the start, due until passed, and
        // again after its round or a change.
        assert!(due(1, None, None, at(0)));
        assert!(!due(1, None, Some((1, t)), at(999)));
        assert!(due(1, None, Some((1, t)), at(1000)));
        assert!(due(2, None, Some((1, t)), at(1)));
        // A head: not before it was seen unchanged for `cold-after`.
        assert!(!due(1, Some(None), None, at(5000)));
        assert!(!due(1, Some(Some((1, t))), None, at(99)));
        assert!(due(1, Some(Some((1, t))), None, at(100)));
        assert!(!due(2, Some(Some((1, t))), None, at(100)));
        assert!(!due(1, Some(Some((1, t))), Some((1, t)), at(100)));
        // Without a wait, a pass reads a head as it first sees it.
        let now = (t, s(0), s(1000));
        assert!(due(1, Some(None), None, now) && due(2, Some(Some((1, t))), None, now));
    }

    /// D589: bytes read come off what is due; the start is when it last
    /// rose from nothing; the rate follows the last minute or two.
    #[test]
    fn a_backlog_shrinks_as_it_is_read_and_starts_anew_after_nothing() {
        let t = Instant::now();
        let s = Duration::from_secs;
        let mut b = Backlog::default();
        assert_eq!((b.bytes(), b.since, b.rate()), (0, None, None));
        b.set(1, 300, t);
        b.set(2, 100, t + s(1));
        assert_eq!((b.bytes(), b.since), (400, Some(t)));
        b.took(1, 300, s(3), t + s(4));
        assert_eq!((b.bytes(), b.since, b.rate()), (100, Some(t), Some(100)));
        // Read though it wasn't counted as due: no other PG's comes off.
        b.took(3, 50, s(1), t + s(5));
        assert_eq!(b.bytes(), 100);
        b.set(2, 0, t + s(6));
        assert_eq!((b.bytes(), b.since), (0, None));
        b.set(2, 10, t + s(9));
        assert_eq!(b.since, Some(t + s(9)));
        for _ in 0..10 {
            b.took(2, 10_000, s(60), t + s(10));
        }
        let r = b.rate().unwrap();
        assert!((160..=170).contains(&r), "{r}");
    }

    fn cand(at: u64, t: Instant, sweep: u64) -> Candidate {
        (at, t, sweep, None)
    }

    /// #776, I652: the candidates never exceed their cap; a generation is
    /// retired whole when the young one fills, and handed back to be
    /// freed; a candidate refreshed survives the retirement, one not
    /// refreshed for longest doesn't.
    #[test]
    fn candidates_keep_the_newer_half_without_going_over_the_table() {
        let t = Instant::now();
        let key = |i: u32| (1u32, i.to_be_bytes().to_vec());
        let mut c = Candidates::with_cap(8);
        for i in 0..3 {
            assert!(c.insert(key(i), cand(u64::from(i), t, 0)).is_none());
        }
        // The young generation filled: it is now the old one, and the
        // empty old one isn't handed back.
        assert!(c.insert(key(3), cand(3, t, 0)).is_none());
        assert_eq!((c.young.len(), c.old.len()), (0, 4));
        // Key 0 is refreshed: it moves to the young generation.
        assert!(c.insert(key(0), cand(10, t, 0)).is_none());
        assert_eq!((c.young.len(), c.old.len()), (1, 3));
        assert_eq!(c.get(&key(0)).map(|v| v.0), Some(10));
        for i in 4..6 {
            assert!(c.insert(key(i), cand(u64::from(i), t, 0)).is_none());
            assert!(c.len() <= 8);
        }
        // Keys 1–3, not refreshed, were retired and handed back whole.
        let retired = c
            .insert(key(6), cand(6, t, 0))
            .expect("a retired generation");
        assert_eq!(
            retired.into_keys().collect::<Vec<_>>(),
            vec![key(1), key(2), key(3)]
        );
        assert_eq!((c.young.len(), c.old.len()), (0, 4));
        assert!(c.get(&key(1)).is_none());
        assert!(c.get(&key(0)).is_some());
        assert_eq!(c.remove(&key(0)).map(|v| v.0), Some(10));
        assert!(c.get(&key(0)).is_none());
        // A long run stays under the cap.
        for i in 100..10_000 {
            let _ = c.insert(key(i), cand(0, t, 0));
            assert!(c.len() <= 8);
        }
    }

    /// I652: a retired generation is freed a slice at a time, yielding
    /// between, by a task that needs nothing else to run.
    #[test]
    fn a_retired_generation_is_freed_a_slice_at_a_time() {
        let t = Instant::now();
        let g: Generation = (0..2 * CANDIDATE_SLICE as u32 + 1)
            .map(|i| ((1, i.to_be_bytes().to_vec()), cand(0, t, 0)))
            .collect();
        // Polled by hand: it waits for nothing but its own yields.
        let mut f = std::pin::pin!(free_in_slices(g));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut polls = 1;
        while f.as_mut().poll(&mut cx).is_pending() {
            polls += 1;
        }
        // Two full slices and the last one: a yield after each full one.
        assert_eq!(polls, 3);
    }

    /// #776: a sweep drops a pool's stale candidates a slice at a time,
    /// in both generations, and leaves other pools' alone.
    #[test]
    fn candidates_are_swept_in_slices() {
        let t = Instant::now();
        let mut c = Candidates::with_cap(1 << 12);
        // 1000 of pool 1 in the old generation, 1000 in the young; odd
        // ones of an old sweep, dropped. Pools 0 and 2 have 10 each.
        for i in 0..2000u32 {
            let none = c.insert(
                (1, i.to_be_bytes().to_vec()),
                cand(0, t, u64::from(i % 2) * 5),
            );
            assert!(none.is_none());
            if i == 999 {
                // Retire nothing yet: move this half to old by hand.
                c.old = std::mem::take(&mut c.young);
            }
        }
        for p in [0, 2] {
            for i in 0..10u32 {
                assert!(
                    c.insert((p, i.to_be_bytes().to_vec()), cand(0, t, 0))
                        .is_none()
                );
            }
        }
        let mut slices = 0;
        for young in [true, false] {
            let mut from = std::ops::Bound::Included((1, Vec::new()));
            while let Some(k) = c.retain_slice(young, 1, &from, 64, |v| v.2 == 0) {
                assert_eq!(k.0, 1);
                from = std::ops::Bound::Excluded(k);
                slices += 1;
            }
        }
        // 1000 a generation, 64 at a time.
        assert_eq!(slices, 2 * 1000usize.div_ceil(64));
        assert_eq!(c.len(), 1000 + 20);
        assert!(
            c.young
                .keys()
                .chain(c.old.keys())
                .all(|k| k.0 != 1 || u32::from_be_bytes(k.1[..4].try_into().unwrap()) % 2 == 0)
        );
    }

    /// D572 (#763): a pass reads a chunk version's revision only when it
    /// decides: not for a head seen within cold-after, nor for a version
    /// passed this round that no `DedupConvert` named since.
    #[test]
    fn a_pass_reads_a_revision_only_when_it_decides() {
        let k = ObjKey::new(3, 1, Namespace::Vol, vec![7; 24], 2);
        let t0 = Instant::now();
        let (cold, round) = (Duration::from_secs(100), Duration::from_secs(1000));
        let at = |s: u64| (t0 + Duration::from_secs(s), cold, round);
        let none = BTreeMap::new();
        let told = BTreeSet::new();
        // Never seen nor passed: the revision decides.
        assert_eq!(passed_over(&none, &none, &told, &k, true, at(0)), None);
        assert_eq!(passed_over(&none, &none, &told, &k, false, at(0)), None);
        // A head seen at 0 can't be cold before 100, at any revision.
        let seen = BTreeMap::from([(k.clone(), (5, t0))]);
        assert_eq!(
            passed_over(&seen, &none, &told, &k, true, at(99)),
            Some(false)
        );
        assert_eq!(passed_over(&seen, &none, &told, &k, true, at(100)), None);
        // A snapshot's version isn't timed by `seen`.
        assert_eq!(passed_over(&seen, &none, &told, &k, false, at(99)), None);
        // Passed at 100: skipped for the round, head or not, unless told.
        let passed = BTreeMap::from([(k.clone(), (5, t0 + Duration::from_secs(100)))]);
        assert_eq!(
            passed_over(&seen, &passed, &told, &k, true, at(1099)),
            Some(true)
        );
        assert_eq!(
            passed_over(&none, &passed, &told, &k, false, at(1099)),
            Some(true)
        );
        assert_eq!(passed_over(&seen, &passed, &told, &k, true, at(1100)), None);
        let told = BTreeSet::from([k.clone()]);
        assert_eq!(passed_over(&seen, &passed, &told, &k, true, at(500)), None);
    }

    /// D576: a scan in slices whose PG saw a reference move between slices
    /// starts again, from the PG's first key, and reports only a try that
    /// saw none; after three moved tries it gives up, for one call.
    #[test]
    fn a_sliced_scan_starts_again_when_a_reference_moved_under_it() {
        let k = |i: u8| ObjKey::new(3, 1, Namespace::Vol, vec![i], 1);
        // A PG of 5 keys, each naming content id i, scanned 2 at a time;
        // `move_at` lists the slice calls after which a reference moves.
        let run = |move_at: &'static [u32]| {
            let moves = Cell::new(0u64);
            let calls = Cell::new(0u32);
            let starts = RefCell::new(Vec::new());
            let f = scan_in_slices(
                async || moves.get(),
                async |after: Option<ObjKey>| {
                    let from = after.map_or(0, |a| a.name[0] + 1);
                    if from == 0 {
                        starts.borrow_mut().push(calls.get());
                    }
                    calls.set(calls.get() + 1);
                    if move_at.contains(&calls.get()) {
                        moves.set(moves.get() + 1);
                    }
                    let to = (from + 2).min(5);
                    ScanSlice {
                        ids: (from..to).map(|i| (5, [i; 32])).collect(),
                        bytes: (u64::from(to - from) * 4096, 0),
                        more: to < 5,
                        last: Some(k(to - 1)),
                        moves: moves.get(),
                    }
                },
                async || {},
            );
            let mut f = std::pin::pin!(f);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let std::task::Poll::Ready(out) = f.as_mut().poll(&mut cx) else {
                panic!("waits for nothing");
            };
            let starts = starts.borrow().clone();
            (out, starts)
        };
        let all: Contents = (0..5).map(|i| (5, [i; 32])).collect();
        // Nothing moves: one try of three slices.
        let ((scanned, again), starts) = run(&[]);
        assert_eq!(scanned, Some((all.clone(), (5 * 4096, 0))));
        assert_eq!((again, starts), (0, vec![0]));
        // A move during the second slice: started again from the first
        // key, and only the clean try's ids and bytes count.
        let ((scanned, again), starts) = run(&[2]);
        assert_eq!(scanned, Some((all.clone(), (5 * 4096, 0))));
        assert_eq!((again, starts), (1, vec![0, 2]));
        // Moves in every try: none reported, for the one-call scan.
        let ((scanned, again), _) = run(&[1, 2, 3]);
        assert_eq!((scanned, again), (None, 3));
    }

    /// #770: heads are told from a PG's sorted keys, the last version of
    /// each chunk, with no map.
    #[test]
    fn a_chunks_head_is_its_last_version_in_the_sorted_list() {
        let k = |n: &[u8], v| ObjKey::new(3, 1, Namespace::Vol, n.to_vec(), v);
        let keys = [k(b"a", 1), k(b"a", 4), k(b"b", 2), k(b"c", 1), k(b"c", 2)];
        let heads: Vec<bool> = (0..keys.len()).map(|i| is_head(&keys, i)).collect();
        assert_eq!(heads, [false, true, true, false, true]);
        assert!(!(0..0).any(|i| is_head(&[], i)));
    }

    /// #770: what a PG no longer holds is forgotten a slice at a time,
    /// from where the last slice stopped, and only the PG's own entries:
    /// another PG's, before or after it, are kept.
    #[test]
    fn a_pgs_gone_entries_are_forgotten_a_slice_at_a_time() {
        let k = |pg, i: u32| ObjKey::new(3, pg, Namespace::Vol, i.to_be_bytes().to_vec(), 1);
        let n = 2 * PG_SLICE as u32 + 7;
        let mut seen: BTreeMap<ObjKey, ()> = BTreeMap::new();
        for i in 0..n {
            seen.insert(k(5, i), ());
        }
        seen.insert(k(4, 0), ());
        seen.insert(k(6, 0), ());
        // The PG holds every third of them now.
        let held: Vec<ObjKey> = (0..n).filter(|i| i % 3 == 0).map(|i| k(5, i)).collect();
        let seen = RefCell::new(seen);
        let slices = Cell::new(0);
        let walk = |after: Option<&ObjKey>| {
            slices.set(slices.get() + 1);
            let (found, next) = gone(
                seen.borrow().range(pg_from(3, 5, after)).map(|(k, _)| k),
                3,
                5,
                &held,
            );
            assert!(found.len() <= PG_SLICE);
            (found, next)
        };
        let forget = |ks: &[ObjKey]| {
            let mut m = seen.borrow_mut();
            ks.iter().for_each(|k| _ = m.remove(k));
        };
        // Polled by hand: it yields between slices and waits for nothing.
        let mut f = std::pin::pin!(forget_in_slices(walk, forget));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut polls = 1;
        while f.as_mut().poll(&mut cx).is_pending() {
            polls += 1;
        }
        // Three slices: two full, and the last 7 with the PG's end; a
        // yield between each.
        assert_eq!((slices.get(), polls), (3, 3));
        let left: Vec<ObjKey> = seen.borrow().keys().cloned().collect();
        let mut want = vec![k(4, 0)];
        want.extend(held.iter().cloned());
        want.push(k(6, 0));
        assert_eq!(left, want);
    }

    /// D568 (#745): a sweep's mark or free waits a block on each copy at
    /// the pool's rate: 12 ms at 1 MiB/s with 3 copies, so a device marks
    /// at most about 85 content objects a second.
    #[test]
    fn a_sweeps_writes_are_paced_at_the_pools_rate_with_its_copies() {
        use std::time::Duration;
        assert_eq!(super::sweep_pause(1, 3), Duration::from_micros(11_718));
        assert_eq!(super::sweep_pause(64, 3), Duration::from_micros(183));
        // A size of 0 counts as one copy, a rate of 0 as 1 MiB/s.
        assert_eq!(super::sweep_pause(0, 0), Duration::from_micros(3_906));
    }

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

    /// D563: a candidate outlives two of its pool's rounds and two
    /// passes' waits, so a unique unit's next lookup (once a round)
    /// refreshes it before the sweep can drop it.
    #[test]
    fn a_candidate_lives_two_rounds_and_two_passes() {
        if std::env::var_os("HS_DEDUP_ROUND_MS").is_some() {
            return;
        }
        let d = |cold_after, every_hours| DedupSettings {
            cold_after,
            every_hours,
            rate_mib: DedupSettings::RATE_MIB,
        };
        assert_eq!(
            candidate_life(d(86_400, 24)),
            Duration::from_secs(2 * 24 * 3600 + 20)
        );
        assert_eq!(candidate_life(d(8, 1)), Duration::from_secs(2 * 3600 + 4));
    }
}
