//! Key–value range jobs on each range's primary (25-kv-ranges.md §28.5–
//! §28.7): a range is looked at after it is written, at most once a
//! second, for its deletion queue, its count deltas (§28.9) and its size;
//! a sweep of every range held as primary looks at sizes, takes up jobs
//! that stopped, and now and then finds ranges nothing names. The jobs themselves
//! ([`hyperstor_kv::jobs`]) go through this reactor's client, as any
//! client's writes would.

use super::*;
use hyperstor_kv::jobs::{self, Done};
use hyperstor_kv::keys::{COUNTS, QUEUE, now_secs, queue_due_end};
use hyperstor_kv::{NS_KV, Range, State, Store};

/// How often the sweep runs.
pub(crate) const SWEEP: Duration = Duration::from_secs(10);
/// How long a range nothing names is kept (§28.5): long past any crash
/// and take-up, which take seconds.
pub(crate) const LEFTOVER: Duration = Duration::from_secs(3600);
/// Jobs one reactor runs at a time, so that copies don't crowd out its
/// clients' I/O.
const JOBS: usize = 2;
/// How often a primary sweeps its transactional tables' ranges
/// (32-kv-transactions.md §35.6).
pub(crate) const COLLECT: Duration = Duration::from_secs(60);
/// A range's safe mark is raised once it trails the safe point by this
/// many sweeps: one small write per range that often (5 minutes at
/// [`COLLECT`]), and the collection point trails the safe point by about
/// that (D516).
const RAISE: u32 = 5;

/// What a range's last sweep left: its mark, the collection point it
/// swept at, and whether a later point may find more.
#[derive(Clone, Copy)]
struct Swept {
    collect: u64,
    more: bool,
}

enum Job {
    Check(jobs::Limits),
    Resume(Range),
    Drain(Range),
    Fold(Range),
}

/// A range object as a device's copy has it.
struct Local {
    range: Range,
    /// Its table's bytes.
    bytes: u64,
    /// Whether its deletion queue has entries due.
    queued: bool,
    /// Its count deltas (§28.9), up to [`jobs::FOLD_AT`].
    deltas: usize,
}

impl ShardState {
    /// Notes a write to a range object, for it to be looked at.
    pub(crate) fn kv_wrote(&self, to: &Target, key: &WireKey) {
        if key.ns == NS_KV
            && key.name.len() == 16
            && let Ok(k) = engine_key(to, key)
        {
            if let Ok(id) = key.name.as_slice().try_into().map(u128::from_be_bytes) {
                self.kv_dirty.borrow_mut().insert(id);
            }
            self.kv_written.borrow_mut().insert(k);
        }
    }

    /// Sweeps the transactional ranges this device is primary of, every
    /// `every` (§35.6; D512–D516): asks the leader for the safe point and
    /// the collection point, telling it which PGs the last round swept
    /// whole and their lowest mark; then raises each range's mark that
    /// trails the safe point by [`RAISE`] sweeps, resolves its locks below it, and
    /// removes old versions below the collection point. A range is swept
    /// again only when written since, when its mark trails, or when a
    /// later collection point may find more in it.
    pub(crate) async fn kv_sweeps(self: Rc<Self>, every: Duration) {
        // By range: `None` for a table that isn't transactional.
        let mut known: HashMap<u128, Option<Swept>> = HashMap::new();
        let mut stores: HashMap<u64, Rc<Store>> = HashMap::new();
        let mut report: (u64, Vec<(u32, u32, u32)>) = (0, Vec::new());
        let raise = (every * RAISE).as_micros() as u64;
        loop {
            sleep(every).await;
            let (below, pgs) = std::mem::take(&mut report);
            // A map service from before K3, or none now: nothing collected.
            let Ok((safe, collect)) = self.client.safe_point(below, pgs).await else {
                continue;
            };
            if safe == 0 {
                continue;
            }
            let started = std::time::Instant::now();
            let mine: Vec<(u32, u32, u32)> = {
                let map = self.map();
                map.pgs
                    .iter()
                    .filter(|(_, i)| i.primary() == Some(self.me))
                    .filter_map(|((pool, pg), _)| {
                        let p = map.pools.get(pool)?;
                        // Objects move between PGs while a pool splits.
                        p.split.is_none().then_some((*pool, *pg, p.pg_count))
                    })
                    .collect()
            };
            let (mut low, mut whole) = (safe, Vec::new());
            let (mut swept, mut removed, mut resolved) = (0usize, 0usize, 0usize);
            let mut seen = HashMap::new();
            for (pool, pg, count) in mine {
                let keys: Vec<ObjKey> = {
                    let sh = self.look_idle(IndexPath::Background).await;
                    let from = ObjKey::new(pool, pg, Namespace::Kv, Vec::new(), 0);
                    let to = ObjKey::new(pool, pg, Namespace::S3, Vec::new(), 0);
                    sh.list(&from, &to)
                        .into_iter()
                        .filter(|k| k.name.len() == 16)
                        .collect()
                };
                let (mut whole_pg, mut pg_low) = (true, safe);
                for k in keys {
                    if !self.primary_of(&k) {
                        whole_pg = false;
                        break;
                    }
                    let Some(l) = self.kv_local(&k).await else {
                        continue;
                    };
                    let r = l.range;
                    let dirty = self.kv_dirty.borrow_mut().remove(&r.id);
                    let last = known.get(&r.id).copied();
                    if let Some(None) = last {
                        seen.insert(r.id, None);
                        continue;
                    }
                    let need = match last {
                        Some(Some(s)) => {
                            dirty
                                || r.safe.saturating_add(raise) < safe
                                || (s.more && collect > s.collect)
                        }
                        _ => true,
                    };
                    if !need {
                        pg_low = pg_low.min(r.safe);
                        seen.insert(r.id, last.flatten());
                        continue;
                    }
                    if r.state != State::Serving {
                        // Mid-job: swept once the job is done.
                        whole_pg = false;
                        self.kv_dirty.borrow_mut().insert(r.id);
                        continue;
                    }
                    let store = stores
                        .entry(r.store)
                        .or_insert_with(|| Rc::new(Store::open(self.client.clone(), r.store)))
                        .clone();
                    match store.sweep(&r, safe, collect).await {
                        Ok(Some(s)) => {
                            if s.unresolved {
                                whole_pg = false;
                                self.kv_dirty.borrow_mut().insert(r.id);
                            }
                            pg_low = pg_low.min(s.safe);
                            swept += 1;
                            removed += s.removed;
                            resolved += s.resolved;
                            seen.insert(
                                r.id,
                                Some(Swept {
                                    collect,
                                    more: s.more,
                                }),
                            );
                        }
                        Ok(None) => {
                            seen.insert(r.id, None);
                        }
                        Err(e) => {
                            whole_pg = false;
                            self.kv_dirty.borrow_mut().insert(r.id);
                            if !matches!(e, hyperstor_kv::KvError::Conflict) {
                                eprintln!(
                                    "hyperstord: device {}: range {:032x}: sweep: {e}",
                                    self.me, r.id
                                );
                            }
                        }
                    }
                }
                if whole_pg {
                    whole.push((pool, pg, count));
                    low = low.min(pg_low);
                }
            }
            known = seen;
            report = (low, whole);
            if removed + resolved > 0 {
                eprintln!(
                    "hyperstord: device {}: swept {swept} ranges in {} ms: {removed} old versions removed, {resolved} locks resolved",
                    self.me,
                    started.elapsed().as_millis()
                );
            }
        }
    }

    async fn kv_local(&self, k: &ObjKey) -> Option<Local> {
        let id = u128::from_be_bytes(k.name.as_slice().try_into().ok()?);
        // Once no commit is in flight: commits leave the reactor (I199).
        let sh = self.look_idle(IndexPath::Background).await;
        // Counts of part of a table mean nothing (D595).
        if crate::replacing(&sh, k).is_some() {
            return None;
        }
        let bytes = sh.stat(k)?.kv_bytes;
        let attrs: Vec<_> = sh
            .attrs(k)?
            .iter()
            .map(|(a, v)| (a.clone(), v.clone()))
            .collect();
        let due = queue_due_end(now_secs());
        let queued = !sh.kv_scan(k, &[QUEUE], Some(&due), 1).is_empty();
        let deltas = sh
            .kv_scan(k, &[COUNTS], Some(&[COUNTS + 1]), jobs::FOLD_AT)
            .len();
        Some(Local {
            range: Range::from_attrs(id, &attrs).ok()?,
            bytes,
            queued,
            deltas,
        })
    }

    fn primary_of(&self, k: &ObjKey) -> bool {
        self.map().pg(k.pool, k.pg).and_then(|i| i.primary()) == Some(self.me)
    }

    pub(crate) async fn kv_ranges(self: Rc<Self>, cfg: KvJobs) {
        // The epoch of each range found unfinished by the last sweep.
        let mut seen: HashMap<u128, u64> = HashMap::new();
        // When each range was first found named by nothing.
        let mut unnamed: HashMap<u128, std::time::Instant> = HashMap::new();
        let mut swept = std::time::Instant::now();
        let mut named_at = std::time::Instant::now();
        loop {
            sleep(cfg.sweep.min(Duration::from_secs(1))).await;
            let written: Vec<ObjKey> = self.kv_written.borrow_mut().drain().collect();
            for k in written {
                self.kv_look(&k, &cfg.limits, false).await;
            }
            if swept.elapsed() < cfg.sweep {
                continue;
            }
            swept = std::time::Instant::now();
            let keys: Vec<ObjKey> = {
                let map = self.map();
                let sh = self.look_idle(IndexPath::Background).await;
                map.pgs
                    .iter()
                    .filter(|(_, i)| i.primary() == Some(self.me))
                    .flat_map(|((pool, pg), _)| {
                        let from = ObjKey::new(*pool, *pg, Namespace::Kv, Vec::new(), 0);
                        let to = ObjKey::new(*pool, *pg, Namespace::S3, Vec::new(), 0);
                        sh.list(&from, &to)
                    })
                    .filter(|k| k.name.len() == 16)
                    .collect()
            };
            let mut now = HashMap::new();
            for k in &keys {
                let Some(l) = self.kv_local(k).await else {
                    continue;
                };
                let r = l.range;
                if !jobs::unfinished(&r) {
                    self.kv_look(k, &cfg.limits, true).await;
                    continue;
                }
                // Left so since the last sweep: no job is under way, or it
                // is stuck (a primary that died). Taking it up is safe
                // either way, and a live job's next step then fails.
                if seen.get(&r.id) == Some(&r.epoch) {
                    self.kv_job(k, Job::Resume(r.clone()));
                }
                now.insert(r.id, r.epoch);
            }
            seen = now;
            // A quarter of the leftover time between looks for ranges
            // nothing names: each look costs a few reads of the root.
            if named_at.elapsed() >= cfg.leftover / 4 {
                named_at = std::time::Instant::now();
                self.kv_leftovers(&keys, cfg.leftover, &mut unnamed).await;
            }
        }
    }

    /// Deletes ranges found named by nothing on every look for `leftover`
    /// (§28.5). A primary that restarts starts counting again.
    async fn kv_leftovers(
        &self,
        keys: &[ObjKey],
        leftover: Duration,
        unnamed: &mut HashMap<u128, std::time::Instant>,
    ) {
        let mut still = HashMap::new();
        for k in keys {
            let Some(l) = self.kv_local(k).await else {
                continue;
            };
            let r = l.range;
            match jobs::named(&self.client, k.pool, &r).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) => {
                    eprintln!("hyperstord: device {}: range {:032x}: {e}", self.me, r.id);
                    continue;
                }
            }
            let since = unnamed
                .get(&r.id)
                .copied()
                .unwrap_or_else(std::time::Instant::now);
            if since.elapsed() < leftover {
                still.insert(r.id, since);
                continue;
            }
            match jobs::delete_leftover(&self.client, k.pool, &r).await {
                Ok(true) => eprintln!(
                    "hyperstord: device {}: range {:032x} deleted: nothing named it for {} s",
                    self.me,
                    r.id,
                    leftover.as_secs()
                ),
                Ok(false) => {}
                Err(e) => eprintln!("hyperstord: device {}: range {:032x}: {e}", self.me, r.id),
            }
        }
        *unnamed = still;
    }

    /// Starts a drain of range `k`'s deletion queue if it has entries due, a
    /// fold of its count deltas if it has [`jobs::FOLD_AT`] (any two, on a
    /// `sweep`, so that a range written no more doesn't keep them), or else
    /// a check if its size calls for a split or a merge (D202).
    async fn kv_look(self: &Rc<Self>, k: &ObjKey, limits: &jobs::Limits, sweep: bool) {
        if !self.primary_of(k) {
            return;
        }
        let Some(l) = self.kv_local(k).await else {
            return;
        };
        if l.queued {
            return self.kv_job(k, Job::Drain(l.range));
        }
        let fold = if sweep { 2 } else { jobs::FOLD_AT };
        if l.deltas >= fold && l.range.state == State::Serving {
            return self.kv_job(k, Job::Fold(l.range));
        }
        let small = l.bytes < limits.merge_bytes && l.range.end.is_some();
        if !jobs::unfinished(&l.range) && (l.bytes > limits.split_bytes || small) {
            self.kv_job(k, Job::Check(*limits));
        }
    }

    fn kv_job(self: &Rc<Self>, k: &ObjKey, job: Job) {
        let Ok(id) = k.name.as_slice().try_into().map(u128::from_be_bytes) else {
            return;
        };
        {
            let mut running = self.kv_jobs.borrow_mut();
            if running.len() >= JOBS || !running.insert(id) {
                // Looked at again on the next sweep, or the next write.
                return;
            }
        }
        let (me, k, pool) = (self.clone(), k.clone(), k.pool);
        spawn(async move {
            let cl = me.client.clone();
            let what = match job {
                Job::Check(limits) => jobs::check(&cl, pool, id, &limits).await.map(|d| match d {
                    Done::Nothing => None,
                    Done::Split(n) => Some(format!("split; its upper rows are in {n:032x}")),
                    Done::Merged(n) => Some(format!("took in the rows of {n:032x}")),
                }),
                Job::Resume(r) => jobs::resume(&cl, pool, &r)
                    .await
                    .map(|()| Some(format!("looked at, found {}", r.state.name()))),
                Job::Drain(r) => jobs::drain(&cl, pool, &r, Some(now_secs())).await.map(|n| {
                    // More, or a size to look at: once more.
                    me.kv_written.borrow_mut().insert(k.clone());
                    (n > 0).then(|| format!("deleted the objects of {n} queue entries"))
                }),
                Job::Fold(r) => jobs::fold(&cl, pool, &r).await.map(|_| {
                    me.kv_written.borrow_mut().insert(k.clone());
                    None
                }),
            };
            match what {
                Ok(Some(what)) => eprintln!("hyperstord: device {}: range {id:032x} {what}", me.me),
                Ok(None) => {}
                Err(e) => eprintln!("hyperstord: device {}: range {id:032x}: {e}", me.me),
            }
            me.kv_jobs.borrow_mut().remove(&id);
        });
    }
}
