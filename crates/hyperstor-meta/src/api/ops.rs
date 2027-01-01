//! Running long operations (04-decisions.md D120, D121): each kind in a task
//! on the API's thread, its row in the replicated store updated as it goes
//! (`crate::operations`). The leader resumes running operations it isn't
//! following (after a restart or a change of leader), prunes finished ones
//! past a week, and runs the trash's purger (D54), whose purges are
//! operations too.
//!
//! A leader runs nothing before it has fenced the last one (D125): that
//! one's client instance, recorded in the settings, is blocklisted, so a
//! flatten or a purge a former leader still runs can't write once this
//! one carries it on.

use super::audit;
use crate::Admin;
use crate::operations::{Op, Ops, State, Work};
use crate::tokens::TokenError;
use hyperstor_api::proto::hyperstor::v1 as pb;
use hyperstor_client::copy::Progress;
use hyperstor_reactor::chan::{Sender, oneshot};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// An operation as the API shows it.
pub(super) fn op_pb(o: &Op) -> pb::Operation {
    use pb::OperationState as S;
    pb::Operation {
        id: o.meta.id.clone(),
        kind: o.spec.work.kind().into(),
        target: o.spec.target.clone(),
        state: match o.status.state {
            State::Running => S::OPERATION_STATE_RUNNING,
            State::Done => S::OPERATION_STATE_DONE,
            State::Failed => S::OPERATION_STATE_FAILED,
            State::Cancelled => S::OPERATION_STATE_CANCELLED,
        }
        .into(),
        done: u32::try_from(o.status.done).unwrap_or(u32::MAX),
        total: u32::try_from(o.status.total).unwrap_or(u32::MAX),
        message: o.status.message.clone(),
        started_unix: crate::operations::started_unix(o),
        finished_unix: crate::operations::finished_unix(o),
        created_by: o.meta.created_by.clone(),
        tenant: o.meta.scope,
        ..Default::default()
    }
}

/// `o` with its tenant's realm named from `realms` (D286).
pub(super) fn op_pb_in(o: &Op, realms: &crate::realms::Realms) -> pb::Operation {
    pb::Operation {
        realm: o
            .meta
            .scope
            .map(|t| realms.realm_name(t))
            .unwrap_or_default(),
        ..op_pb(o)
    }
}

#[derive(Clone)]
pub(super) struct Runner {
    tx: Sender<Admin>,
    pub(super) ops: Arc<Ops>,
    /// Operations this member follows now.
    running: Arc<Mutex<HashSet<String>>>,
    /// Where the leaders' instances are recorded (none: no store, a map
    /// service of one).
    settings: Option<Arc<crate::settings::Settings>>,
    /// The lead this member has fenced for, by when it began.
    fenced: Arc<tokio::sync::Mutex<Option<std::time::Instant>>>,
    /// This member's map address and cluster API, recorded with each
    /// lead so the others can name the leader's API.
    addresses: Option<(String, String)>,
    /// The replicated store: tenants and projects, realms (D303's moves).
    db: Option<Arc<crate::store::Db>>,
}

impl Runner {
    pub(super) fn new(
        tx: Sender<Admin>,
        ops: Arc<Ops>,
        settings: Option<Arc<crate::settings::Settings>>,
        addresses: Option<(String, String)>,
        db: Option<Arc<crate::store::Db>>,
    ) -> Runner {
        Runner {
            tx,
            ops,
            running: Arc::default(),
            settings,
            fenced: Arc::default(),
            addresses,
            db,
        }
    }

    /// The cluster API that the member serving the map at `map` recorded
    /// when it last led, if it did.
    pub(super) async fn member_api(&self, map: String) -> Option<String> {
        let s = self.settings.clone()?;
        tokio::task::spawn_blocking(move || s.member_api(&map).ok().flatten())
            .await
            .ok()
            .flatten()
    }

    /// Fences the last leader once per lead of this member (D125): its
    /// client instance is blocklisted (answered once every storage node
    /// holds that, or its lease has run out), then this one's recorded.
    /// Refused unless this member leads.
    pub(super) async fn fence(&self) -> Result<(), TokenError> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Lead(reply))
            .map_err(|_| TokenError::Store("map service stopped".into()))?;
        let (since, instance) = match rx.recv().await {
            Some(crate::Lead::Standalone) => return Ok(()),
            Some(crate::Lead::Leader { since, instance }) => (since, instance),
            Some(crate::Lead::Follower) | None => return Err(TokenError::NotLeader),
        };
        let mut fenced = self.fenced.lock().await;
        if *fenced == Some(since) {
            return Ok(());
        }
        if let Some(settings) = self.settings.clone() {
            let s = settings.clone();
            let last = tokio::task::spawn_blocking(move || s.ops_instance())
                .await
                .map_err(|e| TokenError::Store(e.to_string()))??;
            if let Some(last) = last.filter(|l| *l != instance) {
                let (reply, rx) = oneshot();
                self.tx
                    .send(Admin::Blocklist {
                        ids: vec![last],
                        reply,
                    })
                    .map_err(|_| TokenError::Store("map service stopped".into()))?;
                match rx.recv().await {
                    Some(Ok(epoch)) => eprintln!(
                        "hyperstor-meta: operations: the last leader's client \
                         {last:016x} is blocklisted (map epoch {epoch})"
                    ),
                    Some(Err(e)) => return Err(TokenError::Store(e)),
                    None => return Err(TokenError::Store("map service stopped".into())),
                }
            }
            let addresses = self.addresses.clone();
            tokio::task::spawn_blocking(move || {
                settings.set_ops_instance(instance)?;
                match addresses {
                    Some((map, api)) if settings.member_api(&map)?.as_ref() != Some(&api) => {
                        settings.set_member_api(&map, &api)
                    }
                    _ => Ok(()),
                }
            })
            .await
            .map_err(|e| TokenError::Store(e.to_string()))??;
        }
        *fenced = Some(since);
        Ok(())
    }

    /// `f` on the store, off this thread: a write waits for Raft.
    pub(super) async fn store<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Ops) -> Result<T, TokenError> + Send + 'static,
    ) -> Result<T, TokenError> {
        let ops = self.ops.clone();
        tokio::task::spawn_blocking(move || f(&ops))
            .await
            .map_err(|e| TokenError::Store(e.to_string()))?
    }

    /// Whether this member still leads after `d`, asked each second: false
    /// as soon as it doesn't.
    async fn led_for(&self, d: Duration) -> bool {
        let until = tokio::time::Instant::now() + d;
        loop {
            if !self.leads().await {
                return false;
            }
            if tokio::time::Instant::now() >= until {
                return true;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    pub(super) async fn leads(&self) -> bool {
        let (reply, rx) = oneshot();
        self.tx.send(Admin::Leads(reply)).is_ok() && matches!(rx.recv().await, Some(Ok(())))
    }

    /// A new operation of `work`, recorded and started, and `true`; or the
    /// one already running that does the same (I472), and `false`.
    pub(super) async fn create(
        &self,
        work: Work,
        target: String,
        total: u32,
        message: String,
        created_by: String,
        tenant: Option<u32>,
    ) -> Result<(Op, bool), TokenError> {
        self.fence().await?;
        let mut op = Op::new(
            super::admin::random_hex(8),
            work,
            target,
            created_by,
            tenant,
            glidex_ops::now_ms(),
        );
        op.status.total = total.into();
        op.status.message = message;
        let (op, new) = self.store(move |s| s.begin(&op)).await?;
        if new {
            self.start(op.clone(), false);
        }
        Ok((op, new))
    }

    /// Follows `op` in a task of its own, unless this member already does;
    /// `resumed` when it was started before (by this member or another).
    pub(super) fn start(&self, op: Op, resumed: bool) {
        if !self
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(op.meta.id.clone())
        {
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            let id = op.meta.id.clone();
            match op.spec.work.clone() {
                Work::Drain { node, devices, pgs } => {
                    // A drain changes the working map, which is committed
                    // when it is published: one taken just before the
                    // leader stopped may be lost. Taking the devices out
                    // again is a no-op if it wasn't. One cancelled meanwhile
                    // isn't taken out again: it is brought back in.
                    if resumed && !op.cancelling() {
                        let (reply, rx) = oneshot();
                        let sent = me.tx.send(Admin::Drain {
                            node,
                            dry_run: false,
                            reply,
                        });
                        if sent.is_err() || !matches!(rx.recv().await, Some(Ok(_))) {
                            me.forget(&id);
                            return;
                        }
                    }
                    let done = format!("node {node} drained: no PG lives on it");
                    me.follow_out(&op, &devices, &pgs, &format!("node {node}"), Some(done))
                        .await;
                }
                Work::RemoveDevice { device, pgs } => {
                    // As for a drain: taking it out again is a no-op if it
                    // was, and it was forced or checked when it started; a
                    // device the map no longer has was removed, which the
                    // finish below finds.
                    if resumed && !op.cancelling() {
                        let (reply, rx) = oneshot();
                        let sent = me.tx.send(Admin::RemoveDevice {
                            device,
                            force: true,
                            dry_run: false,
                            reply,
                        });
                        if sent.is_err() || rx.recv().await.is_none() {
                            me.forget(&id);
                            return;
                        }
                    }
                    let what = format!("device {device}");
                    if me.follow_out(&op, &[device], &pgs, &what, None).await {
                        let (reply, rx) = oneshot();
                        let r = match me.tx.send(Admin::FinishRemoval { device, reply }) {
                            Ok(()) => rx.recv().await,
                            Err(_) => None,
                        };
                        // Answered once the published map, which clients and
                        // the installer read, lacks it (D236).
                        let done = match &r {
                            Some(Ok(Some((true, _)))) => format!(
                                "device {device} removed from the map, and node {} with it",
                                device / 1000
                            ),
                            _ => format!("device {device} removed from the map"),
                        };
                        let r =
                            r.map(|r| r.map(|_| ()).map_err(|e| (crate::VolumeFault::InUse, e)));
                        me.finish(&op, r, done).await;
                    }
                }
                Work::CloneFilesystem {
                    origin,
                    snapshot,
                    clone,
                    name,
                    tenant,
                    project,
                    index_pool,
                    created_ms,
                    named_in,
                } => {
                    let (reply, rx) = oneshot();
                    let sent = me.tx.send(Admin::Filesystems {
                        op: crate::FsOp::Clone {
                            origin,
                            snapshot: snapshot.clone().into_bytes(),
                            new: hyperstor_fsmeta::clone::NewClone {
                                id: clone,
                                name: name.clone(),
                                tenant,
                                project,
                                created_ms,
                            },
                            index_pool,
                        },
                        reply,
                    });
                    let r = match sent {
                        Ok(()) => rx.recv().await,
                        Err(_) => None,
                    };
                    // Its name freed if it can't be made (D424); kept, with
                    // the clone, if it was.
                    if let Some(Err(_)) = &r {
                        let (reply, _rx) = oneshot();
                        let _ = me.tx.send(Admin::Names {
                            op: crate::NameOp::Release {
                                project: named_in,
                                name: name.clone(),
                                owner: hyperstor_s3::names::Owner::Filesystem(clone),
                            },
                            reply,
                        });
                    }
                    me.finish(
                        &op,
                        r.map(|r| r.map(|_| ())),
                        format!("filesystem {name} cloned from {origin:032x}@{snapshot}"),
                    )
                    .await;
                }
                Work::FlattenFilesystem { fs, name } => {
                    let r = me.follow_fs_flatten(&op, fs).await;
                    me.finish(&op, r, format!("filesystem {name} flattened"))
                        .await;
                }
                Work::Flatten { volume } => {
                    let (reply, rx) = oneshot();
                    let sent = me.tx.send(Admin::Snapshots {
                        op: crate::SnapOp::Flatten { id: volume },
                        reply,
                    });
                    let r = match sent {
                        Ok(()) => rx.recv().await,
                        Err(_) => None,
                    };
                    me.finish(
                        &op,
                        r.map(|r| r.map(|_| ())),
                        format!("volume {volume:032x} flattened"),
                    )
                    .await;
                }
                Work::Copy {
                    volume,
                    epoch,
                    pool,
                    new_id,
                    name,
                } => {
                    let progress = Arc::new(Progress::default());
                    let snap = crate::SnapOp::Copy {
                        id: volume,
                        epoch,
                        pool,
                        new_id,
                        name,
                        progress: progress.clone(),
                    };
                    let r = me.follow_copy(&op, snap, &progress).await;
                    let from = match epoch {
                        Some(e) => format!("snapshot {e} of volume {volume:032x}"),
                        None => format!("volume {volume:032x}"),
                    };
                    let done = format!("{from} copied to volume {new_id:032x} in pool {pool}");
                    me.finish(&op, r, done).await;
                }
                Work::Move { volume, pool } => {
                    let progress = Arc::new(Progress::default());
                    let snap = crate::SnapOp::Move {
                        id: volume,
                        pool,
                        progress: progress.clone(),
                    };
                    let r = me.follow_copy(&op, snap, &progress).await;
                    let done = format!("volume {volume:032x} moved to pool {pool}");
                    me.finish(&op, r, done).await;
                }
                Work::Scrub {
                    pool,
                    pgs,
                    deep,
                    since,
                } => {
                    let r = me.follow_scrub(&op, pool, pgs, deep, since).await;
                    let what = if deep { "scrubbed deep" } else { "scrubbed" };
                    me.finish(
                        &op,
                        r,
                        format!("pool {pool}: {} PG(s) {what}", op.status.total),
                    )
                    .await;
                }
                Work::DedupUndo { pool, rate_mib } => {
                    // A new leader waits until it has led a while (D567):
                    // while the leaders change, no node is asked, so the
                    // writes stop within a batch (UNDO_LEASE).
                    if resumed && !op.cancelling() && !me.led_for(UNDO_RESUME_AFTER).await {
                        me.forget(&id);
                        return;
                    }
                    me.follow_undo(&op, pool, rate_mib).await;
                }
                Work::DedupFree { pool, sweep } => {
                    me.follow_free(&op, pool, sweep).await;
                }
                Work::DedupSweep { pool, sweep } => {
                    me.follow_sweep(&op, pool, sweep).await;
                }
                Work::DeletePool { pool } => {
                    let r = me.delete_pool(&op, pool).await;
                    me.finish(&op, r, format!("pool {pool} deleted")).await;
                }
                Work::MoveProject { project, from, to } => {
                    let steps = Moving { me: &me, op: &op };
                    match crate::transfer::run(&steps, project, from, to).await {
                        Ok(n) => {
                            let done = format!(
                                "project {project} moved from tenant {from} to tenant {to}, with {n} bucket(s)"
                            );
                            me.finish(&op, Some(Ok(())), done).await;
                        }
                        // Another member carries it on.
                        Err(crate::transfer::Stop::Lost) => {}
                        Err(crate::transfer::Stop::Failed(why)) => {
                            let why =
                                format!("undone, project {project} stays tenant {from}'s: {why}");
                            me.finish(
                                &op,
                                Some(Err((crate::VolumeFault::InUse, why))),
                                String::new(),
                            )
                            .await;
                        }
                    }
                }
                Work::Purge { volume, epoch } => {
                    let (reply, rx) = oneshot();
                    let sent = me.tx.send(Admin::Trash {
                        op: crate::TrashOp::Purge { id: volume, epoch },
                        reply,
                    });
                    let r = match sent {
                        Ok(()) => rx.recv().await,
                        Err(_) => None,
                    };
                    let what = match epoch {
                        Some(e) => format!("snapshot {e} of volume {volume:032x} purged"),
                        None => format!("volume {volume:032x} purged"),
                    };
                    me.finish(&op, r.map(|r| r.map(|_| ())), what).await;
                }
            }
            me.forget(&id);
        });
    }

    fn forget(&self, id: &str) {
        self.running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    /// Runs a copy or a move (D214), recording its progress in MiB every
    /// second; once the operation is cancelled, the copy is told to stop.
    /// None: the map service stopped.
    async fn follow_copy(
        &self,
        op: &Op,
        snap: crate::SnapOp,
        progress: &Progress,
    ) -> Option<Result<(), (crate::VolumeFault, String)>> {
        use std::sync::atomic::Ordering;
        let (reply, rx) = oneshot();
        self.tx.send(Admin::Snapshots { op: snap, reply }).ok()?;
        let mut done = std::pin::pin!(rx.recv());
        loop {
            if let Ok(r) = tokio::time::timeout(Duration::from_secs(1), &mut done).await {
                return r.map(|r| r.map(|_| ()));
            }
            let mib = |a: &std::sync::atomic::AtomicU64| (a.load(Ordering::Relaxed) >> 20) as u32;
            let (d, t) = (mib(&progress.done), mib(&progress.total));
            let id = op.meta.id.clone();
            let now = self
                .store(move |s| {
                    s.update(&id, |o| {
                        if o.running() && t > 0 {
                            o.status.done = d.into();
                            o.status.total = t.into();
                        }
                    })
                })
                .await;
            // Asked to stop (I474), or ended elsewhere: the copy stops at its
            // next step, and `finish` records how.
            if matches!(now, Ok(Some(o)) if o.cancelling() || !o.running()) {
                progress.cancel.store(true, Ordering::Relaxed);
            }
        }
    }

    /// Follows a filesystem's flatten (D532): asks for it (again, after a
    /// new leader took the operation over), then every second records
    /// the MiB copied, until the metadata servers end it. None: no longer
    /// the leader.
    async fn follow_fs_flatten(
        &self,
        op: &Op,
        fs: u128,
    ) -> Option<Result<(), (crate::VolumeFault, String)>> {
        let ask = async |q: crate::FsOp| {
            let (reply, rx) = oneshot();
            self.tx.send(Admin::Filesystems { op: q, reply }).ok()?;
            rx.recv().await
        };
        match ask(crate::FsOp::Flatten(fs)).await? {
            Ok(_) => {}
            Err(e) => return Some(Err(e)),
        }
        loop {
            match ask(crate::FsOp::Flattening(fs)).await? {
                Ok(crate::FsDone::Flattening { now: Some(f), .. }) => {
                    let mib = (f.copied >> 20) as u32;
                    let id = op.meta.id.clone();
                    let _ = self
                        .store(move |s| {
                            s.update(&id, |o| {
                                if o.running() {
                                    o.status.done = mib.into();
                                }
                            })
                        })
                        .await;
                }
                Ok(crate::FsDone::Flattening {
                    now: None,
                    flattened: true,
                }) => return Some(Ok(())),
                Ok(_) => {
                    return Some(Err((
                        crate::VolumeFault::Unavailable,
                        "the flatten ended without the clone flattened".into(),
                    )));
                }
                Err(e) => return Some(Err(e)),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Follows a scrub on demand (D229): every two seconds, has the map
    /// service ask the primaries of the PGs not yet scrubbed since it
    /// started, and records how many are; once the operation is
    /// cancelled, has them drop the rest. None: no longer the leader (a
    /// new one resumes it), or cancelled.
    async fn follow_scrub(
        &self,
        op: &Op,
        pool: u32,
        pgs: Vec<u32>,
        deep: bool,
        since: u64,
    ) -> Option<Result<(), (crate::VolumeFault, String)>> {
        loop {
            let id = op.meta.id.clone();
            let cancelled = match self.store(move |s| s.get(&id)).await {
                Ok(Some(o)) if o.cancelling() => true,
                Ok(Some(o)) if o.running() => false,
                // Ended elsewhere, or no longer this member's to follow.
                _ => return None,
            };
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::ScrubNow {
                    pool,
                    pgs: pgs.clone(),
                    deep,
                    since,
                    cancel: cancelled,
                    reply,
                })
                .ok()?;
            let (done, total) = match rx.recv().await? {
                Ok(n) => n,
                Err(_) if !self.leads().await => return None,
                Err(e) => return Some(Err((crate::VolumeFault::InUse, e))),
            };
            if cancelled {
                let m = format!("cancelled; {done} of {total} PG(s) scrubbed, the rest dropped");
                self.end_cancelled(op, m).await;
                return None;
            }
            if done >= total {
                return Some(Ok(()));
            }
            let id = op.meta.id.clone();
            let _ = self
                .store(move |s| {
                    s.update(&id, |o| {
                        if o.running() {
                            o.status.done = done.into();
                            o.status.total = total.into();
                        }
                    })
                })
                .await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    /// Follows `UndoDedup` on `pool` (D555, 34-dedup.md §37.10.7): rounds
    /// of [`crate::Admin::DedupUndo`] until every PG says none of its
    /// blocks is a reference (twice), each round's progress recorded.
    /// Ends failed once the pool is nearfull, or if dedup is turned on;
    /// cancelled, the primaries finish their batch and nothing more is
    /// asked. Resumed by a new leader from its first round.
    async fn follow_undo(&self, op: &Op, pool: u32, rate_mib: Option<u16>) {
        let mut rewritten = 0u64;
        let mut left = 0u64;
        let mut progress = UndoProgress::new(std::time::Instant::now());
        loop {
            let id = op.meta.id.clone();
            match self.store(move |s| s.get(&id)).await {
                Ok(Some(o)) if o.cancelling() => {
                    let m = format!(
                        "cancelled; {rewritten} byte(s) rewritten, {left} still deduplicated"
                    );
                    self.end_cancelled(op, m).await;
                    return;
                }
                Ok(Some(o)) if o.running() => {}
                // Ended elsewhere, or no longer this member's to follow.
                _ => return,
            }
            let (reply, rx) = oneshot();
            let ask = Admin::DedupUndo {
                pool,
                rate_mib,
                reply,
            };
            if self.tx.send(ask).is_err() {
                return;
            }
            let r = match rx.recv().await {
                Some(Ok(r)) => r,
                Some(Err(_)) | None if !self.leads().await => return,
                Some(Err(e)) => {
                    self.finish(op, Some(Err((crate::VolumeFault::InUse, e))), String::new())
                        .await;
                    return;
                }
                None => return,
            };
            rewritten += r.rewritten;
            left = r.left;
            if let Some(why) = r.nearfull {
                let e = format!(
                    "stopped: {why}; {left} byte(s) still deduplicated, {rewritten} rewritten: \
                     free space or add devices, then run it again"
                );
                self.finish(op, Some(Err((crate::VolumeFault::InUse, e))), String::new())
                    .await;
                return;
            }
            if progress.stalled(r.rewritten, r.left, std::time::Instant::now()) {
                let e = format!(
                    "stopped: no progress in {} min; {left} byte(s) still deduplicated, \
                     {rewritten} rewritten: the nodes' logs say which chunks couldn't be \
                     rewritten; run it again once they can",
                    UNDO_STALL.as_secs() / 60
                );
                self.finish(op, Some(Err((crate::VolumeFault::InUse, e))), String::new())
                    .await;
                return;
            }
            if r.finished {
                let done = format!(
                    "pool {pool}: no deduplicated blocks left, {rewritten} byte(s) rewritten; \
                     its content objects go at its next sweeps"
                );
                self.finish(op, Some(Ok(())), done).await;
                return;
            }
            let id = op.meta.id.clone();
            let message = format!(
                "{} of {} PG(s) done, {left} byte(s) still deduplicated, {rewritten} rewritten",
                r.done, r.total
            );
            let _ = self
                .store(move |s| {
                    s.update(&id, |o| {
                        if o.running() {
                            o.status.done = r.done.into();
                            o.status.total = r.total.into();
                            o.status.message = message;
                        }
                    })
                })
                .await;
            if r.rewritten == 0 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

impl Runner {
    /// A `dedup-sweep` operation for each pool's running sweep that has
    /// none (D586): sweeps the leader starts at their time, and any a
    /// `StartDedupSweep` started before its operation was recorded. A
    /// cancelled one doesn't count: the next sweep takes its number (D587).
    async fn sweep_ops(&self, all: &[Op]) {
        let (reply, rx) = oneshot();
        if self.tx.send(Admin::DedupSweeps(reply)).is_err() {
            return;
        }
        let Some(sweeps) = rx.recv().await else {
            return;
        };
        let have: HashSet<(u32, u64)> = all
            .iter()
            .filter(|o| o.status.state != State::Cancelled)
            .filter_map(|o| match o.spec.work {
                Work::DedupSweep { pool, sweep } => Some((pool, sweep)),
                _ => None,
            })
            .collect();
        for (pool, s) in sweeps {
            if !s.runs() || have.contains(&(pool, s.running)) {
                continue;
            }
            let _ = self
                .create(
                    Work::DedupSweep {
                        pool,
                        sweep: s.running,
                    },
                    sweep_target(pool),
                    0,
                    format!("sweep {} started at its time", s.running),
                    "map-service/sweeps".into(),
                    None,
                )
                .await;
        }
    }

    /// Follows pool `pool`'s dedup sweep `sweep` (D586): its PGs reported
    /// as progress, done when it completes with what it measured. A cancel
    /// abandons it (D587): it never completes, and the next starts at its
    /// time or with Sweep now. A new leader resumes it, counting the PGs
    /// again as they send their reports (I655).
    async fn follow_sweep(&self, op: &Op, pool: u32, sweep: u64) {
        loop {
            let id = op.meta.id.clone();
            let cancelling = match self.store(move |s| s.get(&id)).await {
                Ok(Some(o)) if o.cancelling() => true,
                Ok(Some(o)) if o.running() => false,
                // Ended elsewhere, or no longer this member's to follow.
                _ => return,
            };
            let (reply, rx) = oneshot();
            let ask = Admin::DedupSweepProgress {
                pool,
                sweep,
                abandon: cancelling,
                reply,
            };
            if self.tx.send(ask).is_err() {
                return;
            }
            let p = match rx.recv().await {
                Some(Ok(p)) => p,
                Some(Err(_)) | None if !self.leads().await => return,
                Some(Err(e)) if e.starts_with("no pool") => {
                    let e = format!("{e}: the pool was deleted");
                    self.finish(op, Some(Err((crate::VolumeFault::InUse, e))), String::new())
                        .await;
                    return;
                }
                // The store didn't take it: asked again.
                Some(Err(_)) | None => {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };
            let s = p.sweep;
            if s.complete >= sweep {
                let done = match s.measured.filter(|_| s.complete == sweep) {
                    Some((r, c)) => format!(
                        "pool {pool}: sweep {sweep} complete; {r} byte(s) referenced in {c} \
                         byte(s) of content objects, {} saved",
                        r.saturating_sub(c)
                    ),
                    None => format!("pool {pool}: sweep {sweep} complete"),
                };
                self.finish(op, Some(Ok(())), done).await;
                return;
            }
            // Abandoned, by this cancel or before a new leader resumed it.
            if cancelling || s.running < sweep {
                let m = format!(
                    "cancelled; sweep {sweep} abandoned with {} of {} PG(s) reported: the \
                     next starts at its time or with Sweep now",
                    p.reported, p.pgs
                );
                self.end_cancelled(op, m).await;
                return;
            }
            let id = op.meta.id.clone();
            let message = format!("sweep {sweep}: {} of {} PG(s) reported", p.reported, p.pgs);
            let _ = self
                .store(move |s| {
                    s.update(&id, |o| {
                        if o.running() {
                            o.status.done = p.reported.into();
                            o.status.total = p.pgs.into();
                            o.status.message = message;
                        }
                    })
                })
                .await;
            // Progress every 2 s; a cancel is looked for sooner, or a sweep
            // of a small pool would complete before it was seen.
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let id = op.meta.id.clone();
                match self.store(move |s| s.get(&id)).await {
                    Ok(Some(o)) if o.running() && !o.cancelling() => {}
                    _ => break,
                }
            }
        }
    }
}

impl Runner {
    /// A `dedup-free` operation for each pool whose last complete sweep is
    /// due one and has none (D588).
    async fn free_ops(&self, all: &[Op]) {
        let (reply, rx) = oneshot();
        if self.tx.send(Admin::DedupFreesDue(reply)).is_err() {
            return;
        }
        for (pool, sweep) in rx.recv().await.unwrap_or_default() {
            let work = Work::DedupFree { pool, sweep };
            if all.iter().any(|o| o.spec.work == work) {
                continue;
            }
            let _ = self
                .create(
                    work,
                    format!("pool {pool} dedup free"),
                    0,
                    format!("sweep {sweep} completed"),
                    "map-service/sweeps".into(),
                    None,
                )
                .await;
        }
    }

    /// Follows pool `pool`'s freeing after sweep `sweep` (D588): the PGs
    /// freed as progress, done when all are. Cancelled, it ends once the
    /// leader keeps that; each node stops after the PG it is on. A new
    /// leader resumes it, counting the PGs again as nodes send them.
    async fn follow_free(&self, op: &Op, pool: u32, sweep: u64) {
        loop {
            let id = op.meta.id.clone();
            let cancelling = match self.store(move |s| s.get(&id)).await {
                Ok(Some(o)) if o.cancelling() => true,
                Ok(Some(o)) if o.running() => false,
                _ => return,
            };
            let (reply, rx) = oneshot();
            let ask = Admin::DedupFreeProgress {
                pool,
                sweep,
                cancel: cancelling,
                reply,
            };
            if self.tx.send(ask).is_err() {
                return;
            }
            let p = match rx.recv().await {
                Some(Ok(p)) => p,
                Some(Err(_)) | None if !self.leads().await => return,
                Some(Err(e)) if e.starts_with("no pool") => {
                    let e = format!("{e}: the pool was deleted");
                    self.finish(op, Some(Err((crate::VolumeFault::InUse, e))), String::new())
                        .await;
                    return;
                }
                Some(Err(_)) | None => {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };
            let of = format!("{} of {} PG(s)", p.freed, p.pgs);
            if p.cancelled {
                let m = format!(
                    "cancelled with {of} freed for sweep {sweep}: each node stops after the                      PG it is on, and the next completed sweep frees the rest"
                );
                self.end_cancelled(op, m).await;
                return;
            }
            if p.done {
                let m = if p.freed == p.pgs {
                    format!("pool {pool}: {of} freed for sweep {sweep}")
                } else {
                    format!("pool {pool}: no content objects left to free")
                };
                self.finish(op, Some(Ok(())), m).await;
                return;
            }
            let id = op.meta.id.clone();
            let _ = self
                .store(move |s| {
                    s.update(&id, |o| {
                        if o.running() {
                            o.status.done = p.freed.into();
                            o.status.total = p.pgs.into();
                            o.status.message = format!("sweep {sweep}: {of} freed");
                        }
                    })
                })
                .await;
            // As for a sweep: a cancel is looked for sooner than progress.
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let id = op.meta.id.clone();
                match self.store(move |s| s.get(&id)).await {
                    Ok(Some(o)) if o.running() && !o.cancelling() => {}
                    _ => break,
                }
            }
        }
    }
}

/// A pool's sweep operations' target (D586), as `StartDedupSweep` audits.
pub(super) fn sweep_target(pool: u32) -> String {
    format!("pool {pool} dedup sweep")
}

/// How long a new leader leads before it resumes a running undo (D567):
/// leaders that change every few seconds (a map service on slow disks,
/// as in the DD3 rerun, #744) ask no node to rewrite meanwhile.
const UNDO_RESUME_AFTER: Duration = Duration::from_secs(30);

/// How long an undo goes on with no byte rewritten and no fewer left
/// before it fails (I628): a chunk that can't be rewritten, or a PG that
/// never answers, would otherwise keep it running until cancelled.
const UNDO_STALL: Duration = Duration::from_secs(600);

/// Whether an undo still moves: bytes rewritten, or fewer left.
struct UndoProgress {
    since: std::time::Instant,
    least_left: u64,
}

impl UndoProgress {
    fn new(now: std::time::Instant) -> Self {
        Self {
            since: now,
            least_left: u64::MAX,
        }
    }

    /// Takes a round's numbers; whether nothing has moved for
    /// [`UNDO_STALL`].
    fn stalled(&mut self, rewritten: u64, left: u64, now: std::time::Instant) -> bool {
        if rewritten > 0 || left < self.least_left {
            self.since = now;
            self.least_left = self.least_left.min(left);
        }
        now.duration_since(self.since) >= UNDO_STALL
    }
}

impl Runner {
    /// Records how it ended (none: the map service stopped, and a new
    /// leader resumes it), audited under the call that started it. One
    /// that fails once a cancel was asked (I474) ends cancelled: a copy whose
    /// new volume was deleted, a move before its switch.
    async fn finish(
        &self,
        op: &Op,
        r: Option<Result<(), (crate::VolumeFault, String)>>,
        done: String,
    ) {
        let Some(r) = r else { return };
        let what = match op.spec.work {
            Work::Copy { .. } => "its new volume is deleted",
            Work::Move { .. } => "it stays in its pool",
            _ => "stopped",
        };
        let id = op.meta.id.clone();
        let ended = self
            .store(move |s| {
                let mut ended = false;
                let o = s.update(&id, |o| {
                    let now = glidex_ops::now_ms();
                    ended = match r {
                        Ok(()) => o.finish(State::Done, done, now),
                        Err(_) if o.cancelling() => {
                            o.finish(State::Cancelled, format!("cancelled; {what}"), now)
                        }
                        Err((_, e)) => o.finish(State::Failed, e, now),
                    };
                })?;
                Ok(o.filter(|_| ended))
            })
            .await;
        if let Ok(Some(o)) = ended {
            self.audit_end(&o);
        }
    }

    /// Ends `op` as cancelled with `message` (I474), unless it has ended
    /// already, and audits that.
    async fn end_cancelled(&self, op: &Op, message: String) {
        let id = op.meta.id.clone();
        let ended = self
            .store(move |s| {
                let mut ended = false;
                let o = s.update(&id, |o| {
                    ended = o.finish(State::Cancelled, message, glidex_ops::now_ms());
                })?;
                Ok(o.filter(|_| ended))
            })
            .await;
        if let Ok(Some(o)) = ended {
            self.audit_end(&o);
        }
    }

    /// An operation's end, recorded under the call that started it.
    fn audit_end(&self, o: &Op) {
        let rpc = match o.spec.work {
            Work::Flatten { .. } => "FlattenVolume",
            Work::Copy { .. } => "CopyVolume",
            Work::Move { .. } => "MoveVolume",
            Work::DeletePool { .. } => "DeletePool",
            Work::Drain { .. } => "DrainNode",
            Work::RemoveDevice { .. } => "RemoveDevice",
            Work::Scrub { .. } => "StartScrub",
            Work::MoveProject { .. } => "MoveProject",
            Work::Purge { .. } => "PurgeFromTrash",
            Work::CloneFilesystem { .. } => "CloneFilesystem",
            Work::FlattenFilesystem { .. } => "FlattenFilesystem",
            Work::DedupUndo { .. } => "UndoDedup",
            // A sweep's freeing: audited with the sweeps.
            Work::DedupSweep { .. } | Work::DedupFree { .. } => "StartDedupSweep",
        };
        let (id, m) = (&o.meta.id, &o.status.message);
        audit(
            &o.meta.created_by,
            rpc,
            &o.spec.target,
            &match o.status.state {
                State::Done => format!("ok, operation {id} done"),
                State::Cancelled => format!("cancelled: operation {id}: {m}"),
                _ => format!("failed: operation {id}: {m}"),
            },
        );
    }

    /// Deletes pool `pool` with what it holds (D176): each volume to the
    /// trash, its holder preempted, then purged with its snapshots, each
    /// audited; then the pool. Purges are tried again while any succeeds,
    /// so clones go before what they were cloned from. Runs again from
    /// what is left when resumed; stops when cancelled. None: the map
    /// service stopped.
    async fn delete_pool(
        &self,
        op: &Op,
        pool: u32,
    ) -> Option<Result<(), (crate::VolumeFault, String)>> {
        let mut last_err = None;
        loop {
            let id = op.meta.id.clone();
            match self.store(move |s| s.get(&id)).await {
                Ok(Some(now)) if now.running() => {}
                _ => return None,
            }
            let (reply, rx) = oneshot();
            self.tx
                .send(Admin::ListVolumes {
                    pool,
                    trash: true,
                    reply,
                })
                .ok()?;
            let left = match rx.recv().await? {
                Ok(v) => v,
                // The pool may already be gone: resumed after its delete.
                Err((crate::VolumeFault::NotFound, _)) => Vec::new(),
                Err(e) => return Some(Err(e)),
            };
            if left.is_empty() {
                break;
            }
            let id = op.meta.id.clone();
            let n = left.len() as u64;
            let _ = self
                .store(move |s| {
                    s.update(&id, |o| {
                        o.status.total = o.status.total.max(n + 1);
                        o.status.done = o.status.total - n - 1;
                        o.status.message = format!("{n} volume(s) left");
                    })
                })
                .await;
            let mut progress = false;
            for v in left {
                let target = format!("volume {:032x} (pool {pool} deleted)", v.id);
                if v.state != crate::VolumeState::Trashed {
                    let (reply, rx) = oneshot();
                    self.tx
                        .send(Admin::DeleteVolume {
                            id: v.id,
                            force: true,
                            reply,
                        })
                        .ok()?;
                    let r = rx.recv().await?;
                    audit(
                        &op.meta.created_by,
                        "DeleteVolume",
                        &format!("{target} force"),
                        &match &r {
                            Ok(_) => format!("ok, operation {}", op.meta.id),
                            Err((_, e)) => format!("failed: {e}"),
                        },
                    );
                    if let Err(e) = r {
                        last_err = Some(e);
                        continue;
                    }
                }
                let (reply, rx) = oneshot();
                self.tx
                    .send(Admin::Trash {
                        op: crate::TrashOp::Purge {
                            id: v.id,
                            epoch: None,
                        },
                        reply,
                    })
                    .ok()?;
                let r = rx.recv().await?;
                audit(
                    &op.meta.created_by,
                    "PurgeFromTrash",
                    &target,
                    &match &r {
                        Ok(_) => format!("ok, operation {}", op.meta.id),
                        Err((_, e)) => format!("failed: {e}"),
                    },
                );
                match r {
                    Ok(_) => progress = true,
                    Err(e) => last_err = Some(e),
                }
            }
            if !progress {
                return Some(Err(last_err.unwrap_or((
                    crate::VolumeFault::Invalid,
                    "no volume could be purged".into(),
                ))));
            }
        }
        let (reply, rx) = oneshot();
        self.tx.send(Admin::DeletePool { pool, reply }).ok()?;
        match rx.recv().await? {
            Ok(_) => Some(Ok(())),
            // Deleted before a restart.
            Err(e) if e.starts_with("no pool") => Some(Ok(())),
            Err(e) => Some(Err((crate::VolumeFault::Invalid, e))),
        }
    }

    /// Follows a drain or a removal every half second until every moved PG
    /// is clean of `devices` and settled (`acting` = `up`); stops when the
    /// operation is cancelled, and fails it if the devices come back in.
    /// Then marks it done with `done`, or, without, returns true and leaves
    /// it running for the caller to finish.
    async fn follow_out(
        &self,
        op: &Op,
        devices: &[u32],
        pgs: &[(u32, u32)],
        what: &str,
        done: Option<String>,
    ) -> bool {
        // The drain is fenced and then published: until the published map
        // has the devices out, it's in progress, not undone.
        let mut seen_out = false;
        loop {
            // A removal: any later change to the map (a weight, a node
            // coming back) can leave a PG listing the device with nothing
            // to backfill; it is let go each time (D186).
            if done.is_none() {
                for &device in devices {
                    let (reply, rx) = oneshot();
                    if self.tx.send(Admin::Release { device, reply }).is_ok() {
                        let _ = rx.recv().await;
                    }
                }
            }
            let id = op.meta.id.clone();
            let Ok(Some(now)) = self.store(move |s| s.get(&id)).await else {
                return false;
            };
            if now.cancelling() {
                self.bring_back_in(&now).await;
                return false;
            }
            if !now.running() {
                return false;
            }
            let (reply, rx) = oneshot();
            if self.tx.send(Admin::Published(reply)).is_err() {
                return false;
            }
            let Some((map, ..)) = rx.recv().await else {
                return false;
            };
            let any_in = devices
                .iter()
                .any(|d| map.devices.get(d).is_some_and(|d| d.up_in));
            let back_in = seen_out && any_in;
            seen_out |= !any_in;
            // A deleted pool's PGs live nowhere.
            let left = pgs
                .iter()
                .filter(|k| map.pools.contains_key(&k.0))
                .filter(|k| {
                    map.pgs.get(k).is_none_or(|pg| {
                        pg.acting != pg.up || pg.acting.iter().any(|d| devices.contains(d))
                    })
                })
                .count() as u64;
            let id = op.meta.id.clone();
            let (what, done) = (what.to_string(), done.clone());
            let r = self
                .store(move |s| {
                    s.update(&id, |o| {
                        // A cancel asked meanwhile is seen next time round.
                        if !o.running() || o.cancelling() {
                            return;
                        }
                        let now = glidex_ops::now_ms();
                        o.status.done = o.status.total - left.min(o.status.total);
                        if back_in {
                            o.finish(State::Failed, format!("{what}: brought back in"), now);
                        } else if left == 0 && seen_out {
                            if let Some(done) = &done {
                                o.finish(State::Done, done.clone(), now);
                            }
                        } else {
                            o.status.message = format!("{left} PG(s) still moving off {what}");
                        }
                    })
                })
                .await;
            match r {
                Ok(Some(o)) if o.cancelling() => {}
                Ok(Some(o)) if o.running() => {
                    if left == 0 && seen_out {
                        return true;
                    }
                }
                // Finished, gone, or no longer the leader's to write.
                _ => return false,
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// A drain or removal cancelled (I474): its devices still in the map
    /// brought back in, then it ends cancelled; a device already removed
    /// from the map stays removed. Also what a new leader does with one it
    /// resumes with a cancel asked.
    async fn bring_back_in(&self, op: &Op) {
        let (reply, rx) = oneshot();
        if self.tx.send(Admin::Published(reply)).is_err() {
            return;
        }
        let Some((map, ..)) = rx.recv().await else {
            return;
        };
        let (back, what): (Vec<u32>, String) = match &op.spec.work {
            Work::Drain { node, .. } => (
                map.devices
                    .values()
                    .filter(|d| d.node == *node)
                    .map(|d| d.id)
                    .collect(),
                format!("node {node}'s devices are"),
            ),
            Work::RemoveDevice { device, .. } => (
                map.devices.get(device).map(|d| d.id).into_iter().collect(),
                format!("device {device} is"),
            ),
            _ => return,
        };
        let mut message = String::new();
        if back.is_empty() {
            message = format!("cancelled; {} had left the map already", op.spec.target);
        }
        for device in back {
            let (reply, rx) = oneshot();
            if self
                .tx
                .send(Admin::SetDeviceIn {
                    device,
                    up_in: true,
                    reply,
                })
                .is_err()
            {
                return;
            }
            match rx.recv().await {
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    message = format!("cancelled; device {device} not brought back in: {e}");
                    break;
                }
                // The map service stopped: a new leader does it again.
                None => return,
            }
        }
        if message.is_empty() {
            // Each `SetDeviceIn` answered once the map that has it back
            // was published (D236), so what's read next shows it.
            message = format!("cancelled; {what} back in");
        }
        self.end_cancelled(op, message).await;
    }

    /// While this member leads, once it has fenced the last leader:
    /// resumes running operations it doesn't
    /// follow (every 2 s), prunes finished ones past a week (hourly),
    /// purges the trash past each pool's grace (every `scan`), and the
    /// oldest trash of full pools set to purge it (D115; every 2 s).
    pub(super) async fn upkeep(self, scan: Duration) {
        let settings = self.settings.clone();
        let mut last_prune = std::time::Instant::now() - Duration::from_secs(3600);
        let mut last_scan = std::time::Instant::now();
        let mut purged_for_full = std::collections::BTreeMap::new();
        loop {
            tokio::time::sleep(Duration::from_secs(2).min(scan)).await;
            if !self.leads().await || self.fence().await.is_err() {
                continue;
            }
            if let Ok(all) = self.store(|s| s.list()).await {
                self.sweep_ops(&all).await;
                self.free_ops(&all).await;
                for o in all.into_iter().filter(Op::running) {
                    self.start(o, true);
                }
            }
            if last_prune.elapsed() >= Duration::from_secs(3600) {
                last_prune = std::time::Instant::now();
                let _ = self.store(|s| s.prune()).await;
            }
            if last_scan.elapsed() >= scan {
                last_scan = std::time::Instant::now();
                self.purge_expired(settings.as_ref()).await;
            }
            self.purge_for_full(settings.as_ref(), &mut purged_for_full)
                .await;
        }
    }

    /// The trash's purger (D54): a purge operation for each volume or
    /// snapshot past its pool's grace that has none running, and none that
    /// failed in the last hour (so a purge that can't finish doesn't add an
    /// operation every scan). Of a volume, its clones and their snapshots
    /// one at a time, the first trashed first: what a trashed clone reads
    /// through can't be purged before it (D600), nor two snapshots of a
    /// volume at once.
    async fn purge_expired(&self, settings: Option<&Arc<crate::settings::Settings>>) {
        let Some(mut items) = self.trash().await else {
            return;
        };
        items.sort_by_key(|i| i.trashed_unix());
        let now = now_unix();
        let (running, failed) = self.purges(now).await;
        let target_of = |i: &hyperstor_client::trash::Trashed| {
            let (volume, epoch) = purged(i);
            purge_target(volume, epoch)
        };
        let mut busy: HashSet<u128> = items
            .iter()
            .filter(|i| running.contains(&target_of(i)))
            .map(|i| i.lineage())
            .collect();
        for item in items {
            let grace = settings
                .and_then(|s| s.trash(item.pool()).ok())
                .unwrap_or_default()
                .grace_secs;
            if item.trashed_unix().saturating_add(grace) > now {
                continue;
            }
            let (volume, epoch) = purged(&item);
            let target = purge_target(volume, epoch);
            if failed.contains(&target) || !busy.insert(item.lineage()) {
                continue;
            }
            let _ = self
                .create(
                    Work::Purge { volume, epoch },
                    target,
                    1,
                    format!("past its pool's grace ({grace} s in the trash)"),
                    "map-service/purger".into(),
                    Some(item.tenant()),
                )
                .await;
        }
    }

    /// A full pool's trash (D115): in each pool past full whose trash is
    /// set to `purge`, a purge of its oldest item, one at a time per pool,
    /// skipping an item whose purge failed in the last hour. A pool set
    /// to `keep` (the default) keeps its trash and stays full. `busy` has
    /// the purge last started for each pool and when this purger first saw
    /// it finished: the next waits 10 s from then, two device reports, so
    /// the space a purge freed is counted first. The wait starts when the
    /// finish is seen, not when the purge was last seen running, since a
    /// pass can take longer than 10 s, or return early when listing the
    /// trash fails, while the purge's deletes keep the devices busy. The
    /// purge started is followed by its target, as its item leaves the
    /// trash before it finishes.
    async fn purge_for_full(
        &self,
        settings: Option<&Arc<crate::settings::Settings>>,
        busy: &mut std::collections::BTreeMap<u32, (String, Option<std::time::Instant>)>,
    ) {
        let Some(settings) = settings else {
            return;
        };
        let full: Vec<(u32, String)> = super::full_pools(&self.tx)
            .await
            .into_iter()
            .filter(|(p, _)| {
                settings
                    .trash(*p)
                    .is_ok_and(|t| t.on_full == crate::settings::OnFull::Purge)
            })
            .collect();
        if full.is_empty() {
            return;
        }
        let Some(items) = self.trash().await else {
            return;
        };
        let (running, failed) = self.purges(now_unix()).await;
        for (pool, why) in full {
            let mut held: Vec<_> = items
                .iter()
                .filter(|i| i.pool() == pool)
                .map(|i| (i.trashed_unix(), purged(i)))
                .collect();
            if let Some((_, (v, e))) = held
                .iter()
                .find(|(_, (v, e))| running.contains(&purge_target(*v, *e)))
            {
                busy.insert(pool, (purge_target(*v, *e), None));
                continue;
            }
            if let Some((target, finished)) = busy.get_mut(&pool) {
                if running.contains(target) {
                    *finished = None;
                    continue;
                }
                if finished
                    .get_or_insert_with(std::time::Instant::now)
                    .elapsed()
                    < Duration::from_secs(10)
                {
                    continue;
                }
            }
            held.sort();
            let Some((_, (volume, epoch))) = held
                .into_iter()
                .find(|(_, (v, e))| !failed.contains(&purge_target(*v, *e)))
            else {
                continue;
            };
            eprintln!(
                "hyperstor-meta: {why}; purging {} from its trash",
                purge_target(volume, epoch)
            );
            let _ = self
                .create(
                    Work::Purge { volume, epoch },
                    purge_target(volume, epoch),
                    1,
                    format!("{why}; its oldest in the trash, as trash_on_full = purge"),
                    "map-service/purger".into(),
                    items
                        .iter()
                        .find(|i| purged(i) == (volume, epoch))
                        .map(|i| i.tenant()),
                )
                .await;
            busy.insert(pool, (purge_target(volume, epoch), None));
        }
    }

    /// Everything in the trash, of every pool.
    async fn trash(&self) -> Option<Vec<hyperstor_client::trash::Trashed>> {
        let (reply, rx) = oneshot();
        self.tx
            .send(Admin::Trash {
                op: crate::TrashOp::List { pool: None },
                reply,
            })
            .ok()?;
        match rx.recv().await {
            Some(Ok(crate::TrashDone::Items(items))) => Some(items),
            _ => None,
        }
    }

    /// The targets of purges running, and of those failed in the hour
    /// before `now`.
    async fn purges(&self, now: u64) -> (HashSet<String>, HashSet<String>) {
        let (mut running, mut failed) = (HashSet::new(), HashSet::new());
        for o in self.store(|s| s.list()).await.unwrap_or_default() {
            if o.spec.work.kind() != "purge" {
                continue;
            }
            if o.running() {
                running.insert(o.spec.target);
            } else if o.status.state == State::Failed
                && crate::operations::finished_unix(&o) + 3600 > now
            {
                failed.insert(o.spec.target);
            }
        }
        (running, failed)
    }
}

/// The volume and snapshot epoch a trashed item's purge names.
fn purged(item: &hyperstor_client::trash::Trashed) -> (u128, Option<u64>) {
    use hyperstor_client::trash::Trashed;
    match item {
        Trashed::Volume(v) => (v.id, None),
        Trashed::Snapshot(v, s) => (v.id, Some(s.epoch)),
    }
}

/// What a purge names: a volume, or one of its snapshots.
pub(super) fn purge_target(volume: u128, epoch: Option<u64>) -> String {
    match epoch {
        Some(e) => format!("volume {volume:032x} snapshot {e}"),
        None => format!("volume {volume:032x}"),
    }
}

/// A project move's steps (D303) as this member does them: buckets through
/// the map service's client of the cluster, records in the replicated
/// store. An error while this member doesn't lead is a failover: the next
/// leader resumes the operation.
struct Moving<'a> {
    me: &'a Runner,
    op: &'a Op,
}

impl Moving<'_> {
    /// Bucket operation `mk()`: a failure while this member doesn't lead is
    /// a failover; a name taken is final; others are tried again for a
    /// while (a storage path that is busy), then final.
    async fn bucket_retry(
        &self,
        mk: impl Fn() -> crate::BucketOp,
    ) -> Result<crate::BucketDone, crate::transfer::Stop> {
        use crate::transfer::Stop;
        let mut last = String::new();
        for _ in 0..30 {
            if !self.me.leads().await {
                return Err(Stop::Lost);
            }
            match self.bucket_op(mk()).await {
                Ok(v) => return Ok(v),
                Err((crate::VolumeFault::Exists, e)) => return Err(Stop::Failed(e)),
                Err((_, e)) => last = e,
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Err(Stop::Failed(last))
    }

    async fn db_write(
        &self,
        f: impl FnOnce(&crate::store::Db) -> Result<(), TokenError> + Send + 'static,
    ) -> Result<(), crate::transfer::Stop> {
        use crate::transfer::Stop;
        let Some(db) = self.me.db.clone() else {
            return Err(Stop::Failed("this map service keeps no store".into()));
        };
        match tokio::task::spawn_blocking(move || f(&db)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(TokenError::NotLeader)) => Err(Stop::Lost),
            Ok(Err(e)) if !self.me.leads().await => {
                eprintln!("hyperstor-meta: a project move stops here: {e:?}");
                Err(Stop::Lost)
            }
            Ok(Err(e)) => Err(Stop::Failed(format!("{e:?}"))),
            Err(e) => Err(Stop::Failed(e.to_string())),
        }
    }

    /// The map's view of realms and moved projects, from the store (D259,
    /// D303): storage nodes then check host bindings by the new tenant.
    async fn sync_map(&self) {
        let Some(db) = self.me.db.clone() else { return };
        let Ok(Ok((realms, tenancy))) = tokio::task::spawn_blocking(move || {
            Ok::<_, TokenError>((crate::realms::load(&db)?, crate::tenancy::load(&db)?))
        })
        .await
        else {
            return;
        };
        let (reply, rx) = oneshot();
        if self
            .me
            .tx
            .send(Admin::SyncRealms {
                realms,
                projects: tenancy.map_view(true),
                reply,
            })
            .is_ok()
        {
            let _ = rx.recv().await;
        }
    }

    async fn bucket_op(
        &self,
        op: crate::BucketOp,
    ) -> Result<crate::BucketDone, (crate::VolumeFault, String)> {
        let (reply, rx) = oneshot();
        self.me.tx.send(Admin::Buckets { op, reply }).map_err(|_| {
            (
                crate::VolumeFault::Unavailable,
                "map service stopped".to_string(),
            )
        })?;
        rx.recv().await.unwrap_or_else(|| {
            Err((
                crate::VolumeFault::Unavailable,
                "map service stopped".into(),
            ))
        })
    }
}

impl crate::transfer::Steps for Moving<'_> {
    async fn buckets(
        &self,
        tenant: u32,
        project: u32,
    ) -> Result<Vec<(String, u64)>, crate::transfer::Stop> {
        let crate::BucketDone::List(rows) = self
            .bucket_retry(|| crate::BucketOp::List {
                tenant: Some(tenant),
            })
            .await?
        else {
            return Err(crate::transfer::Stop::Failed("not a list".into()));
        };
        Ok(rows
            .into_iter()
            .filter(|b| b.project == project)
            .map(|b| (b.name, b.table))
            .collect())
    }

    async fn move_bucket(
        &self,
        from: u32,
        to: u32,
        name: &str,
        table: u64,
    ) -> Result<(), crate::transfer::Stop> {
        let target = format!("bucket {from}/{name}");
        let r = self
            .bucket_retry(|| crate::BucketOp::Move {
                from,
                to,
                name: name.to_string(),
                table,
            })
            .await;
        // Each bucket audited, under the call that started the move.
        let outcome = match &r {
            Ok(crate::BucketDone::Moved(hyperstor_s3::Moved::Now)) => {
                format!("ok, now {to}/{name}")
            }
            Ok(crate::BucketDone::Moved(hyperstor_s3::Moved::Already)) => {
                format!("ok, {to}/{name} already")
            }
            Ok(_) => "ok, gone meanwhile".to_string(),
            Err(crate::transfer::Stop::Failed(e)) => format!("failed: {e}"),
            Err(crate::transfer::Stop::Lost) => return Err(crate::transfer::Stop::Lost),
        };
        audit(&self.op.meta.created_by, "MoveProject", &target, &outcome);
        r?;
        let id = self.op.meta.id.clone();
        let _ = self
            .me
            .store(move |s| {
                s.update(&id, |o| {
                    if o.running() && o.status.done + 1 < o.status.total {
                        o.status.done += 1;
                    }
                })
            })
            .await;
        Ok(())
    }

    async fn finish(&self, project: u32, to: u32) -> Result<(), crate::transfer::Stop> {
        self.db_write(move |db| crate::tenancy::finish_move(db, project, to))
            .await?;
        self.sync_map().await;
        Ok(())
    }

    async fn undo(&self, project: u32) -> Result<(), crate::transfer::Stop> {
        self.db_write(move |db| crate::tenancy::undo_move(db, project))
            .await
    }

    async fn running(&self) -> bool {
        // Not cancelled (D303): a move ends moved, or undone.
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// I628: an undo fails once nothing moves for `UNDO_STALL`, and any
    /// byte rewritten or fewer left starts the wait again.
    #[test]
    fn an_undo_that_stops_moving_fails_and_one_that_moves_goes_on() {
        let t0 = std::time::Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut p = UndoProgress::new(t0);
        assert!(!p.stalled(0, 1000, at(0)));
        // Rewrites keep it going though `left` doesn't fall (new writes
        // past a snapshot, say).
        assert!(!p.stalled(10, 1000, at(500)));
        assert!(!p.stalled(0, 1000, at(1000)));
        // Fewer left, nothing rewritten by this round: still moving.
        assert!(!p.stalled(0, 900, at(1099)));
        // More left again isn't progress.
        assert!(!p.stalled(0, 950, at(1600)));
        assert!(p.stalled(0, 950, at(1099 + UNDO_STALL.as_secs())));
    }
}
