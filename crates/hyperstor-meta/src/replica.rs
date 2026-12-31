//! The map service's Raft member (04-decisions.md D20, D71): `glidex-raftstore`
//! on a tokio runtime of its own, off the map service's reactor.
//!
//! The reactor keeps the map service's state ([`crate::Meta`]); this side
//! holds the replicated store. It tells the reactor which member leads and
//! every map applied ([`ToReactor`]), and commits the maps the leader's
//! reactor publishes ([`Commit`]).
//!
//! Members talk to each other over TCP, with mutual TLS when certificates
//! are given (port 8851, 03-overview.md §3): a request is `kind (u8), length
//! (u32), body`, an answer `ok (u8), length (u32), body`.

use crate::ClusterMap;
use crate::store::{self, Db, MapSchema};
use glidex_raftstore::openraft;
use glidex_raftstore::openraft::async_runtime::WatchReceiver;
use glidex_raftstore::raft::{
    ClusterNode, RaftId, RaftService, RaftSettings, Rpc, Transport, TransportError,
};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// A member of the map service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Member {
    pub id: RaftId,
    /// Where it listens for Raft.
    pub raft: SocketAddr,
    /// Where it serves the map service (where nodes are redirected to).
    pub map: SocketAddr,
}

/// Mutual TLS between members: the member's own `meta` certificate as both
/// server and client, and the cluster id peers' identities must carry.
#[derive(Clone)]
pub struct PeerTls {
    pub server: Arc<rustls::ServerConfig>,
    pub client: Arc<rustls::ClientConfig>,
    pub cluster: String,
}

pub struct Config {
    pub id: RaftId,
    /// Every member, this one included.
    pub members: Vec<Member>,
    /// The store (`map.redb`) and the Raft log (`raft/`).
    pub dir: PathBuf,
    pub tls: Option<PeerTls>,
    pub settings: RaftSettings,
    /// Write backups of the store (D86).
    pub backup: Option<crate::backup::Schedule>,
    /// Restore this backup with the group's first commit (a group of one
    /// with an empty store, D86).
    pub restore: Option<crate::backup::Backup>,
}

/// What the Raft side tells the map service's reactor.
#[derive(Debug)]
pub enum ToReactor {
    /// A map was applied (committed by the group), in commit order. Boxed:
    /// the map is far larger than the other message.
    Applied(Box<ClusterMap>),
    /// Who leads: this member, another (by its map-service address), or
    /// none known (an election).
    Leader(Leading),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leading {
    Me,
    Other(SocketAddr),
    Unknown,
}

/// A map for the group to commit; the answer comes once it is committed
/// and applied here, or with why not (no longer the leader, say).
pub struct Commit {
    pub map: ClusterMap,
    pub reply: hyperstor_reactor::chan::OneSender<Result<(), String>>,
}

/// A member as Raft records it: `RAFT_ADDR/MAP_ADDR`, so redirects and
/// member changes know where each member serves the map (D87). Groups
/// formed before recorded the Raft address alone.
pub fn node_addr(m: &Member) -> String {
    format!("{}/{}", m.raft, m.map)
}

/// The Raft address and, when recorded, the map address of a member's
/// Raft record.
pub fn split_node(addr: &str) -> (&str, Option<SocketAddr>) {
    match addr.split_once('/') {
        Some((raft, map)) => (raft, map.parse().ok()),
        None => (addr, None),
    }
}

/// The group as this member sees it.
#[derive(Debug, Clone, Default)]
pub struct Members {
    pub voters: Vec<Member>,
    pub learners: Vec<Member>,
    pub leader: Option<RaftId>,
    pub me: RaftId,
    /// Raft progress as this member sees it (D281).
    pub raft: Progress,
}

/// A member's Raft progress, from its metrics (D281).
#[derive(Debug, Clone, Default)]
pub struct Progress {
    pub term: u64,
    /// The last entry in its log, and the last one applied to its map.
    pub last_log: Option<u64>,
    pub applied: Option<u64>,
    /// The leader alone: since a quorum last acknowledged it.
    pub quorum_ack_ms: Option<u64>,
    /// The leader alone: each member's last entry it knows the member
    /// holds; `None` inside for one that has matched none yet.
    pub matched: Option<std::collections::BTreeMap<RaftId, Option<u64>>>,
    /// Since each member last answered this one's Raft calls, which the
    /// leader makes to every member each heartbeat; none from one never
    /// heard.
    pub heard_ms: std::collections::BTreeMap<RaftId, u64>,
    /// This member's elections since it started (I508).
    pub elections: Elections,
}

/// What a member counted of elections since it started (I508), for
/// `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Elections {
    /// Elections it called, with a majority agreeing no leader was heard.
    pub called: u64,
    /// Elections it would have called but a majority still heard a
    /// leader.
    pub held_back: u64,
    /// Other members' asks it refused, hearing a leader itself.
    pub refused: u64,
    /// Changes of leader it saw, to another or to none.
    pub leader_changes: u64,
}

/// A change to, or a look at, the group's members (D87), done by the
/// Raft side; changes only on the leader.
pub enum MemberOp {
    List(hyperstor_reactor::chan::OneSender<Members>),
    /// Adds `member` as a learner, waits until it has caught up, then
    /// makes it a voter.
    Add {
        member: Member,
        /// How long it may take to catch up.
        catch_up: std::time::Duration,
        reply: hyperstor_reactor::chan::OneSender<Result<Members, String>>,
    },
    /// Removes a member; refused below three voters unless `force`.
    Remove {
        id: RaftId,
        force: bool,
        reply: hyperstor_reactor::chan::OneSender<Result<Members, String>>,
    },
}

/// The running member.
pub struct Replica {
    pub commits: tokio::sync::mpsc::UnboundedSender<Commit>,
    /// Member changes (D87).
    pub members: tokio::sync::mpsc::UnboundedSender<MemberOp>,
    /// The replicated store, for the API's join tokens (`tokens.rs`).
    pub db: Arc<Db>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Replica {
    /// Stops the member: leaves the group's messages unanswered, as a
    /// crash would, but closes its store cleanly.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        if let Some(s) = self.stop.take() {
            let _ = s.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        self.halt();
    }
}

/// Opens the store, starts the member on a thread with its own runtime
/// and returns once it serves Raft on `listener`. The lowest-numbered
/// member forms the group the first time (its log is fresh).
pub fn spawn(
    cfg: Config,
    listener: std::net::TcpListener,
    to_reactor: hyperstor_reactor::chan::Sender<ToReactor>,
) -> Result<Replica, String> {
    std::fs::create_dir_all(&cfg.dir).map_err(|e| format!("{}: {e}", cfg.dir.display()))?;
    let db = Arc::new(Db::create(cfg.dir.join("map.redb")).map_err(|e| e.to_string())?);
    let api_db = db.clone();
    let (commits, commit_rx) = tokio::sync::mpsc::unbounded_channel();
    let (members, member_rx) = tokio::sync::mpsc::unbounded_channel();
    let (stop, stop_rx) = tokio::sync::oneshot::channel();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();
    let thread = std::thread::Builder::new()
        .name("hyperstor-raft".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(e.to_string()));
                    return;
                }
            };
            rt.block_on(run(
                cfg, db, listener, to_reactor, commit_rx, member_rx, stop_rx, ready_tx,
            ));
        })
        .map_err(|e| e.to_string())?;
    match ready_rx.recv() {
        Ok(Ok(())) => Ok(Replica {
            commits,
            members,
            db: api_db,
            stop: Some(stop),
            thread: Some(thread),
        }),
        Ok(Err(e)) => {
            let _ = thread.join();
            Err(e)
        }
        Err(_) => Err("the Raft thread ended".into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    cfg: Config,
    db: Arc<Db>,
    listener: std::net::TcpListener,
    to_reactor: hyperstor_reactor::chan::Sender<ToReactor>,
    mut commits: tokio::sync::mpsc::UnboundedReceiver<Commit>,
    mut member_ops: tokio::sync::mpsc::UnboundedReceiver<MemberOp>,
    stop: tokio::sync::oneshot::Receiver<()>,
    ready: std::sync::mpsc::Sender<Result<(), String>>,
) {
    let fail = |e: String| {
        let _ = ready.send(Err(e));
    };
    if !cfg.members.iter().any(|m| m.id == cfg.id) {
        return fail(format!("member {} is not in the member list", cfg.id));
    }
    let heard = Heard::default();
    let prevote = Arc::new(PreVote::new(&cfg.settings));
    let transport = Arc::new(Tcp {
        tls: cfg.tls.clone(),
        conns: tokio::sync::Mutex::new(HashMap::new()),
        db: db.clone(),
        heard: heard.clone(),
    });
    let node = match ClusterNode::<MapSchema>::start(
        db.clone(),
        &cfg.dir.join("raft"),
        cfg.id,
        &cfg.settings,
        transport.clone(),
    )
    .await
    {
        Ok(n) => n,
        Err(e) => return fail(format!("starting Raft: {e}")),
    };
    // A member asks the others before it calls an election (I508):
    // openraft's own timer stays off. It loaded its vote just now, and
    // calls none before an election timeout and a lease have passed.
    node.raft.runtime_config().elect(false);
    let maps: HashMap<RaftId, SocketAddr> = cfg.members.iter().map(|m| (m.id, m.map)).collect();
    // Where a member serves the map: its Raft record (members added at run
    // time, D87), else the member list it was started with.
    let map_of = {
        let (node, maps) = (Arc::downgrade(&node), maps.clone());
        move |id: RaftId| -> Option<SocketAddr> {
            let recorded = node.upgrade().and_then(|n| {
                let m = n.raft.metrics();
                let b = m.borrow_watched();
                b.membership_config
                    .membership()
                    .get_node(&id)
                    .and_then(|bn| split_node(&bn.addr).1)
            });
            recorded.or_else(|| maps.get(&id).copied())
        }
    };
    {
        let map_of = map_of.clone();
        node.set_leader_lookup(Box::new(move |id| map_of(id).map(|a| a.to_string())));
    }
    if let Err(e) = listener.set_nonblocking(true) {
        return fail(e.to_string());
    }
    let listener = match tokio::net::TcpListener::from_std(listener) {
        Ok(l) => l,
        Err(e) => return fail(e.to_string()),
    };
    tokio::spawn(serve(
        listener,
        Served {
            service: node.service.clone(),
            node: node.clone(),
            prevote: prevote.clone(),
        },
        cfg.tls.clone(),
        db.clone(),
    ));
    let first = cfg.members.iter().map(|m| m.id).min() == Some(cfg.id);
    if first && node.log.is_fresh().unwrap_or(false) {
        let all: BTreeMap<RaftId, openraft::BasicNode> = cfg
            .members
            .iter()
            .map(|m| (m.id, openraft::BasicNode::new(node_addr(m))))
            .collect();
        if let Err(e) = node.raft.initialize(all).await {
            return fail(format!("forming the group: {e}"));
        }
    }
    node.replicate();
    let elections = tokio::spawn(elect_when_agreed(
        node.clone(),
        prevote.clone(),
        transport,
        cfg.settings.clone(),
    ));
    let _ = ready.send(Ok(()));

    // Applied maps, in commit order, then whatever the store holds now.
    let mut applied = db.subscribe();
    if let Ok(Some(m)) = store::load(&db) {
        let _ = to_reactor.send(ToReactor::Applied(Box::new(m)));
    }
    let applier = {
        let (db, to) = (db.clone(), to_reactor.clone());
        tokio::spawn(async move {
            use tokio::sync::broadcast::error::RecvError;
            loop {
                match applied.recv().await {
                    Ok(_) | Err(RecvError::Lagged(_)) => {
                        if let Ok(Some(m)) = store::load(&db) {
                            let _ = to.send(ToReactor::Applied(Box::new(m)));
                        }
                    }
                    Err(RecvError::Closed) => return,
                }
            }
        })
    };
    // Who leads.
    let watcher = {
        let (node, to, prevote) = (node.clone(), to_reactor.clone(), prevote.clone());
        let watched_db = db.clone();
        tokio::spawn(async move {
            let mut metrics = node.raft.metrics();
            let mut last = None;
            // The last leader this member knew, for the audit (I336).
            let mut before: Option<RaftId> = None;
            // The leader as last seen, none included, for the count of
            // changes (I508).
            let mut before_now: Option<RaftId> = None;
            loop {
                // Copied out first: `map_of` reads the metrics again, and a
                // second read while this one is held deadlocks once
                // openraft queues a write between them (the lock is fair).
                // On a follower, that stopped this member's Raft for good.
                let (current, ready) = {
                    let m = metrics.borrow_watched();
                    (
                        m.current_leader,
                        leads_with_all_applied(m.current_term, m.last_applied.as_ref()),
                    )
                };
                // Elected, but its term's first entry isn't committed and
                // applied yet: it doesn't act as the leader until then
                // (D73, #803), and names no other. Kept as `last`, so
                // whoever leads next is told, the leader before included.
                if current == Some(node.id) && !ready && last != Some(Leading::Me) {
                    if last != Some(Leading::Unknown) {
                        last = Some(Leading::Unknown);
                        let _ = to.send(ToReactor::Leader(Leading::Unknown));
                    }
                    if metrics.changed().await.is_err() {
                        return;
                    }
                    continue;
                }
                let leading = match current {
                    Some(l) if l == node.id => Leading::Me,
                    Some(l) => map_of(l).map_or(Leading::Unknown, Leading::Other),
                    None => Leading::Unknown,
                };
                if last != Some(leading) {
                    last = Some(leading);
                    let (term, leader) = {
                        let m = metrics.borrow_watched();
                        (m.current_term, m.current_leader)
                    };
                    // For the journal: who leads, and since which term.
                    match leader {
                        Some(l) => eprintln!("hyperstor-meta: member {l} leads (term {term})"),
                        None => eprintln!("hyperstor-meta: no leader (term {term})"),
                    }
                    if let Some((op, result)) = leader_change(node.id, before, leader, term) {
                        crate::audit_log::record(
                            "hyperstor-meta",
                            op,
                            &format!("member {}", node.id),
                            &result,
                        );
                    }
                    // The map as committed before this lead, ahead of it: the
                    // applier's own notice may come after.
                    if leading == Leading::Me
                        && let Ok(Some(m)) = store::load(&watched_db)
                    {
                        let _ = to.send(ToReactor::Applied(Box::new(m)));
                    }
                    let _ = to.send(ToReactor::Leader(leading));
                }
                if current != before_now {
                    if before_now.is_some() || current.is_some() {
                        prevote.counts.leader_changes.fetch_add(1, Relaxed);
                    }
                    before_now = current;
                }
                before = current.or(before);
                if metrics.changed().await.is_err() {
                    return;
                }
            }
        })
    };
    // Commits from the leader's reactor.
    // Backups, by the leader (D86).
    let backups = cfg.backup.clone().map(|s| {
        let node = node.clone();
        tokio::spawn(crate::backup::writer(db.clone(), s, move || {
            node.raft.metrics().borrow_watched().current_leader == Some(node.id)
        }))
    });
    let committer = {
        let db = db.clone();
        let mut restore = cfg.restore.clone();
        tokio::spawn(async move {
            while let Some(c) = commits.recv().await {
                let db = db.clone();
                let restoring = restore.take();
                let r = tokio::task::spawn_blocking(move || {
                    // The first commit of a restored group writes the
                    // whole backup first, in one entry.
                    if let Some(b) = restoring
                        && !store::has_map(&db)?
                    {
                        // A slow disk, for tests (#344): HS_RESTORE_DELAY_MS.
                        if let Some(ms) = std::env::var("HS_RESTORE_DELAY_MS")
                            .ok()
                            .and_then(|v| v.parse().ok())
                        {
                            std::thread::sleep(std::time::Duration::from_millis(ms));
                        }
                        b.restore(&db)?;
                        eprintln!(
                            "hyperstor-meta: restored the backup of map epoch {}",
                            b.epoch
                        );
                    }
                    store::save(&db, &c.map).map_err(|e| e.to_string())
                })
                .await
                .unwrap_or_else(|e| Err(e.to_string()));
                let _ = c.reply.send(r);
            }
        })
    };
    // Member changes (D87).
    let membership = {
        let (node, prevote) = (node.clone(), prevote.clone());
        let me = cfg.id;
        tokio::spawn(async move {
            while let Some(op) = member_ops.recv().await {
                match op {
                    MemberOp::List(reply) => {
                        let mut m = members_now(&node, me, &heard);
                        m.raft.elections = prevote.counts.snapshot();
                        let _ = reply.send(m);
                    }
                    MemberOp::Add {
                        member,
                        catch_up,
                        reply,
                    } => {
                        let _ = reply.send(add_member(&node, me, &heard, member, catch_up).await);
                    }
                    MemberOp::Remove { id, force, reply } => {
                        let _ = reply.send(remove_member(&node, me, &heard, id, force).await);
                    }
                }
            }
        })
    };
    let _ = stop.await;
    elections.abort();
    membership.abort();
    if let Some(b) = backups {
        b.abort();
    }
    committer.abort();
    watcher.abort();
    applier.abort();
    node.shutdown().await;
}

// ---------------------------------------------------------------------
// The transport.

const APPEND: u8 = 1;
const VOTE: u8 = 2;
const SNAPSHOT: u8 = 3;
/// Whether the asking member may call an election (I508).
const PREVOTE: u8 = 4;
/// The audit record of a change of leader, as member `me` sees it go from
/// `before` (the last leader it knew) to `now` (I336): the member that
/// takes over records `LeaderElected`, and one that led and sees another
/// lead, or none, records `LeaderLost`. Others record nothing, so a change
/// is one record, or two when the old leader still runs.
fn leader_change(
    me: RaftId,
    before: Option<RaftId>,
    now: Option<RaftId>,
    term: u64,
) -> Option<(&'static str, String)> {
    let was =
        |b: Option<RaftId>| b.map_or("none known before".into(), |b| format!("member {b} before"));
    match now {
        Some(l) if l == me && before != Some(me) => {
            Some(("LeaderElected", format!("term {term}; {}", was(before))))
        }
        Some(l) if l != me && before == Some(me) => {
            Some(("LeaderLost", format!("term {term}; member {l} leads")))
        }
        None if before == Some(me) => Some(("LeaderLost", format!("term {term}; no leader"))),
        _ => None,
    }
}

/// Whether a member elected in `term` has applied an entry of that term.
/// A leader's first entry follows every entry committed before it was
/// elected, so once a majority holds it and it is applied here, this
/// member's store has all of them, and the group survives its loss.
fn leads_with_all_applied(
    term: u64,
    applied: Option<&openraft::LogId<glidex_raftstore::raft::CommittedLeaderId>>,
) -> bool {
    applied.is_some_and(|l| l.committed_leader_id().term == term)
}

/// The group from this member's metrics.
fn members_now(node: &ClusterNode<MapSchema>, me: RaftId, heard: &Heard) -> Members {
    let m = node.raft.metrics();
    let b = m.borrow_watched();
    let membership = b.membership_config.membership();
    let member = |id: RaftId| -> Option<Member> {
        let n = membership.get_node(&id)?;
        let (raft, map) = split_node(&n.addr);
        Some(Member {
            id,
            raft: raft.parse().ok()?,
            map: map.unwrap_or_else(|| ([0, 0, 0, 0], 0).into()),
        })
    };
    Members {
        voters: membership.voter_ids().filter_map(member).collect(),
        learners: membership
            .non_write_voter_ids()
            .filter_map(member)
            .collect(),
        leader: b.current_leader,
        me,
        raft: Progress {
            term: b.current_term,
            last_log: b.last_log_index,
            applied: b.last_applied.map(|l| l.index),
            quorum_ack_ms: quorum_ack_ms(&b),
            matched: b
                .replication
                .as_ref()
                .map(|r| r.iter().map(|(id, l)| (*id, l.map(|l| l.index))).collect()),
            heard_ms: heard
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|(id, t)| (*id, t.elapsed().as_millis() as u64))
                .collect(),
            elections: Elections::default(),
        },
    }
}

fn not_leading(node: &ClusterNode<MapSchema>) -> String {
    match node.leader() {
        Some(l) => format!("this map service member isn't the leader; member {l} leads"),
        None => "this map service member isn't the leader, and no leader is known".into(),
    }
}

/// How long a new member may take to catch up before it votes, unless
/// the request says.
pub const CATCH_UP: std::time::Duration = std::time::Duration::from_secs(120);

/// Adds `member` as a learner and makes it a voter once it holds the whole
/// log (D87, I352). openraft's own wait counts a learner within
/// `replication_lag_threshold` (5000) entries as caught up, one that never
/// answered included, so a short log made a stopped member a voter at
/// once: this waits until the learner has acknowledged the leader's last
/// entry instead. A learner that doesn't catch up in `catch_up` stays one:
/// adding it again resumes the wait, removing it takes it out.
async fn add_member(
    node: &ClusterNode<MapSchema>,
    me: RaftId,
    heard: &Heard,
    member: Member,
    catch_up: std::time::Duration,
) -> Result<Members, String> {
    if !node.is_leader() {
        return Err(not_leading(node));
    }
    let now = members_now(node, me, heard);
    if now.voters.iter().any(|m| m.id == member.id) {
        return Err(format!("member {} is already in the group", member.id));
    }
    let late = || {
        format!(
            "member {} didn't catch up in {} s: is it running, and reachable at {}? \
             It stays a learner: add it again to wait more, or remove it",
            member.id,
            catch_up.as_secs(),
            member.raft
        )
    };
    let deadline = tokio::time::Instant::now() + catch_up;
    match now.learners.iter().find(|m| m.id == member.id) {
        Some(l) if l.raft != member.raft || l.map != member.map => {
            return Err(format!(
                "member {} is already a learner at {}: remove it to add it elsewhere",
                member.id, l.raft
            ));
        }
        // Added before and not caught up then: wait again.
        Some(_) => {}
        None => {
            tokio::time::timeout_at(deadline, node.add_learner(member.id, &node_addr(&member)))
                .await
                .map_err(|_| late())?
                .map_err(|e| e.to_string())?;
        }
    }
    // The learner has the log once it has acknowledged the leader's last
    // entry, the one that added it among them.
    let target = node.raft.metrics().borrow_watched().last_log_index;
    let caught_up = |m: &openraft::RaftMetrics<glidex_raftstore::raft::TypeConfig<MapSchema>>| {
        m.replication
            .as_ref()
            .and_then(|r| r.get(&member.id))
            .is_some_and(|l| l.as_ref().map(|l| l.index) >= target)
    };
    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
    let waited = node
        .raft
        .wait(Some(left))
        .metrics(
            |m| caught_up(m) || m.state != openraft::ServerState::Leader,
            "the new member to catch up",
        )
        .await;
    match waited {
        Ok(m) if caught_up(&m) => {}
        Ok(_) => return Err(not_leading(node)),
        Err(_) => return Err(late()),
    }
    let mut voters = node.voters();
    voters.insert(member.id);
    node.set_voters(voters).await.map_err(|e| e.to_string())?;
    Ok(members_now(node, me, heard))
}

async fn remove_member(
    node: &ClusterNode<MapSchema>,
    me: RaftId,
    heard: &Heard,
    id: RaftId,
    force: bool,
) -> Result<Members, String> {
    if !node.is_leader() {
        return Err(not_leading(node));
    }
    let voters = node.voters();
    let learners = node.learners();
    if !voters.contains(&id) && !learners.contains(&id) {
        return Err(format!("no member {id}"));
    }
    if voters.contains(&id) && voters.len() <= 3 && !force {
        return Err(format!(
            "removing member {id} leaves {} voters: fewer than three survive no failure (use force)",
            voters.len() - 1
        ));
    }
    if voters.len() == 1 && voters.contains(&id) {
        return Err("the last voter can't be removed".into());
    }
    node.remove_members([id].into_iter().collect())
        .await
        .map_err(|e| e.to_string())?;
    Ok(members_now(node, me, heard))
}

/// A snapshot is the whole map, so a frame is bounded well above it.
const MAX_FRAME: u32 = 256 << 20;

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// A connection to one member, used for one request at a time.
type Slot = Arc<tokio::sync::Mutex<Option<Box<dyn Stream>>>>;

struct Tcp {
    tls: Option<PeerTls>,
    conns: tokio::sync::Mutex<HashMap<String, Slot>>,
    /// For the revocation list (`certs.rs`).
    db: Arc<Db>,
    heard: Heard,
}

/// When each member last answered a Raft call of this one (D281).
type Heard = Arc<std::sync::Mutex<HashMap<RaftId, std::time::Instant>>>;

impl Tcp {
    fn answered(&self, target: RaftId, r: &Result<Vec<u8>, TransportError>) {
        if r.is_ok() {
            let mut h = self.heard.lock().unwrap_or_else(|e| e.into_inner());
            h.insert(target, std::time::Instant::now());
        }
    }
}

/// The peer certificate's identity must be a `meta` of this cluster, and
/// its serial not revoked (D56).
fn check_peer(
    certs: Option<&[rustls::pki_types::CertificateDer<'_>]>,
    cluster: &str,
    db: &Arc<Db>,
) -> Result<(), String> {
    let der = certs
        .and_then(|c| c.first())
        .ok_or("the peer sent no certificate")?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if crate::certs::Certs::replicated(db.clone()).is_revoked_cert(der, now) {
        let serial = hyperstor_pki::serial_of(der).unwrap_or_default();
        return Err(format!("the peer's certificate {serial} is revoked"));
    }
    match hyperstor_pki::identity_of(der) {
        Some(id) if id.role == hyperstor_pki::Role::Meta && id.cluster == cluster => Ok(()),
        Some(id) => Err(format!(
            "{} is not a map service member of this cluster",
            id.uri()
        )),
        None => Err("the peer's certificate has no identity".into()),
    }
}

/// How long a member may take to accept a connection and finish the TLS
/// handshake, and to answer a request: a member that stops answering
/// gives up its connection (and the next call makes a new one) after that.
const CONNECT: std::time::Duration = std::time::Duration::from_secs(2);
const ANSWER: std::time::Duration = std::time::Duration::from_secs(5);
/// A snapshot is the whole map.
const SNAPSHOT_ANSWER: std::time::Duration = std::time::Duration::from_secs(60);

/// A connection to the member at `addr`, its certificate checked.
async fn dial(tls: Option<PeerTls>, db: Arc<Db>, addr: &str) -> Result<Box<dyn Stream>, String> {
    let tcp = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    let _ = tcp.set_nodelay(true);
    let Some(tls) = tls else {
        return Ok(Box::new(tcp));
    };
    let sock: SocketAddr = addr
        .parse()
        .map_err(|_| format!("{addr}: not an address"))?;
    let name = rustls::pki_types::ServerName::IpAddress(sock.ip().into());
    let s = tokio_rustls::TlsConnector::from(tls.client.clone())
        .connect(name, tcp)
        .await
        .map_err(|e| format!("{addr}: TLS: {e}"))?;
    check_peer(s.get_ref().1.peer_certificates(), &tls.cluster, &db)?;
    Ok(Box::new(s))
}

impl Tcp {
    async fn request(&self, addr: &str, kind: u8, body: &[u8]) -> Result<Vec<u8>, TransportError> {
        let slot = self
            .conns
            .lock()
            .await
            .entry(addr.to_string())
            .or_default()
            .clone();
        let (tls, db, to, body) = (
            self.tls.clone(),
            self.db.clone(),
            addr.to_string(),
            body.to_vec(),
        );
        // In a task of its own, which holds the member's connection until
        // the answer is read. Raft drops a call that outlasts its heartbeat
        // (50 ms), and a handshake or connection dropped with it would start
        // over on every retry, never getting through if it takes longer
        // (I279). A dropped call's answer is read and dropped, so the
        // connection kept never hands it to the next call (I194).
        tokio::spawn(async move {
            let mut conn = slot.lock().await;
            // A connection kept from before may have been closed by the peer
            // (a restart): one fresh try.
            for attempt in 0..2 {
                let mut s = match conn.take() {
                    Some(s) => s,
                    None => tokio::time::timeout(CONNECT, dial(tls.clone(), db.clone(), &to))
                        .await
                        .unwrap_or_else(|_| Err(format!("{to}: no connection in {CONNECT:?}")))
                        .map_err(TransportError)?,
                };
                let within = if kind == SNAPSHOT {
                    SNAPSHOT_ANSWER
                } else {
                    ANSWER
                };
                let answer = tokio::time::timeout(within, exchange(&mut s, kind, &body))
                    .await
                    .unwrap_or_else(|_| {
                        Err(std::io::Error::other(format!("no answer in {within:?}")))
                    });
                match answer {
                    Ok(r) => {
                        *conn = Some(s);
                        return Ok(r);
                    }
                    Err(e) if attempt == 1 => return Err(TransportError(format!("{to}: {e}"))),
                    Err(_) => {}
                }
            }
            unreachable!()
        })
        .await
        .map_err(|e| TransportError(format!("{addr}: {e}")))?
    }
}

async fn exchange(s: &mut Box<dyn Stream>, kind: u8, body: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut head = Vec::with_capacity(5 + body.len());
    head.push(kind);
    head.extend_from_slice(&(body.len() as u32).to_le_bytes());
    head.extend_from_slice(body);
    s.write_all(&head).await?;
    s.flush().await?;
    let ok = s.read_u8().await?;
    let len = s.read_u32_le().await?;
    if len > MAX_FRAME {
        return Err(std::io::Error::other("answer too large"));
    }
    let mut out = vec![0; len as usize];
    s.read_exact(&mut out).await?;
    if ok == 1 {
        Ok(out)
    } else {
        Err(std::io::Error::other(
            String::from_utf8_lossy(&out).to_string(),
        ))
    }
}

#[async_trait::async_trait]
impl Transport for Tcp {
    async fn call(
        &self,
        target: RaftId,
        addr: &str,
        rpc: Rpc,
        body: Vec<u8>,
    ) -> Result<Vec<u8>, TransportError> {
        let kind = match rpc {
            Rpc::Append => APPEND,
            Rpc::Vote => VOTE,
        };
        let r = self.request(split_node(addr).0, kind, &body).await;
        self.answered(target, &r);
        r
    }

    async fn snapshot(
        &self,
        target: RaftId,
        addr: &str,
        header: Vec<u8>,
        data: PathBuf,
    ) -> Result<Vec<u8>, TransportError> {
        let data = tokio::fs::read(&data)
            .await
            .map_err(|e| TransportError(format!("{}: {e}", data.display())))?;
        let mut body = Vec::with_capacity(4 + header.len() + data.len());
        body.extend_from_slice(&(header.len() as u32).to_le_bytes());
        body.extend_from_slice(&header);
        body.extend_from_slice(&data);
        let r = self.request(split_node(addr).0, SNAPSHOT, &body).await;
        self.answered(target, &r);
        r
    }
}

/// What a member's Raft listener answers with.
#[derive(Clone)]
struct Served {
    service: Arc<RaftService<MapSchema>>,
    node: Arc<ClusterNode<MapSchema>>,
    prevote: Arc<PreVote>,
}

async fn serve(
    listener: tokio::net::TcpListener,
    served: Served,
    tls: Option<PeerTls>,
    db: Arc<Db>,
) {
    loop {
        let Ok((tcp, peer)) = listener.accept().await else {
            continue;
        };
        let peer = Some(peer);
        let _ = tcp.set_nodelay(true);
        let (served, tls, db) = (served.clone(), tls.clone(), db.clone());
        tokio::spawn(async move {
            let s: Box<dyn Stream> = match &tls {
                None => Box::new(tcp),
                Some(t) => {
                    let Ok(s) = tokio_rustls::TlsAcceptor::from(t.server.clone())
                        .accept(tcp)
                        .await
                    else {
                        return;
                    };
                    if check_peer(s.get_ref().1.peer_certificates(), &t.cluster, &db).is_err() {
                        // Named by address: `hsctl cert list` has the
                        // certificates.
                        eprintln!(
                            "hyperstor-meta: refused a member connection from {}: its certificate is revoked, another cluster's, or not a member's",
                            peer.map_or("?".into(), |a| a.to_string())
                        );
                        return;
                    }
                    Box::new(s)
                }
            };
            let _ = answer(s, &served).await;
        });
    }
}

async fn answer(mut s: Box<dyn Stream>, served: &Served) -> std::io::Result<()> {
    let service = &served.service;
    loop {
        let kind = s.read_u8().await?;
        let len = s.read_u32_le().await?;
        if len > MAX_FRAME {
            return Err(std::io::Error::other("request too large"));
        }
        let mut body = vec![0; len as usize];
        s.read_exact(&mut body).await?;
        // A leader's appends and snapshots, and a candidate's vote
        // requests, put off this member's own election (I508).
        if matches!(kind, APPEND | VOTE | SNAPSHOT) {
            served.prevote.heard();
        }
        let reply = match kind {
            APPEND => service.handle(Rpc::Append, &body).await,
            VOTE => service.handle(Rpc::Vote, &body).await,
            SNAPSHOT => snapshot(service, &body).await,
            PREVOTE => answer_prevote(&served.node, &served.prevote, &body),
            k => Err(TransportError(format!("unknown request {k}"))),
        };
        let (ok, out) = match reply {
            Ok(b) => (1u8, b),
            Err(e) => (0u8, e.0.into_bytes()),
        };
        let mut frame = Vec::with_capacity(5 + out.len());
        frame.push(ok);
        frame.extend_from_slice(&(out.len() as u32).to_le_bytes());
        frame.extend_from_slice(&out);
        s.write_all(&frame).await?;
        s.flush().await?;
    }
}

async fn snapshot(
    service: &RaftService<MapSchema>,
    body: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let bad = || TransportError("malformed snapshot".into());
    let hl = u32::from_le_bytes(body.get(..4).ok_or_else(bad)?.try_into().unwrap()) as usize;
    let header = body.get(4..4 + hl).ok_or_else(bad)?;
    let data = &body[4 + hl..];
    tokio::fs::create_dir_all(&service.dir)
        .await
        .map_err(|e| TransportError(e.to_string()))?;
    let mut nonce = [0u8; 8];
    // SAFETY: getrandom writes at most 8 bytes into `nonce`.
    unsafe { libc::getrandom(nonce.as_mut_ptr() as *mut libc::c_void, 8, 0) };
    let path = service
        .dir
        .join(format!("recv-{}.snap", u64::from_le_bytes(nonce)));
    tokio::fs::write(&path, data)
        .await
        .map_err(|e| TransportError(e.to_string()))?;
    service.handle_snapshot(header, path).await
}

// ---------------------------------------------------------------------
// Elections: a member asks before it calls one (I508).

/// openraft 0.9 has no pre-vote. Its followers refuse a vote while they
/// heard a leader within a lease (the longest election timeout), but a
/// member that called an election has raised its term, and the leader's
/// next append to it sees the higher term and steps down. So one member
/// that missed a few heartbeats (a busy host, a restart) deposed a
/// working leader, and the group went without one while it elected
/// another (#539). Here a member calls an election only once a majority,
/// itself included, has heard no leader for a lease.
struct PreVote {
    /// When this member last heard a leader or a candidate.
    heard: std::sync::Mutex<std::time::Instant>,
    /// How long a member that heard a leader trusts it: openraft's own
    /// lease, the longest election timeout.
    lease: std::time::Duration,
    counts: ElectionCounts,
}

#[derive(Default)]
struct ElectionCounts {
    called: AtomicU64,
    held_back: AtomicU64,
    refused: AtomicU64,
    leader_changes: AtomicU64,
}

impl ElectionCounts {
    fn snapshot(&self) -> Elections {
        Elections {
            called: self.called.load(Relaxed),
            held_back: self.held_back.load(Relaxed),
            refused: self.refused.load(Relaxed),
            leader_changes: self.leader_changes.load(Relaxed),
        }
    }
}

impl PreVote {
    fn new(settings: &RaftSettings) -> PreVote {
        PreVote {
            heard: std::sync::Mutex::new(std::time::Instant::now()),
            lease: std::time::Duration::from_millis(settings.election_ms.1),
            counts: ElectionCounts::default(),
        }
    }

    fn heard(&self) {
        *self.heard.lock().unwrap_or_else(|e| e.into_inner()) = std::time::Instant::now();
    }

    /// Since this member last heard a leader or a candidate.
    fn quiet(&self) -> std::time::Duration {
        self.heard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .elapsed()
    }
}

/// Whether a member agrees that a candidate whose log ends at `theirs`
/// may call an election: it doesn't lead with a quorum heard within the
/// lease, has heard no leader for a lease, and has no longer log.
fn grants(
    leads: bool,
    quiet: std::time::Duration,
    lease: std::time::Duration,
    mine: Option<u64>,
    theirs: Option<u64>,
) -> bool {
    !leads && quiet >= lease && theirs >= mine
}

fn prevote_body(candidate: RaftId, last_log: Option<u64>) -> Vec<u8> {
    let mut b = candidate.to_le_bytes().to_vec();
    match last_log {
        Some(i) => {
            b.push(1);
            b.extend_from_slice(&i.to_le_bytes());
        }
        None => b.push(0),
    }
    b
}

fn parse_prevote(body: &[u8]) -> Option<(RaftId, Option<u64>)> {
    let candidate = u64::from_le_bytes(body.get(..8)?.try_into().ok()?);
    let last_log = match *body.get(8)? {
        0 if body.len() == 9 => None,
        1 if body.len() == 17 => Some(u64::from_le_bytes(body[9..17].try_into().ok()?)),
        _ => return None,
    };
    Some((candidate, last_log))
}

fn answer_prevote(
    node: &ClusterNode<MapSchema>,
    pv: &PreVote,
    body: &[u8],
) -> Result<Vec<u8>, TransportError> {
    let (_, theirs) =
        parse_prevote(body).ok_or_else(|| TransportError("malformed pre-vote".into()))?;
    // Copied out at once: a second read of the metrics while one is held
    // can deadlock (see the leader watch in `run`).
    let (leads, ack_ms, mine) = {
        let m = node.raft.metrics();
        let b = m.borrow_watched();
        (
            b.current_leader == Some(node.id),
            quorum_ack_ms(&b),
            b.last_log_index,
        )
    };
    let lease_ms = pv.lease.as_millis() as u64;
    let quiet = if leads {
        std::time::Duration::MAX
    } else {
        pv.quiet()
    };
    let ok = grants(
        leads && ack_ms.is_some_and(|ms| ms < lease_ms),
        quiet,
        pv.lease,
        mine,
        theirs,
    );
    if !ok {
        pv.counts.refused.fetch_add(1, Relaxed);
    }
    Ok(vec![u8::from(ok)])
}

/// A random time within the election timeouts, so that members which
/// lost the leader together don't all ask at once.
fn jitter((lo, hi): (u64, u64)) -> std::time::Duration {
    let mut r = [0u8; 8];
    // SAFETY: getrandom writes at most 8 bytes into `r`.
    unsafe { libc::getrandom(r.as_mut_ptr() as *mut libc::c_void, 8, 0) };
    std::time::Duration::from_millis(lo + u64::from_le_bytes(r) % (hi - lo + 1))
}

/// How long ago a quorum last acknowledged this member as leader. openraft
/// 0.10 keeps the time itself; the age it also reports stops growing while
/// its core sleeps.
fn quorum_ack_ms(
    m: &openraft::RaftMetrics<glidex_raftstore::raft::TypeConfig<MapSchema>>,
) -> Option<u64> {
    m.last_quorum_acked
        .as_ref()
        .map(|t| openraft::Instant::elapsed(&**t).as_millis() as u64)
}

/// The longest a member waits between elections it calls that elect no
/// one (D544).
const ELECTION_BACKOFF_MAX: std::time::Duration = std::time::Duration::from_secs(10);

/// How long to wait before calling another election, after `called` in a
/// row elected no one (D544): `base` (a lease and a jitter) doubled for
/// each, up to [`ELECTION_BACKOFF_MAX`]. A member writes its vote to disk
/// before it answers, and openraft counts a vote that comes late while its
/// election still runs; calling the next one at once, with a higher term,
/// throws those votes away. On storage taking seconds per write, elections
/// every 600 ms elected no one for about 100 s (#701).
fn election_wait(base: std::time::Duration, called: u32) -> std::time::Duration {
    base.saturating_mul(1u32 << called.min(16))
        .min(ELECTION_BACKOFF_MAX)
        .max(base)
}

/// How long a member waits for the others' answers before it counts them.
const PREVOTE_ANSWER: std::time::Duration = std::time::Duration::from_millis(200);

/// Calls an election once this member has heard no leader for a lease
/// and an election timeout, as openraft would, but only when a majority
/// agrees (I508). A member from before this answers `unknown request`:
/// it counts as agreeing, as it would have voted.
async fn elect_when_agreed(
    node: Arc<ClusterNode<MapSchema>>,
    pv: Arc<PreVote>,
    tcp: Arc<Tcp>,
    settings: RaftSettings,
) {
    let tick = std::time::Duration::from_millis(settings.heartbeat_ms);
    let mut wait = pv.lease + jitter(settings.election_ms);
    let mut since = std::time::Instant::now();
    let mut holding = false;
    // Elections this member called in a row that elected no one (D544).
    let mut called: u32 = 0;
    loop {
        tokio::time::sleep(tick).await;
        let (leads, leader, voters, last_log, term) = {
            let m = node.raft.metrics();
            let b = m.borrow_watched();
            let membership = b.membership_config.membership();
            let voters: Vec<(RaftId, Option<String>)> = membership
                .voter_ids()
                .map(|id| {
                    let addr = membership
                        .get_node(&id)
                        .map(|n| split_node(&n.addr).0.to_string());
                    (id, addr)
                })
                .collect();
            (
                b.current_leader == Some(node.id),
                b.current_leader.is_some(),
                voters,
                b.last_log_index,
                b.current_term,
            )
        };
        if leader {
            called = 0;
        }
        if leads || !voters.iter().any(|(id, _)| *id == node.id) {
            holding = false;
            since = std::time::Instant::now();
            continue;
        }
        if voters.len() == 1 {
            let _ = node.raft.trigger().elect(false).await;
            continue;
        }
        let quiet = pv.quiet().min(since.elapsed());
        if quiet < wait {
            continue;
        }
        since = std::time::Instant::now();
        wait = election_wait(pv.lease + jitter(settings.election_ms), called);
        let body = prevote_body(node.id, last_log);
        let asks = voters
            .iter()
            .filter(|(id, _)| *id != node.id)
            .map(|(id, addr)| {
                let (tcp, body, id, addr) = (tcp.clone(), body.clone(), *id, addr.clone());
                async move {
                    let Some(addr) = addr else {
                        return (id, false);
                    };
                    let r =
                        tokio::time::timeout(PREVOTE_ANSWER, tcp.request(&addr, PREVOTE, &body))
                            .await;
                    let yes = match r {
                        Ok(Ok(b)) => b == [1],
                        Ok(Err(e)) => e.0.contains("unknown request"),
                        Err(_) => false,
                    };
                    (id, yes)
                }
            });
        let answers = futures_util::future::join_all(asks).await;
        let agreed = 1 + answers.iter().filter(|(_, yes)| *yes).count();
        let need = voters.len() / 2 + 1;
        if agreed >= need {
            pv.counts.called.fetch_add(1, Relaxed);
            holding = false;
            called = called.saturating_add(1);
            // The next try waits longer (D544): the votes of this one may
            // still come, on storage slow to write them.
            wait = election_wait(pv.lease + jitter(settings.election_ms), called);
            eprintln!(
                "hyperstor-meta: no leader heard for {} ms; {agreed} of {} members agree: calling an election (term {term})",
                quiet.as_millis(),
                voters.len()
            );
            let _ = node.raft.trigger().elect(false).await;
        } else {
            pv.counts.held_back.fetch_add(1, Relaxed);
            if !holding {
                let still: Vec<String> = answers
                    .iter()
                    .filter(|(_, yes)| !*yes)
                    .map(|(id, _)| id.to_string())
                    .collect();
                eprintln!(
                    "hyperstor-meta: no leader heard for {} ms, but members {} still hear one or didn't answer: not calling an election (term {term})",
                    quiet.as_millis(),
                    still.join(", ")
                );
            }
            holding = true;
        }
    }
}

/// Raft timing for the map service. No lease is renewed while there is no
/// leader, and leases are short (D48), so elections must be too: a dead
/// leader is replaced within about half a lease. A member calls an
/// election only once a majority has heard no leader for 400 ms
/// ([`elect_when_agreed`], I508), so a dead leader is replaced after 600
/// to 800 ms and the election itself; one slow member deposes no one.
/// The heartbeat is 100 ms (D544): openraft gives each append that long,
/// and a member writes it to disk before it answers, so 50 ms left a
/// member on a busy disk behind again and again (#701); four still come
/// within a lease.
pub fn settings() -> RaftSettings {
    RaftSettings {
        heartbeat_ms: 100,
        election_ms: (200, 400),
        // An entry is usually what one change touched, but a whole map
        // (the first, a new pool) can be megabytes: keep the log short.
        log_keep_entries: 1_000,
        // Applies are flushed at checkpoints, every 100 entries or 1 s
        // (glidex D31, I341); a start re-applies the rest from the log,
        // and `--force-alone` does so first ([`catch_up`]).
        checkpointed_applies: true,
    }
}

/// Brings the store in `dir` up to what this member's Raft log has
/// committed, and flushes it (I341). With checkpointed applies (glidex
/// D31) a crash leaves the store at its last checkpoint, and openraft
/// re-applies the rest from the log as Raft starts. `--force-alone` (D85)
/// copies the store of a stopped member, so it starts Raft here first,
/// with no network, and stops it at once: the stop checkpoints. The store
/// is closed again on return.
pub fn catch_up(dir: &std::path::Path, id: RaftId) -> Result<(), String> {
    let db = Arc::new(Db::create(dir.join("map.redb")).map_err(|e| e.to_string())?);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    // The runtime goes with its tasks before this returns, and with them
    // every handle on the store: the caller opens it again.
    rt.block_on(async {
        let node = ClusterNode::<MapSchema>::start(
            db,
            &dir.join("raft"),
            id,
            &settings(),
            Arc::new(Offline),
        )
        .await
        .map_err(|e| format!("starting Raft to re-apply its log: {e}"))?;
        node.shutdown().await;
        Ok(())
    })
}

/// No peers: [`catch_up`]'s Raft reaches nobody.
struct Offline;

#[async_trait::async_trait]
impl Transport for Offline {
    async fn call(
        &self,
        _target: RaftId,
        _addr: &str,
        _rpc: Rpc,
        _body: Vec<u8>,
    ) -> Result<Vec<u8>, TransportError> {
        Err(TransportError("offline".into()))
    }

    async fn snapshot(
        &self,
        _target: RaftId,
        _addr: &str,
        _header: Vec<u8>,
        _data: PathBuf,
    ) -> Result<Vec<u8>, TransportError> {
        Err(TransportError("offline".into()))
    }
}

/// Mutual TLS between members from the member's `--api-tls` directory: its
/// `meta` certificate (`api.crt`, `api.key`) and the cluster's `root.crt`.
pub fn peer_tls_from_dir(dir: &std::path::Path, cluster: u128) -> Result<PeerTls, String> {
    let read = |f: &str| {
        std::fs::read_to_string(dir.join(f)).map_err(|e| format!("{}: {e}", dir.join(f).display()))
    };
    let (cert, key, root) = (read("api.crt")?, read("api.key")?, read("root.crt")?);
    Ok(PeerTls {
        server: Arc::new(hyperstor_pki::server_config(&cert, &key, &root)?),
        client: Arc::new(hyperstor_pki::client_config(&cert, &key, &root)?),
        cluster: cluster.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Members refuse each other's certificates once revoked (D56), and
    /// any that isn't a `meta` of this cluster.
    /// A member agrees to another's election only when it leads no
    /// quorum, has heard no leader for a lease, and its log is no longer
    /// (I508).
    #[test]
    fn a_member_agrees_to_an_election_only_when_it_hears_no_leader() {
        use std::time::Duration as D;
        let lease = D::from_millis(400);
        // No leader heard for a lease, logs alike or the candidate's longer.
        assert!(grants(
            false,
            D::from_millis(400),
            lease,
            Some(10),
            Some(10)
        ));
        assert!(grants(false, D::from_secs(9), lease, Some(10), Some(12)));
        assert!(grants(false, D::MAX, lease, None, None));
        // A leader heard within the lease: refused, as a restarted or a
        // stalled member would ask.
        assert!(!grants(
            false,
            D::from_millis(120),
            lease,
            Some(10),
            Some(10)
        ));
        // A leader whose quorum answered within the lease.
        assert!(!grants(true, D::MAX, lease, Some(10), Some(10)));
        // A candidate behind this member's log.
        assert!(!grants(false, D::from_secs(9), lease, Some(10), Some(9)));
        assert!(!grants(false, D::from_secs(9), lease, Some(10), None));
        // The ask's encoding.
        for last in [None, Some(0), Some(41_241)] {
            assert_eq!(parse_prevote(&prevote_body(3, last)), Some((3, last)));
        }
        assert_eq!(parse_prevote(&[1, 2, 3]), None);
        let mut long = prevote_body(3, None);
        long.push(0);
        assert_eq!(parse_prevote(&long), None);
        // Jitter stays within the election timeouts.
        for _ in 0..100 {
            let j = jitter((200, 400));
            assert!(
                j >= D::from_millis(200) && j <= D::from_millis(400),
                "{j:?}"
            );
        }
    }

    #[test]
    fn a_change_of_leader_is_recorded_once_by_each_side() {
        assert_eq!(
            leader_change(2, Some(1), Some(2), 7),
            Some(("LeaderElected", "term 7; member 1 before".into()))
        );
        assert_eq!(
            leader_change(2, None, Some(2), 1),
            Some(("LeaderElected", "term 1; none known before".into()))
        );
        assert_eq!(
            leader_change(1, Some(1), Some(2), 7),
            Some(("LeaderLost", "term 7; member 2 leads".into()))
        );
        assert_eq!(
            leader_change(1, Some(1), None, 7),
            Some(("LeaderLost", "term 7; no leader".into()))
        );
        // A bystander, and the same leader again.
        assert_eq!(leader_change(3, Some(1), Some(2), 7), None);
        assert_eq!(leader_change(2, Some(2), Some(2), 8), None);
    }

    #[test]
    fn members_refuse_revoked_peers() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::create(dir.path().join("map.redb")).unwrap());
        let root = hyperstor_pki::new_root("5").unwrap();
        let ca = hyperstor_pki::new_intermediate(&root, "5").unwrap();
        let who = |role, id: &str| hyperstor_pki::Identity {
            cluster: "5".into(),
            role,
            id: id.into(),
        };
        let der = |p: &hyperstor_pki::Pem| {
            use rustls::pki_types::pem::PemObject;
            rustls::pki_types::CertificateDer::pem_slice_iter(p.cert.as_bytes())
                .next()
                .unwrap()
                .unwrap()
        };
        let m2 =
            hyperstor_pki::issue(&ca, &who(hyperstor_pki::Role::Meta, "2"), &[], &[], 30).unwrap();
        let d = der(&m2);
        check_peer(Some(std::slice::from_ref(&d)), "5", &db).unwrap();
        assert!(check_peer(Some(std::slice::from_ref(&d)), "6", &db).is_err());
        let node =
            hyperstor_pki::issue(&ca, &who(hyperstor_pki::Role::Node, "1"), &[], &[], 30).unwrap();
        assert!(check_peer(Some(&[der(&node)]), "5", &db).is_err());
        let serial = hyperstor_pki::serial_in(&m2.cert).unwrap();
        crate::certs::Certs::replicated(db.clone())
            .revoke(
                &serial,
                "test",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
            )
            .unwrap();
        let e = check_peer(Some(std::slice::from_ref(&d)), "5", &db).unwrap_err();
        assert!(e.contains("revoked"));
    }

    /// A call dropped before its answer arrives (Raft's timeout) leaves no
    /// connection behind holding that answer: the next call gets its own
    /// (I194).
    #[test]
    fn a_dropped_call_leaves_no_answer_behind() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::create(dir.path().join("map.redb")).unwrap());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // A member that echoes each request, the first after 200 ms.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = listener.accept().await.unwrap();
                    tokio::spawn(async move {
                        while let Ok(_kind) = s.read_u8().await {
                            let len = s.read_u32_le().await.unwrap();
                            let mut body = vec![0; len as usize];
                            s.read_exact(&mut body).await.unwrap();
                            if body == b"slow" {
                                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                            }
                            let mut frame = vec![1u8];
                            frame.extend_from_slice(&len.to_le_bytes());
                            frame.extend_from_slice(&body);
                            if s.write_all(&frame).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            });
            let tcp = Tcp {
                tls: None,
                conns: tokio::sync::Mutex::new(HashMap::new()),
                db,
                heard: Heard::default(),
            };
            assert_eq!(tcp.request(&addr, VOTE, b"a").await.unwrap(), b"a");
            let dropped = tokio::time::timeout(
                std::time::Duration::from_millis(50),
                tcp.request(&addr, VOTE, b"slow"),
            )
            .await;
            assert!(dropped.is_err());
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            for b in [&b"b"[..], b"c", b"d"] {
                assert_eq!(tcp.request(&addr, APPEND, b).await.unwrap(), b);
            }
        });
    }

    /// A member whose TLS handshake takes longer than Raft gives a call
    /// (the 50 ms heartbeat) is still reached: the handshake goes on after
    /// the call that started it is dropped, and a later call uses it
    /// (I279, issue #177).
    #[test]
    fn a_slow_handshake_outlives_the_call_that_started_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::create(dir.path().join("map.redb")).unwrap());
        let root = hyperstor_pki::new_root("5").unwrap();
        let ca = hyperstor_pki::new_intermediate(&root, "5").unwrap();
        let tls = |id: &str| {
            let who = hyperstor_pki::Identity {
                cluster: "5".into(),
                role: hyperstor_pki::Role::Meta,
                id: id.into(),
            };
            let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
            let m = hyperstor_pki::issue(&ca, &who, &[ip], &[], 30).unwrap();
            PeerTls {
                server: Arc::new(
                    hyperstor_pki::server_config(&m.cert, &m.key, &root.cert).unwrap(),
                ),
                client: Arc::new(
                    hyperstor_pki::client_config(&m.cert, &m.key, &root.cert).unwrap(),
                ),
                cluster: "5".into(),
            }
        };
        let (server, client) = (tls("2"), tls("1"));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // A member that starts each handshake 200 ms after accepting,
            // then echoes requests.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = accepted.clone();
            let acceptor = tokio_rustls::TlsAcceptor::from(server.server.clone());
            tokio::spawn(async move {
                loop {
                    let (tcp, _) = listener.accept().await.unwrap();
                    counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        let Ok(mut s) = acceptor.accept(tcp).await else {
                            return;
                        };
                        while let Ok(_kind) = s.read_u8().await {
                            let len = s.read_u32_le().await.unwrap();
                            let mut body = vec![0; len as usize];
                            s.read_exact(&mut body).await.unwrap();
                            let mut frame = vec![1u8];
                            frame.extend_from_slice(&len.to_le_bytes());
                            frame.extend_from_slice(&body);
                            if s.write_all(&frame).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            });
            let tcp = Tcp {
                tls: Some(client),
                conns: tokio::sync::Mutex::new(HashMap::new()),
                db,
                heard: Heard::default(),
            };
            // Calls given 50 ms each, as Raft gives them, one after another.
            let mut answered = None;
            for i in 0..40 {
                let call = tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    tcp.request(&addr, APPEND, b"a"),
                );
                if let Ok(r) = call.await {
                    answered = Some((i, r.unwrap()));
                    break;
                }
            }
            let (i, r) = answered.expect("no call answered in 2 s");
            assert_eq!(r, b"a");
            assert!(
                i >= 3,
                "answered by call {i}, before the handshake could end"
            );
            // One handshake, not one per call.
            assert_eq!(accepted.load(std::sync::atomic::Ordering::Relaxed), 1);
        });
    }

    /// D544: no back-off before the first failed election; then doubling,
    /// capped at 10 s, never below the base.
    #[test]
    fn elections_that_elect_no_one_back_off() {
        let base = std::time::Duration::from_millis(700);
        assert_eq!(election_wait(base, 0), base);
        assert_eq!(
            election_wait(base, 1),
            std::time::Duration::from_millis(1400)
        );
        assert_eq!(
            election_wait(base, 3),
            std::time::Duration::from_millis(5600)
        );
        assert_eq!(election_wait(base, 4), ELECTION_BACKOFF_MAX);
        assert_eq!(election_wait(base, u32::MAX), ELECTION_BACKOFF_MAX);
        let big = std::time::Duration::from_secs(20);
        assert_eq!(election_wait(big, 2), big, "never below the base");
    }
}
