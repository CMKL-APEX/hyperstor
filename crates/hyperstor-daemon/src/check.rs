//! `hyperstord check-copies` (#827): reads every copy of a pool's volume
//! chunks and says which can't be read whole.
//!
//! A copy can refer to deduplicated content a sweep has freed, and nothing
//! else finds it: deep scrub ignores such a read's error, and digests are
//! taken from the index. It only reads. Each copy is asked for with
//! [`Msg::FetchPart`], as a primary fetches one, which answers a copy it
//! can't read with an error; [`Msg::ReadCopy`] must not be used for this,
//! as a member takes missing content there for a failed device (#827).
//!
//! It asks no node from before protocol 34: one can exit when asked for a
//! copy with references while it commits (I684), as one did on the pilot.

use hyperstor_client::{Client, ClientError, NS_VOL};
use hyperstor_proto::{Code, Msg, REFERRING_VERSION, Target, WireKey, decode_digests};
use hyperstor_reactor::time::sleep;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// What to check, and how gently.
#[derive(Debug, Clone)]
pub struct Config {
    pub pool: u32,
    /// The first PG, and how many; to the last without a count.
    pub from_pg: u32,
    pub pgs: Option<u32>,
    /// MiB a second read at most, all devices together.
    pub rate_mib: u32,
    /// A read that takes longer finds its device busy: the check then
    /// waits [`BUSY_WAIT`] times as long before the next.
    pub busy: Duration,
    /// Every copy, or only those that aren't their PG's primary.
    pub primaries: bool,
}

/// After a slow read, the wait as a multiple of what it took.
const BUSY_WAIT: u32 = 10;
/// Before a copy that couldn't be read is asked for again: a write to it
/// meanwhile can fail one look.
const SECOND_LOOK: Duration = Duration::from_secs(2);
/// Times a request refused for an older map is made again.
const TRIES: u32 = 5;
/// How long one copy's read, and one PG's list, may take.
const READ_WITHIN: Duration = Duration::from_secs(60);
const LIST_WITHIN: Duration = Duration::from_secs(300);

/// A copy that couldn't be read whole, twice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bad {
    pub pg: u32,
    pub device: u32,
    pub primary: bool,
    pub name: Vec<u8>,
    pub version: u64,
    /// Devices whose copy of it was read whole.
    pub good: Vec<u32>,
    pub why: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Report {
    /// PGs checked whole.
    pub pgs: u32,
    pub copies: u64,
    pub bytes: u64,
    pub bad: Vec<Bad>,
    /// Waits for a busy device.
    pub backed_off: u64,
}

/// How one copy's read went.
enum Look {
    Whole(u64),
    Gone,
    Unreadable(String),
}

/// Why the check stopped before its end.
#[derive(Debug, PartialEq, Eq)]
pub struct Stopped {
    /// The PG to go on from.
    pub pg: u32,
    pub why: String,
}

struct Check<'a> {
    client: &'a Rc<Client>,
    cfg: &'a Config,
    /// When the next read may start.
    next: Instant,
    report: Report,
}

/// Checks the copies `cfg` names, telling `say` of each PG done and each
/// copy that can't be read. It stops rather than go on over a pool that
/// isn't whole: a device that is down leaves fewer copies to serve I/O,
/// which the check would only slow.
pub async fn run(
    client: &Rc<Client>,
    cfg: &Config,
    mut say: impl FnMut(&str),
) -> (Report, Result<(), Stopped>) {
    let mut c = Check {
        client,
        cfg,
        next: Instant::now(),
        report: Report::default(),
    };
    let mut pg = cfg.from_pg;
    let ended = loop {
        if let Err(e) = client.refresh_map().await {
            break Err(format!("no map: {e}"));
        }
        let Some(pool) = client.map().pools.get(&cfg.pool).cloned() else {
            break Err(format!("no pool {}", cfg.pool));
        };
        if pool.kind != hyperstor_meta::PoolKind::Replicated {
            break Err("only replicated pools are checked".into());
        }
        let end = cfg
            .pgs
            .map_or(pool.pg_count, |n| cfg.from_pg.saturating_add(n))
            .min(pool.pg_count);
        if pg >= end {
            break Ok(());
        }
        if let Err(e) = c.pg(pg, &mut say).await {
            break Err(e);
        }
        c.report.pgs += 1;
        let r = &c.report;
        say(&format!(
            "PG {}.{pg} checked ({} of {}): {} copies, {} MiB, {} unreadable so far",
            cfg.pool,
            pg - cfg.from_pg + 1,
            end - cfg.from_pg,
            r.copies,
            r.bytes >> 20,
            r.bad.len()
        ));
        pg += 1;
    };
    (c.report, ended.map_err(|why| Stopped { pg, why }))
}

impl Check<'_> {
    /// The PG's acting devices, primary first, if the pool is whole.
    fn whole(&self, pg: u32) -> Result<(Target, Vec<u32>), String> {
        let map = self.client.map();
        let pool = &map.pools[&self.cfg.pool];
        for ((p, n), i) in map
            .pgs
            .range((self.cfg.pool, 0)..=(self.cfg.pool, u32::MAX))
        {
            if i.acting_count() < usize::from(pool.size) || i.backfilling().next().is_some() {
                return Err(format!("PG {p}.{n} has copies missing or being filled"));
            }
        }
        let i = map
            .pg(self.cfg.pool, pg)
            .ok_or_else(|| format!("the map has no PG {}.{pg}", self.cfg.pool))?;
        Ok((
            Target {
                pool: self.cfg.pool,
                pg,
                map_epoch: map.epoch,
                pg_epoch: i.epoch,
                lease: 0,
            },
            i.acting.clone(),
        ))
    }

    async fn pg(&mut self, pg: u32, say: &mut impl FnMut(&str)) -> Result<(), String> {
        let (_, acting) = self.whole(pg)?;
        for (n, device) in acting.iter().copied().enumerate() {
            if n == 0 && !self.cfg.primaries {
                continue;
            }
            let (m, p) = self
                .ask(pg, device, LIST_WITHIN, |to| Msg::Digests {
                    to,
                    deep: false,
                })
                .await?;
            let Msg::DigestsOk = m else {
                return Err(format!("device {device} didn't list PG {pg}: {m:?}"));
            };
            let keys = decode_digests(&p).map_err(|e| e.to_string())?;
            for (key, _) in keys {
                // Only volume chunks are deduplicated (34-dedup.md §37.10.3).
                if key.ns != NS_VOL {
                    continue;
                }
                self.copy(pg, device, n == 0, key, &acting, say).await?;
            }
        }
        Ok(())
    }

    /// Checks one copy, twice if it can't be read, then the others.
    async fn copy(
        &mut self,
        pg: u32,
        device: u32,
        primary: bool,
        key: WireKey,
        acting: &[u32],
        say: &mut impl FnMut(&str),
    ) -> Result<(), String> {
        let mut look = self.look(pg, device, &key).await?;
        if matches!(look, Look::Unreadable(_)) {
            sleep(SECOND_LOOK).await;
            look = self.look(pg, device, &key).await?;
        }
        let why = match look {
            Look::Gone => return Ok(()),
            Look::Whole(bytes) => {
                self.report.copies += 1;
                self.report.bytes += bytes;
                return Ok(());
            }
            Look::Unreadable(why) => why,
        };
        self.report.copies += 1;
        let mut good = Vec::new();
        for d in acting.iter().copied().filter(|d| *d != device) {
            if let Look::Whole(_) = self.look(pg, d, &key).await? {
                good.push(d);
            }
        }
        say(&format!(
            "PG {}.{pg}: device {device}'s copy{} of object {} version {} can't be read whole ({why}); read whole from {good:?}",
            self.cfg.pool,
            if primary { " (the primary's)" } else { "" },
            key.name
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            key.version,
        ));
        self.report.bad.push(Bad {
            pg,
            device,
            primary,
            name: key.name,
            version: key.version,
            good,
            why,
        });
        Ok(())
    }

    /// Reads one copy, paced, its CRCs checked by the device's node.
    async fn look(&mut self, pg: u32, device: u32, key: &WireKey) -> Result<Look, String> {
        sleep(self.next.saturating_duration_since(Instant::now())).await;
        let began = Instant::now();
        let (m, p) = self
            .ask(pg, device, READ_WITHIN, |to| Msg::FetchPart {
                to,
                key: key.clone(),
                first: true,
                kv_from: Vec::new(),
            })
            .await?;
        let took = began.elapsed();
        let bytes = p.len() as u64;
        let pace =
            Duration::from_micros(bytes * 1_000_000 / (u64::from(self.cfg.rate_mib.max(1)) << 20));
        self.next = began + pace;
        if took > self.cfg.busy {
            self.report.backed_off += 1;
            self.next = self.next.max(Instant::now() + took * BUSY_WAIT);
        }
        match m {
            Msg::FetchPartOk { found: true, .. } => Ok(Look::Whole(bytes)),
            Msg::FetchPartOk { found: false, .. } => Ok(Look::Gone),
            Msg::Error {
                code: Code::Checksum,
                detail,
                ..
            } => Ok(Look::Unreadable(detail)),
            m => Err(format!("device {device} answered {m:?}")),
        }
    }

    /// Asks `device` of PG `pg`, again with a new map if it has one.
    /// Before each request the pool must be whole.
    async fn ask(
        &self,
        pg: u32,
        device: u32,
        within: Duration,
        make: impl Fn(Target) -> Msg,
    ) -> Result<(Msg, Vec<u8>), String> {
        let mut last = String::new();
        for n in 0..TRIES {
            if n > 0 {
                sleep(Duration::from_secs(1)).await;
                let _ = self.client.refresh_map().await;
            }
            let (to, acting) = self.whole(pg)?;
            if !acting.contains(&device) {
                return Err(format!("device {device} no longer has PG {pg}"));
            }
            let map = self.client.map();
            let addr = map
                .device_addr(device)
                .ok_or_else(|| format!("device {device} has no address"))?;
            let asked = async {
                let c = self.client.conn(addr).await?;
                if c.version() < REFERRING_VERSION {
                    return Err(ClientError::OldPeer {
                        addr,
                        has: c.version(),
                        needs: REFERRING_VERSION,
                    });
                }
                Ok::<_, ClientError>(c.call_within(&make(to), &[], within).await?)
            };
            match asked.await {
                Ok((
                    Msg::Error {
                        code: Code::Checksum,
                        detail,
                        map_epoch,
                    },
                    p,
                )) => {
                    return Ok((
                        Msg::Error {
                            code: Code::Checksum,
                            detail,
                            map_epoch,
                        },
                        p.to_vec(),
                    ));
                }
                Ok((Msg::Error { code, detail, .. }, _)) => last = format!("{code:?}: {detail}"),
                Ok((m, p)) => return Ok((m, p.to_vec())),
                Err(e @ ClientError::OldPeer { .. }) => {
                    return Err(format!("device {device}: {e}"));
                }
                Err(e) => last = e.to_string(),
            }
        }
        Err(format!("device {device}: {last}"))
    }
}
