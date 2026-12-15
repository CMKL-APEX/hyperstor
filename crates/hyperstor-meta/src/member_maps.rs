//! A member's extra map-service addresses (D457), in the replicated
//! store's `settings` table as rows `member-map/{primary}`: the addresses
//! it serves the map on besides its primary one (the one Raft records),
//! comma-separated. Each member writes its own row when it takes the lead.
//! Followers read the leader's to redirect a caller to the leader's
//! address on the caller's network. Rows of an existing table: a member
//! from before applies and ignores them.

use crate::store::{self, Db, Origin, Table};
use glidex_raftstore::store::{StoreError, definition};
use redb::ReadableTable as _;
use std::net::SocketAddr;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

const ROW: &str = "member-map/";

fn row(primary: SocketAddr) -> String {
    format!("{ROW}{primary}")
}

/// The extra addresses recorded for the member whose primary map address
/// is `primary`; none when it recorded none (a member from before).
pub fn get(db: &Db, primary: SocketAddr) -> Vec<SocketAddr> {
    let Ok(txn) = db.begin_read() else {
        return Vec::new();
    };
    let Ok(t) = txn.open_table(definition::<store::MapSchema>(Table::Settings)) else {
        return Vec::new();
    };
    let Ok(Some(v)) = t.get(row(primary).as_str()) else {
        return Vec::new();
    };
    std::str::from_utf8(v.value())
        .unwrap_or_default()
        .split(',')
        .filter_map(|a| a.parse().ok())
        .collect()
}

/// Records `more` as `primary`'s extra addresses (none removes the row),
/// unless already so. Only the leader.
pub fn set(db: &Db, primary: SocketAddr, more: &[SocketAddr]) -> Result<(), String> {
    if get(db, primary) == more {
        return Ok(());
    }
    let text = more
        .iter()
        .map(|a| a.to_string())
        .collect::<Vec<_>>()
        .join(",");
    db.write(Origin::Leader, |tx| -> Result<(), StoreError> {
        let mut t = tx
            .open_table(definition::<store::MapSchema>(Table::Settings))
            .map_err(StoreError::from)?;
        if more.is_empty() {
            t.remove(row(primary).as_str()).map_err(StoreError::from)?;
        } else {
            t.insert(row(primary).as_str(), text.as_bytes())
                .map_err(StoreError::from)?;
        }
        Ok(())
    })
    .map_err(|e| e.to_string())
}

/// How long a member that took the lead keeps trying to record its row.
pub const RECORD_FOR: Duration = Duration::from_secs(30);
/// The pause between those tries.
pub const RECORD_PAUSE: Duration = Duration::from_millis(100);

/// Runs `set` each time `rx` says this member took the lead, and again
/// every `pause` while it fails, for up to `for_` from the latest lead;
/// returns when `rx` closes. Just after `Leading::Me` the store can still
/// refuse the leader's write as not the leader's (#643), and nothing else
/// writes the row until the next term, so followers would redirect to the
/// leader's primary address all term. A failure is logged once, when it
/// gives up.
pub fn keep(
    rx: Receiver<()>,
    for_: Duration,
    pause: Duration,
    mut set: impl FnMut() -> Result<(), String>,
) {
    let mut open = true;
    while open && rx.recv().is_ok() {
        let mut since = Instant::now();
        loop {
            match set() {
                Ok(()) => break,
                Err(e) if since.elapsed() >= for_ => {
                    eprintln!("hyperstor-meta: map addresses not recorded: {e}");
                    break;
                }
                Err(_) if open => match rx.recv_timeout(pause) {
                    Ok(()) => since = Instant::now(),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => open = false,
                },
                Err(_) => std::thread::sleep(pause),
            }
        }
    }
}

/// Of the leader's addresses (`primary` first, then `more`), the one on
/// a network of `map` that also holds `local`, the address the caller
/// reached this member at; the primary when none is.
pub fn pick(
    map: &crate::ClusterMap,
    local: std::net::IpAddr,
    primary: SocketAddr,
    more: &[SocketAddr],
) -> SocketAddr {
    let nets: Vec<_> = map
        .networks
        .values()
        .filter(|n| n.contains(local))
        .collect();
    std::iter::once(&primary)
        .chain(more)
        .find(|a| nets.iter().any(|n| n.contains(a.ip())))
        .copied()
        .unwrap_or(primary)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #643: a new leader's first write can be refused as not the
    /// leader's; the row is written again until it takes, and given up on
    /// only after the time allowed.
    #[test]
    fn a_refused_record_is_tried_again() {
        let ms = Duration::from_millis;
        let (tx, rx) = std::sync::mpsc::channel();
        tx.send(()).unwrap();
        drop(tx);
        let mut tries = 0;
        keep(rx, Duration::from_secs(10), ms(1), || {
            tries += 1;
            if tries < 4 {
                Err("not the leader".into())
            } else {
                Ok(())
            }
        });
        assert_eq!(tries, 4, "tried until it took, then stopped");

        let (tx, rx) = std::sync::mpsc::channel();
        tx.send(()).unwrap();
        drop(tx);
        let (mut tries, t) = (0, Instant::now());
        keep(rx, ms(50), ms(5), || {
            tries += 1;
            Err("not the leader".into())
        });
        assert!(t.elapsed() >= ms(50), "for the time allowed");
        assert!(tries > 1, "{tries}");
    }

    #[test]
    fn rows_are_kept_and_removed() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::create(dir.path().join("map.redb")).unwrap();
        let p: SocketAddr = "10.0.0.11:8849".parse().unwrap();
        assert!(get(&db, p).is_empty());
        let more: Vec<SocketAddr> = vec!["10.1.0.11:8849".parse().unwrap()];
        set(&db, p, &more).unwrap();
        assert_eq!(get(&db, p), more);
        set(&db, p, &more).unwrap();
        set(&db, p, &[]).unwrap();
        assert!(get(&db, p).is_empty());
    }

    #[test]
    fn the_leaders_address_on_the_callers_network_is_picked() {
        let mut map = crate::ClusterMap::default();
        map.networks.insert(
            "fast".into(),
            crate::NetworkDef::parse("data", true, "subnet 10.1.0.0/24").unwrap(),
        );
        let p: SocketAddr = "10.0.0.11:8849".parse().unwrap();
        let more: Vec<SocketAddr> = vec!["10.1.0.11:8849".parse().unwrap()];
        let on = |ip: &str| pick(&map, ip.parse().unwrap(), p, &more);
        assert_eq!(on("10.1.0.12"), more[0], "reached on the segment");
        assert_eq!(on("10.0.0.12"), p, "on no network: the primary");
        assert_eq!(
            pick(&map, "10.1.0.12".parse().unwrap(), p, &[]),
            p,
            "none recorded"
        );
    }
}
