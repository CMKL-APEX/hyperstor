//! Settings the map service keeps for the cluster, in the replicated store
//! (`Table::Settings`): each pool's trash (04-decisions.md D54, D115) and how
//! long the audit log is kept (D113). Rows `scrub/…` are scrub's records
//! (`scrubs.rs`). Not in the map: only the map service needs them. Writes go
//! through the leader; reads come from the member's applied copy.

use crate::store::{self, Db, Origin, Table};
use crate::tokens::TokenError as Error;
use glidex_raftstore::store::{StoreError, definition};
use redb::ReadableTable as _;
use std::collections::BTreeMap;
use std::sync::Arc;

/// How long a deleted volume or snapshot stays in the trash, by default
/// (D54).
pub const DEFAULT_GRACE_SECS: u64 = 24 * 3600;

/// What a full pool does with its trash (D115; acts with D27).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnFull {
    /// Keep it: never lose data an operator may still want.
    #[default]
    Keep,
    /// Purge the oldest first, so writes keep flowing.
    Purge,
}

impl OnFull {
    pub fn as_str(self) -> &'static str {
        match self {
            OnFull::Keep => "keep",
            OnFull::Purge => "purge",
        }
    }

    pub fn parse(s: &str) -> Option<OnFull> {
        match s {
            "keep" => Some(OnFull::Keep),
            "purge" => Some(OnFull::Purge),
            _ => None,
        }
    }
}

/// A pool's trash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trash {
    /// Seconds before a trashed item is purged; 0: at once.
    pub grace_secs: u64,
    pub on_full: OnFull,
}

impl Default for Trash {
    fn default() -> Self {
        Trash {
            grace_secs: DEFAULT_GRACE_SECS,
            on_full: OnFull::Keep,
        }
    }
}

/// How long the audit log is kept by default, in days (D113).
pub const DEFAULT_AUDIT_DAYS: u32 = 365;

pub struct Settings(Arc<Db>);

/// The prefix of holds' keys in the settings table (D513).
const HOLDS: &str = "kv/holds/";

fn key(pool: u32) -> String {
    format!("pool/{pool}/trash")
}

impl Settings {
    pub fn new(db: Arc<Db>) -> Settings {
        Settings(db)
    }

    /// Pool `pool`'s trash settings (the defaults if never set).
    pub fn trash(&self, pool: u32) -> Result<Trash, Error> {
        let txn = self
            .0
            .begin_read()
            .map_err(|e| Error::Store(e.to_string()))?;
        let Ok(t) = txn.open_table(definition::<store::MapSchema>(Table::Settings)) else {
            return Ok(Trash::default());
        };
        let Some(v) = t
            .get(key(pool).as_str())
            .map_err(|e| Error::Store(e.to_string()))?
        else {
            return Ok(Trash::default());
        };
        // `<grace secs> <keep|purge>`.
        let text = String::from_utf8_lossy(v.value()).into_owned();
        let mut w = text.split_whitespace();
        let grace_secs = w.next().and_then(|g| g.parse().ok());
        let on_full = w.next().and_then(OnFull::parse);
        match (grace_secs, on_full) {
            (Some(grace_secs), Some(on_full)) => Ok(Trash {
                grace_secs,
                on_full,
            }),
            _ => Err(Error::Store(format!("{}: not trash settings", key(pool)))),
        }
    }

    /// Days the audit log is kept; 0: forever.
    pub fn audit_days(&self) -> Result<u32, Error> {
        Ok(self
            .get("audit/days")?
            .and_then(|v| String::from_utf8_lossy(&v).trim().parse().ok())
            .unwrap_or(DEFAULT_AUDIT_DAYS))
    }

    /// Sets the days the audit log is kept. Only the leader.
    pub fn set_audit_days(&self, days: u32) -> Result<(), Error> {
        self.put("audit/days", days.to_string().as_bytes())
    }

    /// The client instance the last leader to fence ran operations as
    /// (D125), if any did.
    pub fn ops_instance(&self) -> Result<Option<u64>, Error> {
        Ok(self
            .get("operations/instance")?
            .and_then(|v| String::from_utf8_lossy(&v).trim().parse().ok()))
    }

    /// Records the instance this leader runs operations as. Only the leader.
    pub fn set_ops_instance(&self, instance: u64) -> Result<(), Error> {
        self.put("operations/instance", instance.to_string().as_bytes())
    }

    /// The cluster API of the member serving the map at `map`, as it
    /// recorded when it last began to lead.
    pub fn member_api(&self, map: &str) -> Result<Option<String>, Error> {
        Ok(self
            .get(&format!("members/api/{map}"))?
            .map(|v| String::from_utf8_lossy(&v).into_owned()))
    }

    /// Records this leader's cluster API, by its map address. Only the
    /// leader.
    pub fn set_member_api(&self, map: &str, api: &str) -> Result<(), Error> {
        self.put(&format!("members/api/{map}"), api.as_bytes())
    }

    /// The highest transaction timestamp any leader reserved (D428), 0 if
    /// none did.
    pub fn timestamps_reserved(&self) -> Result<u64, Error> {
        Ok(self
            .get("timestamps/reserved")?
            .and_then(|v| String::from_utf8_lossy(&v).trim().parse().ok())
            .unwrap_or(0))
    }

    /// Records a leader's reservation. Only the leader.
    pub fn set_timestamps_reserved(&self, through: u64) -> Result<(), Error> {
        self.put("timestamps/reserved", through.to_string().as_bytes())
    }

    /// A new leader's write before it reads the last reservation: it
    /// commits after every entry of the terms before, so this member's
    /// copy then has them. Only the leader.
    pub fn timestamps_barrier(&self) -> Result<(), Error> {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        self.put("timestamps/barrier", n.to_string().as_bytes())
    }

    /// The safe point of key–value transactions (D430, D512): 0 until a
    /// leader first sets it.
    pub fn kv_safe_point(&self) -> Result<u64, Error> {
        Ok(self
            .get("kv/safe_point")?
            .and_then(|v| String::from_utf8_lossy(&v).trim().parse().ok())
            .unwrap_or(0))
    }

    /// Records the safe point. Only the leader, after a barrier.
    pub fn set_kv_safe_point(&self, ts: u64) -> Result<(), Error> {
        self.put("kv/safe_point", ts.to_string().as_bytes())
    }

    /// Holds on timestamps, by name (D513): the safe point never passes
    /// the oldest.
    pub fn kv_holds(&self) -> Result<BTreeMap<String, u64>, Error> {
        let txn = self
            .0
            .begin_read()
            .map_err(|e| Error::Store(e.to_string()))?;
        let Ok(t) = txn.open_table(definition::<store::MapSchema>(Table::Settings)) else {
            return Ok(BTreeMap::new());
        };
        let mut out = BTreeMap::new();
        for r in t.range(HOLDS..).map_err(|e| Error::Store(e.to_string()))? {
            let (k, v) = r.map_err(|e| Error::Store(e.to_string()))?;
            let Some(name) = k.value().strip_prefix(HOLDS) else {
                break;
            };
            if let Ok(ts) = String::from_utf8_lossy(v.value()).trim().parse() {
                out.insert(name.to_string(), ts);
            }
        }
        Ok(out)
    }

    /// Sets hold `name` at `ts`. Only the leader.
    pub fn set_kv_hold(&self, name: &str, ts: u64) -> Result<(), Error> {
        self.put(&format!("{HOLDS}{name}"), ts.to_string().as_bytes())
    }

    /// Releases hold `name`; whether there was one. Only the leader.
    pub fn release_kv_hold(&self, name: &str) -> Result<bool, Error> {
        let k = format!("{HOLDS}{name}");
        self.0.write(Origin::Leader, |tx| -> Result<bool, Error> {
            let mut tb = tx
                .open_table(definition::<store::MapSchema>(Table::Settings))
                .map_err(StoreError::from)?;
            let had = tb.remove(k.as_str()).map_err(StoreError::from)?.is_some();
            Ok(had)
        })
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let txn = self
            .0
            .begin_read()
            .map_err(|e| Error::Store(e.to_string()))?;
        let Ok(t) = txn.open_table(definition::<store::MapSchema>(Table::Settings)) else {
            return Ok(None);
        };
        Ok(t.get(key)
            .map_err(|e| Error::Store(e.to_string()))?
            .map(|v| v.value().to_vec()))
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), Error> {
        self.0.write(Origin::Leader, |tx| -> Result<(), Error> {
            let mut tb = tx
                .open_table(definition::<store::MapSchema>(Table::Settings))
                .map_err(StoreError::from)?;
            tb.insert(key, value).map_err(StoreError::from)?;
            Ok(())
        })
    }

    /// Sets pool `pool`'s trash. Only the leader.
    pub fn set_trash(&self, pool: u32, t: Trash) -> Result<(), Error> {
        let value = format!("{} {}", t.grace_secs, t.on_full.as_str());
        self.0.write(Origin::Leader, |tx| -> Result<(), Error> {
            let mut tb = tx
                .open_table(definition::<store::MapSchema>(Table::Settings))
                .map_err(StoreError::from)?;
            tb.insert(key(pool).as_str(), value.as_bytes())
                .map_err(StoreError::from)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_until_set_then_what_was_set() {
        let dir = tempfile::tempdir().unwrap();
        let s = Settings::new(Arc::new(Db::create(dir.path().join("map.redb")).unwrap()));
        assert_eq!(s.trash(1).unwrap(), Trash::default());
        assert_eq!(Trash::default().grace_secs, 86400);
        let t = Trash {
            grace_secs: 0,
            on_full: OnFull::Purge,
        };
        s.set_trash(1, t).unwrap();
        assert_eq!(s.trash(1).unwrap(), t);
        assert_eq!(s.trash(2).unwrap(), Trash::default(), "per pool");
        assert_eq!(OnFull::parse("keep"), Some(OnFull::Keep));
        assert_eq!(s.audit_days().unwrap(), 365);
        s.set_audit_days(30).unwrap();
        assert_eq!(s.audit_days().unwrap(), 30);
        assert_eq!(OnFull::parse("drop"), None);
        assert_eq!(s.ops_instance().unwrap(), None);
        s.set_ops_instance(u64::MAX).unwrap();
        assert_eq!(s.ops_instance().unwrap(), Some(u64::MAX));
        assert_eq!(s.timestamps_reserved().unwrap(), 0);
        s.timestamps_barrier().unwrap();
        s.set_timestamps_reserved(1 << 52).unwrap();
        assert_eq!(s.timestamps_reserved().unwrap(), 1 << 52);
        // The safe point and holds (D512, D513).
        assert_eq!(s.kv_safe_point().unwrap(), 0);
        s.set_kv_safe_point(1 << 51).unwrap();
        assert_eq!(s.kv_safe_point().unwrap(), 1 << 51);
        assert!(s.kv_holds().unwrap().is_empty());
        s.set_kv_hold("snap-a", 100).unwrap();
        s.set_kv_hold("snap-b", 50).unwrap();
        s.set_member_api("kv/holdz", "not a hold").unwrap();
        assert_eq!(
            s.kv_holds().unwrap().into_iter().collect::<Vec<_>>(),
            [("snap-a".to_string(), 100), ("snap-b".to_string(), 50)]
        );
        assert!(s.release_kv_hold("snap-a").unwrap());
        assert!(!s.release_kv_hold("snap-a").unwrap());
        assert_eq!(s.kv_holds().unwrap().len(), 1);
        assert_eq!(s.member_api("10.0.0.1:8849").unwrap(), None);
        s.set_member_api("10.0.0.1:8849", "10.0.0.1:8850").unwrap();
        assert_eq!(
            s.member_api("10.0.0.1:8849").unwrap().as_deref(),
            Some("10.0.0.1:8850")
        );
    }
}
