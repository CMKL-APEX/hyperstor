//! The I/O errors answered to guests (#805): each is logged, up to a rate
//! per volume, and counted for `ctl list`, so a report of I/O errors in a
//! VM can be settled from the host.

use hyperstor_client::ClientError;
use hyperstor_proto::Code;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

/// Lines logged per volume in each [`LOG_WINDOW`]; the rest are counted.
const LOG_MAX: u32 = 10;
const LOG_WINDOW: Duration = Duration::from_secs(60);

/// Why a guest's request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failed {
    /// A short name of the cause, to count by.
    pub cause: &'static str,
    /// The error itself.
    pub text: String,
}

impl Failed {
    pub fn new(cause: &'static str, text: impl Into<String>) -> Failed {
        Failed {
            cause,
            text: text.into(),
        }
    }

    /// The guest's buffers couldn't be read or written.
    pub fn guest_memory() -> Failed {
        Failed::new("guest_memory", "the guest's buffers can't be reached")
    }
}

impl From<&ClientError> for Failed {
    fn from(e: &ClientError) -> Failed {
        let cause = match e {
            ClientError::Checksum => "checksum",
            ClientError::LeaseLost(_) => "lease_lost",
            ClientError::Server { code, .. } => match code {
                Code::Checksum => "checksum",
                Code::NoSpace => "space",
                Code::Io => "io",
                Code::Fenced => "fenced",
                Code::Blocklisted => "blocklisted",
                Code::Denied => "denied",
                Code::Invalid => "invalid",
                _ if e.is_outage() => "outage",
                _ => "other",
            },
            _ if e.is_outage() => "outage",
            _ => "other",
        };
        Failed::new(cause, e.to_string())
    }
}

/// A volume's I/O errors answered to its guest since it was attached here.
#[derive(Debug, Clone, Default)]
pub struct Errors {
    /// How many, by operation and cause.
    pub by: BTreeMap<(&'static str, &'static str), u64>,
    /// When the last one was (Unix seconds), and what it was.
    pub last: Option<(u64, String)>,
    /// When the log's window began, the lines logged in it, and the errors
    /// not logged since the last line.
    window: Option<Instant>,
    logged: u32,
    left_out: u64,
}

impl Errors {
    pub fn total(&self) -> u64 {
        self.by.values().sum()
    }

    /// Counts a failed `op` of `len` bytes at `off`; the line to log for
    /// it, unless this window has had its share.
    pub fn note(
        &mut self,
        now: Instant,
        unix: u64,
        op: &'static str,
        (off, len): (u64, u64),
        f: &Failed,
    ) -> Option<String> {
        *self.by.entry((op, f.cause)).or_default() += 1;
        let what = format!("{op} of {len} bytes at {off}: {}", f.text);
        self.last = Some((unix, what.clone()));
        if self
            .window
            .is_none_or(|w| now.saturating_duration_since(w) >= LOG_WINDOW)
        {
            self.window = Some(now);
            self.logged = 0;
        }
        if self.logged == LOG_MAX {
            self.left_out += 1;
            return None;
        }
        self.logged += 1;
        Some(match std::mem::take(&mut self.left_out) {
            0 => what,
            n => format!("{what} ({n} more not logged before it)"),
        })
    }
}

type Kept = Mutex<HashMap<u128, Arc<Mutex<Errors>>>>;

/// Every attached volume's, whichever reactor serves it: a disk's move to
/// another (D291) keeps them, and `ctl list` reads them without it.
static ERRORS: LazyLock<Kept> = LazyLock::new(Default::default);

/// `volume`'s errors, begun if it has none.
pub fn of(volume: u128) -> Arc<Mutex<Errors>> {
    ERRORS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(volume)
        .or_default()
        .clone()
}

/// Forgets `volume`'s, once it is detached.
pub fn forget(volume: u128) {
    ERRORS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&volume);
}

/// Counts a failed request of `volume`'s guest, and logs it.
pub fn note(volume: u128, errors: &Mutex<Errors>, op: &'static str, at: (u64, u64), f: &Failed) {
    let unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let line =
        errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .note(Instant::now(), unix, op, at, f);
    if let Some(l) = line {
        eprintln!("hyperstor-vhost: volume {volume:032x}: an I/O error to the guest: {l}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_error_is_counted_and_the_log_is_limited() {
        let mut e = Errors::default();
        let t = Instant::now();
        let f = Failed::from(&ClientError::Checksum);
        let first = e.note(t, 100, "read", (4096, 512), &f).unwrap();
        assert_eq!(first, "read of 512 bytes at 4096: data checksum mismatch");
        let logged = (1..25)
            .filter(|i| e.note(t, 100 + i, "read", (0, 512), &f).is_some())
            .count();
        assert_eq!(logged as u32 + 1, LOG_MAX);
        assert_eq!(e.total(), 25, "counted all the same");
        assert_eq!(e.last.as_ref().unwrap().0, 124);
        // The next window says how many it left out, once.
        let next = t + LOG_WINDOW;
        let lost = Failed::from(&ClientError::LeaseLost(7));
        let l = e.note(next, 200, "write", (0, 4096), &lost).unwrap();
        assert!(l.ends_with("(15 more not logged before it)"), "{l}");
        let l = e.note(next, 201, "write", (0, 4096), &lost).unwrap();
        assert!(!l.contains("not logged"), "{l}");
        assert_eq!(e.by[&("read", "checksum")], 25);
        assert_eq!(e.by[&("write", "lease_lost")], 2);
    }

    #[test]
    fn causes_name_what_failed() {
        let server = |code| {
            Failed::from(&ClientError::Server {
                code,
                detail: "x".into(),
            })
            .cause
        };
        assert_eq!(server(Code::Io), "io");
        assert_eq!(server(Code::Fenced), "fenced");
        assert_eq!(server(Code::Denied), "denied");
        assert_eq!(server(Code::Invalid), "invalid");
        assert_eq!(server(Code::NoSpace), "space");
        assert_eq!(server(Code::Unavailable), "outage");
        assert_eq!(Failed::from(&ClientError::NoPrimary(1, 2)).cause, "outage");
        assert_eq!(Failed::from(&ClientError::NoPool(1)).cause, "other");
    }
}
