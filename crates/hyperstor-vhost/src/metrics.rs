//! The service's metrics for Prometheus (#809, D596): for each attached
//! volume, its guest's requests held now, for how long, and the I/O errors
//! the guest was answered. `GET /metrics` and `GET /health` on
//! `--metrics IP:PORT`, plain HTTP and read-only, as `hyperstord --admin`.
//!
//! Kept by volume, outside the reactors: a disk's move to another (D291)
//! keeps them, and a scrape never waits for a reactor.

use crate::errors;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// One kind of hold: writes refused for space (D183), or requests the
/// cluster can't serve (D354).
#[derive(Debug, Clone, Default)]
pub struct Hold {
    /// Requests held now.
    now: u32,
    /// Since the first of them was held.
    since: Option<Instant>,
    /// Holds begun: from none held to one.
    begun: u64,
    /// Time with at least one held, but for the hold under way.
    held: Duration,
}

impl Hold {
    /// A request is held from `at`.
    pub fn begin(&mut self, at: Instant) {
        if self.now == 0 {
            self.since = Some(at);
            self.begun += 1;
        }
        self.now += 1;
    }

    /// One held is let go at `at`.
    pub fn end(&mut self, at: Instant) {
        self.now = self.now.saturating_sub(1);
        if self.now == 0
            && let Some(s) = self.since.take()
        {
            self.held += at.saturating_duration_since(s);
        }
    }

    /// How long the hold under way has lasted; zero without one.
    fn lasted(&self, at: Instant) -> Duration {
        self.since
            .map_or(Duration::ZERO, |s| at.saturating_duration_since(s))
    }
}

/// A volume's holds, by kind.
#[derive(Debug, Clone, Default)]
pub struct Holds {
    pub space: Hold,
    pub outage: Hold,
}

type Kept = Mutex<BTreeMap<u128, Arc<Mutex<Holds>>>>;

/// Every attached volume's.
static HOLDS: LazyLock<Kept> = LazyLock::new(Default::default);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// `volume`'s holds, begun if it has none.
pub fn of(volume: u128) -> Arc<Mutex<Holds>> {
    lock(&HOLDS).entry(volume).or_default().clone()
}

/// Forgets `volume`'s, once it is detached.
pub fn forget(volume: u128) {
    lock(&HOLDS).remove(&volume);
}

/// Every attached volume's holds and errors.
fn all() -> Vec<(u128, Holds, errors::Errors)> {
    let kept: Vec<_> = lock(&HOLDS).iter().map(|(v, h)| (*v, h.clone())).collect();
    kept.into_iter()
        .map(|(v, h)| (v, lock(&h).clone(), lock(&errors::of(v)).clone()))
        .collect()
}

/// `volumes` in Prometheus's text format, as of `at`.
fn render(volumes: &[(u128, Holds, errors::Errors)], at: Instant) -> String {
    let mut out = String::new();
    let mut each = |name: &str, kind: &str, help: &str, value: &dyn Fn(&Hold) -> String| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for (v, h, _) in volumes {
            for (k, hold) in [("outage", &h.outage), ("space", &h.space)] {
                let _ = writeln!(
                    out,
                    "{name}{{volume=\"{v:032x}\",kind=\"{k}\"}} {}",
                    value(hold)
                );
            }
        }
    };
    each(
        "hyperstor_vhost_held_requests",
        "gauge",
        "Guest requests held now: the cluster can't serve them (outage), or a device is full (space).",
        &|h| h.now.to_string(),
    );
    each(
        "hyperstor_vhost_held_seconds",
        "gauge",
        "Seconds since the first of the requests held now was held; 0 without any.",
        &|h| format!("{:.3}", h.lasted(at).as_secs_f64()),
    );
    each(
        "hyperstor_vhost_holds_total",
        "counter",
        "Holds begun since the volume was attached: from no request held to one.",
        &|h| h.begun.to_string(),
    );
    each(
        "hyperstor_vhost_held_seconds_total",
        "counter",
        "Seconds with at least one request held since the volume was attached.",
        &|h| format!("{:.3}", (h.held + h.lasted(at)).as_secs_f64()),
    );
    let name = "hyperstor_vhost_io_errors_total";
    let _ = writeln!(
        out,
        "# HELP {name} I/O errors answered to the guest since the volume was attached.\n# TYPE {name} counter"
    );
    for (v, _, e) in volumes {
        for ((op, cause), n) in &e.by {
            let _ = writeln!(
                out,
                "{name}{{volume=\"{v:032x}\",op=\"{op}\",cause=\"{cause}\"}} {n}"
            );
        }
    }
    let name = "hyperstor_vhost_volumes";
    let _ = writeln!(
        out,
        "# HELP {name} Volumes attached here.\n# TYPE {name} gauge\n{name} {}",
        volumes.len()
    );
    out
}

/// How often listening is tried again while it fails.
const RETRY: Duration = Duration::from_secs(10);

/// Serves the metrics on `addr` from a thread of its own, one connection
/// at a time. An address that can't be listened on is logged and tried
/// again: VMs' disks don't wait for their metrics.
pub fn serve(addr: SocketAddr) {
    let run = move || {
        let mut failing = false;
        let listener = loop {
            match TcpListener::bind(addr) {
                Ok(l) => break l,
                Err(e) if !failing => {
                    failing = true;
                    eprintln!(
                        "hyperstor-vhost: metrics: {addr}: {e}; tried again every {} s",
                        RETRY.as_secs()
                    );
                }
                Err(_) => {}
            }
            std::thread::sleep(RETRY);
        };
        eprintln!("hyperstor-vhost: metrics on http://{addr}/metrics");
        for conn in listener.incoming() {
            let Ok(mut s) = conn else { continue };
            let limit = Some(Duration::from_secs(5));
            let _ = (s.set_read_timeout(limit), s.set_write_timeout(limit));
            let mut line = String::new();
            // A request line, however long the sender's is.
            if BufReader::new((&s).take(4096))
                .read_line(&mut line)
                .is_err()
            {
                continue;
            }
            let (status, body) = match line.split_whitespace().nth(1) {
                Some("/metrics") => ("200 OK", render(&all(), Instant::now())),
                Some("/health") => ("200 OK", "ok\n".to_string()),
                _ => ("404 Not Found", "not found\n".to_string()),
            };
            let _ = write!(
                s,
                "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    };
    let made = std::thread::Builder::new()
        .name("hs-vhost-metrics".into())
        .spawn(run);
    if let Err(e) = made {
        eprintln!("hyperstor-vhost: metrics: no thread: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A hold lasts from the first request held to the last let go, and
    /// one that began and ended between two scrapes still counts.
    #[test]
    fn holds_are_timed_and_counted() {
        let t = Instant::now();
        let s = Duration::from_secs;
        let mut h = Holds::default();
        h.outage.begin(t);
        h.outage.begin(t + s(3));
        h.outage.end(t + s(5));
        assert_eq!(h.outage.lasted(t + s(10)), s(10), "one is still held");
        h.outage.end(t + s(12));
        assert_eq!(h.outage.lasted(t + s(20)), Duration::ZERO);
        h.outage.begin(t + s(30));
        let mut e = errors::Errors::default();
        let f = errors::Failed::guest_memory();
        e.note(t, 1, "read", (0, 512), &f);
        let text = render(&[(0xab, h, e)], t + s(34));
        let v = format!("volume=\"{:032x}\"", 0xab);
        for line in [
            format!("hyperstor_vhost_held_requests{{{v},kind=\"outage\"}} 1"),
            format!("hyperstor_vhost_held_requests{{{v},kind=\"space\"}} 0"),
            format!("hyperstor_vhost_held_seconds{{{v},kind=\"outage\"}} 4.000"),
            format!("hyperstor_vhost_holds_total{{{v},kind=\"outage\"}} 2"),
            format!("hyperstor_vhost_held_seconds_total{{{v},kind=\"outage\"}} 16.000"),
            format!("hyperstor_vhost_io_errors_total{{{v},op=\"read\",cause=\"guest_memory\"}} 1"),
            "hyperstor_vhost_volumes 1".to_string(),
        ] {
            assert!(text.lines().any(|l| l == line), "{line}:\n{text}");
        }
    }
}
