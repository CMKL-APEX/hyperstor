//! Holding requests through an outage (#701), as `hyperstor-vhost` does
//! (D354): a read, write or zeroing the cluster can't serve now is tried
//! again every second, for up to `--hold-outage` from its first such
//! failure, and only then answered `EIO`. Errors that aren't an outage
//! (a lost lease, a fence, a bad checksum, a full cluster) answer at once.

use hyperstor_client::ClientError;
use hyperstor_reactor::time::sleep;
use std::cell::Cell;
use std::future::Future;
use std::time::{Duration, Instant};

/// The default `--hold-outage`, in seconds: shorter than
/// `hyperstor-vhost`'s hour, since a process waiting on a host block
/// device sleeps uninterruptibly meanwhile.
pub const DEFAULT_HOLD_OUTAGE: u64 = 300;
/// The largest `--hold-outage`, a day, as `hyperstor-vhost`'s.
pub const MAX_HOLD_OUTAGE: u64 = 86_400;

/// A device's hold: how long, and how many requests it holds now, so the
/// first held and the last let go are logged, not each one.
pub struct Hold {
    limit: Duration,
    volume: u128,
    held: Cell<u32>,
}

/// One request held; let go when dropped, also when its task is.
struct Holding<'a>(&'a Hold);

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        let h = self.0;
        h.held.set(h.held.get() - 1);
        if h.held.get() == 0 {
            eprintln!(
                "hyperstor-ublk: volume {:032x}: no request held for an outage now",
                h.volume
            );
        }
    }
}

impl Hold {
    pub fn new(volume: u128, limit: Duration) -> Hold {
        Hold {
            limit,
            volume,
            held: Cell::new(0),
        }
    }

    /// Requests held now.
    pub fn held(&self) -> u32 {
        self.held.get()
    }

    fn take(&self, e: &ClientError) -> Holding<'_> {
        if self.held.get() == 0 {
            eprintln!(
                "hyperstor-ublk: volume {:032x}: the cluster can't serve a request now; \
                 holding requests up to {} s ({e})",
                self.volume,
                self.limit.as_secs()
            );
        }
        self.held.set(self.held.get() + 1);
        Holding(self)
    }

    /// Does `attempt`, again every second while it fails with an outage,
    /// up to the limit from the first such failure; then, or on any other
    /// error, answers that error.
    pub async fn run<T, F, Fut>(&self, what: &str, mut attempt: F) -> Result<T, ClientError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, ClientError>>,
    {
        let mut since: Option<Instant> = None;
        let mut holding: Option<Holding> = None;
        loop {
            let e = match attempt().await {
                Ok(t) => return Ok(t),
                Err(e) => e,
            };
            if !e.is_outage() {
                if holding.is_some() {
                    eprintln!(
                        "hyperstor-ublk: volume {:032x}: a held {what} failed otherwise: {e}",
                        self.volume
                    );
                }
                return Err(e);
            }
            let since = *since.get_or_insert_with(Instant::now);
            let left = (since + self.limit).saturating_duration_since(Instant::now());
            if left.is_zero() {
                if !self.limit.is_zero() {
                    eprintln!(
                        "hyperstor-ublk: volume {:032x}: a {what} held {} s failed: \
                         an I/O error ({e})",
                        self.volume,
                        self.limit.as_secs()
                    );
                }
                return Err(e);
            }
            if holding.is_none() {
                holding = Some(self.take(&e));
            }
            sleep(left.min(Duration::from_secs(1))).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperstor_proto::Code;
    use std::rc::Rc;

    fn outage() -> ClientError {
        ClientError::NoPrimary(1, 2)
    }

    /// A request that fails with an outage is tried again until it works;
    /// past the limit, or on another error, the error comes back.
    #[test]
    fn outages_are_held_and_other_errors_are_not() {
        hyperstor_reactor::block_on(async {
            let h = Hold::new(7, Duration::from_secs(5));
            let tries = Rc::new(Cell::new(0));
            let t = tries.clone();
            let r = h
                .run("read", || {
                    let t = t.clone();
                    async move {
                        t.set(t.get() + 1);
                        if t.get() < 3 { Err(outage()) } else { Ok(42) }
                    }
                })
                .await;
            assert_eq!(r, Ok(42));
            assert_eq!(tries.get(), 3, "tried again each second");
            assert_eq!(h.held(), 0, "let go");

            // Not an outage: at once.
            let t = Instant::now();
            let lost = ClientError::LeaseLost(7);
            let r: Result<(), _> = h.run("write", || async { Err(lost.clone()) }).await;
            assert_eq!(r, Err(lost));
            assert!(t.elapsed() < Duration::from_millis(500));
            let full = ClientError::Server {
                code: Code::NoSpace,
                detail: String::new(),
            };
            assert!(!full.is_outage(), "a full cluster answers ENOSPC at once");

            // Past the limit.
            let short = Hold::new(7, Duration::from_secs(2));
            let t = Instant::now();
            let r: Result<(), _> = short.run("write", || async { Err(outage()) }).await;
            assert_eq!(r, Err(outage()));
            let took = t.elapsed();
            assert!(
                took >= Duration::from_secs(2) && took < Duration::from_secs(4),
                "{took:?}"
            );
            assert_eq!(short.held(), 0);

            // No hold: at once.
            let none = Hold::new(7, Duration::ZERO);
            let t = Instant::now();
            let r: Result<(), _> = none.run("read", || async { Err(outage()) }).await;
            assert!(r.is_err() && t.elapsed() < Duration::from_millis(500));
        });
    }
}
