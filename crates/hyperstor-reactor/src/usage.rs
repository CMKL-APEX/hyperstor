//! What the kernel counts of this thread.

use std::time::Duration;

/// A thread's CPU time in the program and in the kernel, and the page
/// faults it took, so far or between two looks ([`ThreadUsage::since`]).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ThreadUsage {
    /// CPU time in the program's own code.
    pub user: Duration,
    /// CPU time in the kernel, on the thread's behalf.
    pub kernel: Duration,
    /// Page faults served without reading a device.
    pub faults: u64,
    /// Page faults that read a device.
    pub read_faults: u64,
}

impl ThreadUsage {
    /// What was used since `before`, an earlier look in the same thread.
    pub fn since(&self, before: &ThreadUsage) -> ThreadUsage {
        ThreadUsage {
            user: self.user.saturating_sub(before.user),
            kernel: self.kernel.saturating_sub(before.kernel),
            faults: self.faults.saturating_sub(before.faults),
            read_faults: self.read_faults.saturating_sub(before.read_faults),
        }
    }
}

/// This thread's usage so far; zeros if the kernel won't say.
pub fn thread_usage() -> ThreadUsage {
    // SAFETY: rusage is integers only, for which all zeros is a value.
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: getrusage fills the structure it is given, which lives
    // through the call.
    if unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut u) } != 0 {
        return ThreadUsage::default();
    }
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64)
    };
    ThreadUsage {
        user: time(u.ru_utime),
        kernel: time(u.ru_stime),
        faults: u.ru_minflt as u64,
        read_faults: u.ru_majflt as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn a_threads_usage_counts_its_own_work() {
        let ms = Duration::from_millis;
        let a = thread_usage();
        std::thread::spawn(move || {
            let t = Instant::now();
            while t.elapsed() < ms(300) {
                std::hint::black_box(vec![1u8; 4 << 20]);
            }
            let own = thread_usage();
            assert!(own.user + own.kernel >= ms(20), "{own:?}");
            assert!(own.faults > 0, "{own:?}");
        })
        .join()
        .unwrap();
        // This one only waited.
        let b = thread_usage().since(&a);
        assert!(b.user + b.kernel < ms(20), "{b:?}");
    }
}
