//! `hyperstor-bench`: measurements for spec/02-benchmarks.md.
//!
//! ```text
//! hyperstor-bench engine <file> [size_gib]   engine on an O_DIRECT file (io_uring)
//! hyperstor-bench raw <file> [size_gib]      the same I/O patterns without the engine
//! hyperstor-bench fingerprint [FILE...]     hash and lz4 costs per 4 KiB (34-dedup.md)
//! hyperstor-bench commit <file> [size_gib]   commit rounds: fdatasync against RWF_DSYNC
//! hyperstor-bench mem                        engine on memory: CPU cost only
//! hyperstor-bench crc                        CRC32C throughput
//! ```
//!
//! Output is Markdown table rows. Files are preallocated so that writes
//! don't allocate filesystem blocks.

mod cpus;
mod fingerprint;
mod kvcount;
mod layout;
mod open;
mod tls;
mod versions;

use hyperstor_engine::DensePolicy;
use hyperstor_engine::*;
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const OBJ_BLOCKS: u64 = 1024; // 4 MiB objects, like volume chunks
const OBJECTS: u64 = 64;

fn preallocate(path: &Path, bytes: u64) {
    use std::os::fd::AsRawFd;
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .expect("open bench file");
    // SAFETY: plain syscall on an open descriptor.
    let r = unsafe { libc::posix_fallocate(f.as_raw_fd(), 0, bytes as libc::off_t) };
    assert_eq!(r, 0, "posix_fallocate failed: {r}");
    drop(f);
    // Preallocated extents are "unwritten": ext4 reads them as zeros without
    // touching the device, and the first write to each converts it in the
    // journal. Write the whole file once so every block is real.
    let dev = UringDev::open(path, true, None, 64).expect("open O_DIRECT");
    let mut buf = AlignedBuf::zeroed(4 << 20);
    buf.fill(0x11);
    let chunks: Vec<u64> = (0..bytes / (4 << 20)).collect();
    for group in chunks.chunks(16) {
        let io: Vec<(u64, &[u8])> = group.iter().map(|c| (c * (4 << 20), &buf[..])).collect();
        dev.write_batch(&io).unwrap();
    }
    dev.flush().unwrap();
}

struct Lat(Vec<Duration>);

impl Lat {
    fn pct(&mut self, p: f64) -> f64 {
        self.0.sort();
        let i = ((self.0.len() as f64 - 1.0) * p).round() as usize;
        self.0[i].as_secs_f64() * 1e6
    }
}

fn row(name: &str, ops: u64, elapsed: Duration, bytes_per_op: u64, lat: &mut Lat) {
    if std::env::var("HS_TAIL").is_ok() {
        let p999 = lat.pct(0.999);
        let max = lat.0.iter().max().map_or(0.0, |d| d.as_secs_f64() * 1e6);
        let total: f64 = lat.0.iter().map(|d| d.as_secs_f64()).sum();
        let slow: f64 = lat
            .0
            .iter()
            .filter(|d| d.as_micros() > 1000)
            .map(|d| d.as_secs_f64())
            .sum();
        eprintln!(
            "{name}: p99.9 {p999:.0} µs, max {max:.0} µs, {:.1}% of time in calls over 1 ms ({} calls)",
            100.0 * slow / total.max(1e-9),
            lat.0.iter().filter(|d| d.as_micros() > 1000).count()
        );
    }
    let s = elapsed.as_secs_f64();
    println!(
        "| {name} | {:.0} | {:.1} | {:.0} | {:.0} |",
        ops as f64 / s,
        (ops * bytes_per_op) as f64 / s / 1e6,
        lat.pct(0.5),
        lat.pct(0.99),
    );
}

fn header() {
    println!("| Test | ops/s | MB/s | p50 µs (per call) | p99 µs (per call) |");
    println!("|---|---|---|---|---|");
}

fn key(i: u64) -> ObjKey {
    ObjKey::new(
        1,
        (i % 128) as u32,
        Namespace::Vol,
        i.to_le_bytes().to_vec(),
        0,
    )
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|s| s.parse().ok())
}

fn engine_suite(dev: Arc<dyn BlockDev>, label: &str, secs: f64) {
    // HS_BENCH_INDEX=tree formats with the on-device index (HS22, format
    // 6: checksums in the leaves, D449, and in every link, D452), tree5
    // with format 5's (no checksums in the links), tree4 with format 4's
    // (ranges' checksums in a table, D434); HS_INDEX_CACHE_MIB caps its
    // page cache, HS_BENCH_OBJECTS sets how many 4 MiB objects the fill
    // may write (64 by default).
    let index = std::env::var("HS_BENCH_INDEX").unwrap_or_default();
    let tree4 = index == "tree4";
    let tree5 = index == "tree5";
    let tree = index == "tree" || tree4 || tree5;
    let cache = env_u64("HS_INDEX_CACHE_MIB").map(|m| m << 20);
    let objects = env_u64("HS_BENCH_OBJECTS").unwrap_or(OBJECTS);
    let label = &format!(
        "{label}, {}{}",
        if tree4 {
            "tree (format 4)"
        } else if tree5 {
            "tree (format 5)"
        } else if tree {
            "tree"
        } else {
            "runs"
        },
        cache.map_or(String::new(), |c| format!(" cache {} MiB", c >> 20))
    );
    let rss0 = rss_bytes();
    // HS_BENCH_ONLY="4 KiB overwrites, batch 1;64 KiB" runs only the
    // tests whose names start with one of these (the fill always runs).
    let only = std::env::var("HS_BENCH_ONLY").ok();
    let want = |name: &str| {
        only.as_deref()
            .is_none_or(|o| o.split(';').any(|p| name.starts_with(p)))
    };
    format(
        &dev,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 1,
            shards: 1,
            log_blocks: None,
            features: if tree4 || tree5 {
                let mut f = Features::with_tree();
                f.incompat &= !hyperstor_engine::INCOMPAT_CHILD_CRCS;
                if tree4 {
                    f.incompat &= !hyperstor_engine::INCOMPAT_LEAF_CRCS;
                }
                f
            } else if tree {
                Features::with_tree()
            } else {
                Features::current()
            },
        },
    )
    .unwrap();
    let (_, mut v) = open(&dev).unwrap();
    let mut sh = v.pop().unwrap();
    if let Some(c) = cache {
        sh.set_index_cache(c);
    }
    let defer: Option<usize> = std::env::var("HS_DEFER_MAX")
        .ok()
        .and_then(|s| s.parse().ok());
    if let Some(d) = defer {
        sh.set_defer_max(d);
    }
    let label = &format!("{label}, defer<{}", defer.unwrap_or(DEFER_MAX));
    let mut rng = SmallRng::seed_from_u64(1);
    let budget = Duration::from_secs_f64(secs);
    // Index pages read and written per operation, after each test.
    let mut io0 = sh.index_page_io();
    let mut io_row = |sh: &Shard, name: &str, ops: u64| {
        let io = sh.index_page_io();
        eprintln!(
            "{name}: index pages read {:.2}, written {:.2} per op",
            (io.0 - io0.0) as f64 / ops.max(1) as f64,
            (io.1 - io0.1) as f64 / ops.max(1) as f64
        );
        io0 = io;
    };

    // Fill: 1 MiB sequential writes, batches of 8 (new extents).
    let mb = vec![0x5au8; 256 * BLOCK];
    let mut lat = Lat(Vec::new());
    let t = Instant::now();
    let mut ops = 0;
    'fill: for o in 0..objects {
        for c in 0..(OBJ_BLOCKS / 256) {
            let s = Instant::now();
            sh.commit(vec![OpList {
                key: key(o),
                ops: vec![Op::Write {
                    off: c * 256 * BLOCK as u64,
                    data: mb.clone().into(),
                    crcs: None,
                }],
            }])
            .unwrap();
            lat.0.push(s.elapsed());
            ops += 1;
            if t.elapsed() > budget * 4 {
                break 'fill;
            }
        }
    }
    row(
        &format!("{label}: 1 MiB writes, new extents, QD1"),
        ops,
        t.elapsed(),
        256 * BLOCK as u64,
        &mut lat,
    );
    io_row(
        &sh,
        &format!("{label}: 1 MiB writes, new extents, QD1"),
        ops,
    );

    let filled = ops * 256; // blocks written
    let objs = (filled / OBJ_BLOCKS).max(1);
    for batch in [1usize, 8, 32, 128] {
        if !want(&format!("4 KiB overwrites, batch {batch}")) {
            continue;
        }
        let data = vec![0xa5u8; BLOCK];
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut ops = 0u64;
        while t.elapsed() < budget {
            let lists: Vec<OpList> = (0..batch)
                .map(|_| OpList {
                    key: key(rng.random_range(0..objs)),
                    ops: vec![Op::Write {
                        off: rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64,
                        data: data.clone().into(),
                        crcs: None,
                    }],
                })
                .collect();
            let s = Instant::now();
            sh.commit(lists).unwrap();
            lat.0.push(s.elapsed());
            ops += batch as u64;
            if sh.pending_blocks() > 4096 {
                sh.apply_deferred().unwrap();
            }
        }
        row(
            &format!("{label}: 4 KiB overwrites, batch {batch}"),
            ops,
            t.elapsed(),
            BLOCK as u64,
            &mut lat,
        );
        io_row(
            &sh,
            &format!("{label}: 4 KiB overwrites, batch {batch}"),
            ops,
        );
    }
    sh.apply_deferred().unwrap();
    for batch in [1usize, 32] {
        if !want(&format!("64 KiB overwrites, batch {batch}")) {
            continue;
        }
        let data = vec![0x3cu8; 16 * BLOCK];
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut ops = 0u64;
        while t.elapsed() < budget {
            let lists: Vec<OpList> = (0..batch)
                .map(|_| OpList {
                    key: key(rng.random_range(0..objs)),
                    ops: vec![Op::Write {
                        off: rng.random_range(0..OBJ_BLOCKS / 16) * 16 * BLOCK as u64,
                        data: data.clone().into(),
                        crcs: None,
                    }],
                })
                .collect();
            let s = Instant::now();
            sh.commit(lists).unwrap();
            lat.0.push(s.elapsed());
            ops += batch as u64;
        }
        row(
            &format!("{label}: 64 KiB overwrites, batch {batch}"),
            ops,
            t.elapsed(),
            16 * BLOCK as u64,
            &mut lat,
        );
        io_row(
            &sh,
            &format!("{label}: 64 KiB overwrites, batch {batch}"),
            ops,
        );
    }
    for (name, len) in [("4 KiB", 1u64), ("128 KiB", 32), ("1 MiB", 256)] {
        if !want(&format!("{name} random reads")) {
            continue;
        }
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut ops = 0u64;
        while t.elapsed() < budget {
            let k = key(rng.random_range(0..objs));
            let off = rng.random_range(0..OBJ_BLOCKS / len) * len * BLOCK as u64;
            let s = Instant::now();
            let r = sh
                .read(&k, off, len * BLOCK as u64)
                .unwrap_or_else(|e| panic!("read {k:?} at {off} of {objs}: {e:?}"));
            lat.0.push(s.elapsed());
            std::hint::black_box(&r);
            ops += 1;
        }
        row(
            &format!("{label}: {name} random reads, QD1"),
            ops,
            t.elapsed(),
            len * BLOCK as u64,
            &mut lat,
        );
        io_row(&sh, &format!("{label}: {name} random reads, QD1"), ops);
    }
    // Every object's digest once, as backfill and scrub ask for a PG's
    // (I490): the first time for each, so none comes from the cache.
    if want("digest sweep") {
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        for o in 0..objs {
            let s = Instant::now();
            std::hint::black_box(sh.digest(&key(o)));
            lat.0.push(s.elapsed());
        }
        row(
            &format!("{label}: digest sweep, per object"),
            objs,
            t.elapsed(),
            0,
            &mut lat,
        );
        io_row(&sh, &format!("{label}: digest sweep"), objs);
    }
    // The index's own pages read from the device one at a time, as a
    // cache miss reads them on a reactor today, against the same number
    // read 32 at a time (#571, R0): two disjoint random sets
    // of the shard's pages, so neither finds the other's in the drive's
    // cache.
    if want("index pages") && sh.index_scrub_start().is_ok() {
        let mut pages: Vec<u64> = sh.index_scrub_list().iter().map(|p| p.pno).collect();
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for i in (1..pages.len()).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            pages.swap(i, (x % (i as u64 + 1)) as usize);
        }
        let n = (pages.len() / 2).min(4096);
        if n >= 32 {
            let mut buf = AlignedBuf::zeroed(BLOCK);
            let t = Instant::now();
            for &p in &pages[..n] {
                dev.read(p * BLOCK as u64, &mut buf).unwrap();
            }
            let serial = t.elapsed();
            let mut bufs: Vec<AlignedBuf> = (0..32).map(|_| AlignedBuf::zeroed(BLOCK)).collect();
            let t = Instant::now();
            for chunk in pages[n..2 * n].chunks(32) {
                let mut reads: Vec<(u64, &mut [u8])> = chunk
                    .iter()
                    .zip(bufs.iter_mut())
                    .map(|(&p, b)| (p * BLOCK as u64, &mut b[..]))
                    .collect();
                dev.read_batch(&mut reads).unwrap();
            }
            let batched = t.elapsed();
            let per = |d: std::time::Duration| d.as_secs_f64() * 1e6 / n as f64;
            println!(
                "{label}: index pages, {n} each: one at a time {:.1} µs a page ({:.0}/s); 32 at a time {:.1} µs a page ({:.0}/s), {:.1}x",
                per(serial),
                n as f64 / serial.as_secs_f64(),
                per(batched),
                n as f64 / batched.as_secs_f64(),
                serial.as_secs_f64() / batched.as_secs_f64()
            );
        }
    }
    let st = sh.stats();
    eprintln!("{label}: {st:?}");
    let (hits, reads, evictions, cached, dirty) = sh.index_cache_stats();
    eprintln!(
        "{label}: index cache hits {hits}, reads {reads}, evictions {evictions}, \
         cached {cached} B, dirty {dirty} B; process RSS +{} MiB",
        rss_bytes().saturating_sub(rss0) >> 20
    );
    let t = Instant::now();
    sh.checkpoint().unwrap();
    eprintln!("{label}: checkpoint {} ms", t.elapsed().as_millis());
    drop(sh);
    let t = Instant::now();
    let (_, v) = open(&dev).unwrap();
    eprintln!("{label}: open {} ms", t.elapsed().as_millis());
    drop(v);
}

fn raw_suite(dev: &UringDev, secs: f64) {
    let budget = Duration::from_secs_f64(secs);
    let blocks = dev.len() / BLOCK as u64;
    let mut rng = SmallRng::seed_from_u64(2);
    for batch in [1usize, 8, 32, 128] {
        let bufs: Vec<AlignedBuf> = (0..batch).map(|_| AlignedBuf::zeroed(BLOCK)).collect();
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut ops = 0u64;
        while t.elapsed() < budget {
            let io: Vec<(u64, &[u8])> = bufs
                .iter()
                .map(|b| (rng.random_range(0..blocks) * BLOCK as u64, &b[..]))
                .collect();
            let s = Instant::now();
            dev.write_batch(&io).unwrap();
            dev.flush().unwrap();
            lat.0.push(s.elapsed());
            ops += batch as u64;
        }
        row(
            &format!("raw: 4 KiB random writes + fdatasync, batch {batch}"),
            ops,
            t.elapsed(),
            BLOCK as u64,
            &mut lat,
        );
    }
    for (name, len) in [("4 KiB", 1u64), ("128 KiB", 32), ("1 MiB", 256)] {
        let mut buf = AlignedBuf::zeroed(len as usize * BLOCK);
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut ops = 0u64;
        while t.elapsed() < budget {
            let off = rng.random_range(0..blocks / len) * len * BLOCK as u64;
            let s = Instant::now();
            dev.read(off, &mut buf).unwrap();
            lat.0.push(s.elapsed());
            ops += 1;
        }
        row(
            &format!("raw: {name} random reads, QD1"),
            ops,
            t.elapsed(),
            len * BLOCK as u64,
            &mut lat,
        );
    }
    // Reads at depth: one batch of 32 random 4 KiB reads per call.
    let mut bufs: Vec<AlignedBuf> = (0..32).map(|_| AlignedBuf::zeroed(BLOCK)).collect();
    let mut lat = Lat(Vec::new());
    let t = Instant::now();
    let mut ops = 0u64;
    while t.elapsed() < budget {
        let mut io: Vec<(u64, &mut [u8])> = bufs
            .iter_mut()
            .map(|b| (rng.random_range(0..blocks) * BLOCK as u64, &mut b[..]))
            .collect();
        let s = Instant::now();
        dev.read_batch(&mut io).unwrap();
        lat.0.push(s.elapsed());
        ops += 32;
    }
    row(
        "raw: 4 KiB random reads, QD32 (one submit)",
        ops,
        t.elapsed(),
        BLOCK as u64,
        &mut lat,
    );
}

/// The whole disk under the file at `path` (`/sys/dev/block/M:m`, or its
/// parent when that is a partition), for reading its flush counter.
fn disk_sysfs(path: &Path) -> Option<std::path::PathBuf> {
    use std::os::unix::fs::MetadataExt;
    let dev = std::fs::metadata(path).ok()?.dev();
    let node = std::fs::canonicalize(format!(
        "/sys/dev/block/{}:{}",
        libc::major(dev),
        libc::minor(dev)
    ))
    .ok()?;
    if node.join("partition").exists() {
        node.parent().map(Path::to_path_buf)
    } else {
        Some(node)
    }
}

/// Flush requests the disk has completed (field 16 of its `stat`,
/// Documentation/block/stat.rst).
fn disk_flushes(disk: &Option<std::path::PathBuf>) -> Option<u64> {
    let s = std::fs::read_to_string(disk.as_ref()?.join("stat")).ok()?;
    s.split_whitespace().nth(15)?.parse().ok()
}

/// How a commit round is made durable (#248, G57).
#[derive(Clone, Copy)]
enum Durable {
    /// The writes, then `fdatasync` once they complete: two waits (as built).
    WriteThenSync,
    /// The writes and an `fdatasync` drained behind them, in one submit.
    DrainedSync,
    /// Each write with `RWF_DSYNC`: FUA where the device has it.
    Dsync,
}

/// One commit round: `bufs.len()` 4 KiB writes at `offs`, made durable.
fn commit_round(
    ring: &mut io_uring::IoUring,
    fd: std::os::fd::RawFd,
    bufs: &[AlignedBuf],
    offs: &[u64],
    how: Durable,
) {
    use io_uring::{opcode, squeue, types};
    let write = |i: usize, flags: i32| {
        opcode::Write::new(types::Fd(fd), bufs[i].as_ptr(), BLOCK as u32)
            .offset(offs[i])
            .rw_flags(flags)
            .build()
            .user_data(i as u64)
    };
    let sync = || {
        opcode::Fsync::new(types::Fd(fd))
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .user_data(u64::MAX)
    };
    let mut sqes: Vec<squeue::Entry> = (0..bufs.len())
        .map(|i| {
            write(
                i,
                if matches!(how, Durable::Dsync) {
                    libc::RWF_DSYNC
                } else {
                    0
                },
            )
        })
        .collect();
    if matches!(how, Durable::DrainedSync) {
        sqes.push(sync().flags(squeue::Flags::IO_DRAIN));
    }
    let submit = |ring: &mut io_uring::IoUring, sqes: &[squeue::Entry]| {
        for sqe in sqes {
            // SAFETY: the buffers belong to `bufs`, which outlives this
            // call, and every entry is reaped below before returning.
            unsafe { ring.submission().push(sqe).expect("ring has room") };
        }
        ring.submit_and_wait(sqes.len()).expect("submit");
        let mut done = 0;
        while done < sqes.len() {
            for cqe in ring.completion() {
                let want = if cqe.user_data() == u64::MAX {
                    0
                } else {
                    BLOCK as i32
                };
                assert_eq!(cqe.result(), want, "I/O failed");
                done += 1;
            }
            if done < sqes.len() {
                ring.submit_and_wait(sqes.len() - done).expect("wait");
            }
        }
    };
    submit(ring, &sqes);
    if matches!(how, Durable::WriteThenSync) {
        submit(ring, &[sync()]);
    }
}

/// Commit rounds made durable three ways (#248, G57): writes then
/// `fdatasync`, writes with a drained `fdatasync` in one submit, and
/// writes with `RWF_DSYNC`. Prints the disk's flushes per round, which
/// show whether `RWF_DSYNC` became FUA (none) or a write plus flush.
fn commit_suite(path: &Path, secs: f64) {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    let budget = Duration::from_secs_f64(secs);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)
        .expect("open O_DIRECT");
    let blocks = file.metadata().unwrap().len() / BLOCK as u64;
    let disk = disk_sysfs(path);
    if let Some(d) = &disk {
        let q = |f: &str| {
            std::fs::read_to_string(d.join("queue").join(f))
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|_| "?".into())
        };
        eprintln!(
            "disk {}: write_cache {}, fua {}",
            d.file_name().unwrap_or_default().to_string_lossy(),
            q("write_cache"),
            q("fua")
        );
    }
    let mut ring = io_uring::IoUring::new(64).expect("io_uring");
    let mut rng = SmallRng::seed_from_u64(3);
    println!("| Test | rounds/s | blocks/s | p50 µs | p99 µs | flushes per round |");
    println!("|---|---|---|---|---|---|");
    for batch in [1usize, 8, 32] {
        let bufs: Vec<AlignedBuf> = (0..batch)
            .map(|_| {
                let mut b = AlignedBuf::zeroed(BLOCK);
                b.fill(0x5a);
                b
            })
            .collect();
        for (how, name) in [
            (Durable::WriteThenSync, "writes, then fdatasync"),
            (
                Durable::DrainedSync,
                "writes + drained fdatasync, one submit",
            ),
            (Durable::Dsync, "RWF_DSYNC writes"),
        ] {
            let mut lat = Lat(Vec::new());
            let f0 = disk_flushes(&disk);
            let t = Instant::now();
            let mut rounds = 0u64;
            while t.elapsed() < budget {
                let offs: Vec<u64> = (0..batch)
                    .map(|_| rng.random_range(0..blocks) * BLOCK as u64)
                    .collect();
                let s = Instant::now();
                commit_round(&mut ring, file.as_raw_fd(), &bufs, &offs, how);
                lat.0.push(s.elapsed());
                rounds += 1;
            }
            let el = t.elapsed().as_secs_f64();
            let flushes = match (f0, disk_flushes(&disk)) {
                (Some(a), Some(b)) => format!("{:.2}", (b - a) as f64 / rounds as f64),
                _ => "?".into(),
            };
            println!(
                "| {name}, {batch} × 4 KiB | {:.0} | {:.0} | {:.0} | {:.0} | {flushes} |",
                rounds as f64 / el,
                (rounds * batch as u64) as f64 / el,
                lat.pct(0.5),
                lat.pct(0.99),
            );
        }
    }
}

fn cluster_suite(where_: &str, reactors: u32, secs: f64) {
    use hyperstor_daemon::*;
    use hyperstor_meta::{ClusterMap, replicated_pool};
    // The client's CPU first, then each node's reactors (#450).
    let plan = cpus::for_run(1 + 3 * reactors as usize);
    let mut node_cpus = plan[1..].iter().copied();
    let meta_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let meta = meta_l.local_addr().unwrap();
    let mut map = ClusterMap::new(1);
    let mut listeners = Vec::new();
    for n in 0..3u32 {
        let ls: Vec<_> = (0..reactors)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<_> = ls.iter().map(|l| l.local_addr().unwrap()).collect();
        map.add_node(n, &addrs, 0);
        listeners.push(ls);
    }
    map.add_pool(hyperstor_meta::PoolInfo {
        autoscale: false,
        ..replicated_pool(1, "vol", 3, 128)
    });
    map.recompute();
    std::thread::spawn(move || {
        hyperstor_reactor::block_on(async move {
            let meta = hyperstor_meta::Meta::new(map);
            hyperstor_reactor::spawn(meta.clone().liveness(Duration::from_secs(3)));
            hyperstor_reactor::spawn(meta.clone().publisher());
            hyperstor_meta::serve(hyperstor_reactor::net::TcpListener::from_std(meta_l), meta).await
        })
    });
    let nodes: Vec<NodeHandle> = listeners
        .into_iter()
        .enumerate()
        .map(|(n, ls)| {
            let shards = ls
                .into_iter()
                .enumerate()
                .map(|(i, l)| {
                    let device = if where_ == "mem" {
                        DeviceSpec::Existing(warm_mem(1 << 30))
                    } else {
                        let path = Path::new(where_).join(format!("n{n}-s{i}.img"));
                        preallocate(&path, 1 << 30);
                        DeviceSpec::File {
                            path,
                            bytes: 1 << 30,
                            direct: true,
                            uring: true,
                        }
                    };
                    ShardSpec {
                        device_id: n as u32 * 1000 + i as u32,
                        device,
                        listener: l,
                    }
                })
                .collect();
            let cpus = node_cpus.by_ref().take(reactors as usize).collect();
            start(NodeConfig {
                no_discard: Vec::new(),
                endpoints: Vec::new(),
                networks: Vec::new(),
                push_part_bytes: 0,
                stray_grace: std::time::Duration::ZERO,
                io_timeout: std::time::Duration::ZERO,
                read_timeout: std::time::Duration::ZERO,
                index_cache: 0,
                perf_every: std::time::Duration::ZERO,
                usage_every: std::time::Duration::ZERO,
                commit_delays: None,
                pings: None,
                older: None,
                sealing: None,
                tls: None,
                kv: Default::default(),
                partitions: None,
                node_id: n as u32,
                meta: vec![meta],
                shards,
                cpus,
                meta_blocked: None,
                spin: Duration::from_micros(
                    std::env::var("HS_SPIN_US")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0),
                ),
                peer_timeout: Duration::ZERO,
                defer_max: std::env::var("HS_DEFER_MAX")
                    .ok()
                    .and_then(|v| v.parse().ok()),
                // Scrub while measuring (I60): `HS_SCRUB_MS` per pass.
                scrub_interval: Duration::from_millis(
                    std::env::var("HS_SCRUB_MS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0),
                ),
                no_digests: false,
            })
        })
        .collect();
    let label = format!("3 nodes x {reactors} reactor(s), size 3, {where_}");
    client_workload(meta, &label, secs, plan[0]);
    for n in nodes {
        n.stop();
    }
}

/// Fills eight 64 MiB volumes in pool 1, then runs random and sequential
/// reads and writes against the cluster whose map service is at `meta`,
/// from a reactor pinned to `cpu`.
fn client_workload(meta: std::net::SocketAddr, label: &str, secs: f64, cpu: usize) {
    use std::cell::RefCell;
    use std::rc::Rc;
    let label = label.to_string();
    hyperstor_reactor::set_spin(Duration::from_micros(
        std::env::var("HS_SPIN_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
    ));
    hyperstor_reactor::block_on(async move {
        let _ = hyperstor_reactor::pin_to_cpu(cpu);
        let cl = hyperstor_client::Client::connect(meta, 1).await.unwrap();
        let vols = 8u128;
        let span = 64u64 << 20; // per volume
        // Fill so reads hit data.
        for v in 0..vols {
            for off in (0..span).step_by(4 << 20) {
                cl.write(1, v, off, vec![0x42; 4 << 20]).await.unwrap();
            }
        }
        // What the process spends with no requests at all, for the CPU
        // per operation below.
        let cpu = cpu_time();
        hyperstor_reactor::time::sleep(Duration::from_secs(2)).await;
        eprintln!(
            "{label}: idle, {:.2} s of CPU per s",
            (cpu_time() - cpu).as_secs_f64() / 2.0
        );
        let filled_layers = RefCell::new(false);
        for (name, write, len, qd) in [
            ("4 KiB random writes", true, 4096u64, 1usize),
            ("4 KiB random writes", true, 4096, 32),
            ("4 KiB random reads", false, 4096, 1),
            ("4 KiB random reads", false, 4096, 32),
            ("1 MiB writes", true, 1 << 20, 4),
            ("1 MiB reads", false, 1 << 20, 1),
            ("1 MiB reads", false, 1 << 20, 2),
            ("1 MiB reads", false, 1 << 20, 4),
            ("1 MiB layered reads", false, 1 << 20, 1),
            ("1 MiB layered reads", false, 1 << 20, 4),
        ] {
            // HS_BENCH_ONLY="1 MiB reads, QD4" runs only the tests named.
            // The layered reads run only when named: their fill writes
            // another 768 MiB, more than a scratch cluster's devices hold
            // beside the rest.
            match std::env::var("HS_BENCH_ONLY") {
                Ok(only) if !only.split(';').any(|o| o == format!("{name}, QD{qd}")) => {
                    continue;
                }
                Err(_) if name.contains("layered") => continue,
                _ => {}
            }
            // A volume with a snapshot: lineages 100.. written whole at
            // epoch 1, then every other 64 KiB again at epoch 2, so each
            // 1 MiB read takes half its blocks from each layer.
            let layered = name.contains("layered");
            if layered && !*filled_layers.borrow() {
                for v in 0..vols {
                    for off in (0..span).step_by(4 << 20) {
                        cl.write_at(1, 100 + v, 0, 1, off, vec![0x31; 4 << 20])
                            .await
                            .unwrap();
                    }
                    for off in (0..span).step_by(128 << 10) {
                        cl.write_at(1, 100 + v, 0, 2, off, vec![0x32; 64 << 10])
                            .await
                            .unwrap();
                    }
                }
                *filled_layers.borrow_mut() = true;
            }
            let stages = hyperstor_client::rpc::stage::snapshot();
            let verbs = (
                hyperstor_client::rpc::verbs::in_place(),
                hyperstor_client::rpc::verbs::copied(),
            );
            let lats = Rc::new(RefCell::new(Vec::new()));
            let cpu = cpu_time();
            let t = Instant::now();
            let hs: Vec<_> = (0..qd)
                .map(|w| {
                    let cl = cl.clone();
                    let lats = lats.clone();
                    hyperstor_reactor::spawn(async move {
                        let mut rng = SmallRng::seed_from_u64(w as u64);
                        let data = vec![0x17u8; len as usize];
                        while t.elapsed().as_secs_f64() < secs {
                            let v = rng.random_range(0..vols);
                            let off = rng.random_range(0..span / len) * len;
                            let s = Instant::now();
                            if write {
                                cl.write(1, v, off, data.clone()).await.unwrap();
                            } else {
                                if layered {
                                    let d = cl
                                        .read_at(1, 100 + v, &[(0, 0, 2)], off, len)
                                        .await
                                        .unwrap();
                                    assert_eq!(d[0], 0x32);
                                    assert_eq!(d[64 << 10], 0x31);
                                    std::hint::black_box(d);
                                } else {
                                    std::hint::black_box(cl.read(1, v, off, len).await.unwrap());
                                }
                            }
                            lats.borrow_mut().push(s.elapsed());
                        }
                    })
                })
                .collect();
            for h in hs {
                h.await;
            }
            let elapsed = t.elapsed();
            let cpu = cpu_time() - cpu;
            let mut l = Lat(std::mem::take(&mut *lats.borrow_mut()));
            let n = l.0.len() as u64;
            let name = format!("{label}: {name}, QD{qd}");
            // CPU per operation, on stderr like the tail: every thread of
            // the process, so the client's and all three copies' work (D41).
            eprintln!(
                "{name}: CPU {:.1} µs per op ({:.2} s of CPU in {:.2} s)",
                cpu.as_secs_f64() * 1e6 / n.max(1) as f64,
                cpu.as_secs_f64(),
                elapsed.as_secs_f64(),
            );
            // Where the time of large reads and writes went in this
            // process, where stages are timed (HS_STAGE_TIMES): each
            // stage's mean and count.
            let stages = hyperstor_client::rpc::stage::report(&stages);
            if !stages.is_empty() {
                eprintln!("{name}: stages, µs a time (times): {stages}");
            }
            // How the pieces of large payloads moved by RDMA in this
            // process, where it has a payload region
            // (HS_PAYLOAD_ARENA_MB): with no copy of its own, and
            // through a bulk buffer.
            if hyperstor_client::rpc::verbs::region_bytes().is_some() {
                let now = (
                    hyperstor_client::rpc::verbs::in_place(),
                    hyperstor_client::rpc::verbs::copied(),
                );
                let moved: Vec<String> = hyperstor_client::rpc::verbs::MOVES
                    .iter()
                    .enumerate()
                    .map(|(k, kind)| {
                        format!("{kind} {}/{}", now.0[k] - verbs.0[k], now.1[k] - verbs.1[k])
                    })
                    .collect();
                eprintln!("{name}: RDMA pieces in place/copied: {}", moved.join("; "));
            }
            row(&name, n, elapsed, len, &mut l);
        }
    });
}

/// Host check G54 (27-performance.md §30.7): does reading the SMART log
/// stall I/O? On an installed cluster, creates a scratch volume of
/// `HS_GIB` GiB (default 8) in `pool`, fills it, and reads 4 KiB at random
/// at queue depth `HS_QD` (default 32) through `HS_PHASES` phases (default
/// 6) of `secs` each, alternately quiet and with `HS_POLL` (a shell
/// command, such as `hyperstor-smart health PATH` for each drive) run every
/// `HS_POLL_MS` (default 1000). One row per phase; the volume is deleted at
/// the end. The read cache is off, so every read reaches a drive.
fn smart_poll_suite(meta: std::net::SocketAddr, pool: u32, secs: f64) {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let env = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (gib, qd, phases, every) = (
        env("HS_GIB", 8),
        env("HS_QD", 32) as usize,
        env("HS_PHASES", 6),
        env("HS_POLL_MS", 1000),
    );
    let poll = std::env::var("HS_POLL").expect("HS_POLL: the command that reads the logs");
    hyperstor_reactor::block_on(async move {
        let cl = hyperstor_client::Client::connect(meta, hyperstor_client::random_u64())
            .await
            .unwrap();
        cl.set_read_cache_bytes(0);
        let size = gib << 30;
        let v = cl
            .create_volume(pool, size, None, "g54-scratch")
            .await
            .unwrap();
        let a = cl.attach(v.id).await.unwrap();
        eprintln!("volume {:032x}: filling {gib} GiB", v.id);
        let mut rng = SmallRng::seed_from_u64(54);
        for off in (0..size).step_by(4 << 20) {
            let mut data = vec![0u8; 4 << 20];
            rng.fill(&mut data[..]);
            a.write(off, data).await.unwrap();
        }
        header();
        for phase in 0..phases {
            let polling = phase % 2 == 1;
            let stop = Arc::new(AtomicBool::new(false));
            let poller = polling.then(|| {
                let (stop, poll) = (stop.clone(), poll.clone());
                std::thread::spawn(move || {
                    // Polls, and how many failed: a failure is counted, not
                    // fatal, so the volume is still deleted at the end.
                    let (mut n, mut failed) = (0u64, 0u64);
                    while !stop.load(Ordering::Relaxed) {
                        let t = Instant::now();
                        let ok = std::process::Command::new("sh")
                            .args(["-c", &poll])
                            .stdout(std::process::Stdio::null())
                            .status()
                            .is_ok_and(|s| s.success());
                        n += 1;
                        failed += u64::from(!ok);
                        std::thread::sleep(
                            Duration::from_millis(every).saturating_sub(t.elapsed()),
                        );
                    }
                    (n, failed)
                })
            });
            let lats = Rc::new(RefCell::new(Vec::new()));
            let t = Instant::now();
            let hs: Vec<_> = (0..qd)
                .map(|w| {
                    let (a, lats) = (a.clone(), lats.clone());
                    hyperstor_reactor::spawn(async move {
                        let mut rng = SmallRng::seed_from_u64(phase * 1000 + w as u64);
                        while t.elapsed().as_secs_f64() < secs {
                            let off = rng.random_range(0..size / 4096) * 4096;
                            let s = Instant::now();
                            std::hint::black_box(a.read(off, 4096).await.unwrap());
                            lats.borrow_mut().push(s.elapsed());
                        }
                    })
                })
                .collect();
            for h in hs {
                h.await;
            }
            let elapsed = t.elapsed();
            stop.store(true, Ordering::Relaxed);
            let (polls, failed) = poller.map_or((0, 0), |p| p.join().unwrap());
            let mut l = Lat(std::mem::take(&mut *lats.borrow_mut()));
            let n = l.0.len() as u64;
            let (p999, max) = (
                l.pct(0.999),
                l.0.last().map_or(0.0, |d| d.as_secs_f64() * 1e6),
            );
            let name = if polling {
                format!("4 KiB random reads, QD{qd}, polled ({polls} polls, {failed} failed)")
            } else {
                format!("4 KiB random reads, QD{qd}, quiet")
            };
            row(&name, n, elapsed, 4096, &mut l);
            eprintln!("{name}: p99.9 {p999:.0} µs, max {max:.0} µs");
        }
        a.detach().await.unwrap();
        cl.delete_volume(v.id).await.unwrap();
    });
}

/// Host check G17 (19-administration.md §23.3, D58), first part: does load on
/// the cluster API move client I/O latency? A map service with its API and
/// three storage nodes on memory devices run in this process; the client
/// workload runs idle, then while threads call `GetStatus` at
/// `HS_API_RATE` calls per second in total (default 1000) over keep-alive
/// HTTP/1.1, twice each, back to back. Memory devices take the drive out,
/// leaving CPU and scheduling interference, which is what G17 is about.
fn adminload_suite(secs: f64) {
    use hyperstor_daemon::*;
    use hyperstor_meta::{ClusterMap, replicated_pool};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    let rate: u64 = std::env::var("HS_API_RATE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let meta_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let meta = meta_l.local_addr().unwrap();
    let api_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let api = api_l.local_addr().unwrap();
    let mut map = ClusterMap::new(1);
    let mut listeners = Vec::new();
    for n in 0..3u32 {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        map.add_node(n, &[l.local_addr().unwrap()], 0);
        listeners.push(l);
    }
    map.add_pool(hyperstor_meta::PoolInfo {
        autoscale: false,
        ..replicated_pool(1, "vol", 3, 64)
    });
    map.recompute();
    let (tx, rx) = hyperstor_reactor::chan::channel();
    std::thread::spawn(move || {
        hyperstor_reactor::block_on(async move {
            let m = hyperstor_meta::Meta::new(map);
            hyperstor_reactor::spawn(m.clone().liveness(Duration::from_millis(800)));
            hyperstor_reactor::spawn(m.clone().publisher());
            hyperstor_reactor::spawn(m.clone().admin(rx, meta));
            hyperstor_meta::serve(hyperstor_reactor::net::TcpListener::from_std(meta_l), m).await
        })
    });
    hyperstor_meta::api::spawn(
        api_l,
        Vec::new(),
        None,
        tx,
        meta,
        None,
        None,
        None,
        std::time::Duration::from_secs(60),
    );
    let _nodes: Vec<NodeHandle> = listeners
        .into_iter()
        .enumerate()
        .map(|(n, l)| {
            start(NodeConfig {
                no_discard: Vec::new(),
                endpoints: Vec::new(),
                networks: Vec::new(),
                push_part_bytes: 0,
                stray_grace: std::time::Duration::ZERO,
                io_timeout: std::time::Duration::ZERO,
                read_timeout: std::time::Duration::ZERO,
                index_cache: 0,
                perf_every: std::time::Duration::ZERO,
                usage_every: std::time::Duration::ZERO,
                commit_delays: None,
                pings: None,
                older: None,
                sealing: None,
                tls: None,
                kv: Default::default(),
                partitions: None,
                node_id: n as u32,
                meta: vec![meta],
                shards: vec![ShardSpec {
                    device_id: n as u32 * 1000,
                    device: DeviceSpec::Mem { bytes: 1 << 30 },
                    listener: l,
                }],
                cpus: Vec::new(),
                meta_blocked: None,
                spin: Duration::from_micros(200),
                peer_timeout: Duration::from_millis(300),
                defer_max: None,
                scrub_interval: std::time::Duration::ZERO,
                no_digests: false,
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(500));

    // One API caller: paced keep-alive POSTs; returns call latencies.
    let caller = |per_sec: u64, stop: Arc<AtomicBool>| {
        std::thread::spawn(move || {
            let mut s = std::net::TcpStream::connect(api).unwrap();
            s.set_nodelay(true).unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            let req = format!(
                "POST /hyperstor.v1.ClusterService/GetStatus HTTP/1.1\r\nHost: {api}\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}"
            );
            let gap = Duration::from_secs_f64(1.0 / per_sec as f64);
            let mut next = Instant::now();
            let mut lats = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let t = Instant::now();
                s.write_all(req.as_bytes()).unwrap();
                let mut len = None;
                loop {
                    let mut line = String::new();
                    r.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    let l = line.to_ascii_lowercase();
                    if let Some(v) = l.strip_prefix("content-length:") {
                        len = v.trim().parse::<usize>().ok();
                    }
                }
                let body = match len {
                    Some(n) => {
                        let mut b = vec![0; n];
                        r.read_exact(&mut b).unwrap();
                        b
                    }
                    None => {
                        // Chunked: size lines in hex, then the chunk.
                        let mut b = Vec::new();
                        loop {
                            let mut line = String::new();
                            r.read_line(&mut line).unwrap();
                            let n = usize::from_str_radix(line.trim(), 16).unwrap();
                            let mut c = vec![0; n + 2];
                            r.read_exact(&mut c).unwrap();
                            if n == 0 {
                                break;
                            }
                            b.extend_from_slice(&c[..n]);
                        }
                        b
                    }
                };
                assert!(
                    body.starts_with(b"{\"cluster_id\""),
                    "{}",
                    String::from_utf8_lossy(&body)
                );
                lats.push(t.elapsed());
                next += gap;
                if let Some(d) = next.checked_duration_since(Instant::now()) {
                    std::thread::sleep(d);
                }
            }
            lats
        })
    };
    header();
    let cpu = cpus::for_run(1)[0];
    for round in 1..=2 {
        client_workload(meta, &format!("idle, round {round}"), secs, cpu);
        let stop = Arc::new(AtomicBool::new(false));
        let threads = 4u64;
        let t = Instant::now();
        let hs: Vec<_> = (0..threads)
            .map(|_| caller(rate / threads, stop.clone()))
            .collect();
        client_workload(meta, &format!("API {rate}/s, round {round}"), secs, cpu);
        stop.store(true, Ordering::Relaxed);
        let mut lats = Lat(hs.into_iter().flat_map(|h| h.join().unwrap()).collect());
        let n = lats.0.len() as u64;
        row(
            &format!("GetStatus calls during round {round}"),
            n,
            t.elapsed(),
            0,
            &mut lats,
        );
    }
}

/// A memory device of `bytes`, written once from end to end so that its
/// pages are the process's own (I346): a fresh one is untouched, and a
/// shard that reads its log ring at open (#257) maps that to the zero
/// page, so the first test after the open paid a page fault no real
/// device has for each first write to the ring.
fn warm_mem(bytes: u64) -> Arc<dyn BlockDev> {
    let dev = MemDev::new(bytes);
    let zeros = vec![0u8; 4 << 20];
    for off in (0..bytes).step_by(zeros.len()) {
        let n = (bytes - off).min(zeros.len() as u64) as usize;
        dev.write(off, &zeros[..n]).expect("memory device");
    }
    Arc::new(dev)
}

/// CPU time of every thread of this process so far: the client, the map
/// service and the nodes of a `cluster` run together.
fn cpu_time() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid timespec for the call to fill.
    let r = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut ts) };
    assert_eq!(r, 0, "clock_gettime");
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

fn rss_bytes() -> u64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages: u64 = s
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    // SAFETY: sysconf has no preconditions.
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64
}

/// Index size and checkpoint cost for 1 GiB of 4 MiB objects, written
/// sequentially (one extent run per object), then overwritten block by
/// block in random order with every write redirected (one run per block,
/// the worst case for D38).
fn index_suite(path: &Path) {
    let gib = 1u64;
    let dev: Arc<dyn BlockDev> =
        Arc::new(FileDev::open(path, false, Some((gib + 1) << 30)).expect("open scratch file"));
    format(
        &dev,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 1,
            shards: 1,
            log_blocks: None,
            ..Default::default()
        },
    )
    .unwrap();
    let mut sh = open(&dev).unwrap().1.pop().unwrap();
    sh.set_defer_max(0);
    let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
    let base = rss_bytes();
    let report = |sh: &mut Shard, label: &str, base: u64| {
        let t = Instant::now();
        sh.checkpoint().unwrap();
        let took = t.elapsed();
        let st = sh.stats();
        let ix = sh.index_stats();
        let rss = rss_bytes().saturating_sub(base);
        let per_tib = |bytes: u64| bytes as f64 * 1024.0 / (1u64 << 30) as f64;
        println!(
            "| {label} | {} | {:.1} | {:.1} | {:.0} | {:.1} | {:.1} |",
            ix.runs,
            rss as f64 / (1 << 20) as f64,
            st.checkpoint_bytes as f64 / (1 << 20) as f64,
            took.as_secs_f64() * 1e3,
            per_tib(rss),
            per_tib(st.checkpoint_bytes),
        );
    };
    println!(
        "| 1 GiB of data | extent runs | index RAM MiB | checkpoint MiB | checkpoint ms | index RAM GiB per TiB | checkpoint GiB per TiB |"
    );
    println!("|---|---|---|---|---|---|---|");
    let chunk = vec![0x5au8; (OBJ_BLOCKS * BLOCK as u64) as usize];
    for o in 0..objects {
        sh.commit(vec![OpList {
            key: key(o),
            ops: vec![Op::Write {
                off: 0,
                data: chunk.clone().into(),
                crcs: None,
            }],
        }])
        .unwrap();
    }
    report(&mut sh, "written sequentially", base);
    let mut blocks: Vec<(u64, u64)> = (0..objects)
        .flat_map(|o| (0..OBJ_BLOCKS).map(move |b| (o, b)))
        .collect();
    let mut rng = SmallRng::seed_from_u64(3);
    for i in (1..blocks.len()).rev() {
        blocks.swap(i, rng.random_range(0..=i));
    }
    let data = vec![0xa5u8; BLOCK];
    for batch in blocks.chunks(64) {
        let lists = batch
            .iter()
            .map(|(o, b)| OpList {
                key: key(*o),
                ops: vec![Op::Write {
                    off: b * BLOCK as u64,
                    data: data.clone().into(),
                    crcs: None,
                }],
            })
            .collect();
        sh.commit(lists).unwrap();
    }
    report(&mut sh, "every block overwritten (fully fragmented)", base);
    drop(sh);
    let _ = std::fs::remove_file(path);
}

/// A fresh shard on a buffered scratch file, `gib` of data space.
fn scratch_shard(path: &Path, gib: u64, dense: bool) -> Shard {
    let _ = std::fs::remove_file(path);
    let dev: Arc<dyn BlockDev> =
        Arc::new(FileDev::open(path, false, Some((gib + 1) << 30)).expect("open scratch file"));
    format(
        &dev,
        &DeviceConfig {
            device_id: 1,
            cluster_id: 1,
            shards: 1,
            log_blocks: None,
            ..Default::default()
        },
    )
    .unwrap();
    let mut sh = open(&dev).unwrap().1.pop().unwrap();
    sh.set_defer_max(0);
    sh.set_dense_policy(DensePolicy {
        disabled: !dense,
        ..Default::default()
    });
    sh
}

fn fill(sh: &mut Shard, objects: u64) {
    let chunk = vec![0x5au8; (OBJ_BLOCKS * BLOCK as u64) as usize];
    for o in 0..objects {
        sh.commit(vec![OpList {
            key: key(o),
            ops: vec![Op::Write {
                off: 0,
                data: chunk.clone().into(),
                crcs: None,
            }],
        }])
        .unwrap();
    }
}

/// Random 4 KiB overwrites, uniformly over `objects` chunks, in batches.
fn overwrite(sh: &mut Shard, rng: &mut SmallRng, objects: u64, n: u64) {
    let data = vec![0xa5u8; BLOCK];
    let mut left = n;
    while left > 0 {
        let b = left.min(64);
        let lists = (0..b)
            .map(|_| OpList {
                key: key(rng.random_range(0..objects)),
                ops: vec![Op::Write {
                    off: rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64,
                    data: data.clone().into(),
                    crcs: None,
                }],
            })
            .collect();
        sh.commit(lists).unwrap();
        left -= b;
    }
}

/// Measurements for decisions still open (05-decision-log.md): index RAM as
/// a volume ages under random writes, with and without dense block maps;
/// checkpoint pause against data size; read cost of each representation.
/// Checkpoint bandwidth and recovery time against the log ring's size, on
/// an aged index (05-decision-log.md, point 11).
fn log_size_sweep() {
    println!("### Checkpoint traffic and recovery against log size (memory device)\n");
    println!(
        "2 GiB of 4 MiB chunks, aged by one full pass of random 4 KiB overwrites (dense maps on, 64 KiB slices), then batches of 32 random overwrites until three checkpoints finish. Recovery: the shard is dropped as a checkpoint starts (a quarter of the log to replay) and opened again. The last column scales the checkpoint traffic to a 1 TiB shard (the index grows with the shard).\n"
    );
    println!(
        "| Log MiB | writes | checkpoints | checkpoint MiB each | log B per write | checkpoint B per write | checkpoint MB/s at 50k writes/s | replayed MiB | open ms | MB/s at 50k writes/s per TiB |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|");
    for log_mib in [64u64, 256, 1024] {
        let gib = 2u64;
        let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
        let log_blocks = (log_mib << 20) / BLOCK as u64;
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(((gib + 1) << 30) + (log_mib << 20)));
        format(
            &dev,
            &DeviceConfig {
                device_id: 1,
                cluster_id: 1,
                shards: 1,
                log_blocks: Some(log_blocks),
                ..Default::default()
            },
        )
        .unwrap();
        let mut sh = open(&dev).unwrap().1.pop().unwrap();
        sh.set_defer_max(0);
        let mut rng = SmallRng::seed_from_u64(5);
        fill(&mut sh, objects);
        overwrite(&mut sh, &mut rng, objects, objects * OBJ_BLOCKS);
        let data = vec![0xa5u8; BLOCK];
        let batch = |sh: &mut Shard, rng: &mut SmallRng| {
            let lists = (0..32)
                .map(|_| OpList {
                    key: key(rng.random_range(0..objects)),
                    ops: vec![Op::Write {
                        off: rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64,
                        data: data.clone().into(),
                        crcs: None,
                    }],
                })
                .collect();
            sh.commit(lists).unwrap();
        };
        // Start counting at a checkpoint boundary.
        let c0 = sh.stats().checkpoints;
        while sh.stats().checkpoints == c0 {
            batch(&mut sh, &mut rng);
        }
        let before = sh.stats();
        let mut writes = 0u64;
        while sh.stats().checkpoints < before.checkpoints + 3 {
            batch(&mut sh, &mut rng);
            writes += 32;
        }
        let st = sh.stats();
        let log_b = (st.log_blocks_written - before.log_blocks_written) * BLOCK as u64;
        let ck_b = st.checkpoint_bytes_written - before.checkpoint_bytes_written;
        // Drop the shard as the next checkpoint starts: the log then holds
        // a quarter of its size since the last checkpoint's start, the most
        // recovery replays unless a checkpoint falls behind.
        while sh.checkpoint_in_progress() {
            batch(&mut sh, &mut rng);
        }
        while !sh.checkpoint_in_progress() {
            batch(&mut sh, &mut rng);
        }
        let replay = sh.stats().log_used_blocks * BLOCK as u64;
        drop(sh);
        let t = Instant::now();
        let sh = open(&dev).unwrap().1.pop().unwrap();
        let open_ms = t.elapsed().as_secs_f64() * 1e3;
        drop(sh);
        println!(
            "| {log_mib} | {writes} | 3 | {:.1} | {:.0} | {:.1} | {:.1} | {:.0} | {:.0} | {:.0} |",
            st.checkpoint_bytes as f64 / (1 << 20) as f64,
            log_b as f64 / writes as f64,
            ck_b as f64 / writes as f64,
            ck_b as f64 / writes as f64 * 50_000.0 / 1e6,
            replay as f64 / (1 << 20) as f64,
            open_ms,
            ck_b as f64 / writes as f64 * 50_000.0 / 1e6 * 512.0
        );
    }
    println!();
}

/// Paged checkpoints (D105) against the share of chunks written and the
/// page size: each checkpoint writes only the pages changed since the
/// last one began, plus a directory of every page. A whole-index page is
/// the checkpoint before D105.
fn paged_sweep() {
    println!(
        "### Paged checkpoints against the share of chunks written and the page size (memory device)\n"
    );
    println!(
        "2 GiB of 4 MiB chunks (a 4 MiB index of dense maps, 128 chunk groups like PGs), aged by one full pass of random 4 KiB overwrites, a 256 MiB log; then batches of 32 random overwrites to the first share of the chunks until three checkpoints finish, after two to settle. Whole: one page, the checkpoint before D105. Per TiB: the traffic scaled to a 1 TiB shard with the same share written; the directory scales with it.\n"
    );
    println!(
        "| Chunks written | page | pages | pages written per checkpoint | directory KiB | checkpoint B per write | of which directory | checkpoint MB/s at 50k writes/s per TiB | open ms |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    let gib = 2u64;
    let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
    let log_mib = 256u64;
    for share in [100u64, 10, 1] {
        for (label, page) in [
            ("whole", usize::MAX),
            ("128 KiB", 128 << 10),
            ("64 KiB", 64 << 10),
            ("32 KiB", 32 << 10),
            ("16 KiB", 16 << 10),
        ] {
            let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(((gib + 1) << 30) + (log_mib << 20)));
            format(
                &dev,
                &DeviceConfig {
                    device_id: 1,
                    cluster_id: 1,
                    shards: 1,
                    log_blocks: Some((log_mib << 20) / BLOCK as u64),
                    ..Default::default()
                },
            )
            .unwrap();
            let mut sh = open(&dev).unwrap().1.pop().unwrap();
            sh.set_defer_max(0);
            sh.set_checkpoint_page(page);
            let mut rng = SmallRng::seed_from_u64(5);
            fill(&mut sh, objects);
            overwrite(&mut sh, &mut rng, objects, objects * OBJ_BLOCKS);
            let hot = (objects * share / 100).max(1);
            let data = vec![0xa5u8; BLOCK];
            let batch = |sh: &mut Shard, rng: &mut SmallRng| {
                let lists = (0..32)
                    .map(|_| OpList {
                        key: key(rng.random_range(0..hot)),
                        ops: vec![Op::Write {
                            off: rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64,
                            data: data.clone().into(),
                            crcs: None,
                        }],
                    })
                    .collect();
                sh.commit(lists).unwrap();
            };
            // Two checkpoints first: the second starts with only the
            // pages the hot chunks changed.
            let c0 = sh.stats().checkpoints;
            while sh.stats().checkpoints < c0 + 2 {
                batch(&mut sh, &mut rng);
            }
            let before = sh.stats();
            let mut writes = 0u64;
            while sh.stats().checkpoints < before.checkpoints + 3 {
                batch(&mut sh, &mut rng);
                writes += 32;
            }
            let st = sh.stats();
            let ck_b = st.checkpoint_bytes_written - before.checkpoint_bytes_written;
            let pages_w = st.checkpoint_pages_written - before.checkpoint_pages_written;
            // The directory, padded to blocks, three times.
            let dir_b = st.checkpoint_directory_bytes.div_ceil(BLOCK as u64) * BLOCK as u64 * 3;
            drop(sh);
            let t = Instant::now();
            let sh = open(&dev).unwrap().1.pop().unwrap();
            let open_ms = t.elapsed().as_secs_f64() * 1e3;
            drop(sh);
            println!(
                "| {share}% | {label} | {} | {:.1} | {:.1} | {:.2} | {:.0}% | {:.0} | {open_ms:.0} |",
                st.checkpoint_pages,
                pages_w as f64 / 3.0,
                st.checkpoint_directory_bytes as f64 / 1024.0,
                ck_b as f64 / writes as f64,
                dir_b as f64 / ck_b as f64 * 100.0,
                ck_b as f64 / writes as f64 * 50_000.0 / 1e6 * 512.0
            );
        }
    }
    println!();
}

fn decisions_suite(dir: &Path, secs: f64) {
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("hs-decisions.img");
    let gib = 1u64;
    let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
    let total_blocks = objects * OBJ_BLOCKS;

    println!("### Index as 1 GiB of 4 MiB chunks ages under random 4 KiB overwrites\n");
    println!(
        "Overwrites are a multiple of the blocks written. Index bytes are the block maps' estimated memory; RSS is the process's growth.\n"
    );
    println!(
        "| Dense maps | overwrites | runs | dense chunks | block maps MiB | RSS MiB | checkpoint MiB | checkpoint ms | block maps GiB per TiB |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    for dense in [false, true] {
        let base = rss_bytes();
        let mut sh = scratch_shard(&path, gib + 1, dense);
        let mut rng = SmallRng::seed_from_u64(9);
        fill(&mut sh, objects);
        let mut done = 0u64;
        for frac in [0.0f64, 0.05, 0.25, 1.0, 3.0] {
            let target = (frac * total_blocks as f64) as u64;
            overwrite(&mut sh, &mut rng, objects, target - done);
            done = target;
            let t = Instant::now();
            sh.checkpoint().unwrap();
            let ms = t.elapsed().as_secs_f64() * 1e3;
            let st = sh.stats();
            let ix = sh.index_stats();
            println!(
                "| {} | {:.2}x | {} | {} | {:.1} | {:.1} | {:.1} | {:.0} | {:.2} |",
                if dense { "on" } else { "off" },
                frac,
                ix.runs,
                ix.dense_objects,
                ix.map_bytes as f64 / (1 << 20) as f64,
                rss_bytes().saturating_sub(base) as f64 / (1 << 20) as f64,
                st.checkpoint_bytes as f64 / (1 << 20) as f64,
                ms,
                ix.map_bytes as f64 * 1024.0 / (gib << 30) as f64,
            );
        }
        // Read cost: 4 KiB random reads on the aged chunks (page cache warm).
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut n = 0u64;
        while t.elapsed().as_secs_f64() < secs {
            let k = key(rng.random_range(0..objects));
            let off = rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64;
            let s = Instant::now();
            std::hint::black_box(sh.read(&k, off, BLOCK as u64).unwrap());
            lat.0.push(s.elapsed());
            n += 1;
        }
        println!(
            "\nReads with dense maps {}: {:.0} 4 KiB reads/s from the page cache, p50 {:.1} µs, p99 {:.1} µs.\n",
            if dense { "on" } else { "off" },
            n as f64 / t.elapsed().as_secs_f64(),
            lat.pct(0.5),
            lat.pct(0.99)
        );
        if !dense {
            println!(
                "| Dense maps | overwrites | runs | dense chunks | block maps MiB | RSS MiB | checkpoint MiB | checkpoint ms | block maps GiB per TiB |"
            );
            println!("|---|---|---|---|---|---|---|---|---|");
        }
        drop(sh);
    }

    log_size_sweep();

    println!("### Commit latency while checkpoints run: whole against fuzzy (memory device)\n");
    println!(
        "2 GiB of 4 MiB chunks, aged by one full pass of random 4 KiB overwrites (dense maps on), then {secs} s of batches of 32 random 4 KiB overwrites. A 16 MiB log makes checkpoints frequent. \"Whole\" writes each checkpoint in one round (as before); \"fuzzy N\" writes N bytes per round.\n"
    );
    println!(
        "| Checkpoint | commits | checkpoints | slices | forced | p50 µs | p99 µs | p99.9 µs | max µs | metadata bytes per write |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|");
    for (label, slice) in [
        ("whole", usize::MAX),
        ("fuzzy 1 MiB", 1 << 20),
        ("fuzzy 256 KiB", 256 * 1024),
        ("fuzzy 64 KiB", 64 * 1024),
    ] {
        let gib = 2u64;
        let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new((gib + 1) << 30));
        format(
            &dev,
            &DeviceConfig {
                device_id: 1,
                cluster_id: 1,
                shards: 1,
                log_blocks: Some(4096),
                ..Default::default()
            },
        )
        .unwrap();
        let mut sh = open(&dev).unwrap().1.pop().unwrap();
        sh.set_defer_max(0);
        let mut rng = SmallRng::seed_from_u64(5);
        fill(&mut sh, objects);
        overwrite(&mut sh, &mut rng, objects, objects * OBJ_BLOCKS);
        sh.set_checkpoint_slice(slice);
        let before = sh.stats();
        let data = vec![0xa5u8; BLOCK];
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        while t.elapsed().as_secs_f64() < secs {
            let lists = (0..32)
                .map(|_| OpList {
                    key: key(rng.random_range(0..objects)),
                    ops: vec![Op::Write {
                        off: rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64,
                        data: data.clone().into(),
                        crcs: None,
                    }],
                })
                .collect();
            let s = Instant::now();
            sh.commit(lists).unwrap();
            lat.0.push(s.elapsed());
        }
        let st = sh.stats();
        let max = lat.0.iter().max().unwrap().as_secs_f64() * 1e6;
        let writes = lat.0.len() as u64 * 32;
        let meta = (st.log_blocks_written - before.log_blocks_written) * BLOCK as u64
            + (st.checkpoint_bytes_written - before.checkpoint_bytes_written);
        println!(
            "| {label} | {} | {} | {} | {} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} |",
            lat.0.len(),
            st.checkpoints - before.checkpoints,
            st.checkpoint_slices - before.checkpoint_slices,
            st.checkpoint_forced - before.checkpoint_forced,
            lat.pct(0.5),
            lat.pct(0.99),
            lat.pct(0.999),
            max,
            meta as f64 / writes as f64
        );
    }
    println!();

    println!("### Checkpoint pause against data size (whole-index checkpoint, I3)\n");
    println!("| Data | state | dense maps | checkpoint MiB | pause ms |");
    println!("|---|---|---|---|---|");
    for gib in [1u64, 4] {
        let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
        for dense in [false, true] {
            let mut sh = scratch_shard(&path, gib + 1, dense);
            let mut rng = SmallRng::seed_from_u64(11);
            fill(&mut sh, objects);
            for (label, extra) in [("sequential", 0u64), ("aged 1x", objects * OBJ_BLOCKS)] {
                overwrite(&mut sh, &mut rng, objects, extra);
                let t = Instant::now();
                sh.checkpoint().unwrap();
                let ms = t.elapsed().as_secs_f64() * 1e3;
                println!(
                    "| {gib} GiB | {label} | {} | {:.1} | {:.0} |",
                    if dense { "on" } else { "off" },
                    sh.stats().checkpoint_bytes as f64 / (1 << 20) as f64,
                    ms
                );
            }
        }
    }
    let _ = std::fs::remove_file(&path);
}

fn proc_io(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix(field).and_then(|v| v.trim().parse().ok()))
        .unwrap_or(0)
}

/// G13 baseline: the index's update pattern on redb, a copy-on-write
/// B+tree, on a file on the same disk. 2 GiB of data's worth of block-map
/// entries (524,288), then random updates in transactions of 32 (group
/// commit), made durable each time.
fn redb_suite(dir: &Path, secs: f64) {
    use redb::{Database, Durability, TableDefinition};
    const MAP: TableDefinition<u64, u64> = TableDefinition::new("blockmap");
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("hs-redb.db");
    let _ = std::fs::remove_file(&path);
    let db = Database::create(&path).unwrap();
    let entries = 524_288u64;
    {
        let tx = db.begin_write().unwrap();
        {
            let mut t = tx.open_table(MAP).unwrap();
            for k in 0..entries {
                t.insert(k, k << 32).unwrap();
            }
        }
        tx.commit().unwrap();
    }
    println!(
        "| Store | updates per commit | commits/s | updates/s | p50 µs | p99 µs | bytes written per update |"
    );
    println!("|---|---|---|---|---|---|---|");
    for batch in [1usize, 32] {
        let mut rng = SmallRng::seed_from_u64(1);
        let wchar0 = proc_io("wchar:");
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut updates = 0u64;
        while t.elapsed().as_secs_f64() < secs {
            let s = Instant::now();
            let mut tx = db.begin_write().unwrap();
            let _ = tx.set_durability(Durability::Immediate);
            {
                let mut tab = tx.open_table(MAP).unwrap();
                for _ in 0..batch {
                    let k = rng.random_range(0..entries);
                    tab.insert(k, (rng.random::<u32>() as u64) << 32 | 7)
                        .unwrap();
                }
            }
            tx.commit().unwrap();
            lat.0.push(s.elapsed());
            updates += batch as u64;
        }
        let el = t.elapsed();
        let wbytes = proc_io("wchar:") - wchar0;
        println!(
            "| redb (copy-on-write B+tree), fsync per commit | {batch} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} |",
            lat.0.len() as f64 / el.as_secs_f64(),
            updates as f64 / el.as_secs_f64(),
            lat.pct(0.5),
            lat.pct(0.99),
            wbytes as f64 / updates as f64
        );
    }
    drop(db);
    let _ = std::fs::remove_file(&path);
    // The engine on the same disk: same update pattern, but each update is
    // also a 4 KiB data write (the redb rows are metadata only).
    let path = dir.join("hs-engine.img");
    let gib = 2u64;
    let objects = (gib << 30) / (OBJ_BLOCKS * BLOCK as u64);
    let mut sh = scratch_shard(&path, gib + 1, true);
    let mut rng = SmallRng::seed_from_u64(2);
    fill(&mut sh, objects);
    for batch in [1usize, 32] {
        let before = sh.stats();
        let data = vec![0xa5u8; BLOCK];
        let mut lat = Lat(Vec::new());
        let t = Instant::now();
        let mut updates = 0u64;
        while t.elapsed().as_secs_f64() < secs {
            let lists = (0..batch)
                .map(|_| OpList {
                    key: key(rng.random_range(0..objects)),
                    ops: vec![Op::Write {
                        off: rng.random_range(0..OBJ_BLOCKS) * BLOCK as u64,
                        data: data.clone().into(),
                        crcs: None,
                    }],
                })
                .collect();
            let s = Instant::now();
            sh.commit(lists).unwrap();
            lat.0.push(s.elapsed());
            updates += batch as u64;
        }
        let el = t.elapsed();
        let st = sh.stats();
        let meta = (st.log_blocks_written - before.log_blocks_written) * BLOCK as u64
            + (st.checkpoint_bytes_written - before.checkpoint_bytes_written);
        println!(
            "| hyperstor engine (log + fuzzy checkpoint), one flush per commit, with the 4 KiB data | {batch} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} (metadata only) |",
            lat.0.len() as f64 / el.as_secs_f64(),
            updates as f64 / el.as_secs_f64(),
            lat.pct(0.5),
            lat.pct(0.99),
            meta as f64 / updates as f64
        );
    }
    drop(sh);
    let _ = std::fs::remove_file(&path);
}

/// How long writes stall when a primary's node dies: a client writes one
/// volume continuously; its chunk 0's primary node is stopped; the gap is
/// from the stop to the first write that succeeds after it. Data for D40
/// (peer reports would shorten detection).
fn failover_suite() {
    use hyperstor_daemon::*;
    use hyperstor_meta::{ClusterMap, replicated_pool};
    println!("| Map lease | down after | peer timeout | stall p50 ms | stall max ms | runs |");
    println!("|---|---|---|---|---|---|");
    for (lease_ms, down_ms, peer_ms) in [
        (2000u64, 3000u64, 0u64),
        (2000, 3000, 1000),
        (600, 800, 0),
        (600, 800, 300),
        (500, 700, 0),
        (500, 700, 300),
    ] {
        let mut stalls = Vec::new();
        for run in 0..3u64 {
            let meta_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let meta = meta_l.local_addr().unwrap();
            let mut map = ClusterMap::new(1);
            let mut listeners = Vec::new();
            for n in 0..4u32 {
                let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                map.add_node(n, &[l.local_addr().unwrap()], 0);
                listeners.push(l);
            }
            map.add_pool(hyperstor_meta::PoolInfo {
                autoscale: false,
                ..replicated_pool(1, "vol", 3, 64)
            });
            map.recompute();
            let probe = map.clone();
            std::thread::spawn(move || {
                hyperstor_reactor::block_on(async move {
                    let m = hyperstor_meta::Meta::with_lease(map, Duration::from_millis(lease_ms));
                    hyperstor_reactor::spawn(m.clone().liveness(Duration::from_millis(down_ms)));
                    hyperstor_reactor::spawn(m.clone().publisher());
                    hyperstor_meta::serve(hyperstor_reactor::net::TcpListener::from_std(meta_l), m)
                        .await
                })
            });
            let mut nodes: Vec<Option<NodeHandle>> = listeners
                .into_iter()
                .enumerate()
                .map(|(n, l)| {
                    Some(start(NodeConfig {
                        no_discard: Vec::new(),
                        endpoints: Vec::new(),
                        networks: Vec::new(),
                        push_part_bytes: 0,
                        stray_grace: std::time::Duration::ZERO,
                        io_timeout: std::time::Duration::ZERO,
                        read_timeout: std::time::Duration::ZERO,
                        index_cache: 0,
                        perf_every: std::time::Duration::ZERO,
                        usage_every: std::time::Duration::ZERO,
                        commit_delays: None,
                        pings: None,
                        older: None,
                        sealing: None,
                        tls: None,
                        kv: Default::default(),
                        partitions: None,
                        node_id: n as u32,
                        meta: vec![meta],
                        shards: vec![ShardSpec {
                            device_id: n as u32 * 1000,
                            device: DeviceSpec::Mem { bytes: 256 << 20 },
                            listener: l,
                        }],
                        cpus: Vec::new(),
                        meta_blocked: None,
                        spin: Duration::ZERO,
                        peer_timeout: Duration::from_millis(peer_ms),
                        defer_max: None,
                        scrub_interval: std::time::Duration::ZERO,
                        no_digests: false,
                    }))
                })
                .collect();
            // The volume whose chunk 0 has its primary on some node.
            let vol = 1000 + run as u128;
            let pg = hyperstor_placement::pg_of(vol, 0, 64);
            let victim = probe.devices[&probe.pg(1, pg).unwrap().primary().unwrap()].node as usize;
            let (tx, rx) = std::sync::mpsc::channel::<Instant>();
            let writer = std::thread::spawn(move || {
                hyperstor_reactor::block_on(async move {
                    let cl = hyperstor_client::Client::connect(meta, 9).await.unwrap();
                    let data = vec![1u8; 4096];
                    // Warm up, then signal and keep writing.
                    for _ in 0..50 {
                        let _ = cl.write(1, vol, 0, data.clone()).await;
                    }
                    let mut killed: Option<Instant> = None;
                    loop {
                        if killed.is_none() {
                            killed = rx.try_recv().ok();
                        }
                        let ok = cl.write(1, vol, 0, data.clone()).await.is_ok();
                        if let Some(k) = killed
                            && ok
                        {
                            return k.elapsed();
                        }
                        if killed.is_some_and(|k| k.elapsed() > Duration::from_secs(30)) {
                            return Duration::from_secs(30);
                        }
                    }
                })
            });
            std::thread::sleep(Duration::from_millis(1500));
            nodes[victim].take().unwrap().stop();
            tx.send(Instant::now()).unwrap();
            stalls.push(writer.join().unwrap().as_secs_f64() * 1e3);
            for n in nodes.into_iter().flatten() {
                n.stop();
            }
        }
        stalls.sort_by(f64::total_cmp);
        println!(
            "| {lease_ms} ms | {down_ms} ms | {} | {:.0} | {:.0} | {} |",
            if peer_ms == 0 {
                "off".to_string()
            } else {
                format!("{peer_ms} ms")
            },
            stalls[stalls.len() / 2],
            stalls[stalls.len() - 1],
            stalls.len()
        );
    }
}

/// Refilling a node that returns after a short absence (09-replication.md
/// §8.5, delta recovery): 4 nodes, 3 copies, a 256 MiB volume in 1 MiB
/// chunks. Node 3 is stopped, a share of the chunks is overwritten, and
/// node 3 is started again with its old devices. Reported: what node 3 was
/// sent, against what it holds (what a whole refill sends), and the time
/// until every PG is clean again.
fn rejoin_suite() {
    use hyperstor_daemon::*;
    use hyperstor_meta::{ClusterMap, replicated_pool};
    const CHUNK: u64 = 1 << 20;
    const CHUNKS: u64 = 256;
    println!(
        "| Chunks changed | node 3's copies | sent to node 3 MiB | whole refill MiB | until clean s |"
    );
    println!("|---|---|---|---|---|");
    for pct in [1u64, 10, 100] {
        let meta_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let meta = meta_l.local_addr().unwrap();
        let mut map = ClusterMap::new(1);
        let mut addrs = Vec::new();
        let mut listeners = Vec::new();
        for n in 0..4u32 {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            map.add_node(n, &[l.local_addr().unwrap()], 0);
            addrs.push(l.local_addr().unwrap());
            listeners.push(l);
        }
        let mut pool = replicated_pool(1, "vol", 3, 64);
        pool.autoscale = false;
        pool.chunk_size = CHUNK as u32;
        map.add_pool(pool);
        map.recompute();
        std::thread::spawn(move || {
            hyperstor_reactor::block_on(async move {
                let m = hyperstor_meta::Meta::with_lease(map, Duration::from_millis(400));
                hyperstor_reactor::spawn(m.clone().liveness(Duration::from_millis(700)));
                hyperstor_reactor::spawn(m.clone().publisher());
                hyperstor_meta::serve(hyperstor_reactor::net::TcpListener::from_std(meta_l), m)
                    .await
            })
        });
        let node = |n: u32, device: DeviceSpec, l: std::net::TcpListener| {
            start(NodeConfig {
                no_discard: Vec::new(),
                endpoints: Vec::new(),
                networks: Vec::new(),
                push_part_bytes: 0,
                stray_grace: std::time::Duration::ZERO,
                io_timeout: std::time::Duration::ZERO,
                read_timeout: std::time::Duration::ZERO,
                index_cache: 0,
                perf_every: std::time::Duration::ZERO,
                usage_every: std::time::Duration::ZERO,
                commit_delays: None,
                pings: None,
                older: None,
                sealing: None,
                tls: None,
                kv: Default::default(),
                partitions: None,
                node_id: n,
                meta: vec![meta],
                shards: vec![ShardSpec {
                    device_id: n * 1000,
                    device,
                    listener: l,
                }],
                cpus: Vec::new(),
                meta_blocked: None,
                spin: Duration::ZERO,
                peer_timeout: Duration::ZERO,
                defer_max: None,
                scrub_interval: Duration::ZERO,
                no_digests: false,
            })
        };
        let mut nodes: Vec<Option<NodeHandle>> = listeners
            .into_iter()
            .enumerate()
            .map(|(n, l)| Some(node(n as u32, DeviceSpec::Mem { bytes: 512 << 20 }, l)))
            .collect();
        let clean = |cl: &std::rc::Rc<hyperstor_client::Client>| {
            let cl = cl.clone();
            async move {
                loop {
                    cl.refresh_map().await.unwrap();
                    if cl.map().pgs.values().all(|p| p.acting == p.up) {
                        return;
                    }
                    hyperstor_reactor::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        let held = std::thread::spawn(move || {
            hyperstor_reactor::block_on(async move {
                let cl = hyperstor_client::Client::connect(meta, 9).await.unwrap();
                cl.write(1, 1, 0, vec![1u8; (CHUNKS * CHUNK) as usize])
                    .await
                    .unwrap();
                clean(&cl).await;
                let m = cl.map();
                (0..CHUNKS)
                    .filter(|c| {
                        m.pg(1, hyperstor_placement::pg_of(1, *c, 64))
                            .unwrap()
                            .acting
                            .iter()
                            .any(|d| m.devices[d].node == 3)
                    })
                    .count() as u64
            })
        })
        .join()
        .unwrap();
        let devs: Vec<_> = nodes[3]
            .take()
            .unwrap()
            .stop()
            .into_iter()
            .map(|d| d.unwrap())
            .collect();
        let changed = (CHUNKS * pct).div_ceil(100);
        std::thread::spawn(move || {
            hyperstor_reactor::block_on(async move {
                let cl = hyperstor_client::Client::connect(meta, 10).await.unwrap();
                loop {
                    cl.refresh_map().await.unwrap();
                    if !cl.map().nodes[&3].up {
                        break;
                    }
                    hyperstor_reactor::time::sleep(Duration::from_millis(20)).await;
                }
                // Spread over the volume: every (100 / pct)-th chunk.
                let step = CHUNKS / changed;
                for i in 0..changed {
                    cl.write(1, 1, i * step * CHUNK, vec![2u8; CHUNK as usize])
                        .await
                        .unwrap();
                }
                clean(&cl).await;
            })
        })
        .join()
        .unwrap();
        let back = Instant::now();
        let l = std::net::TcpListener::bind(addrs[3]).unwrap();
        nodes[3] = Some(node(3, DeviceSpec::Existing(devs[0].clone()), l));
        std::thread::spawn(move || {
            hyperstor_reactor::block_on(async move {
                let cl = hyperstor_client::Client::connect(meta, 11).await.unwrap();
                loop {
                    cl.refresh_map().await.unwrap();
                    let m = cl.map();
                    if m.nodes[&3].up && m.pgs.values().all(|p| p.acting == p.up) {
                        return;
                    }
                    hyperstor_reactor::time::sleep(Duration::from_millis(20)).await;
                }
            })
        })
        .join()
        .unwrap();
        let took = back.elapsed();
        let sent: u64 = nodes[3].as_ref().unwrap().metrics[0]
            .1
            .push_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        println!(
            "| {changed} of {CHUNKS} ({pct}%) | {held} | {:.1} | {} | {:.2} |",
            sent as f64 / CHUNK as f64,
            held,
            took.as_secs_f64()
        );
        for n in nodes.into_iter().flatten() {
            n.stop();
        }
    }
}

/// What a digest list costs (01-implementation-notes.md I57): the time to
/// list one PG and digest every object in it, from the index alone, by
/// object count and size. Delta recovery and scrub pay this on each
/// member, where a PG log would pay per missed write.
fn digest_suite() {
    println!("| Objects in the PG | blocks each | list and digest ms | µs per object |");
    println!("|---|---|---|---|");
    // At most about 2 GiB of memory device per row.
    for (objects, blocks) in [(10_000u64, 1u64), (100_000, 1), (1_000, 256), (500, 1024)] {
        let bytes = objects * blocks * BLOCK as u64 * 5 / 4 + (512 << 20);
        let dev: Arc<dyn BlockDev> =
            Arc::new(MemDev::new(bytes.div_ceil(BLOCK as u64) * BLOCK as u64));
        format(
            &dev,
            &DeviceConfig {
                device_id: 1,
                cluster_id: 1,
                shards: 1,
                log_blocks: None,
                ..Default::default()
            },
        )
        .unwrap();
        let mut sh = open(&dev).unwrap().1.pop().unwrap();
        let data = vec![0x5au8; (blocks * BLOCK as u64) as usize];
        let key = |i: u64| ObjKey::new(1, 0, Namespace::Vol, i.to_le_bytes().to_vec(), 0);
        let per = (sh.max_list_bytes() / data.len().max(1)).clamp(1, 64) as u64;
        for start in (0..objects).step_by(per as usize) {
            let lists = (start..(start + per).min(objects))
                .map(|i| OpList {
                    key: key(i),
                    ops: vec![Op::Write {
                        off: 0,
                        data: data.clone().into(),
                        crcs: None,
                    }],
                })
                .collect();
            sh.commit(lists).unwrap();
        }
        let t = Instant::now();
        let n = sh.list_pg(1, 0).iter().filter_map(|k| sh.digest(k)).count() as u64;
        let el = t.elapsed();
        assert_eq!(n, objects);
        println!(
            "| {objects} | {blocks} | {:.1} | {:.2} |",
            el.as_secs_f64() * 1e3,
            el.as_secs_f64() * 1e6 / objects as f64
        );
    }
}

/// Recovery time against log length: a 1 GiB log on a memory device is
/// filled with redirect-on-write records (checkpoints held off), then the
/// shard is dropped without a clean stop and opened again. Data for the
/// log-size side of 05-decision-log.md point 11.
fn replay_suite() {
    println!(
        "| Log replayed | records | writes replayed | open (recovery) ms | writes per second of replay |"
    );
    println!("|---|---|---|---|---|");
    for fill_mib in [64u64, 256, 700] {
        let dev: Arc<dyn BlockDev> = Arc::new(MemDev::new(3 << 30));
        format(
            &dev,
            &DeviceConfig {
                device_id: 1,
                cluster_id: 1,
                shards: 1,
                log_blocks: Some(262_144),
                ..Default::default()
            },
        )
        .unwrap();
        let mut sh = open(&dev).unwrap().1.pop().unwrap();
        sh.set_defer_max(0);
        let objects = 64u64;
        fill(&mut sh, objects);
        // No slice budget: the checkpoint doesn't progress until it would
        // be forced at three quarters of the log.
        sh.set_checkpoint_slice(0);
        let mut rng = SmallRng::seed_from_u64(3);
        let start = sh.stats();
        let mut writes = 0u64;
        while (sh.stats().log_blocks_written - start.log_blocks_written) * (BLOCK as u64)
            < fill_mib << 20
        {
            overwrite(&mut sh, &mut rng, objects, 32 * 64);
            writes += 32 * 64;
        }
        let st = sh.stats();
        assert_eq!(st.checkpoint_forced, 0);
        let replayed = st.log_used_blocks * BLOCK as u64;
        let records = st.records - start.records;
        drop(sh);
        let t = Instant::now();
        let sh = open(&dev).unwrap().1.pop().unwrap();
        let ms = t.elapsed().as_secs_f64() * 1e3;
        drop(sh);
        println!(
            "| {:.0} MiB | {records} | {writes} | {ms:.0} | {:.0} |",
            replayed as f64 / (1 << 20) as f64,
            writes as f64 / (ms / 1e3)
        );
    }
}

/// The map service's commit latency (I341): three members over loopback
/// TCP, their stores and logs under `dir` (on the disk being measured),
/// the leader committing map changes one after another, with checkpointed
/// applies (glidex D31) off and on, back to back. Two kinds of change: the
/// map's head alone (an epoch), and a device out or in, which moves PGs.
fn map_commit_suite(dir: &Path, n: usize) {
    use hyperstor_meta::replica::{self, Commit, Config, Member};
    use hyperstor_meta::{ClusterMap, replicated_pool};
    let map_of = |nodes: u32, devices: u32, pgs: u32| {
        let mut map = ClusterMap::new(1);
        for node in 0..nodes {
            let addrs: Vec<std::net::SocketAddr> = (0..devices)
                .map(|d| ([127, 0, 0, 1], 20000 + (node * devices + d) as u16).into())
                .collect();
            map.add_node(node, &addrs, node % 4);
        }
        for pool in 1..=3 {
            map.add_pool(hyperstor_meta::PoolInfo {
                autoscale: false,
                ..replicated_pool(pool, &format!("p{pool}"), 3, pgs)
            });
        }
        map.recompute();
        map
    };
    println!(
        "| Checkpointed applies | Map | Change | Commits | p50 ms | p99 ms | max ms | per s |"
    );
    println!("|---|---|---|---|---|---|---|---|");
    for (label, nodes, devices, pgs) in [
        ("4 nodes, 3x128 PGs", 4, 2, 128),
        ("32 nodes, 3x2048 PGs", 32, 8, 2048),
    ] {
        for checkpointed in [false, true] {
            let base = dir.join(format!("mapcommit-{nodes}-{checkpointed}"));
            let _ = std::fs::remove_dir_all(&base);
            let listeners: Vec<_> = (0..3)
                .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
                .collect();
            let members: Vec<Member> = listeners
                .iter()
                .enumerate()
                .map(|(i, l)| Member {
                    id: i as u64 + 1,
                    raft: l.local_addr().unwrap(),
                    map: ([127, 0, 0, 1], 1).into(),
                })
                .collect();
            let mut keep = Vec::new();
            let replicas: Vec<_> = listeners
                .into_iter()
                .enumerate()
                .map(|(i, l)| {
                    let (to, from) = hyperstor_reactor::chan::channel();
                    keep.push(from);
                    let mut settings = replica::settings();
                    settings.checkpointed_applies = checkpointed;
                    replica::spawn(
                        Config {
                            id: i as u64 + 1,
                            members: members.clone(),
                            dir: base.join(format!("m{}", i + 1)),
                            tls: None,
                            settings,
                            backup: None,
                            restore: None,
                        },
                        l,
                        to,
                    )
                    .unwrap()
                })
                .collect();
            let commit = |r: &replica::Replica, map: &ClusterMap| -> Result<(), String> {
                let (reply, rx) = hyperstor_reactor::chan::oneshot();
                r.commits
                    .send(Commit {
                        map: map.clone(),
                        reply,
                    })
                    .map_err(|_| "stopped".to_string())?;
                hyperstor_reactor::block_on(rx.recv()).unwrap_or(Err("dropped".into()))
            };
            let mut map = map_of(nodes, devices, pgs);
            // The leader: the member whose commit goes through.
            let t = Instant::now();
            let leader = loop {
                if let Some(l) = replicas.iter().find(|r| commit(r, &map).is_ok()) {
                    break l;
                }
                assert!(t.elapsed() < Duration::from_secs(20), "no leader");
                std::thread::sleep(Duration::from_millis(50));
            };
            let device = *map.devices.keys().next().unwrap();
            for change in ["epoch", "device out/in"] {
                let mut lat = Lat(Vec::with_capacity(n));
                let t = Instant::now();
                for i in 0..n {
                    map.epoch += 1;
                    if change != "epoch" {
                        map.devices.get_mut(&device).unwrap().up_in = i % 2 == 1;
                        map.recompute();
                    }
                    let s = Instant::now();
                    commit(leader, &map).unwrap();
                    lat.0.push(s.elapsed());
                }
                let el = t.elapsed();
                let max = lat.0.iter().max().unwrap().as_secs_f64() * 1e3;
                println!(
                    "| {} | {label} | {change} | {n} | {:.2} | {:.2} | {max:.2} | {:.0} |",
                    if checkpointed { "on" } else { "off" },
                    lat.pct(0.5) / 1e3,
                    lat.pct(0.99) / 1e3,
                    n as f64 / el.as_secs_f64()
                );
            }
            drop(replicas);
            drop(keep);
            let _ = std::fs::remove_dir_all(&base);
        }
    }
}

/// The cost of the walk primaries make every 30 s (D155, D335): D155's
/// sum of blocks alone, as before, and the walk that also lays each
/// chunk's versions over each other, on one PG's index in memory, a slice
/// of 4,096 objects at a time as on a reactor. Prints the whole walk's
/// time and its longest slice, the stall a request could wait behind.
fn space_walk() {
    use hyperstor_daemon::space::{SLICE, Walk};
    use hyperstor_engine::index::{BlockMap, Index, Object};
    use hyperstor_proto::space::Heads;
    // 4 MiB chunks (1,024 blocks): written whole (one run), written in
    // 8-block pieces (64 runs), or every other block (a dense map); a
    // third of chunks with two older versions (snapshots).
    type Fill = fn(&mut BlockMap, &mut u64);
    let shapes: [(&str, Fill); 3] = [
        ("whole", |m, pb| {
            m.map(0, *pb, &[0; 1024]);
            *pb += 1024;
        }),
        ("64 runs", |m, pb| {
            for r in 0..64 {
                m.map(r * 16, *pb, &[0; 8]);
                *pb += 8;
            }
        }),
        ("dense", |m, pb| {
            for b in 0..512 {
                m.map(b * 2, *pb, &[0]);
                *pb += 1;
            }
            m.rebalance(&Default::default(), 0, 1024);
        }),
    ];
    println!(
        "| chunks | shape | objects | D155 sum | sum and overlay | longest slice before | after |"
    );
    println!("|---|---|---|---|---|---|---|");
    for chunks in [10_000u64, 100_000] {
        for (shape, fill) in shapes {
            let mut index = Index::default();
            let mut pb = 1u64 << 20;
            for c in 0..chunks {
                let versions = if c % 3 == 0 { 3 } else { 1 };
                for v in 0..versions {
                    let mut name = ((c % 500) as u128 + 1).to_be_bytes().to_vec();
                    name.extend_from_slice(&c.to_be_bytes());
                    let mut o = Object::default();
                    fill(&mut o.blocks, &mut pb);
                    index
                        .objects
                        .insert(ObjKey::new(1, 0, Namespace::Vol, name, v), o);
                }
            }
            let objects = index.objects.len();
            let heads = Heads::new();
            // Before: D155's walk (the engine's pg_blocks, on the index).
            let before = || {
                let (t, mut longest, mut after, mut total) =
                    (Instant::now(), Duration::ZERO, None::<ObjKey>, 0u64);
                loop {
                    let s = Instant::now();
                    use std::ops::Bound;
                    let lo = match &after {
                        Some(k) => Bound::Excluded(k.clone()),
                        None => Bound::Unbounded,
                    };
                    let mut last = None;
                    let mut done = true;
                    for (n, (k, o)) in index.objects.range((lo, Bound::Unbounded)).enumerate() {
                        if n == SLICE {
                            done = false;
                            break;
                        }
                        total += o.block_count();
                        last = Some(k.clone());
                    }
                    longest = longest.max(s.elapsed());
                    if done {
                        std::hint::black_box(total);
                        return (t.elapsed(), longest);
                    }
                    after = last;
                }
            };
            let after_walk = || {
                let (t, mut longest, mut after) = (Instant::now(), Duration::ZERO, None);
                let mut w = Walk::default();
                loop {
                    let s = Instant::now();
                    let next = w.step(&index, 1, 0, after.as_ref(), SLICE, &heads);
                    longest = longest.max(s.elapsed());
                    match next {
                        Some(k) => after = Some(k),
                        None => {
                            std::hint::black_box(w.branches());
                            return (t.elapsed(), longest);
                        }
                    }
                }
            };
            // The best of five of each.
            let best = |f: &dyn Fn() -> (Duration, Duration)| {
                (0..5).map(|_| f()).min().expect("five runs")
            };
            let (b, bl) = best(&before);
            let (a, al) = best(&after_walk);
            println!(
                "| {chunks} | {shape} | {objects} | {:.1} ms | {:.1} ms | {:.2} ms | {:.2} ms |",
                b.as_secs_f64() * 1e3,
                a.as_secs_f64() * 1e3,
                bl.as_secs_f64() * 1e3,
                al.as_secs_f64() * 1e3
            );
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let secs: f64 = std::env::var("HS_BENCH_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3.0);
    match args.get(1).map(String::as_str) {
        Some("commit") => {
            // hyperstor-bench commit <file> [size_gib] (#248, G57)
            let path = Path::new(args.get(2).expect("file path"));
            let gib: u64 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(2);
            preallocate(path, gib << 30);
            commit_suite(path, secs);
        }
        Some("engine") | Some("raw") => {
            let path = Path::new(args.get(2).expect("file path"));
            let gib: u64 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(2);
            preallocate(path, gib << 30);
            let dev = UringDev::open(path, true, None, 256).expect("open O_DIRECT");
            header();
            if args[1] == "raw" {
                raw_suite(&dev, secs);
            } else {
                engine_suite(Arc::new(dev), "engine (uring, O_DIRECT)", secs);
            }
        }
        Some("mem") => {
            header();
            engine_suite(Arc::new(MemDev::new(1 << 30)), "engine (memory)", secs);
        }
        Some("placement") => {
            use hyperstor_placement::*;
            let mut devs = Vec::new();
            for i in 0..1024u32 {
                devs.push(Device {
                    id: i,
                    host: i / 8,
                    rack: i / 128,
                    weight: 1.0,
                    class: "nvme".into(),
                    up_in: true,
                    hdd: false,
                });
            }
            for (domain, name) in [(Domain::Host, "host"), (Domain::Rack, "rack")] {
                let rule = Rule {
                    pool: 1,
                    size: 3,
                    domain,
                    classes: Vec::new(),
                    no_hdd: false,
                    added: Vec::new(),
                    removed: Vec::new(),
                };
                let topo = Topology::new(&rule, &devs);
                let t = Instant::now();
                let mut n = 0u32;
                while t.elapsed() < Duration::from_secs_f64(secs) {
                    std::hint::black_box(topo.place(n));
                    n += 1;
                }
                println!(
                    "placement, 1024 devices / 128 hosts / 8 racks, 3 copies by {name}: {:.0} PGs/s ({:.1} µs each)",
                    n as f64 / t.elapsed().as_secs_f64(),
                    t.elapsed().as_secs_f64() * 1e6 / n as f64
                );
            }
        }
        Some("cluster") => {
            // hyperstor-bench cluster mem|<dir> [reactors per node]
            let where_ = args.get(2).cloned().unwrap_or_else(|| "mem".into());
            let reactors: u32 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1);
            cluster_suite(&where_, reactors, secs);
        }
        Some("layout") => {
            // hyperstor-bench layout: the on-device index's leaf formats
            // on the engine's real block maps (D43, point 99)
            layout::suite();
        }
        Some("open") => {
            // hyperstor-bench open: how long a shard takes to open, phase
            // by phase (M4)
            open::suite();
        }
        Some("snapshots") => {
            // hyperstor-bench snapshots: version objects against ranges
            // shared with reference counts (D10, D44; #299)
            versions::snapshot_suite();
        }
        Some("metadata") => {
            // hyperstor-bench metadata: pages a copy-on-write B+tree and a
            // Bε-tree write per update, checkpointed over the log (D44, G15)
            versions::meta_suite();
        }
        Some("slotted") => {
            // hyperstor-bench slotted: what inner nodes ready for the
            // Bε-tree cost a lookup (point 378)
            versions::slotted_suite();
        }
        Some("fingerprint") => {
            // hyperstor-bench fingerprint [FILE...]: hash and lz4 costs
            // per 4 KiB block, and lz4's ratio on the files (34-dedup.md)
            fingerprint::suite(&args[2..]);
        }
        Some("kvcount") => {
            // hyperstor-bench kvcount PATH: key-value entries per PG on a
            // copy of a device (point 375); never a live device
            kvcount::suite(args.get(2).expect("hyperstor-bench kvcount PATH"));
        }
        Some("lookup") => {
            // hyperstor-bench lookup: a page table against swizzled
            // pointers on each step down the index (M6)
            layout::lookup_suite();
        }
        Some("adminload") => {
            // hyperstor-bench adminload (G17)
            adminload_suite(secs);
        }
        Some("smartpoll") => {
            // hyperstor-bench smartpoll <map service address> <pool> (G54)
            let meta = args
                .get(2)
                .and_then(|a| a.parse().ok())
                .expect("map service address");
            let pool = args.get(3).and_then(|p| p.parse().ok()).expect("pool");
            smart_poll_suite(meta, pool, secs);
        }
        Some("remote") => {
            // hyperstor-bench remote <map service address>
            let meta = args
                .get(2)
                .and_then(|a| a.parse().ok())
                .expect("map service address");
            header();
            client_workload(meta, &format!("remote {meta}"), secs, cpus::for_run(1)[0]);
        }
        Some("decisions") => {
            // hyperstor-bench decisions <scratch dir with 6 GiB free>
            decisions_suite(Path::new(args.get(2).expect("scratch directory")), secs);
        }
        Some("logsize") => {
            log_size_sweep();
        }
        Some("paged") => {
            paged_sweep();
        }
        Some("replay") => {
            replay_suite();
        }
        Some("failover") => {
            failover_suite();
        }
        Some("rejoin") => {
            rejoin_suite();
        }
        Some("digest") => {
            digest_suite();
        }
        Some("redb") => {
            // hyperstor-bench redb <scratch dir>: G13 baseline
            redb_suite(Path::new(args.get(2).expect("scratch directory")), secs);
        }
        Some("mapcommit") => {
            // hyperstor-bench mapcommit <scratch dir on the disk> [commits]
            let n = args.get(3).map_or(500, |v| v.parse().unwrap());
            map_commit_suite(Path::new(args.get(2).expect("scratch directory")), n);
        }
        Some("index") => {
            // hyperstor-bench index <file on a filesystem with 2 GiB free>
            index_suite(Path::new(args.get(2).expect("scratch file path")));
        }
        Some("crc") => {
            let data = vec![7u8; 1 << 20];
            let t = Instant::now();
            let mut n = 0u64;
            let mut acc = 0u32;
            while t.elapsed() < Duration::from_secs_f64(secs) {
                acc ^= hyperstor_codec::crc32c(&data);
                n += 1;
            }
            std::hint::black_box(acc);
            println!(
                "CRC32C: {:.2} GB/s",
                (n << 20) as f64 / t.elapsed().as_secs_f64() / 1e9
            );
            // Both libraries, on the engine's and the protocol's unit (one
            // CRC a 4 KiB block) and on 1 MiB calls, over a buffer that
            // stays in cache and one that doesn't (D298).
            use hyperstor_codec::Crc32cImpl;
            println!("chosen for this CPU: {}", Crc32cImpl::chosen().name());
            let mut x = 0x9e37_79b9_7f4a_7c15u64;
            let big: Vec<u8> = (0..(64usize << 20))
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect();
            for lib in [Crc32cImpl::Crate, Crc32cImpl::Fast] {
                for (what, size, region) in [
                    ("4 KiB blocks of 64 KiB", 4096usize, 64usize << 10),
                    ("4 KiB blocks of 64 MiB", 4096, 64 << 20),
                    ("1 MiB calls over 64 MiB", 1 << 20, 64 << 20),
                ] {
                    let t = Instant::now();
                    let (mut n, mut at, mut acc) = (0u64, 0usize, 0u32);
                    while t.elapsed() < Duration::from_secs_f64(secs) {
                        for _ in 0..16 {
                            acc ^= hyperstor_codec::crc32c_with(
                                lib,
                                std::hint::black_box(&big[at..at + size]),
                            );
                            at = (at + size) % region;
                            n += 1;
                        }
                    }
                    std::hint::black_box(acc);
                    let e = t.elapsed().as_secs_f64();
                    println!(
                        "{:8}, {what}: {:.2} GB/s, {:.0} ns a call",
                        lib.name(),
                        (n * size as u64) as f64 / e / 1e9,
                        e * 1e9 / n as f64
                    );
                }
            }
        }
        Some("space-walk") => space_walk(),
        // G69 (30-data-path-tls.md §33.10): the cost of encryption.
        Some("tls-certs") => tls::certs(Path::new(args.get(2).expect("tls-certs DIR"))),
        Some("tls-serve") => tls::serve(
            args.get(2)
                .and_then(|a| a.parse().ok())
                .expect("tls-serve ADDR DIR"),
            Path::new(args.get(3).expect("tls-serve ADDR DIR")),
        ),
        Some("tls") => tls::client(
            args.get(2)
                .and_then(|a| a.parse().ok())
                .expect("tls ADDR DIR"),
            Path::new(args.get(3).expect("tls ADDR DIR")),
            secs,
        ),
        _ => {
            eprintln!("usage: hyperstor-bench engine|raw <file> [size_gib] | mem | crc");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// HS5b's closing measurement divides the process's CPU time by the
    /// operations: the clock counts work on any thread, and not sleep.
    #[test]
    fn cpu_time_counts_work_on_every_thread_and_not_sleep() {
        let spin = |d: Duration| {
            let t = Instant::now();
            let mut x = 0u64;
            while t.elapsed() < d {
                x = std::hint::black_box(x.wrapping_add(1));
            }
        };
        let c = cpu_time();
        std::thread::sleep(Duration::from_millis(200));
        assert!(cpu_time() - c < Duration::from_millis(50), "sleep counted");
        let c = cpu_time();
        let other = std::thread::spawn(move || spin(Duration::from_millis(200)));
        spin(Duration::from_millis(200));
        other.join().unwrap();
        let used = cpu_time() - c;
        assert!(
            used >= Duration::from_millis(300),
            "{used:?} for two threads' 400 ms"
        );
    }
}
