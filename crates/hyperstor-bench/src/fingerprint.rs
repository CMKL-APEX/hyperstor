//! Fingerprint and compression costs per 4 KiB block (34-dedup.md §37.7):
//! CRC32C (done today), xxh3-128, BLAKE3 and SHA-256, and lz4, on 256 MiB
//! of incompressible data (out of cache, as a write's data is after the
//! wire), then lz4 on the files named, for a ratio on real data. Run it
//! pinned to one CPU (`taskset -c N`). Prints timings and ratios only.

use std::time::Instant;

fn noise(n: usize) -> Vec<u8> {
    let mut x = 0x1234_5678_9abc_def1u64;
    let mut v = Vec::with_capacity(n);
    while v.len() < n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v
}

fn time(name: &str, data: &[u8], f: &dyn Fn(&[u8]) -> u64) {
    let blocks = data.len() / 4096;
    let mut acc = 0u64;
    for c in data.chunks(4096).take(2000) {
        acc ^= f(c);
    }
    let t = Instant::now();
    for _ in 0..3 {
        for c in data.chunks(4096) {
            acc ^= f(c);
        }
    }
    let ns = t.elapsed().as_nanos() as f64 / (3 * blocks) as f64;
    println!(
        "| {name} | {ns:.0} ns | {:.2} GB/s |  <!-- {acc:x} -->",
        4096.0 / ns
    );
}

pub fn suite(files: &[String]) {
    let data = noise(256 << 20);
    println!("| Per 4 KiB | Time | Rate |\n|---|---|---|");
    time("CRC32C", &data, &|b| crc32c::crc32c(b) as u64);
    time("xxh3-128", &data, &|b| {
        xxhash_rust::xxh3::xxh3_128(b) as u64
    });
    time("BLAKE3", &data, &|b| {
        u64::from_le_bytes(blake3::hash(b).as_bytes()[..8].try_into().unwrap())
    });
    time("SHA-256 (aws-lc)", &data, &|b| {
        let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, b);
        u64::from_le_bytes(d.as_ref()[..8].try_into().unwrap())
    });
    time("lz4 compress, random", &data, &|b| {
        lz4_flex::compress(b).len() as u64
    });
    let mut real = Vec::new();
    for p in files {
        if let Ok(b) = std::fs::read(p) {
            real.extend_from_slice(&b);
        }
        if real.len() > 512 << 20 {
            break;
        }
    }
    real.truncate(real.len() / 4096 * 4096);
    if real.is_empty() {
        return;
    }
    time("lz4 compress, files", &real, &|b| {
        lz4_flex::compress(b).len() as u64
    });
    let (mut inb, mut outb, mut zero) = (0u64, 0u64, 0u64);
    for c in real.chunks(4096) {
        if c.iter().all(|&x| x == 0) {
            zero += 1;
            continue;
        }
        inb += 4096;
        outb += (lz4_flex::compress(c).len() as u64).min(4096);
    }
    println!(
        "\nfiles: {} MiB, zero blocks {:.1}%, lz4 per 4 KiB block: {:.2} of the input",
        real.len() >> 20,
        zero as f64 * 100.0 / (real.len() / 4096) as f64,
        outb as f64 / inb as f64
    );
}
