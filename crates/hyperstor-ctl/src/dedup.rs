//! `hsctl dedup-estimate`: how much space deduplication and compression
//! would save on a cluster's volumes, measured without changing anything
//! (34-dedup.md §37.6).
//!
//! The scan reads each volume's blocks the way `read-volume` does, without
//! a lease, and feeds them here. Only aggregate counts leave this module:
//! no data and no fingerprints are printed or written.
//!
//! - **Physical units, not logical ones.** A clone reads its parent's
//!   blocks through the parent's branch; those blocks are stored once
//!   already. A unit's physical identity is its lineage, its place and
//!   the (branch, epoch) each of its blocks is read from, so a parent's
//!   unit read by ten clones counts once.
//! - **Sampling by content.** Only units whose fingerprint falls in a
//!   1-in-`sample` slice are kept. Identical units fall in the same slice,
//!   so the share of duplicates among the kept ones estimates the whole
//!   (as ZFS's and Ceph's dedup estimators do), with memory a `sample`th
//!   of a full table.
//! - **Scopes.** Duplicates are counted within a volume's branch, within
//!   a tenant, within a PG (what a dedup local to a device's PG could
//!   find) and across the cluster.

use std::collections::{HashMap, HashSet};

/// The unit sizes measured, in 4 KiB blocks: 4, 16 and 64 KiB.
pub const GRAINS: [u32; 3] = [1, 4, 16];
const BLOCK: usize = 4096;

/// Where one block is read from: (branch, epoch), or `None` for a hole.
pub type Source = Option<(u32, u64)>;

/// The volume a run of blocks belongs to.
#[derive(Clone, Copy, Debug)]
pub struct Owner {
    pub lineage: u128,
    /// The volume's own branch: blocks read from another are its clone
    /// parents', stored once already.
    pub branch: u32,
    pub tenant: u32,
    pub pool: u32,
    pub pg_count: u32,
    pub chunk_size: u32,
}

#[derive(Default)]
struct Grain {
    /// Kept (sampled) non-zero physical units.
    units: u64,
    /// Kept zero units: all zeros, some blocks held.
    zero_units: u64,
    /// Physical identities already counted (kept units only).
    seen: HashSet<u128>,
    /// Kept fingerprints and how often each was seen.
    distinct: HashMap<u128, u32>,
    /// (fingerprint, scope) pairs, per scope.
    by_branch: HashSet<(u128, u128)>,
    by_tenant: HashSet<(u128, u32)>,
    by_pg: HashSet<(u128, u64)>,
    /// lz4 size of each distinct kept unit, summed.
    lz4_bytes: u64,
}

/// The counts a scan gathers.
pub struct Estimate {
    sample: u64,
    grains: Vec<Grain>,
    /// Blocks of the volumes' own branches (exact).
    pub own_blocks: u64,
    /// Blocks read through a clone parent's branch (exact; a parent's
    /// block read by several clones counts once per clone).
    pub parent_blocks: u64,
    /// Bytes read (holes aren't).
    pub bytes_read: u64,
    pub volumes: u64,
}

/// The results for one unit size.
#[derive(Debug, Clone, PartialEq)]
pub struct Summary {
    pub grain_bytes: u64,
    /// Kept units, scaled to the whole: non-zero physical units.
    pub units: u64,
    pub zero_units: u64,
    /// The share of non-zero units a dedup at each scope removes.
    pub saved_branch: f64,
    pub saved_tenant: f64,
    pub saved_pg: f64,
    pub saved_cluster: f64,
    /// Kept units, unscaled: the estimate's sample size.
    pub kept: u64,
    /// Units seen twice or more, among the distinct kept ones.
    pub repeated: u64,
    /// lz4's size over the input's, for distinct units (1.0: none saved).
    pub lz4_ratio: f64,
}

fn fingerprint(data: &[u8]) -> u128 {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, data);
    u128::from_le_bytes(d.as_ref()[..16].try_into().unwrap())
}

impl Estimate {
    /// Keeps one unit in `sample` (a power of two).
    pub fn new(sample: u64) -> Self {
        assert!(sample.is_power_of_two());
        Estimate {
            sample,
            grains: GRAINS.iter().map(|_| Grain::default()).collect(),
            own_blocks: 0,
            parent_blocks: 0,
            bytes_read: 0,
            volumes: 0,
        }
    }

    /// Adds the blocks of volume `o` at volume block `first`: `data` holds
    /// `sources.len()` blocks, zeros where a source is `None`. `first` is
    /// a multiple of the largest grain, and so is `sources.len()` unless
    /// the run ends the volume.
    pub fn add(&mut self, o: &Owner, first: u64, data: &[u8], sources: &[Source]) {
        assert_eq!(data.len(), sources.len() * BLOCK);
        assert!(first.is_multiple_of(*GRAINS.last().unwrap() as u64));
        for s in sources.iter().flatten() {
            if s.0 == o.branch {
                self.own_blocks += 1;
            } else {
                self.parent_blocks += 1;
            }
        }
        let mask = self.sample - 1;
        for (gi, &g) in GRAINS.iter().enumerate() {
            let g = g as usize;
            for (u, srcs) in sources.chunks(g).enumerate() {
                if srcs.iter().all(Option::is_none) {
                    continue;
                }
                let at = u * g * BLOCK;
                let bytes = &data[at..at + srcs.len() * BLOCK];
                let fp = fingerprint(bytes);
                if (fp as u64) & mask != 0 {
                    continue;
                }
                let block = first + (u * g) as u64;
                let grain = &mut self.grains[gi];
                // The unit's physical identity: where it lives and what
                // each block is read from.
                let mut id = Vec::with_capacity(32 + srcs.len() * 12);
                id.extend_from_slice(&o.pool.to_le_bytes());
                id.extend_from_slice(&o.lineage.to_le_bytes());
                id.extend_from_slice(&block.to_le_bytes());
                for s in srcs {
                    let (b, e) = s.unwrap_or((u32::MAX, u64::MAX));
                    id.extend_from_slice(&b.to_le_bytes());
                    id.extend_from_slice(&e.to_le_bytes());
                }
                if !grain.seen.insert(fingerprint(&id)) {
                    continue;
                }
                if bytes.iter().all(|&b| b == 0) {
                    grain.zero_units += 1;
                    continue;
                }
                grain.units += 1;
                let n = grain.distinct.entry(fp).or_insert(0);
                *n += 1;
                if *n == 1 {
                    grain.lz4_bytes += lz4_flex::compress(bytes).len().min(bytes.len()) as u64;
                }
                // The branch that holds the unit: the first block's source.
                let held_by = srcs.iter().flatten().next().map_or(o.branch, |s| s.0);
                grain
                    .by_branch
                    .insert((fp, o.lineage ^ ((held_by as u128) << 96)));
                grain.by_tenant.insert((fp, o.tenant));
                let chunk = block * BLOCK as u64 / o.chunk_size.max(1) as u64;
                let pg = hyperstor_placement::pg_of(o.lineage, chunk, o.pg_count);
                grain
                    .by_pg
                    .insert((fp, ((o.pool as u64) << 32) | pg as u64));
            }
        }
    }

    pub fn summaries(&self) -> Vec<Summary> {
        GRAINS
            .iter()
            .zip(&self.grains)
            .map(|(&g, gr)| {
                let saved = |distinct: usize| {
                    if gr.units == 0 {
                        0.0
                    } else {
                        1.0 - distinct as f64 / gr.units as f64
                    }
                };
                let in_bytes = gr.distinct.len() as u64 * g as u64 * BLOCK as u64;
                Summary {
                    grain_bytes: g as u64 * BLOCK as u64,
                    units: gr.units * self.sample,
                    zero_units: gr.zero_units * self.sample,
                    saved_branch: saved(gr.by_branch.len()),
                    saved_tenant: saved(gr.by_tenant.len()),
                    saved_pg: saved(gr.by_pg.len()),
                    saved_cluster: saved(gr.distinct.len()),
                    kept: gr.units,
                    repeated: gr.distinct.values().filter(|&&n| n > 1).count() as u64,
                    lz4_ratio: if in_bytes == 0 {
                        1.0
                    } else {
                        gr.lz4_bytes as f64 / in_bytes as f64
                    },
                }
            })
            .collect()
    }

    /// The report: a table, one row per unit size.
    pub fn render(&self) -> String {
        let mut out = format!(
            "volumes {}, read {} MiB; blocks of their own branches {}, \
             read through clone parents {} (shared already)\n\
             sampled 1 in {}\n\n",
            self.volumes,
            self.bytes_read >> 20,
            self.own_blocks,
            self.parent_blocks,
            self.sample
        );
        out.push_str(&format!(
            "{:>6} {:>12} {:>12} {:>8} {:>8} {:>8} {:>8} {:>6} {:>9}\n",
            "UNIT", "UNITS", "ZERO", "BRANCH", "TENANT", "PG", "CLUSTER", "LZ4", "SAMPLED"
        ));
        for s in self.summaries() {
            out.push_str(&format!(
                "{:>6} {:>12} {:>12} {:>7.1}% {:>7.1}% {:>7.1}% {:>7.1}% {:>6.2} {:>9}\n",
                format!("{}K", s.grain_bytes / 1024),
                s.units,
                s.zero_units,
                s.saved_branch * 100.0,
                s.saved_tenant * 100.0,
                s.saved_pg * 100.0,
                s.saved_cluster * 100.0,
                s.lz4_ratio,
                s.kept,
            ));
        }
        out.push_str(
            "\nUNITS, ZERO: physical units that aren't, and are, all zeros \
             (estimated from the sample).\n\
             BRANCH..CLUSTER: the share of UNITS a dedup in that scope removes.\n\
             LZ4: compressed size over input for distinct units.\n",
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner(lineage: u128, branch: u32, tenant: u32) -> Owner {
        Owner {
            lineage,
            branch,
            tenant,
            pool: 1,
            pg_count: 64,
            chunk_size: 4 << 20,
        }
    }

    /// `n` blocks, block i filled from `seed + i` (incompressible-ish).
    fn blocks(seed: u64, n: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(n * BLOCK);
        for i in 0..n as u64 {
            let mut x = (seed + i).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            for _ in 0..BLOCK / 8 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                out.extend_from_slice(&x.to_le_bytes());
            }
        }
        out
    }

    fn own(branch: u32, n: usize) -> Vec<Source> {
        vec![Some((branch, 0)); n]
    }

    #[test]
    fn duplicates_across_volumes_count_by_scope_and_unique_data_saves_nothing() {
        let mut e = Estimate::new(1);
        // Two tenants' volumes in different lineages hold the same 64
        // blocks; a third holds other data.
        let d = blocks(1000, 64);
        e.add(&owner(1, 0, 7), 0, &d, &own(0, 64));
        e.add(&owner(2, 0, 7), 0, &d, &own(0, 64));
        e.add(&owner(3, 0, 8), 0, &d, &own(0, 64));
        e.add(&owner(4, 0, 8), 0, &blocks(5000, 64), &own(0, 64));
        let s = &e.summaries()[0];
        assert_eq!(s.units, 256);
        assert_eq!(s.saved_branch, 0.0);
        // Within tenant 7: one copy of two saved; tenant 8 likewise.
        assert!((s.saved_tenant - 128.0 / 256.0 * 0.5).abs() < 1e-9, "{s:?}");
        // Across the cluster, 3 copies of 64 become 1.
        assert!((s.saved_cluster - 128.0 / 256.0).abs() < 1e-9, "{s:?}");
        // Random data doesn't compress.
        assert!(s.lz4_ratio > 0.99, "{s:?}");
    }

    #[test]
    fn a_parents_blocks_read_by_clones_count_once_and_zeros_apart() {
        let mut e = Estimate::new(1);
        let d = blocks(1, 16);
        // The parent, branch 0; two clones (branches 1, 2) read the same
        // blocks through it, and one writes zeros over 4 of its own.
        e.add(&owner(9, 0, 1), 0, &d, &own(0, 16));
        e.add(&owner(9, 1, 1), 0, &d, &own(0, 16));
        let mut z = d.clone();
        z[..4 * BLOCK].fill(0);
        let mut src = own(0, 16);
        src[..4].fill(Some((2, 3)));
        e.add(&owner(9, 2, 1), 0, &z, &src);
        assert_eq!(e.own_blocks, 16 + 4);
        assert_eq!(e.parent_blocks, 16 + 12);
        let s = &e.summaries()[0];
        assert_eq!((s.units, s.zero_units), (16, 4));
        assert_eq!(s.saved_cluster, 0.0);
        // 16 KiB units: the zeroed one is all zeros, the rest are the
        // parent's three.
        let s = &e.summaries()[1];
        assert_eq!((s.units, s.zero_units), (4, 1));
    }

    #[test]
    fn holes_are_skipped_and_sampling_estimates_the_whole() {
        let mut e = Estimate::new(8);
        let n = 4096;
        // 4096 blocks, written twice into two volumes, and 4096 holes.
        let d = blocks(77, n);
        e.add(&owner(1, 0, 1), 0, &d, &own(0, n));
        e.add(&owner(2, 0, 1), 0, &d, &own(0, n));
        e.add(&owner(3, 0, 1), 0, &vec![0; n * BLOCK], &vec![None; n]);
        let s = &e.summaries()[0];
        assert_eq!(s.zero_units, 0);
        // About 2 * 4096; the sample is near 1024 units.
        assert!((7000..9400).contains(&s.units), "{s:?}");
        assert!((s.saved_cluster - 0.5).abs() < 1e-9, "{s:?}");
        assert_eq!(s.saved_pg, s.saved_pg.clamp(0.0, 0.5));
    }

    #[test]
    fn the_pg_scope_finds_only_duplicates_placed_together() {
        let mut e = Estimate::new(1);
        let d = blocks(3, 1024);
        // One PG: a lineage's chunk 0 and the same data again in chunk 0
        // of another branch of it (a copy written by a clone).
        let mut o = owner(5, 0, 1);
        o.chunk_size = 4 << 20;
        e.add(&o, 0, &d, &own(0, 1024));
        e.add(&owner(5, 1, 1), 0, &d, &own(1, 1024));
        let s = &e.summaries()[0];
        assert!((s.saved_pg - 0.5).abs() < 1e-9, "{s:?}");
        assert!((s.saved_branch - 0.0).abs() < 1e-9, "{s:?}");
    }
}
