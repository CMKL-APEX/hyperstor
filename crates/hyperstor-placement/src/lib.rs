//! Placement (spec/07-placement.md §5, D9, D21).
//!
//! - A chunk maps to a PG by a stable hash of its lineage and index
//!   ([`pg_of`]).
//! - A PG maps to an ordered list of devices by weighted rendezvous hashing
//!   over failure domains ([`place`]): the first entry is the preferred
//!   primary (replicated pools) or shard 0 (EC pools).
//!
//! Everything here is a pure function of its inputs and must never change
//! for a given format version: every node and client computes the same
//! placement from the same map. The hash is spelled out below rather than
//! taken from `std`, whose hashers may change between Rust releases.

/// SplitMix64's finalizer: a bijective mix of a 64-bit word.
#[inline]
pub fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A stable 64-bit hash of a sequence of words.
#[inline]
pub fn hash_words(words: &[u64]) -> u64 {
    let mut h = 0x9e37_79b9_7f4a_7c15u64;
    for &w in words {
        h = mix64(h ^ w).wrapping_add(0x9e37_79b9_7f4a_7c15);
    }
    mix64(h)
}

/// The PG of chunk `chunk` of a lineage (D21). `pg_count` must be a power
/// of two, so that doubling it later splits each PG in two (07-placement.md §5.1).
pub fn pg_of(lineage: u128, chunk: u64, pg_count: u32) -> u32 {
    assert!(
        pg_count.is_power_of_two(),
        "pg_count must be a power of two"
    );
    let h = hash_words(&[lineage as u64, (lineage >> 64) as u64, chunk]);
    (h & (pg_count as u64 - 1)) as u32
}

/// The PG of a named object: `.meta` headers, directories, S3 data,
/// KV ranges and the other objects clients name. FNV-1a of the name is
/// taken as a lineage with chunk 0 and reduced by [`pg_of`], so names and
/// chunks share one hash, and a doubled `pg_count` splits them the same
/// way (07-placement.md §5.1). The one such function: every named object
/// stored since HS1 was placed by it, so it must never change.
pub fn object_pg(name: &[u8], pg_count: u32) -> u32 {
    // FNV-1a: the same on every client and version.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name {
        h = (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    pg_of(u128::from(h), 0, pg_count)
}

/// The namespace of volume chunks (`hyperstor_engine::Namespace::Vol`).
pub const NS_VOL: u8 = 1;

/// The namespace of file chunks (`hyperstor_engine::Namespace::Fs`).
pub const NS_FS: u8 = 6;

/// A file chunk's name without its branch: lineage, inode, chunk, stripe
/// width, chunk size's log2 (D482).
pub const FS_CHUNK_NAME: usize = 35;

/// The byte after a fence's layout, where a chunk name would end or
/// carry its branch (D483).
pub const FENCE_MARK: u8 = 0xfe;

/// Bytes of a file a segment holds: each segment's chunks go round-robin
/// over its stripe group (D130).
pub const SEGMENT_SHIFT: u32 = 36;

/// A file chunk, as its name says (D482): chunk `chunk` of inode `inode`
/// in lineage `lineage`, the file's chunks `1 << shift` bytes, placed over
/// `stripe` PGs per segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileChunk {
    pub lineage: u128,
    pub inode: u64,
    pub chunk: u64,
    /// W: 1 to 256.
    pub stripe: u16,
    /// 12 (4 KiB) to 26 (64 MiB).
    pub shift: u8,
}

impl FileChunk {
    /// Its name in branch `branch` (0 adds nothing, as for volumes).
    pub fn name(&self, branch: u32) -> Vec<u8> {
        let mut n = Vec::with_capacity(FS_CHUNK_NAME + 4);
        n.extend_from_slice(&self.lineage.to_be_bytes());
        n.extend_from_slice(&self.inode.to_be_bytes());
        n.extend_from_slice(&self.chunk.to_be_bytes());
        n.extend_from_slice(&self.stripe.to_be_bytes());
        n.push(self.shift);
        if branch != 0 {
            n.extend_from_slice(&branch.to_be_bytes());
        }
        n
    }

    /// The chunk a name says and its branch, if it is a file chunk's
    /// name with a layout in range.
    pub fn parse(name: &[u8]) -> Option<(FileChunk, u32)> {
        let branch = match name.len() {
            FS_CHUNK_NAME => 0,
            39 => u32::from_be_bytes(name[35..39].try_into().ok()?),
            _ => return None,
        };
        let c = FileChunk {
            lineage: u128::from_be_bytes(name[..16].try_into().ok()?),
            inode: u64::from_be_bytes(name[16..24].try_into().ok()?),
            chunk: u64::from_be_bytes(name[24..32].try_into().ok()?),
            stripe: u16::from_be_bytes(name[32..34].try_into().ok()?),
            shift: name[34],
        };
        ((1..=256).contains(&c.stripe) && (12..=26).contains(&c.shift)).then_some((c, branch))
    }

    /// The fence of its segment and stripe slot (D483): one object per PG
    /// a file's segment uses, named as its slot's first chunk with a mark
    /// after the layout, so it is placed with every chunk it guards, in
    /// any PG count.
    pub fn fence(&self) -> FileChunk {
        let first = self.segment() << (SEGMENT_SHIFT - u32::from(self.shift));
        FileChunk {
            chunk: first + (self.chunk - first) % u64::from(self.stripe),
            ..*self
        }
    }

    /// Its fence's name in branch `branch`; [`FileChunk::fence`] first.
    pub fn fence_name(&self, branch: u32) -> Vec<u8> {
        let mut n = self.fence().name(0);
        n.push(FENCE_MARK);
        if branch != 0 {
            n.extend_from_slice(&branch.to_be_bytes());
        }
        n
    }

    /// The fence a name says (its slot's first chunk) and its branch.
    pub fn parse_fence(name: &[u8]) -> Option<(FileChunk, u32)> {
        if !matches!(name.len(), 36 | 40) || name[FS_CHUNK_NAME] != FENCE_MARK {
            return None;
        }
        let mut chunk = name[..FS_CHUNK_NAME].to_vec();
        chunk.extend_from_slice(&name[FS_CHUNK_NAME + 1..]);
        FileChunk::parse(&chunk)
    }

    /// Its segment: which 64 GiB of the file it is in.
    pub fn segment(&self) -> u64 {
        self.chunk >> (SEGMENT_SHIFT - u32::from(self.shift))
    }

    /// Its PG (D130, D482): its segment's base, by a hash of the lineage,
    /// inode and segment, then the chunk's place in the stripe group.
    /// Masking by a doubled count, then by the old one, gives the old
    /// PG, so splits move file chunks as they move others.
    pub fn pg(&self, pg_count: u32) -> u32 {
        assert!(
            pg_count.is_power_of_two(),
            "pg_count must be a power of two"
        );
        let base = hash_words(&[
            self.lineage as u64,
            (self.lineage >> 64) as u64,
            self.inode,
            self.segment(),
        ]);
        let slot = self.chunk % u64::from(self.stripe);
        (base.wrapping_add(slot) & (pg_count as u64 - 1)) as u32
    }
}

/// The PG of a stored key (24-pools-and-devices.md §27.5): a volume
/// chunk's, named by its 16-byte lineage and 8-byte chunk (big-endian,
/// then maybe a branch), by the lineage and chunk; a file chunk's by its
/// stripe group ([`FileChunk::pg`]); any other by its name. Clients
/// route by it, and a device splitting a PG moves each object to the PG
/// it gives under the new count, so the two never disagree.
pub fn key_pg(ns: u8, name: &[u8], pg_count: u32) -> u32 {
    if ns == NS_VOL && name.len() >= 24 {
        let lineage = u128::from_be_bytes(name[..16].try_into().expect("16 bytes"));
        let chunk = u64::from_be_bytes(name[16..24].try_into().expect("8 bytes"));
        pg_of(lineage, chunk, pg_count)
    } else if ns == NS_FS
        && let Some((c, _)) = FileChunk::parse(name).or_else(|| FileChunk::parse_fence(name))
    {
        c.pg(pg_count)
    } else {
        object_pg(name, pg_count)
    }
}

/// A device that can hold PG copies.
#[derive(Debug, Clone, PartialEq)]
pub struct Device {
    pub id: u32,
    pub host: u32,
    pub rack: u32,
    /// Relative capacity; 0 takes nothing.
    pub weight: f64,
    pub class: String,
    /// `in` devices take placements; `out` ones don't.
    pub up_in: bool,
    /// A rotational disk, which a rule with `no_hdd` skips.
    pub hdd: bool,
}

/// The level whose members must be distinct among a PG's copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Domain {
    Device,
    Host,
    Rack,
}

/// How a pool places its PGs.
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    pub pool: u32,
    /// Copies (replicated) or `k + m` (EC).
    pub size: usize,
    pub domain: Domain,
    /// Only devices whose class is one of these (D164); empty: every
    /// device, for pools made before class sets (D171).
    pub classes: Vec<String>,
    /// No rotational disks (`.meta`, 07-placement.md §5.2).
    pub no_hdd: bool,
    /// Devices added to the pool beyond its classes, and devices removed
    /// from it (D180).
    pub added: Vec<u32>,
    pub removed: Vec<u32>,
}

/// Uniform in (0, 1], from a hash.
#[inline]
fn unit(h: u64) -> f64 {
    ((h >> 11) as f64 + 1.0) / (1u64 << 53) as f64
}

/// Weighted rendezvous score: the lowest wins. With weights w_i, candidate
/// i wins with probability w_i / Σw (an exponential race).
#[inline]
fn score(h: u64, weight: f64) -> f64 {
    -unit(h).ln() / weight
}

fn domain_of(d: &Device, level: Domain) -> u64 {
    match level {
        Domain::Device => d.id as u64,
        Domain::Host => d.host as u64,
        Domain::Rack => d.rack as u64,
    }
}

/// Salts that keep the hashes of the different choices independent.
const SALT_RACK: u64 = 0x5241_434b;
const SALT_HOST: u64 = 0x484f_5354;
const SALT_DEV: u64 = 0x4445_5600;

/// Places PG `pg` of `rule.pool` on up to `rule.size` devices, in order,
/// each in a distinct failure domain at `rule.domain`. Returns fewer if
/// there aren't enough domains with eligible devices.
///
/// Choices are hierarchical: distinct domains at the rule's level are
/// chosen by weight, then one host within each chosen rack (by weight),
/// then one device within each host. A device's weight therefore counts
/// for its host and rack, and changing one device moves only the PGs whose
/// choices it wins or loses.
pub fn place(rule: &Rule, pg: u32, devices: &[Device]) -> Vec<u32> {
    Topology::new(rule, devices).place(pg)
}

/// A rule's view of the devices, built once per map so that placing each
/// PG costs time in the number of domains, not devices times domains.
#[derive(Debug, Clone)]
pub struct Topology {
    pool: u32,
    size: usize,
    salt: u64,
    domains: Vec<Dom>,
}

#[derive(Debug, Clone)]
struct Dom {
    id: u64,
    weight: f64,
    /// Hosts in the domain (one, unless the domain is a rack).
    hosts: Vec<HostDevs>,
}

#[derive(Debug, Clone)]
struct HostDevs {
    id: u32,
    weight: f64,
    devices: Vec<(u32, f64)>,
}

impl Topology {
    pub fn new(rule: &Rule, devices: &[Device]) -> Self {
        use std::collections::BTreeMap;
        // domain -> host -> devices, in a stable order.
        let mut tree: BTreeMap<u64, BTreeMap<u32, Vec<(u32, f64)>>> = BTreeMap::new();
        for d in devices.iter().filter(|d| {
            d.up_in
                && d.weight > 0.0
                && !rule.removed.contains(&d.id)
                && (rule.classes.is_empty()
                    || rule.classes.contains(&d.class)
                    || rule.added.contains(&d.id))
                && !(rule.no_hdd && d.hdd)
        }) {
            tree.entry(domain_of(d, rule.domain))
                .or_default()
                .entry(d.host)
                .or_default()
                .push((d.id, d.weight));
        }
        let domains = tree
            .into_iter()
            .map(|(id, hosts)| {
                let hosts: Vec<HostDevs> = hosts
                    .into_iter()
                    .map(|(h, devs)| HostDevs {
                        id: h,
                        weight: devs.iter().map(|d| d.1).sum(),
                        devices: devs,
                    })
                    .collect();
                Dom {
                    id,
                    weight: hosts.iter().map(|h| h.weight).sum(),
                    hosts,
                }
            })
            .collect();
        Self {
            pool: rule.pool,
            size: rule.size,
            salt: match rule.domain {
                Domain::Rack => SALT_RACK,
                Domain::Host => SALT_HOST,
                Domain::Device => SALT_DEV,
            },
            domains,
        }
    }

    /// See [`place`].
    pub fn place(&self, pg: u32) -> Vec<u32> {
        let (p, g) = (self.pool as u64, pg as u64);
        let mut ranked: Vec<(f64, usize)> = self
            .domains
            .iter()
            .enumerate()
            .map(|(i, d)| (score(hash_words(&[p, g, self.salt, d.id]), d.weight), i))
            .collect();
        let n = self.size.min(ranked.len());
        let by = |a: &(f64, usize), b: &(f64, usize)| {
            a.0.total_cmp(&b.0)
                .then(self.domains[a.1].id.cmp(&self.domains[b.1].id))
        };
        if n < ranked.len() && n > 0 {
            ranked.select_nth_unstable_by(n - 1, by);
        }
        ranked.truncate(n);
        ranked.sort_by(by);
        ranked
            .into_iter()
            .map(|(_, i)| {
                let dom = &self.domains[i];
                let host = if dom.hosts.len() == 1 {
                    &dom.hosts[0]
                } else {
                    dom.hosts
                        .iter()
                        .map(|h| {
                            (
                                score(hash_words(&[p, g, SALT_HOST, h.id as u64]), h.weight),
                                h,
                            )
                        })
                        .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.id.cmp(&b.1.id)))
                        .unwrap()
                        .1
                };
                host.devices
                    .iter()
                    .map(|&(id, w)| (score(hash_words(&[p, g, SALT_DEV, id as u64]), w), id))
                    .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
                    .unwrap()
                    .1
            })
            .collect()
    }
}

/// Assigns shard positions for an erasure-coded PG (07-placement.md §5.2, §5.3).
///
/// [`place`] decides which devices hold the PG; this decides which shard
/// each one holds. Every member of `prev` (the PG's current acting set,
/// position = shard index) that is still in `members` keeps its position,
/// so its data doesn't move; new members fill the vacated positions in
/// rank order. Positions that can't be filled are `None`. For a new PG,
/// pass a `prev` of `None`s and the members get positions in rank order.
///
/// A stateless positional choice (CRUSH's `indep`) moved about twice the
/// necessary shards in our tests, because each changed position can
/// collide with others; keeping positions in the PG table costs nothing,
/// since the metadata service keeps acting sets anyway.
pub fn assign_positions(prev: &[Option<u32>], members: &[u32]) -> Vec<Option<u32>> {
    let mut out: Vec<Option<u32>> = prev
        .iter()
        .map(|p| p.filter(|d| members.contains(d)))
        .collect();
    let fresh: Vec<u32> = members
        .iter()
        .copied()
        .filter(|m| !out.contains(&Some(*m)))
        .collect();
    let mut fresh = fresh.into_iter();
    for slot in out.iter_mut() {
        if slot.is_none() {
            *slot = fresh.next();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    /// D130, D482: a segment's chunks go round-robin over W consecutive
    /// PGs from its base, the next segment from another base; a file
    /// chunk's name gives back what it was made from and routes it with
    /// any branch; a doubled count splits each PG in two.
    #[test]
    fn file_chunks_go_round_robin_over_their_stripe_group_and_split_in_two() {
        use super::{FileChunk, NS_FS, key_pg, object_pg};
        let c = |chunk: u64| FileChunk {
            lineage: 0x1234_5678_9abc_def0_1122_3344_5566_7788,
            inode: 42,
            chunk,
            stripe: 16,
            shift: 22,
        };
        // 4 MiB chunks: 16384 to a 64 GiB segment.
        assert_eq!((c(16383).segment(), c(16384).segment()), (0, 1));
        let n = 1024;
        let base = c(0).pg(n);
        for i in 0..64u64 {
            assert_eq!(c(i).pg(n), (base + (i % 16) as u32) % n, "{i}");
        }
        assert_ne!(c(16384).pg(n), base, "another segment, another base");
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..16 {
            seen.insert(c(i).pg(n));
        }
        assert_eq!(seen.len(), 16);
        for i in [0, 5, 16384, 1 << 40] {
            let f = c(i);
            for branch in [0, 9] {
                let name = f.name(branch);
                assert_eq!(FileChunk::parse(&name), Some((f, branch)));
                assert_eq!(key_pg(NS_FS, &name, n), f.pg(n));
            }
            for count in [1u32, 2, 64, 4096] {
                let q = f.pg(count * 2);
                assert!(q == f.pg(count) || q == f.pg(count) + count);
            }
        }
        // A layout out of range, or another length, is no file chunk's
        // name: placed by its hash, as any name is.
        let mut bad = c(0).name(0);
        bad[34] = 27;
        assert_eq!(FileChunk::parse(&bad), None);
        assert_eq!(key_pg(NS_FS, &bad, n), object_pg(&bad, n));
        let mut wide = c(0).name(0);
        wide[32..34].copy_from_slice(&257u16.to_be_bytes());
        assert_eq!(FileChunk::parse(&wide), None);
        assert_eq!(FileChunk::parse(&c(0).name(0)[..34]), None);
        // A chunk's fence: placed with it, for every chunk of its segment
        // and slot, and only those; named apart from chunks.
        for i in [0u64, 3, 16, 16387, 1 << 30] {
            let f = c(i).fence();
            assert_eq!((f.segment(), f.chunk % 16), (c(i).segment(), i % 16));
            for branch in [0, 9] {
                let name = c(i).fence_name(branch);
                assert_eq!(FileChunk::parse_fence(&name), Some((f, branch)));
                assert_eq!(FileChunk::parse(&name), None);
                for count in [1u32, 64, 4096] {
                    assert_eq!(key_pg(NS_FS, &name, count), c(i).pg(count));
                }
            }
        }
        assert_eq!(c(5).fence_name(0), c(21).fence_name(0));
        assert_ne!(c(5).fence_name(0), c(6).fence_name(0));
        assert_ne!(c(5).fence_name(0), c(16384 + 5).fence_name(0));
        assert_eq!(FileChunk::parse_fence(&c(5).name(0)), None);
        // Only in its namespace.
        let name = c(3).name(0);
        assert_eq!(key_pg(3, &name, n), object_pg(&name, n));
    }

    /// §27.5: a volume chunk's key is routed by its lineage and chunk
    /// (whatever branch follows), any other by its name; doubling the
    /// count sends each key to its PG or that PG plus the old count.
    #[test]
    fn keys_route_as_chunks_or_names_and_split_in_two() {
        use super::{NS_VOL, key_pg, object_pg, pg_of};
        for i in 0u64..2000 {
            let (lineage, chunk) = (i as u128 * 0x9e37_79b9_7f4a_7c15, i * 31);
            let mut name = lineage.to_be_bytes().to_vec();
            name.extend_from_slice(&chunk.to_be_bytes());
            assert_eq!(key_pg(NS_VOL, &name, 64), pg_of(lineage, chunk, 64));
            let mut branch = name.clone();
            branch.extend_from_slice(&7u32.to_be_bytes());
            assert_eq!(key_pg(NS_VOL, &branch, 64), pg_of(lineage, chunk, 64));
            assert_eq!(key_pg(3, &name, 64), object_pg(&name, 64));
            assert_eq!(key_pg(NS_VOL, &name[..20], 64), object_pg(&name[..20], 64));
            for k in [&name[..], b"header"] {
                let (p, q) = (key_pg(NS_VOL, k, 64), key_pg(NS_VOL, k, 128));
                assert!(q == p || q == p + 64, "{p} {q}");
            }
        }
    }

    use super::*;
    use std::collections::{HashMap, HashSet};

    fn cluster(racks: u32, hosts_per_rack: u32, devs_per_host: u32) -> Vec<Device> {
        let mut v = Vec::new();
        let mut id = 0;
        for r in 0..racks {
            for h in 0..hosts_per_rack {
                for _ in 0..devs_per_host {
                    v.push(Device {
                        id,
                        host: r * 100 + h,
                        rack: r,
                        weight: 1.0,
                        class: "nvme".into(),
                        hdd: false,
                        up_in: true,
                    });
                    id += 1;
                }
            }
        }
        v
    }

    fn rule(size: usize, domain: Domain) -> Rule {
        Rule {
            pool: 1,
            size,
            domain,
            classes: Vec::new(),
            no_hdd: false,
            added: Vec::new(),
            removed: Vec::new(),
        }
    }

    #[test]
    fn hashes_are_stable() {
        // Pinned values: placement must never change for a format version.
        assert_eq!(mix64(0), 0);
        assert_eq!(hash_words(&[1, 2, 3]), 0x7c26_edc8_f54b_2af2);
        assert_eq!(pg_of(42, 7, 1024), 835);
    }

    #[test]
    fn named_objects_keep_their_pgs() {
        // Pinned from main before the dead `pg_of_name` was removed: a
        // named object's PG is `object_pg`'s, and must never change.
        for (name, at64, at1024) in [
            (&b"hyperstor"[..], 56, 120),
            (b"", 26, 986),
            (b"vol/1", 49, 241),
            (&42u128.to_be_bytes()[..], 42, 938),
        ] {
            assert_eq!(object_pg(name, 64), at64, "{name:?}");
            assert_eq!(object_pg(name, 1024), at1024, "{name:?}");
        }
        // A volume header's key (`hyperstor_client::volume::header_key`).
        let header = format!("h/{:032x}", 42u128);
        assert_eq!(object_pg(header.as_bytes(), 64), 49);
        assert_eq!(object_pg(header.as_bytes(), 1024), 113);
    }

    #[test]
    fn pg_split_keeps_chunks_together() {
        for c in 0..10_000u64 {
            let a = pg_of(99, c, 256);
            let b = pg_of(99, c, 512);
            assert!(b == a || b == a + 256, "chunk {c}: {a} -> {b}");
        }
    }

    #[test]
    fn distinct_domains_and_determinism() {
        let devs = cluster(4, 3, 2);
        for domain in [Domain::Device, Domain::Host, Domain::Rack] {
            for pg in 0..500 {
                let p = place(&rule(3, domain), pg, &devs);
                assert_eq!(p, place(&rule(3, domain), pg, &devs));
                assert_eq!(p.len(), 3);
                let doms: HashSet<u64> = p
                    .iter()
                    .map(|id| domain_of(&devs[*id as usize], domain))
                    .collect();
                assert_eq!(doms.len(), 3, "{domain:?} pg {pg}: {p:?}");
            }
        }
    }

    #[test]
    fn too_few_domains_gives_fewer_copies() {
        let devs = cluster(2, 2, 2);
        assert_eq!(place(&rule(3, Domain::Rack), 5, &devs).len(), 2);
        assert_eq!(place(&rule(3, Domain::Host), 5, &devs).len(), 3);
    }

    #[test]
    fn load_follows_weight() {
        let mut devs = cluster(1, 8, 1);
        devs[0].weight = 2.0; // twice the capacity
        let mut count: HashMap<u32, usize> = HashMap::new();
        let pgs = 40_000;
        for pg in 0..pgs {
            for d in place(&rule(1, Domain::Host), pg, &devs) {
                *count.entry(d).or_default() += 1;
            }
        }
        let total_w: f64 = devs.iter().map(|d| d.weight).sum();
        for d in &devs {
            let want = pgs as f64 * d.weight / total_w;
            let got = count[&d.id] as f64;
            assert!(
                (got - want).abs() / want < 0.05,
                "device {}: {got} vs {want}",
                d.id
            );
        }
    }

    #[test]
    fn three_copies_spread_evenly() {
        let devs = cluster(3, 4, 4);
        let mut count: HashMap<u32, usize> = HashMap::new();
        let pgs = 8192;
        for pg in 0..pgs {
            for d in place(&rule(3, Domain::Rack), pg, &devs) {
                *count.entry(d).or_default() += 1;
            }
        }
        let mean = (pgs * 3) as f64 / devs.len() as f64;
        for (d, c) in &count {
            assert!(
                (*c as f64 - mean).abs() / mean < 0.15,
                "device {d}: {c} vs {mean}"
            );
        }
    }

    #[test]
    fn adding_a_host_moves_only_its_share() {
        let devs = cluster(1, 9, 2);
        let mut more = devs.clone();
        for i in 0..2 {
            more.push(Device {
                id: 1000 + i,
                host: 999,
                rack: 0,
                weight: 1.0,
                class: "nvme".into(),
                hdd: false,
                up_in: true,
            });
        }
        let pgs = 20_000u32;
        let mut moved = 0usize;
        let mut wrongly = 0usize;
        for pg in 0..pgs {
            let a = place(&rule(3, Domain::Host), pg, &devs);
            let b = place(&rule(3, Domain::Host), pg, &more);
            let sa: HashSet<_> = a.iter().collect();
            for d in &b {
                if !sa.contains(d) {
                    moved += 1;
                    if *d < 1000 {
                        wrongly += 1; // a copy moved between old devices
                    }
                }
            }
        }
        // The new host should take its share, 3/10 of copies per PG...
        let frac = moved as f64 / (pgs as f64 * 3.0);
        assert!((frac - 0.1).abs() < 0.02, "moved {frac}");
        // ...and nothing should shuffle between the old ones.
        assert_eq!(wrongly, 0);
    }

    #[test]
    fn removing_a_device_moves_only_pgs_on_its_host() {
        // Device 4 is on host 1 with devices 3 and 5. Removing it lowers
        // host 1's weight, so some PGs that used host 1 through 3 or 5 move
        // off it too (that keeps load proportional to capacity). PGs that
        // never used host 1 must not change at all, and a PG that changes
        // keeps its copies on other hosts.
        let devs = cluster(1, 6, 3);
        let mut less = devs.clone();
        less[4].up_in = false;
        let host = devs[4].host;
        let mut moved = 0;
        for pg in 0..10_000u32 {
            let a = place(&rule(3, Domain::Host), pg, &devs);
            let b = place(&rule(3, Domain::Host), pg, &less);
            assert!(!b.contains(&4));
            let sa: HashSet<&u32> = a.iter().collect();
            let sb: HashSet<&u32> = b.iter().collect();
            if a.iter().all(|d| devs[*d as usize].host != host) {
                assert_eq!(a, b, "pg {pg} changed without involving host {host}");
            } else if sa != sb {
                moved += 1;
                let kept = a.iter().filter(|d| b.contains(d)).count();
                assert!(kept >= 2, "pg {pg}: {a:?} -> {b:?}");
            }
        }
        // The least movement possible: every PG that held device 4 changes,
        // and host 1 must drop out of enough PGs to fall to its new share.
        // Order changes alone don't count: they move no data.
        let on = |set: &dyn Fn(u32) -> Vec<u32>, f: &dyn Fn(u32) -> bool| {
            (0..10_000u32)
                .filter(|&pg| set(pg).iter().any(|&d| f(d)))
                .count()
        };
        let before = |pg| place(&rule(3, Domain::Host), pg, &devs);
        let after = |pg| place(&rule(3, Domain::Host), pg, &less);
        let on_dev4 = on(&before, &|d| d == 4);
        let host_before = on(&before, &|d| devs[d as usize].host == host);
        let host_after = on(&after, &|d| devs[d as usize].host == host);
        let minimal = on_dev4.max(host_before.saturating_sub(host_after));
        let ratio = moved as f64 / minimal as f64;
        eprintln!("replicated: moved {moved} PGs, minimal {minimal}, ratio {ratio:.2}");
        assert!(ratio <= 1.6, "moved {moved}, minimal {minimal}");
    }

    #[test]
    fn ec_positions_are_stable() {
        let devs = cluster(1, 10, 2);
        let r = rule(6, Domain::Host); // 4+2
        let mut less = devs.clone();
        less[4].up_in = false; // host 2 loses one of its two devices
        let mut changed = 0usize;
        let mut on_dev4 = 0usize;
        let mut minimal = 0usize;
        for pg in 0..5000u32 {
            let a = assign_positions(&[None; 6], &place(&r, pg, &devs));
            assert!(a.iter().all(Option::is_some));
            let b = assign_positions(&a, &place(&r, pg, &less));
            // Members kept by the new set keep their shard index.
            for (x, y) in a.iter().zip(&b) {
                if x != y {
                    changed += 1;
                    assert!(!place(&r, pg, &less).contains(&x.unwrap()));
                }
            }
            on_dev4 += a.iter().filter(|d| **d == Some(4)).count();
            let new: HashSet<u32> = place(&r, pg, &less).into_iter().collect();
            minimal += a.iter().filter(|d| !new.contains(&d.unwrap())).count();
        }
        // Every changed shard is one whose device left the set: the least
        // movement for this membership change.
        assert_eq!(changed, minimal);
        eprintln!("ec 4+2: moved {changed} of 30000 shards ({on_dev4} were on the removed device)");
        let short = assign_positions(&[Some(1), Some(2), Some(3)], &[3, 7]);
        assert_eq!(short, vec![Some(7), None, Some(3)]);
    }

    /// D164: a rule with several classes places on any device of them,
    /// and only them; `no_hdd` skips rotational disks (`.meta`).
    #[test]
    fn class_sets_and_no_hdd() {
        let mut devs = cluster(1, 4, 3);
        for d in devs.iter_mut() {
            d.class = ["nvme", "ssd", "hdd"][d.id as usize % 3].into();
            d.hdd = d.class == "hdd";
        }
        let set = Rule {
            pool: 2,
            size: 3,
            domain: Domain::Host,
            classes: vec!["nvme".into(), "ssd".into()],
            no_hdd: false,
            added: Vec::new(),
            removed: Vec::new(),
        };
        let mut seen = HashSet::new();
        for pg in 0..500 {
            for d in place(&set, pg, &devs) {
                assert_ne!(d % 3, 2, "no hdd class");
                seen.insert(d % 3);
            }
        }
        assert_eq!(seen.len(), 2, "both classes used");
        // D180: a device added beyond the classes, one of them removed.
        let edited = Rule {
            added: vec![2],
            removed: vec![0],
            ..set.clone()
        };
        let mut used = HashSet::new();
        for pg in 0..500 {
            used.extend(place(&edited, pg, &devs));
        }
        assert!(used.contains(&2) && !used.contains(&0));
        let meta = Rule {
            classes: Vec::new(),
            no_hdd: true,
            added: Vec::new(),
            removed: Vec::new(),
            ..set
        };
        for pg in 0..500 {
            assert!(place(&meta, pg, &devs).iter().all(|d| d % 3 != 2));
        }
    }

    #[test]
    fn class_filter_and_out_devices() {
        let mut devs = cluster(1, 4, 2);
        for d in devs.iter_mut().filter(|d| d.id % 2 == 1) {
            d.class = "hdd".into();
        }
        let r = Rule {
            pool: 2,
            size: 3,
            domain: Domain::Host,
            classes: vec!["hdd".into()],
            no_hdd: false,
            added: Vec::new(),
            removed: Vec::new(),
        };
        for pg in 0..200 {
            for d in place(&r, pg, &devs) {
                assert_eq!(d % 2, 1);
            }
        }
        for d in devs.iter_mut() {
            d.up_in = false;
        }
        assert!(place(&r, 1, &devs).is_empty());
    }
}
