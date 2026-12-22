//! A filesystem's record, kept as its table's own record (D472): what
//! the map service lists and the metadata servers need to serve it.

use crate::attr::Layout;
use crate::errno::{Result, corrupt};
use hyperstor_codec::{Dec, Enc};

const V1: u8 = 1;
/// Format 2: a clone's (D528, D529). Written only for clones, so
/// servers and clients from before refuse them rather than read them as
/// independent filesystems.
const V2: u8 = 2;
/// How many parents a clone may read through: clones of clones of …
/// at most this deep (D529).
pub const CHAIN_MAX: usize = 16;
/// The prefix of filesystems' table names in their store.
pub const TABLE_PREFIX: &[u8] = b"fs/";

/// Filesystem `id`'s table: `fs/` and the id in 32 hexadecimal digits,
/// so tables list in id order.
pub fn table_name(id: u128) -> Vec<u8> {
    format!("fs/{id:032x}").into_bytes()
}

/// The id a filesystem's table name holds, if it is one.
pub fn table_id(name: &[u8]) -> Option<u128> {
    let hex = name.strip_prefix(TABLE_PREFIX)?;
    if hex.len() != 32 {
        return None;
    }
    u128::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
}

/// A filesystem, as made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsInfo {
    /// Random, made with it; its table's name (D472).
    pub id: u128,
    /// Its name in its project, as claimed (D424).
    pub name: String,
    pub tenant: u32,
    /// 0: none.
    pub project: u32,
    /// What its files' chunks are keyed by (D362), and its capabilities
    /// name (D363).
    pub lineage: u128,
    pub created_ms: u64,
    /// New files' layout (F4).
    pub layout: Layout,
    /// What it was cloned from, if it is a clone (D509, D529); boxed, as
    /// most filesystems aren't.
    pub clone: Option<Box<CloneOf>>,
}

/// A clone's place in its lineage (D529).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloneOf {
    /// The filesystem it was cloned from, and that one's snapshot.
    pub origin: u128,
    pub snapshot: Vec<u8>,
    /// The lineage's first filesystem (branch 0), whose table numbers
    /// the branches.
    pub root: u128,
    /// Its own branch, never 0.
    pub branch: u32,
    /// The branches it reads through, parent first: each (branch, the
    /// newest epoch of it read), at most [`CHAIN_MAX`]. None once
    /// flattened (D532): it reads its own branch alone.
    pub chain: Vec<(u32, u64)>,
}

/// `parent`'s children in `all`, every depth (D537): the filesystems of
/// its tenant and project whose names are below its own, each with its
/// name below it, parents first. None in project 0, whose filesystems
/// have none (D553).
pub fn children(parent: &FsInfo, all: &[FsInfo]) -> Vec<(u128, String)> {
    if parent.project == 0 {
        return Vec::new();
    }
    let prefix = format!("{}/", parent.name);
    let mut out: Vec<(u128, String)> = all
        .iter()
        .filter(|i| i.tenant == parent.tenant && i.project == parent.project)
        .filter_map(|i| Some((i.id, i.name.strip_prefix(&prefix)?.to_string())))
        .filter(|(_, n)| !n.is_empty())
        .collect();
    out.sort_by(|a, b| (a.1.matches('/').count(), &a.1).cmp(&(b.1.matches('/').count(), &b.1)));
    out
}

impl FsInfo {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(if self.clone.is_some() { V2 } else { V1 })
            .u128(self.id)
            .str(&self.name)
            .u32(self.tenant)
            .u32(self.project)
            .u128(self.lineage)
            .u64(self.created_ms)
            .bytes(&self.layout.encode());
        if let Some(c) = &self.clone {
            e.u128(c.origin)
                .bytes(&c.snapshot)
                .u128(c.root)
                .u32(c.branch)
                .seq(&c.chain, |e, (b, ep)| {
                    e.u32(*b).u64(*ep);
                });
        }
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<FsInfo> {
        let mut d = Dec::new(b);
        let v = d.u8()?;
        if v != V1 && v != V2 {
            return Err(corrupt("a filesystem record of an unknown version"));
        }
        let mut i = FsInfo {
            id: d.u128()?,
            name: d.str()?.to_string(),
            tenant: d.u32()?,
            project: d.u32()?,
            lineage: d.u128()?,
            created_ms: d.u64()?,
            layout: Layout::decode(d.bytes()?)?,
            clone: None,
        };
        if v == V2 {
            let c = CloneOf {
                origin: d.u128()?,
                snapshot: d.bytes()?.to_vec(),
                root: d.u128()?,
                branch: d.u32()?,
                chain: d.seq(12, |d| Ok((d.u32()?, d.u64()?)))?,
            };
            if c.branch == 0 || c.chain.len() > CHAIN_MAX {
                return Err(corrupt("a clone's record with a bad chain"));
            }
            i.clone = Some(Box::new(c));
        }
        Ok(i)
    }

    /// Its branch of its lineage: 0 unless a clone.
    pub fn branch(&self) -> u32 {
        self.clone.as_ref().map_or(0, |c| c.branch)
    }

    /// The branches it reads through, parent first; none unless a clone.
    pub fn chain(&self) -> &[(u32, u64)] {
        self.clone.as_ref().map_or(&[], |c| &c.chain)
    }

    /// A clone flattened (D532): on its own branch, reading through none.
    pub fn flattened(&self) -> bool {
        self.clone.as_ref().is_some_and(|c| c.chain.is_empty())
    }

    /// The lineage's first filesystem: itself unless a clone.
    pub fn root(&self) -> u128 {
        self.clone.as_ref().map_or(self.id, |c| c.root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn children_are_those_named_below_in_the_same_project() {
        let fs = |id: u128, name: &str, tenant: u32, project: u32| FsInfo {
            id,
            name: name.into(),
            tenant,
            project,
            lineage: id,
            created_ms: 0,
            layout: Layout {
                pool: 1,
                chunk: 4096,
                stripe: 1,
            },
            clone: None,
        };
        let all = [
            fs(1, "home", 1, 2),
            fs(2, "home/b/x", 1, 2),
            fs(3, "home/b", 1, 2),
            fs(4, "home/a", 1, 2),
            fs(5, "homework", 1, 2),
            fs(6, "home/c", 1, 3),
            fs(7, "home/d", 9, 2),
        ];
        assert_eq!(
            children(&all[0], &all),
            vec![(4, "a".into()), (3, "b".into()), (2, "b/x".into())]
        );
        assert_eq!(children(&all[2], &all), vec![(2, "x".into())]);
        assert!(children(&fs(8, "home", 1, 0), &[fs(9, "home/a", 1, 0)]).is_empty());
    }

    #[test]
    fn records_and_table_names_round_trip() {
        let i = FsInfo {
            id: 0xfeed << 64 | 3,
            name: "home".into(),
            tenant: 7,
            project: 9,
            lineage: 1 << 100 | 5,
            created_ms: 1_765_000_000_000,
            layout: Layout {
                pool: 2,
                chunk: 4 << 20,
                stripe: 16,
            },
            clone: None,
        };
        assert_eq!(FsInfo::decode(&i.encode()).unwrap(), i);
        assert_eq!(i.encode()[0], V1);
        let mut c = i.clone();
        c.clone = Some(Box::new(CloneOf {
            origin: 5,
            snapshot: b"monday".to_vec(),
            root: 4,
            branch: 3,
            chain: vec![(1, 9), (0, 4)],
        }));
        assert_eq!(FsInfo::decode(&c.encode()).unwrap(), c);
        assert_eq!(
            (c.branch(), c.chain(), c.root()),
            (3, &[(1, 9), (0, 4)][..], 4)
        );
        assert_eq!((i.branch(), i.chain(), i.root()), (0, &[][..], i.id));
        assert!(!c.flattened() && !i.flattened());
        // Flattened: its branch kept, its chain gone (D532).
        c.clone.as_mut().unwrap().chain.clear();
        assert_eq!(FsInfo::decode(&c.encode()).unwrap(), c);
        assert!(c.flattened());
        assert_eq!((c.branch(), c.chain()), (3, &[][..]));
        let n = table_name(i.id);
        assert_eq!(n, b"fs/000000000000feed0000000000000003");
        assert_eq!(table_id(&n), Some(i.id));
        assert_eq!(table_id(b"fs/home"), None);
        assert_eq!(table_id(b"names"), None);
        let mut b = i.encode();
        b[0] = 3;
        assert!(FsInfo::decode(&b).is_err());
    }
}
