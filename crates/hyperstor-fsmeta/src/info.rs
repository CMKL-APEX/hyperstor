//! A filesystem's record, kept as its table's own record (D472): what
//! the map service lists and the metadata servers need to serve it.

use crate::attr::Layout;
use crate::errno::{Result, corrupt};
use hyperstor_codec::{Dec, Enc};

const V1: u8 = 1;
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
}

impl FsInfo {
    pub fn encode(&self) -> Vec<u8> {
        let mut e = Enc::new();
        e.u8(V1)
            .u128(self.id)
            .str(&self.name)
            .u32(self.tenant)
            .u32(self.project)
            .u128(self.lineage)
            .u64(self.created_ms)
            .bytes(&self.layout.encode());
        e.into_vec()
    }

    pub fn decode(b: &[u8]) -> Result<FsInfo> {
        let mut d = Dec::new(b);
        if d.u8()? != V1 {
            return Err(corrupt("a filesystem record of an unknown version"));
        }
        Ok(FsInfo {
            id: d.u128()?,
            name: d.str()?.to_string(),
            tenant: d.u32()?,
            project: d.u32()?,
            lineage: d.u128()?,
            created_ms: d.u64()?,
            layout: Layout::decode(d.bytes()?)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        };
        assert_eq!(FsInfo::decode(&i.encode()).unwrap(), i);
        let n = table_name(i.id);
        assert_eq!(n, b"fs/000000000000feed0000000000000003");
        assert_eq!(table_id(&n), Some(i.id));
        assert_eq!(table_id(b"fs/home"), None);
        assert_eq!(table_id(b"names"), None);
        let mut b = i.encode();
        b[0] = 2;
        assert!(FsInfo::decode(&b).is_err());
    }
}
