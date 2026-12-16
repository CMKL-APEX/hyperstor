//! A file's data (H2c; 29-hsfs.md §32.4, §32.5; D130, D362, D482): chunks
//! named by the file's lineage, inode and layout in the `fs` namespace,
//! each 64 GiB segment's chunks round-robin over its stripe group. Clients
//! read and write them directly with storage nodes (F5), whole 4 KiB
//! blocks at a time: a write that starts or ends inside a block reads the
//! block, merges and writes it whole, so a block is never torn and the
//! last writer of a block wins (D365).

use hyperstor_client::{Client, ClientError};
use hyperstor_placement::{FileChunk, NS_FS};
use hyperstor_proto::Code;
use std::rc::Rc;

use crate::attr::Layout;

/// The unit nodes write and check: 4 KiB.
const BLOCK: u64 = 4096;

/// One file's data, as its inode's layout says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileData {
    pub pool: u32,
    pub lineage: u128,
    pub inode: u64,
    /// Its branch: 0 until clones (H3).
    pub branch: u32,
    /// The data version its writes are made under (D483): the inode's,
    /// as the writer opened it. A primary refuses a write once a
    /// truncate's fence is newer.
    pub version: u64,
    /// Bytes per chunk, a power of two from 4 KiB to 64 MiB.
    chunk: u64,
    stripe: u16,
    shift: u8,
}

/// A piece of a request in one chunk: the chunk, where in it, how many
/// bytes, and where in the caller's buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Piece {
    chunk: u64,
    at: u64,
    len: u64,
    buf: u64,
}

impl FileData {
    /// The data of inode `inode` of a filesystem of lineage `lineage`,
    /// laid out as `layout`; None for a layout no node would place.
    pub fn new(lineage: u128, inode: u64, layout: &Layout) -> Option<FileData> {
        let chunk = u64::from(layout.chunk);
        if !chunk.is_power_of_two() || !(BLOCK..=64 << 20).contains(&chunk) {
            return None;
        }
        let stripe = u16::try_from(layout.stripe)
            .ok()
            .filter(|w| (1..=256).contains(w))?;
        Some(FileData {
            pool: layout.pool,
            lineage,
            inode,
            branch: 0,
            version: 0,
            chunk,
            stripe,
            shift: chunk.trailing_zeros() as u8,
        })
    }

    /// Chunk `chunk`'s name (D482).
    pub fn chunk_name(&self, chunk: u64) -> Vec<u8> {
        FileChunk {
            lineage: self.lineage,
            inode: self.inode,
            chunk,
            stripe: self.stripe,
            shift: self.shift,
        }
        .name(self.branch)
    }

    /// The fences' names of a cut of `[from, end)` (D483), for every
    /// segment from `from`'s to the last below both `end` and the
    /// high-water mark `mark` (bytes): each segment's stripe slots.
    fn fence_names(&self, from: u64, end: u64, mark: u64) -> Vec<Vec<u8>> {
        let per_segment = hyperstor_placement::SEGMENT_SHIFT - u32::from(self.shift);
        let first = from >> hyperstor_placement::SEGMENT_SHIFT;
        let last = mark.max(from.saturating_add(1)).min(end).saturating_sub(1)
            >> hyperstor_placement::SEGMENT_SHIFT;
        let mut out = Vec::new();
        for segment in first..=last.max(first) {
            for slot in 0..u64::from(self.stripe) {
                out.push(
                    FileChunk {
                        lineage: self.lineage,
                        inode: self.inode,
                        chunk: (segment << per_segment) + slot,
                        stripe: self.stripe,
                        shift: self.shift,
                    }
                    .fence_name(self.branch),
                );
            }
        }
        out
    }

    /// The fences of a cut of `[from, end)` under data version `version`
    /// (D483; `end` [`hyperstor_proto::FENCE_TO_END`] for a truncate or
    /// a reclaim), sent at once to every PG the cut's segments up to the
    /// high-water mark `mark` place. Done when it returns: the file's
    /// bytes there are gone, and writes under older versions refused.
    pub async fn fence(
        &self,
        c: &Rc<Client>,
        version: u64,
        from: u64,
        end: u64,
        mark: u64,
    ) -> Result<(), ClientError> {
        let mut handles = Vec::new();
        for name in self.fence_names(from, end, mark) {
            let (pool, c) = (self.pool, c.clone());
            handles.push(hyperstor_reactor::spawn(async move {
                c.fence_file(pool, &name, version, from, end).await
            }));
        }
        for h in handles {
            h.await?;
        }
        Ok(())
    }

    /// Whether every primary a hole punched in `[from, end)` would fence
    /// takes a fence over a range (protocol
    /// [`hyperstor_proto::FS_PUNCH_VERSION`]): checked before the punch
    /// commits, since an older primary could never finish its cut.
    pub async fn punch_served(
        &self,
        c: &Rc<Client>,
        from: u64,
        end: u64,
        mark: u64,
    ) -> Result<bool, ClientError> {
        for name in self.fence_names(from, end, mark) {
            let v = c
                .primary_version(self.pool, hyperstor_placement::NS_FS, &name)
                .await?;
            if v < hyperstor_proto::FS_PUNCH_VERSION {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// `[off, off + len)` cut at chunks' edges.
    fn pieces(&self, off: u64, len: u64) -> Vec<Piece> {
        let mut out = Vec::new();
        let mut at = off;
        let end = off.saturating_add(len);
        while at < end {
            let chunk = at / self.chunk;
            let in_chunk = at % self.chunk;
            let n = (self.chunk - in_chunk).min(end - at);
            out.push(Piece {
                chunk,
                at: in_chunk,
                len: n,
                buf: at - off,
            });
            at += n;
        }
        out
    }

    /// Reads whole blocks `[at, at + len)` of chunk `chunk`; a chunk never
    /// written reads as zeros, as a hole does.
    async fn read_blocks(
        &self,
        c: &Client,
        chunk: u64,
        at: u64,
        len: u64,
    ) -> Result<Vec<u8>, ClientError> {
        match c
            .read_object(self.pool, NS_FS, &self.chunk_name(chunk), at, len)
            .await
        {
            Err(ClientError::Server {
                code: Code::NotFound,
                ..
            }) => Ok(vec![0; len as usize]),
            r => r,
        }
    }

    /// Reads `len` bytes at `off`; what was never written reads as zeros.
    /// The caller stops at the file's size.
    pub async fn read(&self, c: &Rc<Client>, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        let pieces = self.pieces(off, len);
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|p| {
                let (me, c) = (*self, c.clone());
                hyperstor_reactor::spawn(async move {
                    let from = p.at / BLOCK * BLOCK;
                    let to = (p.at + p.len).div_ceil(BLOCK) * BLOCK;
                    let got = me.read_blocks(&c, p.chunk, from, to - from).await?;
                    let skip = (p.at - from) as usize;
                    Ok::<_, ClientError>((p, got[skip..skip + p.len as usize].to_vec()))
                })
            })
            .collect();
        let mut out = vec![0; len as usize];
        for h in handles {
            let (p, got) = h.await?;
            out[p.buf as usize..(p.buf + p.len) as usize].copy_from_slice(&got);
        }
        Ok(out)
    }

    /// Writes `data` at `off`. Each chunk's piece goes to its primary as
    /// whole blocks: a partial first or last block is read and merged
    /// first. Pieces in different chunks go at once; on an error, some
    /// may have landed.
    pub async fn write(&self, c: &Rc<Client>, off: u64, data: &[u8]) -> Result<(), ClientError> {
        let pieces = self.pieces(off, data.len() as u64);
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|p| {
                let (me, c) = (*self, c.clone());
                let bytes = data[p.buf as usize..(p.buf + p.len) as usize].to_vec();
                hyperstor_reactor::spawn(async move { me.write_piece(&c, p, &bytes).await })
            })
            .collect();
        for h in handles {
            h.await?;
        }
        Ok(())
    }

    async fn write_piece(&self, c: &Client, p: Piece, bytes: &[u8]) -> Result<(), ClientError> {
        let from = p.at / BLOCK * BLOCK;
        let to = (p.at + p.len).div_ceil(BLOCK) * BLOCK;
        let name = self.chunk_name(p.chunk);
        if from == p.at && to == p.at + p.len {
            return c
                .write_object(self.pool, NS_FS, &name, from, bytes, Some(self.version))
                .await;
        }
        // Partial blocks at either end: merged into what they hold. Read
        // once when one block holds both ends.
        let mut whole = vec![0; (to - from) as usize];
        let head = from != p.at;
        let tail = to != p.at + p.len;
        if head {
            let b = self.read_blocks(c, p.chunk, from, BLOCK).await?;
            whole[..BLOCK as usize].copy_from_slice(&b);
        }
        if tail && !(head && to - from == BLOCK) {
            let b = self.read_blocks(c, p.chunk, to - BLOCK, BLOCK).await?;
            let n = whole.len();
            whole[n - BLOCK as usize..].copy_from_slice(&b);
        }
        let skip = (p.at - from) as usize;
        whole[skip..skip + bytes.len()].copy_from_slice(bytes);
        c.write_object(self.pool, NS_FS, &name, from, &whole, Some(self.version))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{FileData, Piece};
    use crate::attr::Layout;

    /// Requests are cut at chunks' edges, each piece placed where the
    /// caller's buffer has it; layouts no node places are refused.
    #[test]
    fn requests_are_cut_at_chunk_edges() {
        let layout = |chunk, stripe| Layout {
            pool: 1,
            chunk,
            stripe,
        };
        let f = FileData::new(9, 4, &layout(8192, 4)).unwrap();
        assert_eq!(
            f.pieces(5000, 12000),
            vec![
                Piece {
                    chunk: 0,
                    at: 5000,
                    len: 3192,
                    buf: 0
                },
                Piece {
                    chunk: 1,
                    at: 0,
                    len: 8192,
                    buf: 3192
                },
                Piece {
                    chunk: 2,
                    at: 0,
                    len: 616,
                    buf: 11384
                },
            ]
        );
        assert!(f.pieces(7, 0).is_empty());
        assert_eq!(f.chunk_name(1).len(), 35);
        for (chunk, stripe) in [(3000, 4), (2048, 4), (128 << 20, 4), (8192, 0), (8192, 257)] {
            assert_eq!(FileData::new(9, 4, &layout(chunk, stripe)), None);
        }
    }
}
