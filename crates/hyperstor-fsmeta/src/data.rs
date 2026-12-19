//! A file's data (H2c; 29-hsfs.md §32.4, §32.5; D130, D362, D482): chunks
//! named by the file's lineage, inode and layout in the `fs` namespace,
//! each 64 GiB segment's chunks round-robin over its stripe group. Clients
//! read and write them directly with storage nodes (F5), whole 4 KiB
//! blocks at a time: a write that starts or ends inside a block reads the
//! block, merges and writes it whole, so a block is never torn and the
//! last writer of a block wins (D365).
//!
//! Each chunk is versioned by epoch, as a volume's (D508): writes go
//! under the filesystem's head epoch, a snapshot keeps the versions under
//! older ones, and reads go through the versions newest first, from the
//! oldest epoch the inode's masks still show ([`crate::attr::Hidden`]).

use hyperstor_client::{Client, ClientError};
use hyperstor_placement::FileChunk;
use std::rc::Rc;

use crate::attr::{Hidden, Layout, shown};

/// The unit nodes write and check: 4 KiB.
const BLOCK: u64 = 4096;

/// One file's data, as its inode's layout says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileData {
    pub pool: u32,
    pub lineage: u128,
    pub inode: u64,
    /// Its filesystem's branch of the lineage: 0 but for clones (D529).
    pub branch: u32,
    /// The branches it reads through after its own, parent first: each
    /// (branch, newest epoch read), the first `chain_len` (D529). Kept
    /// in place, so the handle stays `Copy`.
    chain: [(u32, u64); crate::info::CHAIN_MAX],
    chain_len: u8,
    /// The data version its writes are made under (D483): the inode's,
    /// as the writer opened it. A primary refuses a write once a
    /// truncate's fence is newer.
    pub version: u64,
    /// The epoch it is written under (D508): the filesystem's head epoch
    /// as its mount last learned it; a write under an older one is
    /// refused, and the mount asks again.
    pub epoch: u64,
    /// The newest epoch it reads: every one ([`u64::MAX`]) for a live
    /// mount, since others may write under a newer head than it knows;
    /// a snapshot's for a snapshot's mount (D510).
    pub upto: u64,
    /// Whether its reads carry [`Self::epoch`] for storage nodes to check
    /// against the write floor (D526): a live mount's, so a rollback's
    /// floor turns it back to learn the skipped epochs. Snapshots' reads
    /// aren't checked: what they read never changes.
    pub check: bool,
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
            chain: [(0, 0); crate::info::CHAIN_MAX],
            chain_len: 0,
            version: 0,
            epoch: 0,
            upto: u64::MAX,
            check: false,
            chunk,
            stripe,
            shift: chunk.trailing_zeros() as u8,
        })
    }

    /// Inode `inode`'s data in filesystem `info`, laid out as `layout`:
    /// on its branch, reading through its chain if a clone (D529).
    pub fn of(info: &crate::FsInfo, inode: u64, layout: &Layout) -> Option<FileData> {
        let mut d = FileData::new(info.lineage, inode, layout)?;
        d.branch = info.branch();
        let chain = info.chain();
        if chain.len() > d.chain.len() {
            return None;
        }
        d.chain[..chain.len()].copy_from_slice(chain);
        d.chain_len = chain.len() as u8;
        Some(d)
    }

    /// The branches it reads through after its own, parent first.
    pub fn chain(&self) -> &[(u32, u64)] {
        &self.chain[..self.chain_len as usize]
    }

    /// The same data, read through no parent: its clone was flattened
    /// (D532), what it read through copied into its own branch.
    pub fn without_chain(mut self) -> FileData {
        self.chain_len = 0;
        self
    }

    /// The layers a read of epochs from `oldest` goes through, newest
    /// first: its own branch's up to [`Self::upto`], `skipped` left out,
    /// then its chain's up to each one's epoch (D529). A clone's own
    /// epochs begin past its snapshot's, so one `oldest` (a mask's epoch)
    /// holds along the whole chain.
    pub fn layers(&self, oldest: u64, skipped: &[(u64, u64)]) -> Vec<(u32, u64, u64)> {
        let mut out = crate::rollback::layers(self.branch, oldest, self.upto, skipped);
        for &(b, e) in self.chain() {
            if e >= oldest {
                out.push((b, oldest, e));
            }
        }
        out
    }

    /// Bytes per chunk.
    pub fn chunk_size(&self) -> u64 {
        self.chunk
    }

    /// Chunk `chunk`'s name (D482).
    pub fn chunk_name(&self, chunk: u64) -> Vec<u8> {
        self.file_chunk(chunk).name(self.branch)
    }

    fn file_chunk(&self, chunk: u64) -> FileChunk {
        FileChunk {
            lineage: self.lineage,
            inode: self.inode,
            chunk,
            stripe: self.stripe,
            shift: self.shift,
        }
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
    /// bytes there are gone from versions at `epoch` or later, those
    /// before it kept for snapshots (D508), and writes under older
    /// versions refused.
    pub async fn fence(
        &self,
        c: &Rc<Client>,
        version: u64,
        from: u64,
        end: u64,
        mark: u64,
        epoch: u64,
    ) -> Result<(), ClientError> {
        let mut handles = Vec::new();
        for name in self.fence_names(from, end, mark) {
            let (pool, c) = (self.pool, c.clone());
            handles.push(hyperstor_reactor::spawn(async move {
                c.fence_file(pool, &name, version, from, end, epoch).await
            }));
        }
        for h in handles {
            h.await?;
        }
        Ok(())
    }

    /// Whether every primary a cut of `[from, end)` would fence speaks
    /// protocol `needs` or later: a hole punched needs
    /// [`hyperstor_proto::FS_PUNCH_VERSION`]. Checked before the cut
    /// commits, since an older primary could never finish it.
    pub async fn cut_served(
        &self,
        c: &Rc<Client>,
        from: u64,
        end: u64,
        mark: u64,
        needs: u16,
    ) -> Result<bool, ClientError> {
        for name in self.fence_names(from, end, mark) {
            let v = c
                .primary_version(self.pool, hyperstor_placement::NS_FS, &name)
                .await?;
            if v < needs {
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

    /// Reads whole blocks `[at, at + len)` of chunk `chunk` through its
    /// versions from epoch `oldest` to [`Self::upto`], newest first, the
    /// epochs `skipped` left out (D523); a chunk never written reads as
    /// zeros, as a hole does.
    async fn read_blocks(
        &self,
        c: &Client,
        chunk: u64,
        at: u64,
        len: u64,
        oldest: u64,
        skipped: &[(u64, u64)],
    ) -> Result<Vec<u8>, ClientError> {
        let mut layers = self.layers(oldest, skipped);
        if layers.is_empty() {
            return Ok(vec![0; len as usize]);
        }
        // Nodes check a read against the floor of its first layer's
        // branch (D526): always its own, if only as an empty range.
        if self.check && layers[0].0 != self.branch {
            layers.insert(0, (self.branch, 1, 0));
        }
        let name = self.file_chunk(chunk).name(0);
        let check = if self.check { self.epoch + 1 } else { 0 };
        c.read_file_checked(self.pool, &name, &layers, at, len, check)
            .await
    }

    /// Reads bytes `[at, at + len)` of chunk `chunk`, any alignment, as
    /// the masks `hidden` show them: each part between masks' edges from
    /// its own oldest epoch, a block split by an edge read once for each
    /// side.
    async fn read_span(
        &self,
        c: &Client,
        chunk: u64,
        at: u64,
        len: u64,
        hidden: &[Hidden],
        skipped: &[(u64, u64)],
    ) -> Result<Vec<u8>, ClientError> {
        let base = chunk * self.chunk;
        let mut out = vec![0; len as usize];
        for (f, t, oldest) in shown(hidden, base + at, base + at + len) {
            let (lf, lt) = (f - base, t - base);
            let from = lf / BLOCK * BLOCK;
            let to = lt.div_ceil(BLOCK) * BLOCK;
            let got = self
                .read_blocks(c, chunk, from, to - from, oldest, skipped)
                .await?;
            out[(lf - at) as usize..(lt - at) as usize]
                .copy_from_slice(&got[(lf - from) as usize..(lt - from) as usize]);
        }
        Ok(out)
    }

    /// Reads `len` bytes at `off` as the masks `hidden` show them; what
    /// was never written reads as zeros. The caller stops at the file's
    /// size.
    pub async fn read(
        &self,
        c: &Rc<Client>,
        off: u64,
        len: u64,
        hidden: &[Hidden],
    ) -> Result<Vec<u8>, ClientError> {
        self.read_skipping(c, off, len, hidden, Rc::from(Vec::new()))
            .await
    }

    /// [`Self::read`], the epochs `skipped` left out (D523).
    pub async fn read_skipping(
        &self,
        c: &Rc<Client>,
        off: u64,
        len: u64,
        hidden: &[Hidden],
        skipped: Rc<[(u64, u64)]>,
    ) -> Result<Vec<u8>, ClientError> {
        let pieces = self.pieces(off, len);
        let hidden: Rc<[Hidden]> = hidden.into();
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|p| {
                let (me, c, hidden, skipped) = (*self, c.clone(), hidden.clone(), skipped.clone());
                hyperstor_reactor::spawn(async move {
                    let got = me
                        .read_span(&c, p.chunk, p.at, p.len, &hidden, &skipped)
                        .await?;
                    Ok::<_, ClientError>((p, got))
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

    /// Copies what chunk `chunk` shows through its chain alone, as masks
    /// `hidden` show it, into its own branch's version at `epoch` (D532):
    /// the epoch its clone was made at, below every one it wrote under.
    /// Blocks of zeros (holes) aren't written, nor is a chunk read that
    /// no parent holds a version of: a file's mark covers a whole segment
    /// (D483), most of it never written. Bytes written.
    pub async fn copy_through(
        &self,
        c: &Client,
        chunk: u64,
        hidden: &[Hidden],
        epoch: u64,
    ) -> Result<u64, ClientError> {
        let mut held = false;
        for &(b, e) in self.chain() {
            let versions = c
                .file_versions(self.pool, &self.file_chunk(chunk).name(b))
                .await?;
            if versions.iter().any(|v| *v <= e) {
                held = true;
                break;
            }
        }
        if !held {
            return Ok(0);
        }
        let base = chunk * self.chunk;
        let mut view = vec![0u8; self.chunk as usize];
        let name = self.file_chunk(chunk).name(0);
        for (f, t, oldest) in shown(hidden, base, base + self.chunk) {
            let layers: Vec<_> = self
                .chain()
                .iter()
                .filter(|(_, e)| *e >= oldest)
                .map(|&(b, e)| (b, oldest, e))
                .collect();
            if layers.is_empty() {
                continue;
            }
            let (lf, lt) = (f - base, t - base);
            let from = lf / BLOCK * BLOCK;
            let to = lt.div_ceil(BLOCK) * BLOCK;
            let got = c
                .read_file(self.pool, &name, &layers, from, to - from)
                .await?;
            view[lf as usize..lt as usize]
                .copy_from_slice(&got[(lf - from) as usize..(lt - from) as usize]);
        }
        let own = self.chunk_name(chunk);
        let mut written = 0;
        for (at, len) in runs(&view) {
            let bytes = view[at..at + len].to_vec();
            c.put_file_version(self.pool, &own, epoch, at as u64, bytes)
                .await?;
            written += len as u64;
        }
        Ok(written)
    }

    /// Writes `data` at `off` under this data's epoch, a partial block
    /// merged with what the masks `hidden` show of it. Each chunk's piece
    /// goes to its primary as whole blocks: a partial first or last block
    /// is read and merged first. Pieces in different chunks go at once;
    /// on an error, some may have landed.
    pub async fn write(
        &self,
        c: &Rc<Client>,
        off: u64,
        data: &[u8],
        hidden: &[Hidden],
    ) -> Result<(), ClientError> {
        self.write_skipping(c, off, data, hidden, Rc::from(Vec::new()))
            .await
    }

    /// [`Self::write`], partial blocks read with the epochs `skipped` left
    /// out (D523).
    pub async fn write_skipping(
        &self,
        c: &Rc<Client>,
        off: u64,
        data: &[u8],
        hidden: &[Hidden],
        skipped: Rc<[(u64, u64)]>,
    ) -> Result<(), ClientError> {
        let pieces = self.pieces(off, data.len() as u64);
        let hidden: Rc<[Hidden]> = hidden.into();
        let handles: Vec<_> = pieces
            .into_iter()
            .map(|p| {
                let (me, c, hidden, skipped) = (*self, c.clone(), hidden.clone(), skipped.clone());
                let bytes = data[p.buf as usize..(p.buf + p.len) as usize].to_vec();
                hyperstor_reactor::spawn(async move {
                    me.write_piece(&c, p, &bytes, &hidden, &skipped).await
                })
            })
            .collect();
        for h in handles {
            h.await?;
        }
        Ok(())
    }

    async fn write_piece(
        &self,
        c: &Client,
        p: Piece,
        bytes: &[u8],
        hidden: &[Hidden],
        skipped: &[(u64, u64)],
    ) -> Result<(), ClientError> {
        let from = p.at / BLOCK * BLOCK;
        let to = (p.at + p.len).div_ceil(BLOCK) * BLOCK;
        let name = self.chunk_name(p.chunk);
        let (pool, epoch, version) = (self.pool, self.epoch, self.version);
        if from == p.at && to == p.at + p.len {
            return c.write_file(pool, &name, epoch, from, bytes, version).await;
        }
        // Partial blocks at either end: merged into what they hold. Read
        // once when one block holds both ends.
        let mut whole = vec![0; (to - from) as usize];
        let head = from != p.at;
        let tail = to != p.at + p.len;
        if head {
            let b = self
                .read_span(c, p.chunk, from, BLOCK, hidden, skipped)
                .await?;
            whole[..BLOCK as usize].copy_from_slice(&b);
        }
        if tail && !(head && to - from == BLOCK) {
            let b = self
                .read_span(c, p.chunk, to - BLOCK, BLOCK, hidden, skipped)
                .await?;
            let n = whole.len();
            whole[n - BLOCK as usize..].copy_from_slice(&b);
        }
        let skip = (p.at - from) as usize;
        whole[skip..skip + bytes.len()].copy_from_slice(bytes);
        c.write_file(pool, &name, epoch, from, &whole, version)
            .await
    }
}

/// The runs of whole blocks of `buf` not all zeros: (offset, length).
fn runs(buf: &[u8]) -> Vec<(usize, usize)> {
    let block = BLOCK as usize;
    let mut out: Vec<(usize, usize)> = Vec::new();
    for (i, b) in buf.chunks(block).enumerate() {
        if b.iter().all(|x| *x == 0) {
            continue;
        }
        match out.last_mut() {
            Some((at, len)) if *at + *len == i * block => *len += b.len(),
            _ => out.push((i * block, b.len())),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{FileData, Piece, runs};
    use crate::attr::Layout;

    /// Requests are cut at chunks' edges, each piece placed where the
    /// caller's buffer has it; layouts no node places are refused.
    #[test]
    fn a_clone_reads_through_its_chain_from_a_masks_epoch() {
        let layout = Layout {
            pool: 1,
            chunk: 8192,
            stripe: 1,
        };
        let mut info = crate::FsInfo {
            id: 3,
            name: "c".into(),
            tenant: 1,
            project: 0,
            lineage: 9,
            created_ms: 0,
            layout,
            clone: Some(Box::new(crate::info::CloneOf {
                origin: 2,
                snapshot: b"s".to_vec(),
                root: 1,
                branch: 5,
                chain: vec![(2, 7), (0, 3)],
            })),
        };
        let f = FileData::of(&info, 4, &layout).unwrap();
        assert_eq!((f.branch, f.chain()), (5, &[(2, 7), (0, 3)][..]));
        assert_eq!(
            f.layers(0, &[]),
            vec![(5, 0, u64::MAX), (2, 0, 7), (0, 0, 3)]
        );
        // A mask at epoch 5 hides the grandparent's versions.
        assert_eq!(f.layers(5, &[]), vec![(5, 5, u64::MAX), (2, 5, 7)]);
        // The clone's own skipped epochs leave the chain alone.
        assert_eq!(
            f.layers(0, &[(8, 9)]),
            vec![(5, 10, u64::MAX), (5, 0, 7), (2, 0, 7), (0, 0, 3)]
        );
        info.clone = None;
        let o = FileData::of(&info, 4, &layout).unwrap();
        assert_eq!(o.layers(0, &[]), vec![(0, 0, u64::MAX)]);
    }

    /// A flatten writes the blocks that aren't all zeros, in runs.
    #[test]
    fn only_blocks_with_data_are_copied() {
        let mut b = vec![0u8; 6 * 4096];
        b[1] = 1;
        b[4096 + 9] = 2;
        b[4 * 4096] = 3;
        assert_eq!(runs(&b), vec![(0, 8192), (4 * 4096, 4096)]);
        assert!(runs(&[0; 8192]).is_empty());
    }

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
