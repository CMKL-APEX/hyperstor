//! FUSE requests as virtio-fs carries them (H2e; 29-hsfs.md §32.4): each
//! request is one descriptor chain, the guest's request in its readable
//! part and room for the answer in its writable part. The handshake is
//! the guest's `INIT`, answered here; everything else is
//! [`crate::fs::FuseFs`]'s, as over `/dev/fuse`.
//!
//! The guest's kernel checks permissions itself (virtio-fs mounts with
//! `default_permissions`), then the metadata server again with the
//! request's uid and gid (04-decisions.md D485, D489). The guest's
//! process ids mean nothing here, so no supplementary groups are read.

use crate::abi::{self, op};
use crate::fs::Reply;
use crate::tree::Serve;

/// The most a write carries, and a read answers: 1 MiB, as the FUSE
/// mount's.
pub const MAX_WRITE: u32 = 1 << 20;

/// The most a request's readable part may hold: a write of
/// [`MAX_WRITE`] with its headers.
pub const MAX_REQUEST: usize = MAX_WRITE as usize + 4096;

/// The answer to `INIT`: what the guest offers of asynchronous reads, big
/// writes, parallel directory operations, `max_pages` and submounts
/// (a filesystem's children, D551), nothing that
/// needs a notification queue or a DAX window (neither is offered by
/// Cloud Hypervisor), and writes of up to [`MAX_WRITE`].
fn init(i: &abi::InitIn) -> Result<abi::InitOut, i32> {
    if i.major != abi::MAJOR {
        return Err(libc::EPROTO);
    }
    use abi::init as f;
    let want = f::ASYNC_READ
        | f::POSIX_LOCKS
        | f::FLOCK_LOCKS
        | f::BIG_WRITES
        | f::PARALLEL_DIROPS
        | f::MAX_PAGES
        | f::SUBMOUNTS
        | f::INIT_EXT;
    Ok(abi::InitOut {
        major: abi::MAJOR,
        minor: abi::MINOR.min(i.minor),
        max_readahead: i.max_readahead.min(MAX_WRITE),
        flags: want & i.flags | f::INIT_EXT,
        max_background: 64,
        congestion_threshold: 48,
        max_write: MAX_WRITE,
        time_gran: 1,
        max_pages: (MAX_WRITE / 4096) as u16,
    })
}

/// The answer to one request, `msg` being the chain's readable part:
/// an out header and its body, or None for a request that has none
/// (`forget`, `interrupt`) or that can't be read.
pub async fn request(fs: &impl Serve, msg: &[u8]) -> Option<Vec<u8>> {
    let h = abi::InHeader::decode(msg)?;
    let end = (h.len as usize).clamp(abi::IN_HEADER, msg.len());
    let rest = &msg[abi::IN_HEADER..end];
    let r = if h.opcode == op::INIT {
        match abi::InitIn::decode(rest).map(|i| init(&i)) {
            Some(Ok(o)) => {
                let mut w = abi::Writer::default();
                o.encode(&mut w);
                Reply::Data(w.0)
            }
            Some(Err(e)) => Reply::Error(e),
            None => Reply::Error(libc::EINVAL),
        }
    } else {
        let (arg, payload) = abi::split(h.opcode, rest);
        fs.serve_request(&h, arg, payload).await
    };
    let (error, body) = match r {
        Reply::None => return None,
        Reply::Error(e) => (-e, Vec::new()),
        Reply::Data(d) => (0, d),
    };
    let mut w = abi::Writer::default();
    abi::OutHeader {
        len: (abi::OUT_HEADER + body.len()) as u32,
        error,
        unique: h.unique,
    }
    .encode(&mut w);
    w.bytes(&body);
    Some(w.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_takes_what_the_guest_offers_but_io_uring() {
        use abi::init as f;
        let offered =
            f::ASYNC_READ | f::BIG_WRITES | f::MAX_PAGES | f::SUBMOUNTS | f::OVER_IO_URING;
        let o = init(&abi::InitIn {
            major: 7,
            minor: 41,
            max_readahead: 4 << 20,
            flags: offered,
        })
        .unwrap();
        assert_eq!(
            o.flags,
            f::ASYNC_READ | f::BIG_WRITES | f::MAX_PAGES | f::SUBMOUNTS | f::INIT_EXT
        );
        assert_eq!(
            (o.minor, o.max_readahead, o.max_pages),
            (41, MAX_WRITE, 256)
        );
        assert_eq!(
            init(&abi::InitIn {
                major: 8,
                ..Default::default()
            })
            .unwrap_err(),
            libc::EPROTO
        );
    }
}
