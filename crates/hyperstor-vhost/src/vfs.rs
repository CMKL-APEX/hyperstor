//! A filesystem's mount as a virtio-fs device (H2e; 29-hsfs.md §32.4;
//! 04-decisions.md D487–D489): each request on its rings is a FUSE
//! request, served by `hyperstor_fuse` over the mount
//! ([`hyperstor_fsmeta::client::Mount`]), so the guest reaches neither the
//! storage network nor the metadata servers. Queue 0 is the
//! high-priority queue (`forget`, `interrupt`), the others the requests'.
//!
//! A mount lives on one reactor, the one its connection was placed on
//! (D292), and stays there: its opens are that reactor's.

use crate::device::{Ring, Segments, read_stream, write_stream};
use hyperstor_fuse::Tree;
use hyperstor_fuse::virtio::MAX_REQUEST;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use vm_memory::GuestMemoryMmap;

/// virtio-fs's tag: at most 36 bytes, padded with zeros.
pub const TAG_MAX: usize = 36;

/// A filesystem's mount, served to one VM, with its children's (D551).
pub struct FsDev {
    pub tree: Tree,
    /// The filesystem mounted.
    pub filesystem: u128,
}

thread_local! {
    /// The filesystem mounts this reactor serves, by name (D487).
    static FILESYSTEMS: RefCell<HashMap<String, Rc<FsDev>>> = Default::default();
}

/// This reactor's mount named `name`, if it holds it.
pub fn local_fs(name: &str) -> Option<Rc<FsDev>> {
    FILESYSTEMS.with(|f| f.borrow().get(name).cloned())
}

/// Makes `fs` this reactor's mount named `name`.
pub fn hold_fs(name: &str, fs: Rc<FsDev>) {
    FILESYSTEMS.with(|f| f.borrow_mut().insert(name.to_string(), fs));
}

/// Lets go of this reactor's mount named `name`, returning it.
pub fn drop_fs(name: &str) -> Option<Rc<FsDev>> {
    FILESYSTEMS.with(|f| f.borrow_mut().remove(name))
}

/// The mounts this reactor serves.
pub fn local_names() -> Vec<String> {
    FILESYSTEMS.with(|f| f.borrow().keys().cloned().collect())
}

/// The virtio features offered: version 1, indirect descriptors and
/// `EVENT_IDX`. No notification queue (`VIRTIO_FS_F_NOTIFICATION`): Linux
/// has none.
pub fn features() -> u64 {
    use virtio_bindings::virtio_config::VIRTIO_F_VERSION_1;
    use virtio_bindings::virtio_ring::{VIRTIO_RING_F_EVENT_IDX, VIRTIO_RING_F_INDIRECT_DESC};
    [
        VIRTIO_F_VERSION_1,
        VIRTIO_RING_F_INDIRECT_DESC,
        VIRTIO_RING_F_EVENT_IDX,
    ]
    .iter()
    .fold(0, |f, b| f | 1 << b)
}

/// The device's configuration: its tag, then the number of request
/// queues. Hypervisors make their own from their command line; this is
/// for those that ask.
pub fn config(tag: &str, queues: u16) -> Vec<u8> {
    let mut c = vec![0u8; TAG_MAX];
    let t = tag.as_bytes();
    c[..t.len().min(TAG_MAX)].copy_from_slice(&t[..t.len().min(TAG_MAX)]);
    c.extend(u32::from(queues.saturating_sub(1)).to_le_bytes());
    c
}

/// Serves one chain: the guest's request in its readable part, the answer
/// written to its writable part. Returns the bytes written, 0 for a
/// request answered with nothing (or that couldn't be read).
pub(crate) async fn serve(ring: &Ring, fs: &FsDev, mem: &GuestMemoryMmap, segs: &Segments) -> u32 {
    let readable = Segments::total(&segs.readable);
    let writable = Segments::total(&segs.writable);
    // Taken from the connection's budget while it is held (I375).
    let budget = crate::device::lock(ring.shared()).budget().clone();
    let _taken = budget
        .take(readable.min(MAX_REQUEST as u64) + writable)
        .await;
    if ring.stopped() {
        return 0;
    }
    let Some(msg) = read_stream(mem, &segs.readable, 0, readable.min(MAX_REQUEST as u64)) else {
        return 0;
    };
    let Some(mut answer) = hyperstor_fuse::virtio::request(&fs.tree, &msg).await else {
        return 0;
    };
    if answer.len() as u64 > writable {
        // More than the guest made room for: its kernel sizes the room
        // for each opcode, so this is our fault; an I/O error says so.
        answer = too_long(&answer);
        if answer.len() as u64 > writable {
            return 0;
        }
    }
    match write_stream(ring, mem, &segs.writable, 0, &answer) {
        Some(()) => answer.len() as u32,
        None => 0,
    }
}

/// An `EIO` answer in place of `answer`, for the same request.
fn too_long(answer: &[u8]) -> Vec<u8> {
    let mut a = answer[..hyperstor_fuse::abi::OUT_HEADER].to_vec();
    a[0..4].copy_from_slice(&(hyperstor_fuse::abi::OUT_HEADER as u32).to_ne_bytes());
    a[4..8].copy_from_slice(&(-libc::EIO).to_ne_bytes());
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_configuration_is_the_tag_then_the_request_queues() {
        let c = config("fs-vm1", 3);
        assert_eq!(c.len(), 40);
        assert_eq!(&c[..6], b"fs-vm1");
        assert!(c[6..36].iter().all(|b| *b == 0));
        assert_eq!(u32::from_le_bytes(c[36..].try_into().unwrap()), 2);
        let long = "x".repeat(50);
        assert_eq!(&config(&long, 2)[..36], &long.as_bytes()[..36]);
    }

    #[test]
    fn an_answer_too_long_becomes_an_io_error() {
        let mut a = vec![0u8; 16];
        a[0..4].copy_from_slice(&100u32.to_ne_bytes());
        a[8..16].copy_from_slice(&7u64.to_ne_bytes());
        a.extend([1u8; 84]);
        let e = too_long(&a);
        assert_eq!(e.len(), 16);
        assert_eq!(u32::from_ne_bytes(e[0..4].try_into().unwrap()), 16);
        assert_eq!(i32::from_ne_bytes(e[4..8].try_into().unwrap()), -libc::EIO);
        assert_eq!(u64::from_ne_bytes(e[8..16].try_into().unwrap()), 7);
    }
}
