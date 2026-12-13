//! hsfs mounted through FUSE (H2d; 00-filesystem.md F8; 29-hsfs.md
//! §32.10; 04-decisions.md D470, D484, D485).
//!
//! [`abi`] is the kernel's protocol, both directions; [`fs`] serves its
//! requests from a mount of the metadata servers and storage nodes
//! ([`hyperstor_fsmeta::client::Mount`]); [`session`] serves a mounted
//! connection over FUSE over io_uring on the reactor, through [`sys`], the
//! kernel's interfaces. `mount.fuse.hsfs` is the binary. The request handling is the
//! same for virtio-fs (H2e, F8), which speaks the same protocol.

pub mod abi;
pub mod fs;
pub mod session;
pub mod sys;

pub use fs::{FuseFs, Options, Reply};
