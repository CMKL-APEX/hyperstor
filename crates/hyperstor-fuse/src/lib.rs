//! hsfs mounted through FUSE (H2d; 00-filesystem.md F8; 29-hsfs.md
//! §32.10; 04-decisions.md D470, D484, D485).
//!
//! [`abi`] is the kernel's protocol, both directions; [`fs`] serves its
//! requests from a mount of the metadata servers and storage nodes
//! ([`hyperstor_fsmeta::client::Mount`]); [`session`] serves a mounted
//! connection over FUSE over io_uring on the reactor, through [`sys`], the
//! kernel's interfaces. `mount.fuse.hsfs` is the binary. [`virtio`]
//! serves the same requests as virtio-fs carries them, for
//! `hyperstor-vhost` (H2e, F8), and [`tree`] a filesystem with its
//! children on one such device (D551).

pub mod abi;
pub mod fs;
pub mod nodeid;
pub mod session;
pub mod sys;
pub mod tree;
pub mod virtio;

pub use fs::{FuseFs, Options, Reply};
pub use tree::Tree;
