//! The on-device index (08-engine.md §7.6; milestone HS22, #486), built
//! in stages. X0: pages with checksums that name their place ([`page`]),
//! inner nodes of block-map trees ([`inner`]), and the buffer pool with a
//! page table ([`pool`]). Nothing here is wired into a shard until X2.

pub mod cow;
pub mod inner;
pub mod map;
pub mod mapleaf;
pub mod page;
pub mod pool;
pub mod radix;
