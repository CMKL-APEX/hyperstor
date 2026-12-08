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

use crate::EngineError;
use std::cell::RefCell;
use std::rc::Rc;

/// A shard's block-map tree, shared by its objects' block maps
/// ([`crate::blockmap::BlockMap::Tree`]). Block maps can't fail, so the
/// first error a tree operation meets is kept here for the shard to see
/// after each change or read, and fail with (it is poisoned).
pub struct TreeCell {
    tree: RefCell<map::MapTree>,
    error: RefCell<Option<EngineError>>,
}

pub type SharedTree = Rc<TreeCell>;

impl std::fmt::Debug for TreeCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TreeCell")
    }
}

impl TreeCell {
    pub fn new(tree: map::MapTree) -> SharedTree {
        Rc::new(TreeCell {
            tree: RefCell::new(tree),
            error: RefCell::new(None),
        })
    }

    /// Runs `f` on the tree; on an error, keeps the first and returns the
    /// default.
    pub fn run<T: Default>(
        &self,
        f: impl FnOnce(&mut map::MapTree) -> Result<T, EngineError>,
    ) -> T {
        match f(&mut self.tree.borrow_mut()) {
            Ok(v) => v,
            // A page not read while reads are off (D462) isn't damage:
            // the call is run again once it is read.
            Err(EngineError::IndexMiss) => T::default(),
            Err(e) => {
                self.error.borrow_mut().get_or_insert(e);
                T::default()
            }
        }
    }

    /// The tree, for the shard's own calls that return their errors.
    pub fn get(&self) -> std::cell::RefMut<'_, map::MapTree> {
        self.tree.borrow_mut()
    }

    /// The first error since the last call, if any.
    pub fn take_error(&self) -> Option<EngineError> {
        self.error.borrow_mut().take()
    }
}

/// An object's place in its shard's tree: its number (D435), and the tree
/// once attached.
#[derive(Clone)]
pub struct TreeRef {
    pub number: u64,
    pub tree: Option<SharedTree>,
}

impl TreeRef {
    pub fn cell(&self) -> &TreeCell {
        self.tree
            .as_deref()
            .expect("an object's tree is attached when its shard opens")
    }
}

impl std::fmt::Debug for TreeRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TreeRef({})", self.number)
    }
}

impl PartialEq for TreeRef {
    fn eq(&self, other: &Self) -> bool {
        self.number == other.number
    }
}

impl Eq for TreeRef {}
pub mod meta;

/// A shard's metadata tree (HS22 X3), shared with its index, which writes
/// every metadata change through to it; the first error is kept, as
/// [`TreeCell`] keeps the block-map tree's.
pub struct MetaCell {
    tree: RefCell<meta::MetaTree>,
    error: RefCell<Option<EngineError>>,
}

pub type SharedMeta = Rc<MetaCell>;

impl std::fmt::Debug for MetaCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MetaCell")
    }
}

impl MetaCell {
    pub fn new(tree: meta::MetaTree) -> SharedMeta {
        Rc::new(MetaCell {
            tree: RefCell::new(tree),
            error: RefCell::new(None),
        })
    }

    /// Runs `f` on the tree, keeping the first error.
    pub fn run(&self, f: impl FnOnce(&mut meta::MetaTree) -> Result<(), EngineError>) {
        match f(&mut self.tree.borrow_mut()) {
            Ok(()) | Err(EngineError::IndexMiss) => {}
            Err(e) => {
                self.error.borrow_mut().get_or_insert(e);
            }
        }
    }

    pub fn get(&self) -> std::cell::RefMut<'_, meta::MetaTree> {
        self.tree.borrow_mut()
    }

    pub fn take_error(&self) -> Option<EngineError> {
        self.error.borrow_mut().take()
    }
}
