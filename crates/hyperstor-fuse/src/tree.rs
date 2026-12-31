//! A filesystem and its children served on one connection (29-hsfs.md
//! §32.4; 04-decisions.md D538, D551): a VM's one virtio-fs device.
//!
//! Each mount is a slot, the filesystem 0 and its children after,
//! parents first; a request goes to the slot its node id names in its top
//! 16 bits ([`crate::fs::NODE_BITS`]). A child is mounted over a
//! directory of its nearest served ancestor, as `hsfs mount` mounts it
//! (D538): a lookup that finds that directory answers the child's root
//! instead, marked a submount (`FUSE_ATTR_SUBMOUNT`), and the guest's
//! kernel mounts it there, a superblock of its own. Crossing into a child
//! is then crossing a mount: the kernel refuses renames and links across
//! (`EXDEV`), and each mount refuses another slot's node id too.
//!
//! The directory covered can't be removed or renamed while it is (`EBUSY`),
//! as a mountpoint on a host. Children made after the tree was built
//! aren't in it: they are seen as their parent's plain directory until
//! the device is attached again, as on a host until mounted.

use crate::abi::{self, op};
use crate::fs::{FuseFs, NODE_BITS, Reply};
use crate::nodeid::NodeIds;
use std::collections::HashMap;
use std::future::Future;
use std::rc::Rc;

/// What serves a connection's requests: one mount, or a [`Tree`].
pub trait Serve {
    fn serve_request(
        &self,
        h: &abi::InHeader,
        arg: &[u8],
        payload: &[u8],
    ) -> impl Future<Output = Reply>;
}

impl Serve for FuseFs {
    fn serve_request(
        &self,
        h: &abi::InHeader,
        arg: &[u8],
        payload: &[u8],
    ) -> impl Future<Output = Reply> {
        self.handle(h, arg, payload)
    }
}

/// One served slot: its mount, and its path below the filesystem.
struct Slot {
    fs: Option<Rc<FuseFs>>,
    path: String,
}

/// A filesystem and its children (D551).
pub struct Tree {
    slots: Vec<Slot>,
    /// The directory each child is mounted over, by its node id: the
    /// child's slot.
    covers: HashMap<u64, u16>,
    /// Its node ids' cipher, if they are encrypted (D594): the slots'
    /// own, all the same.
    ids: Option<Rc<NodeIds>>,
}

/// The most slots: node ids have 16 bits for them.
pub const SLOTS_MAX: usize = 1 << 16;

impl Tree {
    /// A tree of filesystem `top` alone, slot 0: its options' `slot`
    /// `Some(0)`.
    pub fn new(top: Rc<FuseFs>) -> Tree {
        Tree {
            ids: top.ids().cloned(),
            slots: vec![Slot {
                fs: Some(top),
                path: String::new(),
            }],
            covers: HashMap::new(),
        }
    }

    /// The slot the next child takes: its options' `slot`.
    pub fn next_slot(&self) -> u16 {
        self.slots.len() as u16
    }

    /// Adds a child, `path` its name below the filesystem (`a`, `a/b`),
    /// in the next slot: mounted over its directory in its nearest served
    /// ancestor, made there as root unless `make` is false (a read-only
    /// device). `fs` None keeps its slot unserved: a child a restart
    /// couldn't mount again, whose node ids the guest may still hold.
    /// Answers why it isn't served, if it isn't; the slot is taken either
    /// way, so the next child's is the same as before a restart.
    pub async fn add(
        &mut self,
        path: &str,
        fs: Option<Rc<FuseFs>>,
        make: bool,
    ) -> Result<(), String> {
        if self.slots.len() >= SLOTS_MAX {
            return Err(format!("{path}: more than {} children", SLOTS_MAX - 1));
        }
        let slot = self.next_slot();
        let r = match &fs {
            Some(_) => self.cover(path, slot, make).await,
            None => Err(format!("{path}: not mounted")),
        };
        self.slots.push(Slot {
            fs: if r.is_ok() { fs } else { None },
            path: path.to_string(),
        });
        if let Some(ids) = &self.ids {
            ids.set_slots(self.slots.len());
        }
        r
    }

    /// Whether its guest made up so many node ids that it is served no
    /// more (D594).
    pub fn cut_off(&self) -> bool {
        self.ids.as_ref().is_some_and(|i| i.spent())
    }

    /// Finds or makes `path`'s directory in its nearest served ancestor,
    /// and covers it with `slot`.
    async fn cover(&mut self, path: &str, slot: u16, make: bool) -> Result<(), String> {
        let (fs, rest) = self
            .slots
            .iter()
            .filter_map(|s| {
                let fs = s.fs.as_ref()?;
                if s.path.is_empty() {
                    return Some((fs, path));
                }
                Some((fs, path.strip_prefix(&s.path)?.strip_prefix('/')?))
            })
            // The deepest: the one with the least left.
            .min_by_key(|(_, rest)| rest.len())
            .ok_or_else(|| format!("{path}: no served ancestor"))?;
        let dir = fs
            .directory(rest, make)
            .await
            .map_err(|e| format!("{path}: its directory: {e:?}"))?;
        self.covers.insert(dir, slot);
        Ok(())
    }

    /// The served mounts, slot 0 first.
    pub fn mounts(&self) -> impl Iterator<Item = &Rc<FuseFs>> {
        self.slots.iter().filter_map(|s| s.fs.as_ref())
    }

    /// The mount serving node id `nodeid`'s slot.
    fn slot_of(&self, nodeid: u64) -> Option<&Rc<FuseFs>> {
        let nodeid = self.ids.as_ref().map_or(nodeid, |i| i.open(nodeid));
        self.slots.get((nodeid >> NODE_BITS) as usize)?.fs.as_ref()
    }

    /// Whether `name` in directory `dir` (node ids) is a directory a
    /// child is mounted over.
    async fn covered(&self, fs: &FuseFs, dir: u64, name: &[u8]) -> bool {
        !self.covers.is_empty()
            && fs
                .lookup_node(dir, name)
                .await
                .is_ok_and(|n| self.covers.contains_key(&n))
    }

    /// Serves one request.
    pub async fn handle(&self, h: &abi::InHeader, arg: &[u8], payload: &[u8]) -> Reply {
        if self.cut_off() {
            return match h.opcode {
                op::FORGET | op::BATCH_FORGET | op::INTERRUPT => Reply::None,
                _ => Reply::Error(libc::EIO),
            };
        }
        match h.opcode {
            // Each mount takes what is its own and ignores the rest.
            op::INTERRUPT | op::BATCH_FORGET => {
                for fs in self.mounts() {
                    fs.handle(h, arg, payload).await;
                }
                return Reply::None;
            }
            op::DESTROY => return Reply::Data(Vec::new()),
            _ => {}
        }
        let Some(fs) = self.slot_of(h.nodeid) else {
            return match h.opcode {
                op::FORGET => Reply::None,
                // A child a restart couldn't mount again.
                _ => Reply::Error(libc::ESTALE),
            };
        };
        // The directory a child covers: neither removed nor renamed, nor
        // replaced by a rename onto it.
        if matches!(h.opcode, op::RMDIR | op::RENAME | op::RENAME2)
            && !self.covers.is_empty()
            && let Some((from, rest)) = abi::name(payload)
        {
            let mut busy = self.covered(fs, h.nodeid, from).await;
            if !busy
                && h.opcode != op::RMDIR
                && let (Some(r), Some((to, _))) =
                    (abi::RenameIn::decode(h.opcode, arg), abi::name(rest))
            {
                busy = self.covered(fs, r.newdir, to).await;
            }
            if busy {
                return Reply::Error(libc::EBUSY);
            }
        }
        let r = fs.handle(h, arg, payload).await;
        if h.opcode == op::LOOKUP
            && let Reply::Data(d) = &r
            && let Some(nodeid) = abi::fh(d)
            && let Some(&slot) = self.covers.get(&nodeid)
            && let Some(child) = self.slots[slot as usize].fs.as_ref()
        {
            return child.submount_entry(h).await;
        }
        r
    }
}

impl Serve for Tree {
    fn serve_request(
        &self,
        h: &abi::InHeader,
        arg: &[u8],
        payload: &[u8],
    ) -> impl Future<Output = Reply> {
        self.handle(h, arg, payload)
    }
}
