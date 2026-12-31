//! The node ids of a mapped mount, encrypted (29-hsfs.md §32.13;
//! 04-decisions.md D594): a guest whose root is a user's could name any
//! inode by its number, skipping the directories above it. Under a key
//! made for the mount it can name only what it was given.
//!
//! All 64 bits (a slot and an inode number, D551) are enciphered with
//! FF1, NIST's format-preserving encryption (SP 800-38G), over 64 binary
//! digits with AES-256: a permutation, so an id made up is most likely
//! some slot that isn't served. 0 (no node) and 1 (the device's root, as
//! FUSE has it) stand for themselves: the cipher is walked past them.
//!
//! One FF1 costs microseconds, so ids lately met are remembered.

use aes::Aes256;
use fpe::ff1::{BinaryNumeralString, FF1};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;

/// A device's key, made when it is attached and kept with it.
#[derive(Clone, PartialEq, Eq)]
pub struct Key(pub [u8; 32]);

impl Key {
    /// A new one, from the kernel's random numbers.
    pub fn random() -> Key {
        let mut k = [0; 32];
        for part in k.chunks_mut(8) {
            part.copy_from_slice(&hyperstor_client::random_u64().to_le_bytes());
        }
        Key(k)
    }
}

/// Never printed.
impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Key(..)")
    }
}

/// Ids that name no slot a mount may send before it is cut off (D594).
/// A guest's kernel sends none; one that guesses learns nothing from so
/// few in 2^64.
pub const STRAYS_MAX: u32 = 64;

/// Ids remembered, each way.
const KEPT: usize = 4096;

/// A device's node ids, for all its slots.
pub struct NodeIds {
    ff1: FF1<Aes256>,
    sealed: RefCell<HashMap<u64, u64>>,
    opened: RefCell<HashMap<u64, u64>>,
    /// The slots there are: an id of another is a stray.
    slots: Cell<u64>,
    strays: Cell<u32>,
}

/// Without its key.
impl std::fmt::Debug for NodeIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeIds({} slots)", self.slots.get())
    }
}

fn keep(m: &RefCell<HashMap<u64, u64>>, k: u64, v: u64) {
    let mut m = m.borrow_mut();
    if m.len() >= KEPT {
        m.clear();
    }
    m.insert(k, v);
}

impl NodeIds {
    pub fn new(key: &Key) -> NodeIds {
        NodeIds {
            ff1: FF1::new(&key.0, 2).expect("2 is a radix FF1 takes"),
            sealed: RefCell::default(),
            opened: RefCell::default(),
            slots: Cell::new(1),
            strays: Cell::new(0),
        }
    }

    /// One pass of the cipher, either way.
    fn pass(&self, x: u64, seal: bool) -> u64 {
        let n = BinaryNumeralString::from_bytes_le(&x.to_le_bytes());
        let r = if seal {
            self.ff1.encrypt(&[], &n)
        } else {
            self.ff1.decrypt(&[], &n)
        };
        let b = r.expect("64 binary digits are FF1's").to_bytes_le();
        u64::from_le_bytes(b.try_into().expect("as many digits come out"))
    }

    fn walk(&self, mut x: u64, seal: bool) -> u64 {
        if x <= 1 {
            return x;
        }
        // Out of a permutation of the 2^64, one of all but 0 and 1.
        loop {
            x = self.pass(x, seal);
            if x > 1 {
                return x;
            }
        }
    }

    /// What the guest is given for `node`, a slot and an inode number.
    pub fn seal(&self, node: u64) -> u64 {
        if let Some(&id) = self.sealed.borrow().get(&node) {
            return id;
        }
        let id = self.walk(node, true);
        keep(&self.sealed, node, id);
        id
    }

    /// The slot and inode number of `id`, which the guest sent: any 64
    /// bits, for one it made up. One of no slot is counted.
    pub fn open(&self, id: u64) -> u64 {
        let had = self.opened.borrow().get(&id).copied();
        let node = had.unwrap_or_else(|| {
            let node = self.walk(id, false);
            keep(&self.opened, id, node);
            node
        });
        if node >> crate::fs::NODE_BITS >= self.slots.get() {
            self.strays.set(self.strays.get().saturating_add(1));
        }
        node
    }

    /// The device serves `slots` slots now.
    pub fn set_slots(&self, slots: usize) {
        self.slots.set(slots as u64);
    }

    /// Whether the mount sent so many strays that it is cut off.
    pub fn spent(&self) -> bool {
        self.strays.get() >= STRAYS_MAX
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_come_back_and_the_root_stays() {
        let ids = NodeIds::new(&Key([7; 32]));
        ids.set_slots(3);
        assert_eq!((ids.seal(0), ids.seal(1)), (0, 1));
        assert_eq!((ids.open(0), ids.open(1)), (0, 1));
        let mut seen = std::collections::HashSet::new();
        for slot in 0..3u64 {
            for ino in [1, 2, 3, 1 << 20, (1 << 48) - 1] {
                let node = slot << 48 | ino;
                let id = ids.seal(node);
                assert!(seen.insert(id), "{node:x} shares an id");
                assert_eq!(ids.open(id), node);
                // The same again, remembered or not.
                assert_eq!(NodeIds::new(&Key([7; 32])).seal(node), id);
                if node > 1 {
                    assert_ne!(id, node);
                    assert_ne!(NodeIds::new(&Key([8; 32])).seal(node), id);
                }
            }
        }
        assert!(!ids.spent());
    }

    #[test]
    fn a_guest_that_makes_ids_up_is_soon_cut_off() {
        let ids = NodeIds::new(&Key([9; 32]));
        // Inode numbers as they are, which another mount would show.
        let tried = (2..10_000u64).take_while(|&i| {
            ids.open(i);
            !ids.spent()
        });
        // One in 65536 falls in the slot served.
        assert!(tried.count() < STRAYS_MAX as usize + 8);
    }

    /// The cost of an id not remembered (G82): run with `--ignored
    /// --nocapture` in release.
    #[test]
    #[ignore = "a measurement"]
    fn the_cost_of_an_id() {
        let ids = NodeIds::new(&Key([3; 32]));
        const N: u32 = 200_000;
        for (what, seal) in [("seal", true), ("open", false)] {
            let t = std::time::Instant::now();
            let mut x = 5u64;
            for _ in 0..N {
                x = ids.walk(x, seal);
            }
            eprintln!("{what}: {:?} an id ({x:x})", t.elapsed() / N);
        }
        let id = ids.seal(77);
        let t = std::time::Instant::now();
        for _ in 0..N {
            std::hint::black_box(ids.open(std::hint::black_box(id)));
        }
        eprintln!("remembered: {:?} an id", t.elapsed() / N);
    }
}
