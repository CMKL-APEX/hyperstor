//! Who may do what: the mode bits, as POSIX has them. The metadata
//! server checks every operation itself; a client's own checks are only
//! a shortcut.

use crate::attr::{Attr, Kind, S_ISVTX};
use crate::errno::Errno;

pub const R: u16 = 4;
pub const W: u16 = 2;
pub const X: u16 = 1;

/// The caller: its user, group and other groups.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Creds {
    pub uid: u32,
    pub gid: u32,
    pub groups: Vec<u32>,
    /// Its kernel checked the call already: a session mounted for a VM
    /// over virtio-fs, whose guest checks permissions with groups the
    /// request doesn't carry (04-decisions.md D490). Set by the server
    /// from the session, never sent: nothing is refused for permissions,
    /// and the ids still own what it makes.
    pub checked: bool,
}

impl Creds {
    pub fn root() -> Creds {
        Creds::default()
    }

    pub fn user(uid: u32, gid: u32) -> Creds {
        Creds {
            uid,
            gid,
            groups: Vec::new(),
            checked: false,
        }
    }

    pub fn is_root(&self) -> bool {
        self.uid == 0
    }

    /// Whether it may do what only root may: root, or a call its kernel
    /// checked (D490).
    pub fn privileged(&self) -> bool {
        self.uid == 0 || self.checked
    }

    pub fn in_group(&self, gid: u32) -> bool {
        self.gid == gid || self.groups.contains(&gid)
    }

    pub fn owns(&self, a: &Attr) -> bool {
        self.uid == a.uid
    }
}

/// Whether `c` may access `a` for `want` (bits of [`R`], [`W`], [`X`]).
/// Root reads and writes anything, and executes anything with an execute
/// bit set, or any directory.
pub fn allowed(c: &Creds, a: &Attr, want: u16) -> bool {
    if c.checked {
        return true;
    }
    if c.is_root() {
        return want & X == 0 || a.kind == Kind::Dir || a.perm & 0o111 != 0;
    }
    let bits = if c.owns(a) {
        a.perm >> 6
    } else if c.in_group(a.gid) {
        a.perm >> 3
    } else {
        a.perm
    } & 7;
    bits & want == want
}

pub fn check(c: &Creds, a: &Attr, want: u16) -> Result<(), Errno> {
    match allowed(c, a, want) {
        true => Ok(()),
        false => Err(Errno::Acces),
    }
}

/// Whether `c` may remove or rename `victim` out of `dir`: a sticky
/// directory lets only the owners of the entry or the directory do it.
pub fn may_remove(c: &Creds, dir: &Attr, victim: &Attr) -> Result<(), Errno> {
    if dir.perm & S_ISVTX == 0 || c.privileged() || c.owns(dir) || c.owns(victim) {
        return Ok(());
    }
    Err(Errno::Perm)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attr::Time;

    fn file(perm: u16, uid: u32, gid: u32) -> Attr {
        Attr::new(Kind::File, perm, uid, gid, Time::default())
    }

    #[test]
    fn mode_bits_decide() {
        let f = file(0o640, 10, 20);
        let owner = Creds::user(10, 99);
        let member = Creds {
            uid: 11,
            gid: 99,
            groups: vec![20],
            checked: false,
        };
        let other = Creds::user(12, 30);
        assert!(allowed(&owner, &f, R | W));
        assert!(!allowed(&owner, &f, X));
        assert!(allowed(&member, &f, R));
        assert!(!allowed(&member, &f, W));
        assert!(!allowed(&other, &f, R));
        // The owner's bits decide for the owner, even where others' allow.
        assert!(!allowed(&owner, &file(0o077, 10, 20), R));
        // Root reads and writes, but executes only what something may.
        assert!(allowed(&Creds::root(), &f, R | W));
        assert!(!allowed(&Creds::root(), &f, X));
        assert!(allowed(&Creds::root(), &file(0o001, 10, 20), X));
        let d = Attr::new(Kind::Dir, 0o000, 10, 20, Time::default());
        assert!(allowed(&Creds::root(), &d, R | W | X));
    }

    /// D490: a call a VM's kernel checked is refused nothing, yet its
    /// ids are still its own, not root's.
    #[test]
    fn calls_a_guest_checked_pass() {
        let guest = Creds {
            checked: true,
            ..Creds::user(2001, 2001)
        };
        assert!(allowed(&guest, &file(0o000, 10, 3000), R | W | X));
        assert!(guest.privileged() && !guest.is_root() && !guest.owns(&file(0, 10, 0)));
        let tmp = Attr::new(Kind::Dir, 0o1777, 0, 0, Time::default());
        assert!(may_remove(&guest, &tmp, &file(0o644, 10, 10)).is_ok());
        assert!(!Creds::user(2001, 2001).privileged());
    }

    #[test]
    fn sticky_directories_keep_others_out() {
        let tmp = Attr::new(Kind::Dir, 0o1777, 0, 0, Time::default());
        let mine = file(0o644, 10, 10);
        assert!(may_remove(&Creds::user(10, 10), &tmp, &mine).is_ok());
        assert_eq!(
            may_remove(&Creds::user(11, 10), &tmp, &mine),
            Err(Errno::Perm)
        );
        assert!(may_remove(&Creds::root(), &tmp, &mine).is_ok());
        let open = Attr::new(Kind::Dir, 0o777, 0, 0, Time::default());
        assert!(may_remove(&Creds::user(11, 10), &open, &mine).is_ok());
    }
}
