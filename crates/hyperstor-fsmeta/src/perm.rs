//! Who may do what: the mode bits, as POSIX has them. The metadata
//! server checks every operation itself; a client's own checks are only
//! a shortcut.

use crate::attr::{Attr, Kind, S_ISVTX};
use crate::errno::Errno;
use crate::idmap::IdMap;
use std::rc::Rc;

pub const R: u16 = 4;
pub const W: u16 = 2;
pub const X: u16 = 1;

/// The stored id of a caller its mount's map has none for: no extent
/// holds it.
const NO_ID: u32 = u32::MAX;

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
    /// and the ids still own what it makes. With a map, that holds only
    /// for the inodes the map covers (D592).
    pub checked: bool,
    /// Its mount's map (D590), set by the server from the session, never
    /// sent: the ids here are then the stored ones.
    pub map: Option<Rc<IdMap>>,
}

impl Creds {
    pub fn root() -> Creds {
        Creds::default()
    }

    pub fn user(uid: u32, gid: u32) -> Creds {
        Creds {
            uid,
            gid,
            ..Creds::default()
        }
    }

    /// A VM's caller as the filesystem stores its ids (D592). A user or
    /// group the map has none for is [`NO_ID`]: it owns nothing, and can
    /// make nothing ([`Creds::makes`]). Other groups without one are left
    /// out.
    pub fn mapped(&self, map: &Rc<IdMap>, checked: bool) -> Creds {
        Creds {
            uid: map.uid_in(self.uid).unwrap_or(NO_ID),
            gid: map.gid_in(self.gid).unwrap_or(NO_ID),
            groups: self.groups.iter().filter_map(|g| map.gid_in(*g)).collect(),
            checked,
            map: Some(map.clone()),
        }
    }

    /// Whether it has ids to give what it makes: `EINVAL` for a mapped
    /// VM's caller without them.
    pub fn makes(&self) -> Result<(), Errno> {
        match self.map.is_some() && (self.uid == NO_ID || self.gid == NO_ID) {
            true => Err(Errno::Inval),
            false => Ok(()),
        }
    }

    /// Whether it may do to `a` what only root may: root, or a call its
    /// kernel checked (D490). In a mapped mount, the VM's root or kernel,
    /// and only over an inode whose user is the owner's and whose group
    /// is the owner's or shared (D592), as Linux's
    /// `privileged_wrt_inode_uidgid` has it.
    pub fn privileged_over(&self, a: &Attr) -> bool {
        match &self.map {
            None => self.uid == 0 || self.checked,
            Some(m) => {
                (self.checked || m.uid_out(self.uid) == Some(0))
                    && m.uid_out(a.uid).is_some()
                    && m.gid_out(a.gid).is_some()
            }
        }
    }

    /// Whether it is in group `gid`. A mapped VM's kernel says nothing of
    /// its users' groups, and its root can be in any it has: the VM is in
    /// every group of its map.
    pub fn in_group(&self, gid: u32) -> bool {
        if self.checked
            && let Some(m) = &self.map
        {
            return m.gid_out(gid).is_some();
        }
        self.gid == gid || self.groups.contains(&gid)
    }

    /// Whether it owns `a`: a mapped VM owns what any of its users does,
    /// for the same reason.
    pub fn owns(&self, a: &Attr) -> bool {
        if self.checked
            && let Some(m) = &self.map
        {
            return m.uid_out(a.uid).is_some();
        }
        self.uid == a.uid
    }
}

/// Whether `c` may access `a` for `want` (bits of [`R`], [`W`], [`X`]).
/// Root reads and writes anything, and executes anything with an execute
/// bit set, or any directory.
pub fn allowed(c: &Creds, a: &Attr, want: u16) -> bool {
    if c.checked && c.privileged_over(a) {
        return true;
    }
    if c.privileged_over(a) {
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
    if dir.perm & S_ISVTX == 0 || c.privileged_over(victim) || c.owns(dir) || c.owns(victim) {
        return Ok(());
    }
    Err(Errno::Perm)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attr::Time;
    use crate::idmap::{Extent, SharedGroup};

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
            ..Creds::default()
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
        assert!(guest.privileged_over(&file(0, 10, 0)) && !guest.owns(&file(0, 10, 0)));
        let tmp = Attr::new(Kind::Dir, 0o1777, 0, 0, Time::default());
        assert!(may_remove(&guest, &tmp, &file(0o644, 10, 10)).is_ok());
        assert!(!Creds::user(2001, 2001).privileged_over(&file(0, 2001, 2001)));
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

    /// Owner alice's ids at 1000000, with group 500 shared as 70000.
    fn alice() -> Rc<IdMap> {
        Rc::new(IdMap {
            owner: "alice".into(),
            extents: vec![Extent {
                guest: 0,
                stored: 1_000_000,
                len: 65536,
            }],
            groups: vec![SharedGroup {
                guest: 70_000,
                stored: 500,
            }],
        })
    }

    const MINE: u32 = 1_000_007;
    const BOB: u32 = 2_000_000;

    /// D592: a mapped VM's kernel decides for its owner's inodes only.
    #[test]
    fn a_mapped_vm_decides_only_for_its_own() {
        for user in [Creds::root(), Creds::user(7, 7)] {
            let vm = user.mapped(&alice(), true);
            // Its own, in its own or the shared group: anything.
            for gid in [MINE, 500] {
                let f = file(0o000, MINE, gid);
                assert!(vm.privileged_over(&f) && allowed(&vm, &f, R | W | X));
            }
            // Bob's and the stored root's: the mode bits, as another.
            for uid in [BOB, 0] {
                let f = file(0o604, uid, uid);
                assert!(!vm.privileged_over(&f) && !vm.owns(&f));
                assert!(allowed(&vm, &f, R) && !allowed(&vm, &f, W));
                assert!(!allowed(&vm, &file(0o770, uid, uid), R));
                // The shared group's bits, where the group is shared.
                assert!(allowed(&vm, &file(0o060, uid, 500), R | W));
                assert!(!allowed(&vm, &file(0o007, uid, 500), R));
                assert!(!vm.privileged_over(&file(0, uid, MINE)));
            }
            // Its own in a group that isn't its: as its owner, no more.
            let f = file(0o400, MINE, BOB);
            assert!(vm.owns(&f) && !vm.privileged_over(&f));
            assert!(allowed(&vm, &f, R) && !allowed(&vm, &f, W));
            // Another's file in a sticky directory stays.
            let tmp = Attr::new(Kind::Dir, 0o1777, 0, 0, Time::default());
            assert!(may_remove(&vm, &tmp, &file(0, MINE, MINE)).is_ok());
            assert_eq!(
                may_remove(&vm, &tmp, &file(0o666, BOB, BOB)),
                Err(Errno::Perm)
            );
        }
    }

    /// Without a kernel that checked, the map's users are kept apart, and
    /// only its root is over its inodes.
    #[test]
    fn a_mapped_host_mount_is_checked_by_user() {
        let user = Creds {
            groups: vec![70_000, 99_999],
            ..Creds::user(8, 8)
        }
        .mapped(&alice(), false);
        assert_eq!((user.uid, &user.groups[..]), (1_000_008, &[500][..]));
        assert!(!allowed(&user, &file(0o600, MINE, MINE), R));
        assert!(allowed(&user, &file(0o060, BOB, 500), R));
        let root = Creds::root().mapped(&alice(), false);
        assert!(allowed(&root, &file(0o000, MINE, MINE), R | W));
        assert!(!allowed(&root, &file(0o000, MINE, MINE), X));
        assert!(!allowed(&root, &file(0o600, BOB, BOB), R));
        assert!(!allowed(&root, &file(0o060, BOB, 500), R));
    }

    #[test]
    fn callers_without_a_stored_id_make_nothing() {
        let m = alice();
        for c in [
            Creds::user(65_536, 0),
            Creds::user(0, 65_536),
            Creds::user(70_000, 0),
        ] {
            assert_eq!(c.mapped(&m, true).makes(), Err(Errno::Inval));
            assert_eq!(c.makes(), Ok(()));
        }
        // Nor is a user without one over anything, on a host's mount.
        let c = Creds::user(65_536, 65_536).mapped(&m, false);
        let f = file(0o770, MINE, MINE);
        assert!(!c.owns(&f) && !c.privileged_over(&f) && !allowed(&c, &f, R));
        assert_eq!(Creds::user(7, 70_000).mapped(&m, true).makes(), Ok(()));
    }
}
