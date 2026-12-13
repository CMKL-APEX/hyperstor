//! The kernel's side of a FUSE mount: `/dev/fuse`, `mount(2)`, the `fuse`
//! module's `enable_uring` (D484), and the 128-byte `uring_cmd` entries
//! FUSE over io_uring takes (`fuse_uring_cmd_req` in the command area,
//! the entry's buffers as an `iovec` pair in `addr` and `len`). The
//! crate's `unsafe` is here, but for `session`'s pushes onto its ring.

use io_uring::{opcode, squeue, types};
use std::ffi::CString;
use std::io;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

const ENABLE_URING: &str = "/sys/module/fuse/parameters/enable_uring";

/// `FUSE_IO_URING_CMD_REGISTER` and `_COMMIT_AND_FETCH`.
pub const CMD_REGISTER: u32 = 1;
pub const CMD_COMMIT_AND_FETCH: u32 = 2;

/// `fuse_uring_req_header`: the request's or answer's header (128 bytes),
/// the opcode's structure (128), then `fuse_uring_ent_in_out` (32).
pub const RING_HEADER: usize = 288;
pub const RING_OP_IN: usize = 128;
pub const RING_ENT: usize = 256;

const _: () = assert!(std::mem::size_of::<squeue::Entry128>() == 128);

/// Opens `/dev/fuse`: a new connection, not yet mounted.
pub fn open_dev() -> io::Result<OwnedFd> {
    let path = c"/dev/fuse";
    // SAFETY: a NUL-terminated path; the result is checked.
    let fd = unsafe { libc::open(path.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh descriptor that nothing else owns.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn cstr(b: &[u8]) -> io::Result<CString> {
    CString::new(b).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

/// Mounts the connection `fd` at `target` as type `fuse.hsfs`, shown as
/// `source`, for every user (`allow_other`), without the kernel's own
/// permission checks: the metadata server makes them (D485).
pub fn mount(source: &str, target: &Path, fd: RawFd, readonly: bool) -> io::Result<()> {
    let data = format!("fd={fd},rootmode=40000,user_id=0,group_id=0,allow_other");
    let (src, dst) = (
        cstr(source.as_bytes())?,
        cstr(target.as_os_str().as_bytes())?,
    );
    let (ty, data) = (c"fuse.hsfs", cstr(data.as_bytes())?);
    let mut flags = libc::MS_NOSUID | libc::MS_NODEV;
    if readonly {
        flags |= libc::MS_RDONLY;
    }
    // SAFETY: every pointer is a NUL-terminated string that outlives the
    // call; the result is checked.
    let r = unsafe {
        libc::mount(
            src.as_ptr(),
            dst.as_ptr(),
            ty.as_ptr(),
            flags,
            data.as_ptr().cast(),
        )
    };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Unmounts `target`; `lazy` detaches it now and lets it go once unused.
pub fn unmount(target: &Path, lazy: bool) -> io::Result<()> {
    let dst = cstr(target.as_os_str().as_bytes())?;
    let flags = if lazy { libc::MNT_DETACH } else { 0 };
    // SAFETY: a NUL-terminated path; the result is checked.
    if unsafe { libc::umount2(dst.as_ptr(), flags) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Whether the kernel serves FUSE over io_uring now: `None` without the
/// parameter (a kernel before 6.14, or `fuse` not loaded).
pub fn uring_enabled() -> Option<bool> {
    let v = std::fs::read_to_string(ENABLE_URING).ok()?;
    Some(matches!(v.trim(), "Y" | "1"))
}

/// Turns FUSE over io_uring on (D484); needs root.
pub fn enable_uring() -> io::Result<()> {
    std::fs::write(ENABLE_URING, "Y")
}

/// The CPUs the kernel may run on: one FUSE queue each (`0-31,64-95`).
pub fn possible_cpus() -> io::Result<usize> {
    let s = std::fs::read_to_string("/sys/devices/system/cpu/possible")?;
    let mut last = 0;
    for part in s.trim().split(',') {
        let end = part.rsplit('-').next().unwrap_or(part);
        let n: usize = end
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, s.clone()))?;
        last = last.max(n);
    }
    Ok(last + 1)
}

/// A pipe: its read and write ends.
pub fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    // SAFETY: `fds` has room for both descriptors; the result is checked.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both are fresh descriptors that nothing else owns.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

/// Forks: `Ok(0)` in the child, the child's pid in the parent. Only
/// before any thread starts, so the child is the whole process.
pub fn fork() -> io::Result<i32> {
    // SAFETY: called while the process has one thread (the caller's
    // promise), so the child inherits no lock another thread held.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return Err(io::Error::last_os_error());
    }
    if pid == 0 {
        // SAFETY: no arguments; a new session, detached from the
        // terminal mount(8) ran in.
        unsafe { libc::setsid() };
    }
    Ok(pid)
}

/// Points descriptors `fds` (0, 1, 2) at `/dev/null`: a background
/// process lets go of the terminal or pipes it was started with, so whoever
/// waits for their end (mount(8), a test reading its output) doesn't wait
/// for the mount's.
pub fn null_stdio(fds: &[RawFd]) -> io::Result<()> {
    let path = c"/dev/null";
    // SAFETY: a NUL-terminated path; the result is checked.
    let null = unsafe { libc::open(path.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if null < 0 {
        return Err(io::Error::last_os_error());
    }
    for &fd in fds {
        // SAFETY: both descriptors are open; dup2 replaces `fd` atomically.
        if unsafe { libc::dup2(null, fd) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    // SAFETY: `null` is ours and no longer needed.
    unsafe { libc::close(null) };
    Ok(())
}

/// Whether the process runs as root.
pub fn is_root() -> bool {
    // SAFETY: no arguments, no failure.
    unsafe { libc::geteuid() == 0 }
}

/// A `uring_cmd` to the connection `fd` for queue `qid`: `CMD_REGISTER`
/// with the entry's two buffers (`iov`, which the kernel reads before the
/// submission returns), or `CMD_COMMIT_AND_FETCH` with the answered
/// request's `commit_id`.
pub fn ring_cmd(
    fd: RawFd,
    cmd: u32,
    qid: u16,
    commit_id: u64,
    iov: Option<&[libc::iovec; 2]>,
    user_data: u64,
) -> squeue::Entry128 {
    let mut req = [0u8; 80];
    // fuse_uring_cmd_req: flags (0), commit_id, qid.
    req[8..16].copy_from_slice(&commit_id.to_ne_bytes());
    req[16..18].copy_from_slice(&qid.to_ne_bytes());
    let mut e = opcode::UringCmd80::new(types::Fd(fd), cmd)
        .cmd(req)
        .build()
        .user_data(user_data);
    if let Some(iov) = iov {
        // SAFETY: `Entry128` is `repr(C)` and 128 bytes (checked above),
        // an `io_uring_sqe` then its second half; every field is an
        // integer, so any bytes are valid. `addr` is at byte 16 and `len`
        // at 24, as in `struct io_uring_sqe`.
        let raw = unsafe { &mut *(&mut e as *mut squeue::Entry128).cast::<[u8; 128]>() };
        raw[16..24].copy_from_slice(&(iov.as_ptr() as u64).to_ne_bytes());
        raw[24..28].copy_from_slice(&2u32.to_ne_bytes());
    }
    e
}

/// One queue entry's buffers, which the kernel fills with a request and
/// reads an answer from. They stay put while the kernel holds them: the
/// connection keeps every entry until it ends.
pub struct RingBuf {
    header: Box<[u8]>,
    payload: Box<[u8]>,
    iov: Box<[libc::iovec; 2]>,
}

impl RingBuf {
    pub fn new(payload: usize) -> RingBuf {
        let mut header = vec![0u8; RING_HEADER].into_boxed_slice();
        let mut payload = vec![0u8; payload].into_boxed_slice();
        let iov = Box::new([
            libc::iovec {
                iov_base: header.as_mut_ptr().cast(),
                iov_len: header.len(),
            },
            libc::iovec {
                iov_base: payload.as_mut_ptr().cast(),
                iov_len: payload.len(),
            },
        ]);
        RingBuf {
            header,
            payload,
            iov,
        }
    }

    pub fn iov(&self) -> &[libc::iovec; 2] {
        &self.iov
    }

    /// The request the kernel put here: header, opcode's structure,
    /// payload, and the commit id to answer with. Only between the
    /// entry's completion and its commit, while the kernel leaves it be.
    pub fn request(&self) -> (Vec<u8>, Vec<u8>, Vec<u8>, u64) {
        let ent = &self.header[RING_ENT..];
        let commit_id = u64::from_ne_bytes(ent[8..16].try_into().unwrap_or_default());
        let size = u32::from_ne_bytes(ent[16..20].try_into().unwrap_or_default()) as usize;
        let payload = self.payload[..size.min(self.payload.len())].to_vec();
        (
            self.header[..crate::abi::IN_HEADER].to_vec(),
            self.header[RING_OP_IN..RING_OP_IN + 128].to_vec(),
            payload,
            commit_id,
        )
    }

    /// Writes an answer: its header, then its body as the payload. A body
    /// longer than the payload buffer is refused (`EIO`) instead.
    pub fn answer(&mut self, out: &crate::abi::OutHeader, body: &[u8]) {
        let (out, body) = if body.len() > self.payload.len() {
            let o = crate::abi::OutHeader {
                len: crate::abi::OUT_HEADER as u32,
                error: -libc::EIO,
                unique: out.unique,
            };
            (o, &[][..])
        } else {
            (*out, body)
        };
        let mut w = crate::abi::Writer::default();
        out.encode(&mut w);
        self.header[..w.0.len()].copy_from_slice(&w.0);
        self.payload[..body.len()].copy_from_slice(body);
        let ent = &mut self.header[RING_ENT..];
        ent[16..20].copy_from_slice(&(body.len() as u32).to_ne_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_commands_carry_the_request_and_the_buffers() {
        let b = RingBuf::new(4096);
        let e = ring_cmd(7, CMD_REGISTER, 3, 0, Some(b.iov()), 42);
        // SAFETY: as in `ring_cmd`: 128 bytes of integers.
        let raw = unsafe { &*(&e as *const squeue::Entry128).cast::<[u8; 128]>() };
        assert_eq!(raw[0], 46, "IORING_OP_URING_CMD");
        assert_eq!(i32::from_ne_bytes(raw[4..8].try_into().unwrap()), 7);
        assert_eq!(
            u32::from_ne_bytes(raw[8..12].try_into().unwrap()),
            CMD_REGISTER
        );
        let addr = u64::from_ne_bytes(raw[16..24].try_into().unwrap());
        assert_eq!(addr, b.iov().as_ptr() as u64);
        assert_eq!(u32::from_ne_bytes(raw[24..28].try_into().unwrap()), 2);
        assert_eq!(u64::from_ne_bytes(raw[32..40].try_into().unwrap()), 42);
        // The command area from byte 48: flags, commit id, queue.
        assert_eq!(u16::from_ne_bytes(raw[64..66].try_into().unwrap()), 3);
        let c = ring_cmd(7, CMD_COMMIT_AND_FETCH, 1, 99, None, 5);
        // SAFETY: as above.
        let raw = unsafe { &*(&c as *const squeue::Entry128).cast::<[u8; 128]>() };
        assert_eq!(u64::from_ne_bytes(raw[56..64].try_into().unwrap()), 99);
        assert_eq!(u64::from_ne_bytes(raw[16..24].try_into().unwrap()), 0);
    }

    #[test]
    fn possible_cpus_are_counted() {
        assert!(possible_cpus().unwrap() >= 1);
    }
}
