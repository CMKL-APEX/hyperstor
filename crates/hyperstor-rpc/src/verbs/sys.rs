//! rdma-core's verbs, as far as the transport uses them (D30).
//!
//! `libibverbs.so.1` is loaded when first asked for ([`lib`]), not linked:
//! a build needs no rdma-core, and a host without it has no RDMA
//! transport and loses nothing else.
//!
//! The types are the layouts of rdma-core's `infiniband/verbs.h` (library
//! ABI `IBVERBS_1.x`; sizes and offsets taken from rdma-core 2610.0.8's
//! header with bindgen 0.73, x86-64 Linux). Only what the transport reads
//! or writes is named; the assertions below pin each layout. Where the
//! library owns an object and the header's structure goes on with fields
//! the transport never touches (`ibv_context`, `ibv_qp`, `ibv_cq`), only
//! its first fields are declared, and it is used behind a pointer only.
//!
//! The data-path calls (`ibv_post_send`, `ibv_post_recv`, `ibv_poll_cq`,
//! `ibv_req_notify_cq`) and those of memory windows (`ibv_alloc_mw`,
//! `ibv_dealloc_mw`) are `static inline` in the header: calls through the
//! context's table of operations, written the same way here.
#![allow(non_camel_case_types)]

use std::ffi::{c_char, c_int, c_uint, c_void};
use std::mem::{offset_of, size_of};
use std::sync::OnceLock;

pub const IBV_ACCESS_LOCAL_WRITE: c_int = 1;
pub const IBV_ACCESS_REMOTE_WRITE: c_int = 2;
pub const IBV_ACCESS_REMOTE_READ: c_int = 4;
/// A registration memory windows may be bound to.
pub const IBV_ACCESS_MW_BIND: c_int = 1 << 4;
/// A window bound by a request on a queue pair, reachable through that
/// queue pair only.
pub const IBV_MW_TYPE_2: c_int = 2;
pub const IBV_PORT_ACTIVE: c_uint = 4;
pub const IBV_LINK_LAYER_INFINIBAND: u8 = 1;
pub const IBV_LINK_LAYER_ETHERNET: u8 = 2;
pub const IBV_QPT_RC: c_uint = 2;
pub const IBV_QPS_INIT: c_uint = 1;
pub const IBV_QPS_RTR: c_uint = 2;
pub const IBV_QPS_RTS: c_uint = 3;
pub const IBV_QPS_ERR: c_uint = 6;
pub const IBV_QP_STATE: c_int = 1;
pub const IBV_QP_ACCESS_FLAGS: c_int = 1 << 3;
pub const IBV_QP_PKEY_INDEX: c_int = 1 << 4;
pub const IBV_QP_PORT: c_int = 1 << 5;
pub const IBV_QP_AV: c_int = 1 << 7;
pub const IBV_QP_PATH_MTU: c_int = 1 << 8;
pub const IBV_QP_TIMEOUT: c_int = 1 << 9;
pub const IBV_QP_RETRY_CNT: c_int = 1 << 10;
pub const IBV_QP_RNR_RETRY: c_int = 1 << 11;
pub const IBV_QP_RQ_PSN: c_int = 1 << 12;
pub const IBV_QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
pub const IBV_QP_MIN_RNR_TIMER: c_int = 1 << 15;
pub const IBV_QP_SQ_PSN: c_int = 1 << 16;
pub const IBV_QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
pub const IBV_QP_DEST_QPN: c_int = 1 << 20;
pub const IBV_WR_RDMA_WRITE: c_uint = 0;
pub const IBV_WR_SEND: c_uint = 2;
pub const IBV_WR_RDMA_READ: c_uint = 4;
pub const IBV_WR_LOCAL_INV: c_uint = 7;
pub const IBV_WR_BIND_MW: c_uint = 8;
pub const IBV_SEND_SIGNALED: c_uint = 2;
pub const IBV_SEND_INLINE: c_uint = 8;
pub const IBV_WC_SUCCESS: c_uint = 0;
/// The other end's queue pair doesn't take such a request.
pub const IBV_WC_REM_INV_REQ_ERR: c_uint = 9;
/// The other end's memory isn't registered for it.
pub const IBV_WC_REM_ACCESS_ERR: c_uint = 10;
/// The other end didn't answer, however often it was asked.
pub const IBV_WC_RETRY_EXC_ERR: c_uint = 12;
/// A queue pair on a shared receive queue has taken its last receive.
pub const IBV_EVENT_QP_LAST_WQE_REACHED: c_int = 16;

/// A device in the library's list. Opaque.
#[repr(C)]
pub struct ibv_device {
    _opaque: [u8; 0],
}

/// A protection domain. Opaque.
#[repr(C)]
pub struct ibv_pd {
    _opaque: [u8; 0],
}

/// The entries of `struct ibv_context_ops` the data path calls; the
/// others are the header's compatibility slots and calls never made here.
#[repr(C)]
pub struct ibv_context_ops {
    _compat: [usize; 7],
    pub alloc_mw: Option<unsafe extern "C" fn(*mut ibv_pd, c_int) -> *mut ibv_mw>,
    _bind_mw: usize,
    pub dealloc_mw: Option<unsafe extern "C" fn(*mut ibv_mw) -> c_int>,
    _create_cq: usize,
    pub poll_cq: unsafe extern "C" fn(*mut ibv_cq, c_int, *mut ibv_wc) -> c_int,
    pub req_notify_cq: unsafe extern "C" fn(*mut ibv_cq, c_int) -> c_int,
    _between: [usize; 7],
    pub post_srq_recv:
        unsafe extern "C" fn(*mut ibv_srq, *mut ibv_recv_wr, *mut *mut ibv_recv_wr) -> c_int,
    _then: [usize; 4],
    pub post_send:
        unsafe extern "C" fn(*mut ibv_qp, *mut ibv_send_wr, *mut *mut ibv_send_wr) -> c_int,
    pub post_recv:
        unsafe extern "C" fn(*mut ibv_qp, *mut ibv_recv_wr, *mut *mut ibv_recv_wr) -> c_int,
    _after: [usize; 5],
}

/// The start of `struct ibv_context`.
#[repr(C)]
pub struct ibv_context {
    pub device: *mut ibv_device,
    pub ops: ibv_context_ops,
    pub cmd_fd: c_int,
    pub async_fd: c_int,
}

/// `struct ibv_mw`: a memory window.
#[repr(C)]
pub struct ibv_mw {
    pub context: *mut ibv_context,
    pub pd: *mut ibv_pd,
    pub rkey: u32,
    pub handle: u32,
    pub mw_type: c_int,
}

/// The start of `struct ibv_srq`.
#[repr(C)]
pub struct ibv_srq {
    pub context: *mut ibv_context,
}

/// `struct ibv_srq_init_attr`, with its `struct ibv_srq_attr` in place.
#[repr(C)]
pub struct ibv_srq_init_attr {
    pub srq_context: *mut c_void,
    pub max_wr: u32,
    pub max_sge: u32,
    pub srq_limit: u32,
}

/// `struct ibv_async_event`: what the event is about (a queue pair, a
/// completion queue, a shared receive queue or a port number), and its
/// kind.
#[repr(C)]
pub struct ibv_async_event {
    pub element: *mut c_void,
    pub event_type: c_int,
}

#[repr(C)]
pub struct ibv_comp_channel {
    pub context: *mut ibv_context,
    pub fd: c_int,
    pub refcnt: c_int,
}

/// The start of `struct ibv_cq`.
#[repr(C)]
pub struct ibv_cq {
    pub context: *mut ibv_context,
    pub channel: *mut ibv_comp_channel,
}

/// The start of `struct ibv_qp`.
#[repr(C)]
pub struct ibv_qp {
    pub context: *mut ibv_context,
    pub qp_context: *mut c_void,
    pub pd: *mut ibv_pd,
    pub send_cq: *mut ibv_cq,
    pub recv_cq: *mut ibv_cq,
    pub srq: *mut ibv_srq,
    pub handle: u32,
    pub qp_num: u32,
}

#[repr(C)]
pub struct ibv_mr {
    pub context: *mut ibv_context,
    pub pd: *mut ibv_pd,
    pub addr: *mut c_void,
    pub length: usize,
    pub handle: u32,
    pub lkey: u32,
    pub rkey: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_wc {
    pub wr_id: u64,
    pub status: c_uint,
    pub opcode: c_uint,
    pub vendor_err: u32,
    pub byte_len: u32,
    pub imm_data: u32,
    pub qp_num: u32,
    pub src_qp: u32,
    pub wc_flags: c_uint,
    pub pkey_index: u16,
    pub slid: u16,
    pub sl: u8,
    pub dlid_path_bits: u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_sge {
    pub addr: u64,
    pub length: u32,
    pub lkey: u32,
}

/// `struct ibv_send_wr`; of what follows `send_flags`, only the key a
/// local invalidation names, an RDMA operation's remote address and key,
/// and a memory window's binding are named, and the rest (the unions of
/// other operations) is left zeroed.
#[repr(C)]
pub struct ibv_send_wr {
    pub wr_id: u64,
    pub next: *mut ibv_send_wr,
    pub sg_list: *mut ibv_sge,
    pub num_sge: c_int,
    pub opcode: c_uint,
    pub send_flags: c_uint,
    /// Immediate data, or the key `IBV_WR_LOCAL_INV` invalidates.
    pub invalidate_rkey: u32,
    pub remote_addr: u64,
    pub rkey: u32,
    _rest: [u32; 7],
    /// `bind_mw`: the window, its new key, and its `ibv_mw_bind_info`.
    pub bind_mw: *mut ibv_mw,
    pub bind_rkey: u32,
    _pad: u32,
    pub bind_mr: *mut ibv_mr,
    pub bind_addr: u64,
    pub bind_length: u64,
    pub bind_access: c_uint,
    _pad2: u32,
}

#[repr(C)]
pub struct ibv_recv_wr {
    pub wr_id: u64,
    pub next: *mut ibv_recv_wr,
    pub sg_list: *mut ibv_sge,
    pub num_sge: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_qp_cap {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    pub max_inline_data: u32,
}

#[repr(C)]
pub struct ibv_qp_init_attr {
    pub qp_context: *mut c_void,
    pub send_cq: *mut ibv_cq,
    pub recv_cq: *mut ibv_cq,
    pub srq: *mut ibv_srq,
    pub cap: ibv_qp_cap,
    pub qp_type: c_uint,
    pub sq_sig_all: c_int,
}

#[repr(C, align(8))]
#[derive(Clone, Copy)]
pub struct ibv_gid {
    pub raw: [u8; 16],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_global_route {
    pub dgid: ibv_gid,
    pub flow_label: u32,
    pub sgid_index: u8,
    pub hop_limit: u8,
    pub traffic_class: u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ibv_ah_attr {
    pub grh: ibv_global_route,
    pub dlid: u16,
    pub sl: u8,
    pub src_path_bits: u8,
    pub static_rate: u8,
    pub is_global: u8,
    pub port_num: u8,
}

#[repr(C)]
pub struct ibv_qp_attr {
    pub qp_state: c_uint,
    pub cur_qp_state: c_uint,
    pub path_mtu: c_uint,
    pub path_mig_state: c_uint,
    pub qkey: u32,
    pub rq_psn: u32,
    pub sq_psn: u32,
    pub dest_qp_num: u32,
    pub qp_access_flags: c_uint,
    pub cap: ibv_qp_cap,
    pub ah_attr: ibv_ah_attr,
    pub alt_ah_attr: ibv_ah_attr,
    pub pkey_index: u16,
    pub alt_pkey_index: u16,
    pub en_sqd_async_notify: u8,
    pub sq_draining: u8,
    pub max_rd_atomic: u8,
    pub max_dest_rd_atomic: u8,
    pub min_rnr_timer: u8,
    pub port_num: u8,
    pub timeout: u8,
    pub retry_cnt: u8,
    pub rnr_retry: u8,
    pub alt_port_num: u8,
    pub alt_timeout: u8,
    pub rate_limit: u32,
}

/// `struct ibv_device_attr`, of which only the RDMA READs a queue pair
/// may have outstanding are read: those it answers and those it starts.
#[repr(C, align(8))]
pub struct ibv_device_attr {
    _before: [u8; 144],
    pub max_qp_rd_atom: c_int,
    _between: [u8; 8],
    pub max_qp_init_rd_atom: c_int,
    _after: [u8; 72],
}

/// `struct ibv_port_attr`. The library's `ibv_query_port` symbol fills
/// the fields up to `flags` (its layout from before `port_cap_flags2`);
/// the rest stays as the caller set it.
#[repr(C)]
pub struct ibv_port_attr {
    pub state: c_uint,
    pub max_mtu: c_uint,
    pub active_mtu: c_uint,
    pub gid_tbl_len: c_int,
    pub port_cap_flags: u32,
    pub max_msg_sz: u32,
    pub bad_pkey_cntr: u32,
    pub qkey_viol_cntr: u32,
    pub pkey_tbl_len: u16,
    pub lid: u16,
    pub sm_lid: u16,
    pub lmc: u8,
    pub max_vl_num: u8,
    pub sm_sl: u8,
    pub subnet_timeout: u8,
    pub init_type_reply: u8,
    pub active_width: u8,
    pub active_speed: u8,
    pub phys_state: u8,
    pub link_layer: u8,
    pub flags: u8,
    pub port_cap_flags2: u16,
    pub active_speed_ex: u32,
}

// The header's sizes and offsets (see the module's note).
const _: () = {
    assert!(size_of::<ibv_context_ops>() == 256);
    assert!(offset_of!(ibv_context_ops, alloc_mw) == 56);
    assert!(offset_of!(ibv_context_ops, dealloc_mw) == 72);
    assert!(offset_of!(ibv_context_ops, poll_cq) == 88);
    assert!(offset_of!(ibv_context_ops, req_notify_cq) == 96);
    assert!(offset_of!(ibv_context_ops, post_srq_recv) == 160);
    assert!(offset_of!(ibv_context_ops, post_send) == 200);
    assert!(offset_of!(ibv_context_ops, post_recv) == 208);
    assert!(offset_of!(ibv_context, ops) == 8);
    assert!(offset_of!(ibv_context, async_fd) == 268);
    assert!(size_of::<ibv_srq_init_attr>() == 24 && offset_of!(ibv_srq_init_attr, max_wr) == 8);
    assert!(size_of::<ibv_async_event>() == 16 && offset_of!(ibv_async_event, event_type) == 8);
    assert!(size_of::<ibv_comp_channel>() == 16 && offset_of!(ibv_comp_channel, fd) == 8);
    assert!(offset_of!(ibv_cq, channel) == 8);
    assert!(offset_of!(ibv_qp, qp_num) == 52);
    assert!(size_of::<ibv_mr>() == 48 && offset_of!(ibv_mr, lkey) == 36);
    assert!(size_of::<ibv_wc>() == 48);
    assert!(offset_of!(ibv_wc, byte_len) == 20 && offset_of!(ibv_wc, qp_num) == 28);
    assert!(size_of::<ibv_sge>() == 16 && offset_of!(ibv_sge, lkey) == 12);
    assert!(size_of::<ibv_send_wr>() == 128 && offset_of!(ibv_send_wr, send_flags) == 32);
    assert!(offset_of!(ibv_send_wr, remote_addr) == 40 && offset_of!(ibv_send_wr, rkey) == 48);
    assert!(offset_of!(ibv_send_wr, invalidate_rkey) == 36);
    assert!(offset_of!(ibv_send_wr, bind_mw) == 80 && offset_of!(ibv_send_wr, bind_rkey) == 88);
    assert!(offset_of!(ibv_send_wr, bind_mr) == 96 && offset_of!(ibv_send_wr, bind_addr) == 104);
    assert!(offset_of!(ibv_send_wr, bind_length) == 112);
    assert!(offset_of!(ibv_send_wr, bind_access) == 120);
    assert!(size_of::<ibv_mw>() == 32 && offset_of!(ibv_mw, rkey) == 16);
    assert!(offset_of!(ibv_qp_init_attr, srq) == 24);
    assert!(size_of::<ibv_recv_wr>() == 32 && offset_of!(ibv_recv_wr, num_sge) == 24);
    assert!(size_of::<ibv_qp_cap>() == 20);
    assert!(size_of::<ibv_qp_init_attr>() == 64);
    assert!(offset_of!(ibv_qp_init_attr, cap) == 32 && offset_of!(ibv_qp_init_attr, qp_type) == 52);
    assert!(size_of::<ibv_gid>() == 16 && size_of::<ibv_global_route>() == 24);
    assert!(size_of::<ibv_ah_attr>() == 32);
    assert!(offset_of!(ibv_ah_attr, dlid) == 24 && offset_of!(ibv_ah_attr, port_num) == 30);
    assert!(size_of::<ibv_qp_attr>() == 144);
    assert!(offset_of!(ibv_qp_attr, ah_attr) == 56 && offset_of!(ibv_qp_attr, pkey_index) == 120);
    assert!(offset_of!(ibv_qp_attr, min_rnr_timer) == 128);
    assert!(offset_of!(ibv_qp_attr, rate_limit) == 136);
    assert!(size_of::<ibv_port_attr>() == 56);
    assert!(size_of::<ibv_device_attr>() == 232);
    assert!(offset_of!(ibv_device_attr, max_qp_rd_atom) == 144);
    assert!(offset_of!(ibv_device_attr, max_qp_init_rd_atom) == 156);
    assert!(offset_of!(ibv_port_attr, lid) == 34 && offset_of!(ibv_port_attr, link_layer) == 46);
};

/// The library's calls, by the names of the header.
pub struct Lib {
    pub get_device_list: unsafe extern "C" fn(*mut c_int) -> *mut *mut ibv_device,
    pub free_device_list: unsafe extern "C" fn(*mut *mut ibv_device),
    pub get_device_name: unsafe extern "C" fn(*mut ibv_device) -> *const c_char,
    pub open_device: unsafe extern "C" fn(*mut ibv_device) -> *mut ibv_context,
    pub close_device: unsafe extern "C" fn(*mut ibv_context) -> c_int,
    pub query_device: unsafe extern "C" fn(*mut ibv_context, *mut ibv_device_attr) -> c_int,
    pub query_port: unsafe extern "C" fn(*mut ibv_context, u8, *mut ibv_port_attr) -> c_int,
    pub query_gid: unsafe extern "C" fn(*mut ibv_context, u8, c_int, *mut ibv_gid) -> c_int,
    pub alloc_pd: unsafe extern "C" fn(*mut ibv_context) -> *mut ibv_pd,
    pub dealloc_pd: unsafe extern "C" fn(*mut ibv_pd) -> c_int,
    pub reg_mr: unsafe extern "C" fn(*mut ibv_pd, *mut c_void, usize, c_int) -> *mut ibv_mr,
    pub dereg_mr: unsafe extern "C" fn(*mut ibv_mr) -> c_int,
    pub create_comp_channel: unsafe extern "C" fn(*mut ibv_context) -> *mut ibv_comp_channel,
    pub destroy_comp_channel: unsafe extern "C" fn(*mut ibv_comp_channel) -> c_int,
    pub create_cq: unsafe extern "C" fn(
        *mut ibv_context,
        c_int,
        *mut c_void,
        *mut ibv_comp_channel,
        c_int,
    ) -> *mut ibv_cq,
    pub destroy_cq: unsafe extern "C" fn(*mut ibv_cq) -> c_int,
    pub get_cq_event:
        unsafe extern "C" fn(*mut ibv_comp_channel, *mut *mut ibv_cq, *mut *mut c_void) -> c_int,
    pub ack_cq_events: unsafe extern "C" fn(*mut ibv_cq, c_uint),
    pub create_qp: unsafe extern "C" fn(*mut ibv_pd, *mut ibv_qp_init_attr) -> *mut ibv_qp,
    pub destroy_qp: unsafe extern "C" fn(*mut ibv_qp) -> c_int,
    pub modify_qp: unsafe extern "C" fn(*mut ibv_qp, *mut ibv_qp_attr, c_int) -> c_int,
    pub create_srq: unsafe extern "C" fn(*mut ibv_pd, *mut ibv_srq_init_attr) -> *mut ibv_srq,
    pub destroy_srq: unsafe extern "C" fn(*mut ibv_srq) -> c_int,
    pub get_async_event: unsafe extern "C" fn(*mut ibv_context, *mut ibv_async_event) -> c_int,
    pub ack_async_event: unsafe extern "C" fn(*mut ibv_async_event),
    /// For tests: what the device says a queue pair was set up with.
    #[cfg(test)]
    pub query_qp:
        unsafe extern "C" fn(*mut ibv_qp, *mut ibv_qp_attr, c_int, *mut ibv_qp_init_attr) -> c_int,
}

/// The library, loaded once; None on a host without it, or with one that
/// lacks a call.
pub fn lib() -> Option<&'static Lib> {
    static LIB: OnceLock<Option<Lib>> = OnceLock::new();
    LIB.get_or_init(load).as_ref()
}

/// The symbol `name` of the loaded library `h`, as a function of type
/// `F`; None if the library lacks it.
///
/// # Safety
/// `h` is a library `dlopen` returned, and `F` is a function pointer type
/// with the C signature of the symbol.
unsafe fn symbol<F: Copy>(h: *mut c_void, name: &std::ffi::CStr) -> Option<F> {
    assert!(size_of::<F>() == size_of::<*mut c_void>());
    // SAFETY: `h` is a loaded library and `name` is NUL-terminated.
    let p = unsafe { libc::dlsym(h, name.as_ptr()) };
    if p.is_null() {
        return None;
    }
    // SAFETY: `F` is a function pointer of the symbol's signature (the
    // caller's contract) and as large as the address read into it.
    Some(unsafe { std::mem::transmute_copy::<*mut c_void, F>(&p) })
}

fn load() -> Option<Lib> {
    // SAFETY: a constant, NUL-terminated name; loading the library runs
    // its constructors, which only register its providers.
    let h = unsafe {
        libc::dlopen(
            c"libibverbs.so.1".as_ptr(),
            libc::RTLD_NOW | libc::RTLD_LOCAL,
        )
    };
    if h.is_null() {
        return None;
    }
    macro_rules! sym {
        ($name:literal) => {
            // SAFETY: the symbol is the library's function of this name,
            // whose C signature is the field's type (the header's).
            unsafe { symbol(h, $name) }?
        };
    }
    Some(Lib {
        get_device_list: sym!(c"ibv_get_device_list"),
        free_device_list: sym!(c"ibv_free_device_list"),
        get_device_name: sym!(c"ibv_get_device_name"),
        open_device: sym!(c"ibv_open_device"),
        close_device: sym!(c"ibv_close_device"),
        query_device: sym!(c"ibv_query_device"),
        query_port: sym!(c"ibv_query_port"),
        query_gid: sym!(c"ibv_query_gid"),
        alloc_pd: sym!(c"ibv_alloc_pd"),
        dealloc_pd: sym!(c"ibv_dealloc_pd"),
        reg_mr: sym!(c"ibv_reg_mr"),
        dereg_mr: sym!(c"ibv_dereg_mr"),
        create_comp_channel: sym!(c"ibv_create_comp_channel"),
        destroy_comp_channel: sym!(c"ibv_destroy_comp_channel"),
        create_cq: sym!(c"ibv_create_cq"),
        destroy_cq: sym!(c"ibv_destroy_cq"),
        get_cq_event: sym!(c"ibv_get_cq_event"),
        ack_cq_events: sym!(c"ibv_ack_cq_events"),
        create_qp: sym!(c"ibv_create_qp"),
        destroy_qp: sym!(c"ibv_destroy_qp"),
        modify_qp: sym!(c"ibv_modify_qp"),
        create_srq: sym!(c"ibv_create_srq"),
        destroy_srq: sym!(c"ibv_destroy_srq"),
        get_async_event: sym!(c"ibv_get_async_event"),
        ack_async_event: sym!(c"ibv_ack_async_event"),
        #[cfg(test)]
        query_qp: sym!(c"ibv_query_qp"),
    })
}

/// `ibv_post_send`.
///
/// # Safety
/// As the C call: `qp` is a live queue pair and `wr` a valid request
/// whose buffers stay registered until it completes.
#[inline]
pub unsafe fn post_send(
    qp: *mut ibv_qp,
    wr: *mut ibv_send_wr,
    bad: *mut *mut ibv_send_wr,
) -> c_int {
    // SAFETY: a live queue pair's context and its table are the library's
    // and outlive it; the rest is the caller's contract.
    unsafe { ((*(*qp).context).ops.post_send)(qp, wr, bad) }
}

/// `ibv_post_recv`.
///
/// # Safety
/// As the C call: `qp` is a live queue pair and `wr` a valid request
/// whose buffers stay registered until it completes.
#[inline]
pub unsafe fn post_recv(
    qp: *mut ibv_qp,
    wr: *mut ibv_recv_wr,
    bad: *mut *mut ibv_recv_wr,
) -> c_int {
    // SAFETY: as in `post_send`.
    unsafe { ((*(*qp).context).ops.post_recv)(qp, wr, bad) }
}

/// `ibv_post_srq_recv`.
///
/// # Safety
/// As the C call: `srq` is a live shared receive queue and `wr` a valid
/// request whose buffers stay registered until it completes.
#[inline]
pub unsafe fn post_srq_recv(
    srq: *mut ibv_srq,
    wr: *mut ibv_recv_wr,
    bad: *mut *mut ibv_recv_wr,
) -> c_int {
    // SAFETY: a live queue's context and its table are the library's and
    // outlive it; the rest is the caller's contract.
    unsafe { ((*(*srq).context).ops.post_srq_recv)(srq, wr, bad) }
}

/// `ibv_poll_cq`.
///
/// # Safety
/// As the C call: `cq` is a live completion queue and `wc` has room for
/// `n` entries.
#[inline]
pub unsafe fn poll_cq(cq: *mut ibv_cq, n: c_int, wc: *mut ibv_wc) -> c_int {
    // SAFETY: a live completion queue's context and its table are the
    // library's and outlive it; the rest is the caller's contract.
    unsafe { ((*(*cq).context).ops.poll_cq)(cq, n, wc) }
}

/// `ibv_req_notify_cq`.
///
/// # Safety
/// As the C call: `cq` is a live completion queue.
#[inline]
pub unsafe fn req_notify_cq(cq: *mut ibv_cq, solicited_only: c_int) -> c_int {
    // SAFETY: as in `poll_cq`.
    unsafe { ((*(*cq).context).ops.req_notify_cq)(cq, solicited_only) }
}

/// `ibv_alloc_mw`: a window of type 2 in `pd`, or null where the device
/// has none (the table's entry is empty) or none left.
///
/// # Safety
/// As the C call: `ctx` is the open context `pd` was allocated in.
#[inline]
pub unsafe fn alloc_mw(ctx: *mut ibv_context, pd: *mut ibv_pd) -> *mut ibv_mw {
    // SAFETY: an open context's table is the library's and outlives it;
    // the rest is the caller's contract.
    match unsafe { (*ctx).ops.alloc_mw } {
        // SAFETY: as above.
        Some(f) => unsafe { f(pd, IBV_MW_TYPE_2) },
        None => std::ptr::null_mut(),
    }
}

/// `ibv_dealloc_mw`: the window is invalid from here, wherever it was
/// bound.
///
/// # Safety
/// As the C call: `mw` is a live window, deallocated once.
#[inline]
pub unsafe fn dealloc_mw(mw: *mut ibv_mw) -> c_int {
    // SAFETY: a live window's context and its table are the library's
    // and outlive it; the rest is the caller's contract.
    match unsafe { (*(*mw).context).ops.dealloc_mw } {
        // SAFETY: as above.
        Some(f) => unsafe { f(mw) },
        None => -1,
    }
}
