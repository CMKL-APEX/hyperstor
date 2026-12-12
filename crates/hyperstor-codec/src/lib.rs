//! Fixed-layout, little-endian encoding (spec/13-protocol.md §13.1).
//!
//! Both the wire protocol and the engine's on-disk records use this codec.
//! Layouts are explicit and versioned by their users; there is no
//! self-describing format and no general-purpose serializer, so an encoded
//! value is exactly the bytes its `encode` writes.

use thiserror::Error;

pub mod align;
pub mod arena;
pub mod iobuf;

pub use align::{AlignedBuf, BLOCK};
pub use iobuf::IoBuf;

/// Maximum length accepted for one length-prefixed byte string (64 MiB).
///
/// Decoders refuse longer prefixes before allocating, so a corrupt or
/// hostile length can't make them allocate unbounded memory.
pub const MAX_BYTES: usize = 64 << 20;

/// Errors while decoding.
#[derive(Debug, Error, PartialEq, Eq, Clone)]
pub enum DecodeError {
    #[error("unexpected end of input: needed {needed} more bytes")]
    Eof { needed: usize },
    #[error("length {0} exceeds the limit")]
    TooLong(usize),
    #[error("invalid value for {field}: {value}")]
    Invalid { field: &'static str, value: u64 },
    #[error("invalid UTF-8 string")]
    Utf8,
    #[error("{0} trailing bytes")]
    Trailing(usize),
    #[error("checksum mismatch")]
    Checksum,
    #[error("bad magic {0:#x}")]
    Magic(u64),
}

/// Appends encoded values to a byte vector.
#[derive(Default, Debug)]
pub struct Enc {
    buf: Vec<u8>,
}

impl Enc {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn with_capacity(n: usize) -> Self {
        Self {
            buf: Vec::with_capacity(n),
        }
    }

    /// Wraps an existing vector; values are appended after its contents.
    pub fn from_vec(buf: Vec<u8>) -> Self {
        Self { buf }
    }

    pub fn u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(v);
        self
    }
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.u8(v as u8)
    }
    pub fn u16(&mut self, v: u16) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn u128(&mut self, v: u128) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    /// A `u32` length prefix, then the bytes.
    pub fn bytes(&mut self, v: &[u8]) -> &mut Self {
        assert!(v.len() <= MAX_BYTES, "encoded byte string too long");
        self.u32(v.len() as u32);
        self.buf.extend_from_slice(v);
        self
    }
    pub fn str(&mut self, v: &str) -> &mut Self {
        self.bytes(v.as_bytes())
    }
    /// Raw bytes with no prefix; the reader must know the length.
    pub fn raw(&mut self, v: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(v);
        self
    }
    /// A `u32` count, then each item.
    pub fn seq<T>(&mut self, items: &[T], mut f: impl FnMut(&mut Self, &T)) -> &mut Self {
        self.u32(items.len() as u32);
        for it in items {
            f(self, it);
        }
        self
    }
    pub fn len(&self) -> usize {
        self.buf.len()
    }
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }
    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }
    /// Overwrites a `u32` at `at`, for lengths and checksums known only later.
    pub fn patch_u32(&mut self, at: usize, v: u32) {
        self.buf[at..at + 4].copy_from_slice(&v.to_le_bytes());
    }
}

/// Reads encoded values from a byte slice.
#[derive(Debug, Clone)]
pub struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Dec<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let rem = self.buf.len() - self.pos;
        if n > rem {
            return Err(DecodeError::Eof { needed: n - rem });
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }
    pub fn bool(&mut self) -> Result<bool, DecodeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            v => Err(DecodeError::Invalid {
                field: "bool",
                value: v as u64,
            }),
        }
    }
    pub fn u16(&mut self) -> Result<u16, DecodeError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn u128(&mut self) -> Result<u128, DecodeError> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    pub fn bytes(&mut self) -> Result<&'a [u8], DecodeError> {
        let n = self.u32()? as usize;
        if n > MAX_BYTES {
            return Err(DecodeError::TooLong(n));
        }
        self.take(n)
    }
    pub fn str(&mut self) -> Result<&'a str, DecodeError> {
        std::str::from_utf8(self.bytes()?).map_err(|_| DecodeError::Utf8)
    }
    pub fn raw(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        self.take(n)
    }
    /// A `u32` count, then each item. The count is checked against the
    /// remaining input (every item takes at least `min_item` bytes) before
    /// anything is allocated.
    pub fn seq<T>(
        &mut self,
        min_item: usize,
        mut f: impl FnMut(&mut Self) -> Result<T, DecodeError>,
    ) -> Result<Vec<T>, DecodeError> {
        let n = self.u32()? as usize;
        if n.saturating_mul(min_item.max(1)) > self.remaining() {
            return Err(DecodeError::TooLong(n));
        }
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(f(self)?);
        }
        Ok(v)
    }
    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    pub fn position(&self) -> usize {
        self.pos
    }
    /// Fails if any input is left, for decoders that must consume it all.
    pub fn finish(&self) -> Result<(), DecodeError> {
        match self.remaining() {
            0 => Ok(()),
            n => Err(DecodeError::Trailing(n)),
        }
    }
}

/// Which library computes CRC32C in this process (D298, I377).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crc32cImpl {
    /// The `crc32c` crate: three streams of the `crc32` instruction. The
    /// fastest on x86-64 without AVX-512 (Zen 2 and older).
    Crate,
    /// `crc-fast`: the `crc32` instruction fused with carry-less multiplies
    /// over wide registers. About twice as fast where the CPU has AVX-512
    /// with VPCLMULQDQ, or is aarch64 with CRC, AES and PMULL.
    Fast,
}

impl Crc32cImpl {
    pub fn name(self) -> &'static str {
        match self {
            Crc32cImpl::Crate => "crc32c",
            Crc32cImpl::Fast => "crc-fast",
        }
    }

    /// The choice for this CPU, made once per process.
    pub fn chosen() -> Crc32cImpl {
        static CHOICE: std::sync::OnceLock<Crc32cImpl> = std::sync::OnceLock::new();
        *CHOICE.get_or_init(Crc32cImpl::for_this_cpu)
    }

    fn for_this_cpu() -> Crc32cImpl {
        // `crc-fast` picks its own kernels and is correct on any CPU; this
        // only decides where it is the faster of the two. Its AVX-512
        // kernels check `avx512vl` and `vpclmulqdq`; `avx512f` is checked
        // too, which a hypervisor could hide. Its aarch64 kernels use the
        // `crc32` instructions without checking for them (I377), so CRC is
        // checked here.
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx512f")
            && std::arch::is_x86_feature_detected!("avx512vl")
            && std::arch::is_x86_feature_detected!("vpclmulqdq")
            && std::arch::is_x86_feature_detected!("pclmulqdq")
            && std::arch::is_x86_feature_detected!("sse4.2")
        {
            return Crc32cImpl::Fast;
        }
        #[cfg(target_arch = "aarch64")]
        if std::arch::is_aarch64_feature_detected!("crc")
            && std::arch::is_aarch64_feature_detected!("aes")
            && std::arch::is_aarch64_feature_detected!("pmull")
        {
            return Crc32cImpl::Fast;
        }
        Crc32cImpl::Crate
    }
}

/// CRC32C (Castagnoli), by the faster library for this CPU (D298).
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_with(Crc32cImpl::chosen(), data)
}

/// Continues a CRC32C over more data.
#[inline]
pub fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    crc32c_append_with(Crc32cImpl::chosen(), crc, data)
}

/// [`crc32c()`] by a given library: for benchmarks and tests.
#[inline]
pub fn crc32c_with(lib: Crc32cImpl, data: &[u8]) -> u32 {
    match lib {
        Crc32cImpl::Crate => crc32c::crc32c(data),
        Crc32cImpl::Fast => crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, data) as u32,
    }
}

/// [`crc32c_append`] by a given library: for benchmarks and tests.
#[inline]
pub fn crc32c_append_with(lib: Crc32cImpl, crc: u32, data: &[u8]) -> u32 {
    match lib {
        Crc32cImpl::Crate => crc32c::crc32c_append(crc, data),
        Crc32cImpl::Fast => {
            // The digest holds the register before the final inversion.
            let mut d = crc_fast::Digest::new_with_init_state(
                crc_fast::CrcAlgorithm::Crc32Iscsi,
                u64::from(!crc),
            );
            d.update(data);
            d.finalize() as u32
        }
    }
}

/// CRC-64/NVME, S3's `x-amz-checksum-crc64nvme` (reflected polynomial
/// 0x9A6C9329AC4BC9B5, initial value and final XOR all ones), by `crc-fast`,
/// which picks its kernels for the CPU. Only the S3 gateway uses it.
#[inline]
pub fn crc64nvme(data: &[u8]) -> u64 {
    crc_fast::checksum(crc_fast::CrcAlgorithm::Crc64Nvme, data)
}

/// Continues a CRC-64/NVME over more data.
#[inline]
pub fn crc64nvme_append(crc: u64, data: &[u8]) -> u64 {
    // The digest holds the register before the final inversion.
    let mut d = crc_fast::Digest::new_with_init_state(crc_fast::CrcAlgorithm::Crc64Nvme, !crc);
    d.update(data);
    d.finalize()
}

/// A CRC-64/NVME computed as bytes go by (a body's `x-amz-checksum-crc64nvme`).
pub struct Crc64Nvme(crc_fast::Digest);

impl Default for Crc64Nvme {
    fn default() -> Self {
        Crc64Nvme(crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc64Nvme))
    }
}

impl Crc64Nvme {
    pub fn update(&mut self, b: &[u8]) {
        self.0.update(b);
    }

    pub fn finish(self) -> u64 {
        self.0.finalize()
    }
}

/// The CRC-64/NVME of `a` followed by `b`, from both CRCs and `b`'s length:
/// a multipart upload's whole-object checksum from its parts'.
#[inline]
pub fn crc64nvme_combine(crc_a: u64, crc_b: u64, len_b: u64) -> u64 {
    crc_fast::checksum_combine(crc_fast::CrcAlgorithm::Crc64Nvme, crc_a, crc_b, len_b)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CRC-64/NVME one bit at a time.
    fn crc64_bitwise(data: &[u8]) -> u64 {
        let mut c = !0u64;
        for &b in data {
            c ^= b as u64;
            for _ in 0..8 {
                c = (c >> 1) ^ (0x9A6C_9329_AC4B_C9B5 & (c & 1).wrapping_neg());
            }
        }
        !c
    }

    #[test]
    fn crc64nvme_is_the_catalogue_crc_and_continues_and_combines() {
        // The CRC catalogue's check value for CRC-64/NVME.
        assert_eq!(crc64nvme(b"123456789"), 0xAE8B_1486_0A79_9888);
        assert_eq!(crc64nvme(b""), 0);
        let data: Vec<u8> = (0..70_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 11) as u8)
            .collect();
        for len in [0, 1, 7, 8, 15, 16, 63, 64, 255, 4095, 4096, 4097, 70_000] {
            for start in [0, 1, 5] {
                let d = &data[start..(start + len).min(data.len())];
                assert_eq!(crc64nvme(d), crc64_bitwise(d), "length {len} from {start}");
            }
        }
        let whole = crc64nvme(&data);
        for cut in [0, 1, 4096, 33_333, 70_000] {
            let (a, b) = data.split_at(cut);
            assert_eq!(crc64nvme_append(crc64nvme(a), b), whole, "append at {cut}");
            assert_eq!(
                crc64nvme_combine(crc64nvme(a), crc64nvme(b), b.len() as u64),
                whole,
                "combine at {cut}"
            );
        }
        let mut c = 0;
        for piece in data.chunks(1000) {
            c = crc64nvme_append(c, piece);
        }
        assert_eq!(c, whole);
        // Streamed, as a body arrives.
        let mut h = Crc64Nvme::default();
        h.update(b"123456789");
        assert_eq!(h.finish(), 0xAE8B_1486_0A79_9888);
        for step in [1, 7, 4096, 70_000] {
            let mut h = Crc64Nvme::default();
            for piece in data.chunks(step) {
                h.update(piece);
            }
            assert_eq!(h.finish(), whole, "in pieces of {step}");
        }
    }

    #[test]
    fn round_trip() {
        let mut e = Enc::new();
        e.u8(7)
            .bool(true)
            .u16(0xbeef)
            .u32(0xdead_beef)
            .u64(u64::MAX - 1)
            .u128(1 << 100)
            .bytes(b"hello")
            .str("wörld")
            .raw(&[1, 2, 3])
            .seq(&[10u32, 20, 30], |e, v| {
                e.u32(*v);
            });
        let v = e.into_vec();
        let mut d = Dec::new(&v);
        assert_eq!(d.u8().unwrap(), 7);
        assert!(d.bool().unwrap());
        assert_eq!(d.u16().unwrap(), 0xbeef);
        assert_eq!(d.u32().unwrap(), 0xdead_beef);
        assert_eq!(d.u64().unwrap(), u64::MAX - 1);
        assert_eq!(d.u128().unwrap(), 1 << 100);
        assert_eq!(d.bytes().unwrap(), b"hello");
        assert_eq!(d.str().unwrap(), "wörld");
        assert_eq!(d.raw(3).unwrap(), &[1, 2, 3]);
        assert_eq!(d.seq(4, |d| d.u32()).unwrap(), vec![10, 20, 30]);
        d.finish().unwrap();
    }

    #[test]
    fn truncated_input_is_an_error_not_a_panic() {
        let mut e = Enc::new();
        e.u64(1).bytes(b"abcdef");
        let v = e.into_vec();
        for cut in 0..v.len() {
            let mut d = Dec::new(&v[..cut]);
            let r = d.u64().and_then(|_| d.bytes().map(|_| ()));
            assert!(r.is_err(), "cut at {cut} decoded");
        }
    }

    #[test]
    fn hostile_lengths_are_refused_before_allocating() {
        let mut e = Enc::new();
        e.u32(u32::MAX);
        let v = e.into_vec();
        assert!(matches!(Dec::new(&v).bytes(), Err(DecodeError::TooLong(_))));
        assert!(matches!(
            Dec::new(&v).seq(8, |d| d.u64()),
            Err(DecodeError::TooLong(_))
        ));
    }

    #[test]
    fn bad_bool_and_utf8() {
        assert!(Dec::new(&[2]).bool().is_err());
        let mut e = Enc::new();
        e.bytes(&[0xff, 0xfe]);
        assert_eq!(Dec::new(e.as_slice()).str(), Err(DecodeError::Utf8));
    }

    #[test]
    fn crc32c_known_value() {
        // RFC 3720 test vector: 32 bytes of zeros.
        assert_eq!(crc32c(&[0u8; 32]), 0x8a91_36aa);
        let a = crc32c(b"hello ");
        assert_eq!(crc32c_append(a, b"world"), crc32c(b"hello world"));
    }

    /// Both libraries (crc32c 0.6.9, I304; crc-fast, I377) agree with a
    /// bitwise CRC at lengths that reach each of their parts: unaligned
    /// heads and tails, 8-byte words, the short and long three-way loops,
    /// and the wide-register kernels.
    #[test]
    fn crc32c_agrees_with_a_bitwise_crc_at_every_length() {
        fn bitwise(data: &[u8]) -> u32 {
            let mut crc = !0u32;
            for &b in data {
                crc ^= b as u32;
                for _ in 0..8 {
                    crc = (crc >> 1) ^ (0x82f6_3b78 & (crc & 1).wrapping_neg());
                }
            }
            !crc
        }
        let data: Vec<u8> = (0..70_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for len in [
            0, 1, 7, 8, 9, 63, 255, 767, 768, 769, 4095, 4096, 24_575, 24_576, 70_000,
        ] {
            for start in [0, 1, 3] {
                let d = &data[start..(start + len).min(data.len())];
                let want = bitwise(d);
                assert_eq!(crc32c(d), want, "length {len} from {start}");
                for lib in [Crc32cImpl::Crate, Crc32cImpl::Fast] {
                    assert_eq!(
                        crc32c_with(lib, d),
                        want,
                        "{lib:?} length {len} from {start}"
                    );
                }
            }
        }
    }

    /// The two libraries agree on every length up to two blocks and a bit,
    /// from every offset in a cache line, and when one call continues
    /// another at every split of a block and a bit (D298).
    #[test]
    fn the_two_libraries_agree_everywhere() {
        let data: Vec<u8> = (0..(8192 + 64 + 1000) as u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 11) as u8)
            .collect();
        for start in 0..64 {
            for len in 0..=8192 + 1 {
                let d = &data[start..start + len];
                let seed = (len as u32).wrapping_mul(0x9e37_79b9) ^ start as u32;
                assert_eq!(
                    crc32c_append_with(Crc32cImpl::Fast, seed, d),
                    crc32c_append_with(Crc32cImpl::Crate, seed, d),
                    "length {len} from {start}"
                );
                if len % 61 == 0 {
                    assert_eq!(
                        crc32c_with(Crc32cImpl::Fast, d),
                        crc32c_with(Crc32cImpl::Crate, d),
                        "length {len} from {start}"
                    );
                }
            }
        }
        let whole = &data[3..3 + 4097];
        let want = crc32c_with(Crc32cImpl::Crate, whole);
        for at in 0..=whole.len() {
            let (a, b) = whole.split_at(at);
            for lib in [Crc32cImpl::Crate, Crc32cImpl::Fast] {
                assert_eq!(
                    crc32c_append_with(lib, crc32c_with(lib, a), b),
                    want,
                    "{lib:?} split at {at}"
                );
            }
        }
    }

    #[test]
    fn the_choice_is_made_once_and_named() {
        let c = Crc32cImpl::chosen();
        assert_eq!(Crc32cImpl::chosen(), c);
        assert!(["crc32c", "crc-fast"].contains(&c.name()));
    }
}
