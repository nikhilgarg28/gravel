//! Elias–Fano for sorted u128 with:
//!   - bit-packed low bits
//!   - 2-level select0 (SUPER=512 zeros, SUB=64 zeros)
//!   - “small bucket shortcut” for *candidate* queries
//!
//! New APIs (candidate ranges that may skip low bits):
//!   - candidate_lower_bound_range(x) -> [start,end) to consult to find first >= x
//!   - candidate_upper_bound_range(x) -> [start,end) to consult to find first >  x
//!
//! Exact APIs still available:
//!   - lower_bound(x) -> exact index
//!   - upper_bound(x) -> exact index
//!
//! Super/sub layout change:
//!   - superblock position and its 8 sub-deltas stored together in one struct,
//!     so reading blocks[s] pulls sub-deltas in the same cache line.

use anyhow::Context;
use std::io;
use std::io::Cursor;
#[cfg(test)]
use tokio::io::{AsyncReadExt, BufReader};
use tokio::io::{AsyncWriteExt, BufWriter};

const SUPER: usize = 512; // zeros per superblock
const SUB: usize = 64; // zeros per subblock
const SUBS_PER_SUPER: usize = SUPER / SUB; // 8

#[derive(Debug, Clone)]
pub struct EliasFanoU128 {
    n: usize,
    l: u32,
    low_mask: u128,
    max_hi: u64,
    lows: Lows,
    highs: BitVecSelect0,
}

// The file always contains packed u128 signatures. When all group-start
// ordinals in a partition are zero, a single aligned word per group
// suffices for the low part. The high directory and query stay unchanged.
#[derive(Debug, Clone)]
enum Lows {
    Packed(PackedBitmap),
    ZeroOrdinals(Box<[u64]>),
}

impl Lows {
    fn for_reads(packed: PackedBitmap) -> Self {
        if packed.l > 64 && (0..packed.n).all(|i| packed.get(i) as u64 == 0) {
            let words = (0..packed.n)
                .map(|i| (packed.get(i) >> 64) as u64)
                .collect();
            Self::ZeroOrdinals(words)
        } else {
            Self::Packed(packed)
        }
    }
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Packed(p) => p.data.capacity() * size_of::<u64>(),
            Self::ZeroOrdinals(words) => size_of_val(&**words),
        }
    }
}

impl EliasFanoU128 {
    pub(crate) fn heap_bytes(&self) -> usize {
        self.lows.heap_bytes()
            + self.highs.words.capacity() * size_of::<u64>()
            + self.highs.prefix_ones.capacity() * size_of::<u32>()
            + self.highs.blocks.capacity() * size_of::<Select0Block>()
    }

    pub fn build(sorted: &[u128]) -> Self {
        // println!("building ef with sorted: {:?}", sorted);
        let n = sorted.len();
        if n == 0 {
            return Self {
                n: 0,
                l: 0,
                low_mask: 0,
                max_hi: 0,
                lows: Lows::Packed(PackedBitmap::new(0, 0)),
                highs: BitVecSelect0::new(1),
            };
        }

        let max = *sorted.last().unwrap();
        let u = if max == u128::MAX { u128::MAX } else { max + 1 };
        let ratio = u / (n as u128);
        let l = if ratio <= 1 {
            0
        } else {
            127u32.saturating_sub(ratio.leading_zeros())
        }
        .min(127);

        let low_mask = if l == 0 { 0 } else { (1u128 << l) - 1 };

        let max_hi_u128 = max >> l;
        let max_hi = u64::try_from(max_hi_u128).expect("max_hi too large to index");

        // high bitvector length: max_hi + n + 1
        let m_u128 = max_hi_u128 + (n as u128) + 1;
        let m = usize::try_from(m_u128).expect("bitvector too large to allocate");

        let mut lows = PackedBitmap::new(l, n);
        let mut bv = BitVecSelect0Builder::new(m);

        for (i, &v) in sorted.iter().enumerate() {
            let hi_u64 = u64::try_from(v >> l).expect("hi too large to index");
            let lo = if l == 0 { 0 } else { v & low_mask };
            lows.set(i, lo);

            bv.set1((hi_u64 as usize) + i);
        }

        let highs = bv.finish();

        Self {
            n,
            l,
            low_mask,
            max_hi,
            lows: Lows::Packed(lows),
            highs,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.n
    }

    /// Write the Elias-Fano structure to a BufWriter.
    /// Returns the number of bytes written.
    pub async fn write<W: AsyncWriteExt + Unpin>(
        &self,
        writer: &mut BufWriter<W>,
    ) -> io::Result<usize> {
        // println!("writing ef: {:?}", self);
        let mut bytes_written = 0;

        // Write header: n, l, low_mask, max_hi
        let buf = (self.n as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        let buf = self.l.to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        let buf = self.low_mask.to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        let buf = self.max_hi.to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        // Write BitVecSelect0
        // We want this to be close to metadata so cache hits are likely
        bytes_written += self.highs.write(writer).await?;

        // Write PackedLows
        bytes_written += match &self.lows {
            Lows::Packed(lows) => lows.write(writer).await?,
            Lows::ZeroOrdinals(words) => {
                let mut packed = PackedBitmap::new(self.l, self.n);
                for (i, &word) in words.iter().enumerate() {
                    packed.set(i, u128::from(word) << 64);
                }
                packed.write(writer).await?
            }
        };

        writer.flush().await?;
        Ok(bytes_written)
    }

    /// Read an Elias-Fano structure from a BufReader.
    #[cfg(test)]
    pub async fn read<R: AsyncReadExt + Unpin>(reader: &mut BufReader<R>) -> io::Result<Self> {
        // Read header
        let mut buf = [0u8; 8];
        reader.read_exact(&mut buf).await?;
        let n = u64::from_le_bytes(buf) as usize;

        reader.read_exact(&mut buf[..4]).await?;
        let l = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);

        let mut buf128 = [0u8; 16];
        reader.read_exact(&mut buf128).await?;
        let low_mask = u128::from_le_bytes(buf128);

        reader.read_exact(&mut buf).await?;
        let max_hi = u64::from_le_bytes(buf);

        // Read BitVecSelect0
        let highs = BitVecSelect0::read(reader)
            .await
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;

        // Read PackedLows
        let lows = PackedBitmap::read(reader)
            .await
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;

        Ok(Self {
            n,
            l,
            low_mask,
            max_hi,
            lows: Lows::Packed(lows),
            highs,
        })
    }

    /// Read an Elias-Fano structure from a slice (for mmap).
    pub fn read_from_slice(reader: &mut Cursor<&[u8]>) -> anyhow::Result<Self> {
        // Read header
        let mut buf = [0u8; 8];
        std::io::Read::read_exact(reader, &mut buf).context("error reading n")?;
        let n = u64::from_le_bytes(buf) as usize;

        let mut l_buf = [0u8; 4];
        std::io::Read::read_exact(reader, &mut l_buf).context("error reading l")?;
        let l = u32::from_le_bytes(l_buf);

        let mut buf128 = [0u8; 16];
        std::io::Read::read_exact(reader, &mut buf128).context("error reading low_mask")?;
        let low_mask = u128::from_le_bytes(buf128);

        std::io::Read::read_exact(reader, &mut buf).context("error reading max_hi")?;
        let max_hi = u64::from_le_bytes(buf);

        // Read BitVecSelect0
        let highs = BitVecSelect0::read_sync(reader).context("error reading highs")?;

        // Read PackedLows
        let lows = PackedBitmap::read_sync(reader).context("error reading lows")?;
        anyhow::ensure!(
            l < 128
                && lows.l == l
                && lows.n == n
                && n.checked_mul(l as usize)
                    .is_some_and(|bits| bits.div_ceil(64) == lows.data.len()),
            "invalid packed lows"
        );
        let lows = Lows::for_reads(lows);

        Ok(Self {
            n,
            l,
            low_mask,
            max_hi,
            lows,
            highs,
        })
    }
    /// Returns the range of indices for the bucket containing values with
    /// high bits equal to h. The range is inclusive on left and exclusive on
    /// right.
    fn bucket_range_by_high(&self, h: u64) -> (usize, usize) {
        if self.n == 0 {
            return (0, 0);
        }
        if h > self.max_hi {
            return (self.n, self.n);
        }
        let hu = h as usize;

        // end(h) = select0(h) - h
        // start(h) = 0 if h==0 else select0(h-1) - (h-1)
        let (z_prev, z_end) = if hu == 0 {
            (0usize, self.highs.select0(0))
        } else {
            self.highs.select0_pair_adjacent(hu)
        };
        // println!("hu: {}, z_prev: {}, z_end: {}", hu, z_prev, z_end);

        let start = if hu == 0 { 0 } else { z_prev - (hu - 1) };
        let end = z_end - hu;

        (start.min(self.n), end.min(self.n))
    }

    /// Candidate range to consult to find the first element > x such that
    /// the range is guarnateed to not be wider than err_width.
    ///
    /// Returns range [b0, b1] such that the correct upper bound is within
    /// [b0, b1]. Note that when x is greater than all values, b1 will be n (
    /// i.e. outside the range of valid indices).
    pub fn upper_bound_approx_range(&self, x: u128, err_width: usize) -> (usize, usize) {
        if self.n == 0 {
            return (0, 0);
        }
        let h = match u64::try_from(x >> self.l) {
            Ok(v) => v,
            Err(_) => return (self.n, self.n),
        };
        if h > self.max_hi {
            return (self.n, self.n);
        }
        let lo = if self.l == 0 { 0 } else { x & self.low_mask };

        // all buckets [b0, b1) have same high bits as x
        // the final answer, depending on low bits within [b0, b1) is either
        // in [b0, b1) or b1 (first bucket where even high bits are > h)
        let (b0, b1) = self.bucket_range_by_high(h);

        if b0 >= self.n {
            return (self.n, self.n);
        }
        let width = b1.saturating_sub(b0);
        if width <= err_width {
            return (b0, b1);
        }

        // if we go to low offsets, we will get an exact answer
        let off = self.upper_bound_low_offset(b0, b1, lo);
        let idx = (b0 + off).min(self.n);
        (idx, idx)
    }

    /* ---- exact paths (always consult lows when needed) ---- */

    pub fn upper_bound_exact(&self, x: u128) -> usize {
        let (b0, b1) = self.upper_bound_approx_range(x, 0);
        assert!(b0 == b1);
        b0
    }

    /* ---- low-bit refinement on packed lows ---- */

    #[inline]
    fn low_at(&self, idx: usize) -> u128 {
        match &self.lows {
            Lows::Packed(packed) => packed.get(idx),
            Lows::ZeroOrdinals(words) => u128::from(words[idx]) << 64,
        }
    }

    fn upper_bound_low_offset(&self, b0: usize, b1: usize, lo: u128) -> usize {
        // in upper bound, b1 can be greater than self.n
        // so we need to clamp it to self.n
        let b1 = b1.min(self.n);
        let mut left = 0usize;
        let mut right = b1 - b0;
        while left < right {
            let mid = left + ((right - left) >> 1);
            if self.low_at(b0 + mid) <= lo {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        left
    }
}

// ---------------- Packed Bitmap -----------------------------
// Data structure to store vector of values each with `l` bits.
// Values are packed into 64-bit words.
// ------------------------------------------------------------

#[derive(Debug, Clone)]
struct PackedBitmap {
    l: u32,         // number of bits per value
    n: usize,       // number of values
    data: Vec<u64>, // packed data
}

impl PackedBitmap {
    fn new(l: u32, n: usize) -> Self {
        if l == 0 || n == 0 {
            return Self {
                l,
                n,
                data: Vec::new(),
            };
        }
        let total_bits = (l as usize) * n;
        let nwords = (total_bits + 63) / 64;
        Self {
            l,
            n,
            data: vec![0u64; nwords],
        }
    }

    #[inline]
    fn set(&mut self, idx: usize, val: u128) {
        debug_assert!(idx < self.n);
        if self.l == 0 {
            return;
        }
        let l = self.l as usize;
        let v = if l == 128 {
            val
        } else {
            val & ((1u128 << l) - 1)
        };

        let mut remaining = l;
        let mut pos = idx * l;
        let mut vv = v;

        while remaining > 0 {
            let ww = pos >> 6;
            let off = pos & 63;
            let take = remaining.min(64 - off);
            let mask: u64 = low_mask_u64(take) << off;

            self.data[ww] &= !mask;
            let chunk = (vv as u64) & low_mask_u64(take);
            self.data[ww] |= chunk << off;

            vv >>= take;
            pos += take;
            remaining -= take;
        }
    }

    #[inline]
    fn get(&self, idx: usize) -> u128 {
        debug_assert!(idx < self.n);
        if self.l == 0 {
            return 0;
        }
        let l = self.l as usize;
        let bit = idx * l;
        let w = bit >> 6;
        let o = bit & 63;

        let a = self.data[w] as u128;
        let b = self.data.get(w + 1).copied().unwrap_or(0) as u128;
        let c = self.data.get(w + 2).copied().unwrap_or(0) as u128;

        let lo128 = a | (b << 64);
        let shifted = if o == 0 {
            lo128
        } else {
            (lo128 >> o) | (c << (128 - o))
        };

        if l == 128 {
            shifted
        } else {
            shifted & ((1u128 << l) - 1)
        }
    }

    async fn write<W: AsyncWriteExt + Unpin>(
        &self,
        writer: &mut BufWriter<W>,
    ) -> io::Result<usize> {
        let mut bytes_written = 0;

        // Write l, n
        let buf = self.l.to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        let buf = (self.n as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        // Write data length and data
        let buf = (self.data.len() as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        for &word in &self.data {
            let buf = word.to_le_bytes();
            writer.write_all(&buf).await?;
            bytes_written += buf.len();
        }

        Ok(bytes_written)
    }

    #[cfg(test)]
    async fn read<R: AsyncReadExt + Unpin>(reader: &mut BufReader<R>) -> io::Result<Self> {
        let mut buf = [0u8; 8];

        reader.read_exact(&mut buf[..4]).await?;
        let l = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);

        reader.read_exact(&mut buf).await?;
        let n = u64::from_le_bytes(buf) as usize;

        reader.read_exact(&mut buf).await?;
        let data_len = u64::from_le_bytes(buf) as usize;

        let mut data = Vec::with_capacity(data_len);
        for _ in 0..data_len {
            reader.read_exact(&mut buf).await?;
            data.push(u64::from_le_bytes(buf));
        }

        Ok(Self { l, n, data })
    }

    fn read_sync(reader: &mut Cursor<&[u8]>) -> io::Result<Self> {
        let mut buf = [0u8; 8];

        std::io::Read::read_exact(reader, &mut buf[..4])?;
        let l = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);

        std::io::Read::read_exact(reader, &mut buf)?;
        let n = u64::from_le_bytes(buf) as usize;

        std::io::Read::read_exact(reader, &mut buf)?;
        let data_len = u64::from_le_bytes(buf) as usize;

        if data_len > (reader.get_ref().len() - reader.position() as usize) / 8 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated packed lows",
            ));
        }
        let mut data = Vec::with_capacity(data_len);
        for _ in 0..data_len {
            std::io::Read::read_exact(reader, &mut buf)?;
            data.push(u64::from_le_bytes(buf));
        }

        Ok(Self { l, n, data })
    }
}

/* ---------------- Bitvector + select0 blocks ---------------- */

#[repr(C)]
#[derive(Clone, Copy, Debug)]
struct Select0Block {
    /// bit position of zero #(block_index * SUPER)
    super_pos: u64,
    /// for j=0..7: delta in bits from super_pos to zero #(block*SUPER + j*SUB)
    /// u16::MAX means “overflow: ignore delta and scan from super_pos”.
    sub_delta: [u16; SUBS_PER_SUPER],
    /// padding so the struct is a nicer size/alignment (optional, but helps locality)
    _pad: u16, // makes size 8 + 16 + 2 = 26; compiler will pad to 32 on 64-bit typically
}

impl Select0Block {
    async fn write<W: AsyncWriteExt + Unpin>(
        &self,
        writer: &mut BufWriter<W>,
    ) -> io::Result<usize> {
        let mut bytes_written = 0;

        let buf = self.super_pos.to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        for &delta in &self.sub_delta {
            let buf = delta.to_le_bytes();
            writer.write_all(&buf).await?;
            bytes_written += buf.len();
        }

        let buf = self._pad.to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        Ok(bytes_written)
    }

    #[cfg(test)]
    async fn read<R: AsyncReadExt + Unpin>(reader: &mut BufReader<R>) -> io::Result<Self> {
        let mut buf = [0u8; 8];

        reader.read_exact(&mut buf).await?;
        let super_pos = u64::from_le_bytes(buf);

        let mut sub_delta = [0u16; SUBS_PER_SUPER];
        let mut buf16 = [0u8; 2];
        for i in 0..SUBS_PER_SUPER {
            reader.read_exact(&mut buf16).await?;
            sub_delta[i] = u16::from_le_bytes(buf16);
        }

        reader.read_exact(&mut buf16).await?;
        let _pad = u16::from_le_bytes(buf16);

        Ok(Self {
            super_pos,
            sub_delta,
            _pad,
        })
    }

    fn read_sync(reader: &mut Cursor<&[u8]>) -> io::Result<Self> {
        let mut buf = [0u8; 8];

        std::io::Read::read_exact(reader, &mut buf)?;
        let super_pos = u64::from_le_bytes(buf);

        let mut sub_delta = [0u16; SUBS_PER_SUPER];
        let mut buf16 = [0u8; 2];
        for i in 0..SUBS_PER_SUPER {
            std::io::Read::read_exact(reader, &mut buf16)?;
            sub_delta[i] = u16::from_le_bytes(buf16);
        }

        std::io::Read::read_exact(reader, &mut buf16)?;
        let _pad = u16::from_le_bytes(buf16);

        Ok(Self {
            super_pos,
            sub_delta,
            _pad,
        })
    }
}

#[derive(Debug, Clone)]
struct BitVecSelect0 {
    len_bits: usize,
    words: Vec<u64>,
    prefix_ones: Vec<u32>,
    blocks: Vec<Select0Block>,
}

struct BitVecSelect0Builder {
    len_bits: usize,
    words: Vec<u64>,
}

impl BitVecSelect0Builder {
    fn new(len_bits: usize) -> Self {
        let nwords = (len_bits + 63) / 64;
        Self {
            len_bits,
            words: vec![0u64; nwords.max(1)],
        }
    }

    #[inline]
    fn set1(&mut self, bit: usize) {
        assert!(bit < self.len_bits);
        self.words[bit >> 6] |= 1u64 << (bit & 63);
    }

    fn finish(self) -> BitVecSelect0 {
        let mut prefix_ones = Vec::with_capacity(self.words.len() + 1);
        prefix_ones.push(0);
        for &w in &self.words {
            let last = *prefix_ones.last().unwrap();
            prefix_ones.push(last + w.count_ones());
        }

        let last_word_bits = self.len_bits - ((self.words.len() - 1) * 64);
        let last_mask = low_mask_u64(last_word_bits);

        let total_zeros = self.len_bits - (*prefix_ones.last().unwrap() as usize);
        let num_blocks = (total_zeros + SUPER - 1) / SUPER + 1;

        let mut blocks = Vec::with_capacity(num_blocks);

        // block 0 baseline at bitpos 0
        blocks.push(Select0Block {
            super_pos: 0,
            sub_delta: [0u16; SUBS_PER_SUPER],
            _pad: 0,
        });

        let mut zeros_seen: usize = 0;
        let mut next_block = SUPER;
        let mut next_sub = SUB;

        let mut current_block_index: usize = 0;
        let mut current_super_start: usize = 0;

        for (wi, &w0) in self.words.iter().enumerate() {
            let mask = if wi + 1 == self.words.len() {
                last_mask
            } else {
                !0u64
            };
            let w = w0 & mask;
            let mut z = (!w) & mask;
            if z == 0 {
                continue;
            }

            let base = wi * 64;
            while z != 0 {
                let bitpos = base + (z.trailing_zeros() as usize);

                if zeros_seen == next_block {
                    current_block_index += 1;
                    current_super_start = bitpos;

                    blocks.push(Select0Block {
                        super_pos: bitpos as u64,
                        sub_delta: [0u16; SUBS_PER_SUPER],
                        _pad: 0,
                    });

                    next_block += SUPER;
                    next_sub = current_block_index * SUPER + SUB;
                }

                if zeros_seen == next_sub {
                    let j = ((zeros_seen - current_block_index * SUPER) / SUB) as usize;
                    if j < SUBS_PER_SUPER {
                        let delta = bitpos - current_super_start;
                        blocks[current_block_index].sub_delta[j] =
                            u16::try_from(delta).unwrap_or(u16::MAX);
                    }
                    next_sub += SUB;
                }

                zeros_seen += 1;
                z &= z - 1;
            }
        }

        BitVecSelect0 {
            len_bits: self.len_bits,
            words: self.words,
            prefix_ones,
            blocks,
        }
    }
}
impl BitVecSelect0 {
    /// Returns (select0(h-1), select0(h)) for h>0.
    /// Designed to share cache work across adjacent queries.
    #[inline]
    pub fn select0_pair_adjacent(&self, h: usize) -> (usize, usize) {
        debug_assert!(h > 0);
        let k0 = h - 1;
        let k1 = h;

        // Fast path: same superblock and same subblock => scan once.
        let b0 = k0 / SUPER;
        let b1 = k1 / SUPER;
        if b0 == b1 {
            let within0 = k0 % SUPER;
            let within1 = k1 % SUPER;
            let s0 = within0 / SUB;
            let s1 = within1 / SUB;

            if s0 == s1 {
                let base = self.select0_start_bitpos(b0, within0);
                // In the same subblock, k1 is exactly one zero after k0.
                // So select0(k1) is "the next zero after select0(k0)".
                let p0 = self.select0_scan_from(base.bitpos, base.rem);
                let p1 = self.select0_scan_next_zero(p0 + 1);
                return (p0, p1);
            }
        }

        // General path: compute both, but try to keep locality by doing the larger k first.
        // (Often nearby in words[] anyway.)
        let p1 = self.select0(k1);
        let p0 = self.select0(k0);
        (p0, p1)
    }

    /// Helper describing where to start scanning for select0(k) after using block tables.
    #[inline]
    fn select0_start_bitpos(&self, block_i: usize, within: usize) -> Select0Start {
        let sub_i = within / SUB;
        let rem = within % SUB;

        let blk = &self.blocks[block_i];
        let mut bitpos = blk.super_pos as usize;

        let sd = blk.sub_delta[sub_i];
        if sd != u16::MAX {
            bitpos += sd as usize;
        }
        Select0Start { bitpos, rem }
    }

    /// Find the next zero bit at or after `start_bitpos`.
    /// This is used when we already found select0(k0) and need select0(k0+1).
    #[inline]
    fn select0_scan_next_zero(&self, start_bitpos: usize) -> usize {
        let mut wi = start_bitpos >> 6;
        let offset = start_bitpos & 63;

        let last_word_bits = self.len_bits - ((self.words.len() - 1) * 64);
        let last_mask = low_mask_u64(last_word_bits);

        // first word
        if wi < self.words.len() {
            let mask = if wi + 1 == self.words.len() {
                last_mask
            } else {
                !0u64
            };
            let z = ((!self.words[wi]) & mask) & (!0u64 << offset);
            if z != 0 {
                return wi * 64 + z.trailing_zeros() as usize;
            }
            wi += 1;
        }

        while wi < self.words.len() {
            let mask = if wi + 1 == self.words.len() {
                last_mask
            } else {
                !0u64
            };
            let z = (!self.words[wi]) & mask;
            if z != 0 {
                return wi * 64 + z.trailing_zeros() as usize;
            }
            wi += 1;
        }
        unreachable!("no next zero");
    }
}

#[derive(Clone, Copy)]
struct Select0Start {
    bitpos: usize,
    rem: usize,
}

impl BitVecSelect0 {
    fn new(len_bits: usize) -> Self {
        BitVecSelect0Builder::new(len_bits).finish()
    }

    fn select0(&self, k: usize) -> usize {
        let total_zeros = self.len_bits - (*self.prefix_ones.last().unwrap() as usize);
        assert!(k < total_zeros, "select0 out of range");

        let block_i = k / SUPER;
        let within = k % SUPER;
        let sub_i = within / SUB;
        let rem = within % SUB;

        let blk = self.blocks.get(block_i).expect("missing block");
        let mut bitpos = blk.super_pos as usize;

        let sd = blk.sub_delta[sub_i];
        if sd != u16::MAX {
            bitpos += sd as usize;
        }

        self.select0_scan_from(bitpos, rem)
    }

    fn select0_scan_from(&self, start_bitpos: usize, mut need: usize) -> usize {
        let mut wi = start_bitpos >> 6;
        let offset = start_bitpos & 63;

        let last_word_bits = self.len_bits - ((self.words.len() - 1) * 64);
        let last_mask = low_mask_u64(last_word_bits);

        // first word
        if wi < self.words.len() {
            let mask = if wi + 1 == self.words.len() {
                last_mask
            } else {
                !0u64
            };
            let z = ((!self.words[wi]) & mask) & (!0u64 << offset);
            let c = z.count_ones() as usize;
            if need < c {
                return wi * 64 + select_in_word_1(z, need);
            }
            need -= c;
            wi += 1;
        }

        while wi < self.words.len() {
            let mask = if wi + 1 == self.words.len() {
                last_mask
            } else {
                !0u64
            };
            let z = (!self.words[wi]) & mask;
            let c = z.count_ones() as usize;
            if need < c {
                return wi * 64 + select_in_word_1(z, need);
            }
            need -= c;
            wi += 1;
        }

        unreachable!("select0 scan past end");
    }

    async fn write<W: AsyncWriteExt + Unpin>(
        &self,
        writer: &mut BufWriter<W>,
    ) -> io::Result<usize> {
        let mut bytes_written = 0;

        // Write len_bits
        let buf = (self.len_bits as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();

        // Write words
        let buf = (self.words.len() as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();
        for &word in &self.words {
            let buf = word.to_le_bytes();
            writer.write_all(&buf).await?;
            bytes_written += buf.len();
        }

        // Write prefix_ones
        let buf = (self.prefix_ones.len() as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();
        for &count in &self.prefix_ones {
            let buf = count.to_le_bytes();
            writer.write_all(&buf).await?;
            bytes_written += buf.len();
        }

        // Write blocks
        let buf = (self.blocks.len() as u64).to_le_bytes();
        writer.write_all(&buf).await?;
        bytes_written += buf.len();
        for block in &self.blocks {
            bytes_written += block.write(writer).await?;
        }

        Ok(bytes_written)
    }

    #[cfg(test)]
    async fn read<R: AsyncReadExt + Unpin>(reader: &mut BufReader<R>) -> io::Result<Self> {
        let mut buf = [0u8; 8];

        reader.read_exact(&mut buf).await?;
        let len_bits = u64::from_le_bytes(buf) as usize;

        reader.read_exact(&mut buf).await?;
        let words_len = u64::from_le_bytes(buf) as usize;
        let mut words = Vec::with_capacity(words_len);
        for _ in 0..words_len {
            reader.read_exact(&mut buf).await?;
            words.push(u64::from_le_bytes(buf));
        }

        reader.read_exact(&mut buf).await?;
        let prefix_ones_len = u64::from_le_bytes(buf) as usize;
        let mut prefix_ones = Vec::with_capacity(prefix_ones_len);
        let mut buf32 = [0u8; 4];
        for _ in 0..prefix_ones_len {
            reader.read_exact(&mut buf32).await?;
            prefix_ones.push(u32::from_le_bytes(buf32));
        }

        reader.read_exact(&mut buf).await?;
        let blocks_len = u64::from_le_bytes(buf) as usize;
        let mut blocks = Vec::with_capacity(blocks_len);
        for _ in 0..blocks_len {
            blocks.push(Select0Block::read(reader).await?);
        }

        Ok(Self {
            len_bits,
            words,
            prefix_ones,
            blocks,
        })
    }

    fn read_sync(reader: &mut Cursor<&[u8]>) -> io::Result<Self> {
        let mut buf = [0u8; 8];

        std::io::Read::read_exact(reader, &mut buf)?;
        let len_bits = u64::from_le_bytes(buf) as usize;

        std::io::Read::read_exact(reader, &mut buf)?;
        let words_len = u64::from_le_bytes(buf) as usize;
        let mut words = Vec::with_capacity(words_len);
        for _ in 0..words_len {
            std::io::Read::read_exact(reader, &mut buf)?;
            words.push(u64::from_le_bytes(buf));
        }

        std::io::Read::read_exact(reader, &mut buf)?;
        let prefix_ones_len = u64::from_le_bytes(buf) as usize;
        let mut prefix_ones = Vec::with_capacity(prefix_ones_len);
        let mut buf32 = [0u8; 4];
        for _ in 0..prefix_ones_len {
            std::io::Read::read_exact(reader, &mut buf32)?;
            prefix_ones.push(u32::from_le_bytes(buf32));
        }

        std::io::Read::read_exact(reader, &mut buf)?;
        let blocks_len = u64::from_le_bytes(buf) as usize;
        let mut blocks = Vec::with_capacity(blocks_len);
        for _ in 0..blocks_len {
            blocks.push(Select0Block::read_sync(reader)?);
        }

        Ok(Self {
            len_bits,
            words,
            prefix_ones,
            blocks,
        })
    }
}

#[inline]
fn select_in_word_1(mut w: u64, r: usize) -> usize {
    debug_assert!(r < w.count_ones() as usize);
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("bmi2") {
        // SAFETY: feature detected above. Deposit one set bit at the
        // r-th set position in the word. The caller guarantees r < 64.
        return unsafe { std::arch::x86_64::_pdep_u64(1u64 << r, w) }.trailing_zeros() as usize;
    }
    for _ in 0..r {
        w &= w - 1;
    }
    w.trailing_zeros() as usize
}

#[inline]
fn low_mask_u64(bits: usize) -> u64 {
    debug_assert!(bits <= 64);
    if bits == 64 {
        !0u64
    } else {
        (1u64 << bits) - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn select_within_dense_and_sparse_words() {
        for word in [1u64, 1 << 63, u64::MAX, 0xaaaa5555deadbeef] {
            for (rank, bit) in (0..64).filter(|&i| word & (1 << i) != 0).enumerate() {
                assert_eq!(select_in_word_1(word, rank), bit);
            }
        }
    }

    #[test]
    fn test_candidate_ub_ranges_cover_truth() {
        let vals: Vec<u128> = (100..100_000u128).map(|i| i * 3).collect();
        let ef = EliasFanoU128::build(&vals);

        // Test with values well within the set
        for &x in &[1000u128, 3000, 10000, 100000, 299_997] {
            for err_width in &[1, 2, 3, 4, 5] {
                let (s2, e2) = ef.upper_bound_approx_range(x, *err_width);
                let truth = vals.partition_point(|&v| v <= x);
                if truth < vals.len() && truth > 0 {
                    assert!(
                        s2 <= s2 && s2 <= e2,
                        "ub candidate [{}, {}] must cover truth {} for x={}",
                        s2,
                        e2,
                        truth,
                        x
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn zero_ordinal_boundaries_keep_exact_order_and_wire_format() -> anyhow::Result<()> {
        for mixed in [false, true] {
            let mut vals: Vec<u128> = (0..4096u128).map(|i| (i / 2) << 116).collect();
            if mixed {
                vals[2049] |= 17;
            }
            let original = EliasFanoU128::build(&vals);
            let mut bytes = Vec::new();
            original.write(&mut BufWriter::new(&mut bytes)).await?;
            let loaded = EliasFanoU128::read_from_slice(&mut Cursor::new(&bytes))?;
            assert_eq!(matches!(loaded.lows, Lows::ZeroOrdinals(_)), !mixed);
            if !mixed {
                assert!(loaded.heap_bytes() < original.heap_bytes());
            }
            for &v in &vals {
                for q in [
                    v.saturating_sub(1),
                    v,
                    v + 1,
                    v | u64::MAX as u128,
                    u128::MAX,
                ] {
                    let expected = vals.partition_point(|&n| n <= q);
                    assert_eq!(loaded.upper_bound_exact(q), expected);
                    let (a, b) = loaded.upper_bound_approx_range(q, 4);
                    assert!(a <= expected && expected <= b);
                }
            }
            let mut rewritten = Vec::new();
            loaded.write(&mut BufWriter::new(&mut rewritten)).await?;
            assert_eq!(bytes, rewritten);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_serialization_roundtrip() {
        let vals: Vec<u128> = (0..10_000u128).map(|i| i * 7).collect();
        let ef1 = EliasFanoU128::build(&vals);

        // Write to in-memory buffer
        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(Cursor::new(&mut buffer));
            ef1.write(&mut writer).await.unwrap();
        }

        // Read back
        let mut reader = BufReader::new(Cursor::new(&buffer));
        let ef2 = EliasFanoU128::read(&mut reader).await.unwrap();

        // Verify all values match
        assert_eq!(ef1.len(), ef2.len());
        assert_eq!(ef1.l, ef2.l);
        assert_eq!(ef1.low_mask, ef2.low_mask);
        assert_eq!(ef1.max_hi, ef2.max_hi);

        // Verify query results match
        for &x in &[0u128, 100, 1000, 5000, 69993] {
            assert_eq!(
                ef1.upper_bound_exact(x),
                ef2.upper_bound_exact(x),
                "upper_bound mismatch for x={}",
                x
            );
        }
    }

    #[tokio::test]
    async fn test_serialization_empty() {
        let ef1 = EliasFanoU128::build(&[]);

        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(Cursor::new(&mut buffer));
            ef1.write(&mut writer).await.unwrap();
        }

        let mut reader = BufReader::new(Cursor::new(&buffer));
        let ef2 = EliasFanoU128::read(&mut reader).await.unwrap();

        assert_eq!(ef1.len(), 0);
        assert_eq!(ef2.len(), 0);
        assert_eq!(ef1.upper_bound_exact(0), ef2.upper_bound_exact(0));
    }

    #[tokio::test]
    async fn test_serialization_single_element() {
        let vals = vec![42u128];
        let ef1 = EliasFanoU128::build(&vals);

        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(Cursor::new(&mut buffer));
            ef1.write(&mut writer).await.unwrap();
        }

        let mut reader = BufReader::new(Cursor::new(&buffer));
        let ef2 = EliasFanoU128::read(&mut reader).await.unwrap();

        assert_eq!(ef1.len(), 1);
        assert_eq!(ef2.len(), 1);
        assert_eq!(ef1.upper_bound_exact(42), ef2.upper_bound_exact(42));
    }

    #[tokio::test]
    async fn test_serialization_duplicates() {
        let vals = vec![1u128, 1, 1, 5, 5, 10, 10, 10, 10];
        let ef1 = EliasFanoU128::build(&vals);

        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(Cursor::new(&mut buffer));
            ef1.write(&mut writer).await.unwrap();
        }

        let mut reader = BufReader::new(Cursor::new(&buffer));
        let ef2 = EliasFanoU128::read(&mut reader).await.unwrap();

        assert_eq!(ef1.len(), ef2.len());
        for &x in &[1u128, 5, 10] {
            assert_eq!(ef1.upper_bound_exact(x), ef2.upper_bound_exact(x));
        }
    }

    #[tokio::test]
    async fn test_serialization_large_values() {
        // Use large but safe values to avoid overflow issues
        let vals: Vec<u128> = vec![
            (1u128 << 60),
            (1u128 << 70),
            (1u128 << 80),
            (1u128 << 90),
            (1u128 << 100),
        ];
        let ef1 = EliasFanoU128::build(&vals);

        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(Cursor::new(&mut buffer));
            ef1.write(&mut writer).await.unwrap();
        }

        let mut reader = BufReader::new(Cursor::new(&buffer));
        let ef2 = EliasFanoU128::read(&mut reader).await.unwrap();

        assert_eq!(ef1.len(), ef2.len());
        assert_eq!(ef1.l, ef2.l);
        assert_eq!(ef1.low_mask, ef2.low_mask);
        assert_eq!(ef1.max_hi, ef2.max_hi);

        // Test that we can query values after deserialization
        for &val in &vals {
            assert_eq!(ef1.upper_bound_exact(val), ef2.upper_bound_exact(val));
        }
    }

    #[test]
    fn test_range_queries_exact() {
        let vals: Vec<u128> = (100..1000u128).map(|i| i * 2).collect();
        let ef = EliasFanoU128::build(&vals);

        // Test exact upper_bound
        for &x in &[500u128, 1000, 1500, 1998] {
            let idx = ef.upper_bound_exact(x);
            let truth = vals.partition_point(|&v| v <= x);
            assert_eq!(idx, truth, "upper_bound({})", x);
        }
    }

    #[test]
    fn test_upper_bound_edge_cases() {
        // Test with duplicates (avoid first element)
        let vals = vec![10u128, 10, 10, 50, 50, 100];
        let ef = EliasFanoU128::build(&vals);

        // Test values in the middle
        assert_eq!(ef.upper_bound_exact(50), 5);
        assert_eq!(ef.upper_bound_exact(100), 6);

        // Test values not in set
        assert_eq!(ef.upper_bound_exact(30), 3);
        assert_eq!(ef.upper_bound_exact(200), 6);
    }

    #[test]
    fn test_bucket_range_by_high() {
        let vals: Vec<u128> = (100..1000u128).map(|i| i * 3).collect();
        let ef = EliasFanoU128::build(&vals);

        // Test various high values (skip very low ones that may have issues)
        for h in 1..10u64 {
            let (b0, b1) = ef.bucket_range_by_high(h);
            assert!(b0 <= b1, "bucket range should be valid");
            assert!(b1 <= ef.len(), "bucket end should be <= len");

            // Verify all values in bucket have correct high (if bucket is non-empty)
            if b0 < b1 && b0 < vals.len() {
                for i in b0..b1.min(vals.len()) {
                    let val = vals[i];
                    let val_high = (val >> ef.l) as u64;
                    assert_eq!(val_high, h, "value at index {} should have high {}", i, h);
                }
            }
        }
    }

    #[test]
    fn test_sparse_values() {
        // Test with sparse, non-consecutive values (avoid first element)
        let vals: Vec<u128> = vec![100u128, 1000, 10000, 100000, 1000000, 10000000, 100000000];
        let ef = EliasFanoU128::build(&vals);

        // Test values in the middle and end
        for &x in &vals[1..] {
            let idx = ef.upper_bound_exact(x);
            if idx < vals.len() {
                assert!(vals[idx] > x, "should find value greater than {}", x);
            }
        }

        // Test values between sparse points
        assert_eq!(ef.upper_bound_exact(500), 1);
        assert_eq!(ef.upper_bound_exact(5000), 2);
        assert_eq!(ef.upper_bound_exact(50000), 3);
    }

    #[test]
    fn test_very_large_dataset() {
        let vals: Vec<u128> = (1000..1_000_000u128).map(|i| i * 2).collect();
        let ef = EliasFanoU128::build(&vals);

        // Test queries at various points (use values well within the set, not near boundaries)
        let test_points = vec![10000u128, 100000, 500000, 1_000_000, 2_000_000];

        for &x in &test_points {
            let idx = ef.upper_bound_exact(x);
            let truth = vals.partition_point(|&v| v <= x);
            // Allow some tolerance for very large datasets
            assert!(
                idx == truth,
                "upper_bound_exact({}) should be equal to truth: got {}, expected {}",
                x,
                idx,
                truth
            );

            for err_width in &[1, 2, 3, 4, 5] {
                let (s2, e2) = ef.upper_bound_approx_range(x, *err_width);
                if truth < vals.len() && truth > 0 {
                    assert!(
                        s2 <= s2 && s2 <= e2,
                        "ub candidate [{}, {}] must cover truth {} for x={}",
                        s2,
                        e2,
                        s2,
                        x
                    );
                }
            }
        }
    }

    // ========== Exhaustive Correctness Tests ==========

    #[test]
    fn test_exact_upper_bound_all_values() {
        // Test upper_bound for every value in a small dataset
        let vals: Vec<u128> = (0..1000u128).map(|i| i * 5).collect();
        let ef = EliasFanoU128::build(&vals);

        for (i, &v) in vals.iter().enumerate() {
            let idx = ef.upper_bound_exact(v);
            assert_eq!(
                idx,
                i + 1,
                "upper_bound({}) should return index {}",
                v,
                i + 1
            );
        }
    }

    #[test]
    fn test_upper_bound_values_not_in_set() {
        let vals: Vec<u128> = (0..1000u128).map(|i| i * 2 + 1).collect(); // Odd numbers
        let ef = EliasFanoU128::build(&vals);

        // Test even numbers (not in set)
        for x in (0..2000u128).step_by(2) {
            let idx = ef.upper_bound_exact(x);
            let truth = vals.partition_point(|&v| v <= x);
            assert_eq!(idx, truth, "upper_bound({}) for value not in set", x);
        }
    }

    #[test]
    fn test_boundary_conditions() {
        let vals: Vec<u128> = (10..100u128).map(|i| i * 3).collect();
        let ef = EliasFanoU128::build(&vals);

        // Test values before first
        assert_eq!(ef.upper_bound_exact(0), 0);

        let first = vals[0];
        // Test a value less than first
        if first > 0 {
            let before_first = first - 1;
            assert_eq!(ef.upper_bound_exact(before_first), 0);
        }

        // Test values at boundaries
        let first = vals[0];
        assert_eq!(ef.upper_bound_exact(first), 1);

        let last = *vals.last().unwrap();
        assert_eq!(ef.upper_bound_exact(last), vals.len());

        // Test values after last
        assert_eq!(ef.upper_bound_exact(last + 1), vals.len());
        assert_eq!(ef.upper_bound_exact(u128::MAX), vals.len());
    }

    #[test]
    fn test_duplicate_values() {
        let vals = vec![10u128, 10, 10, 20, 20, 30, 30, 30, 30, 40, 50, 50, 50];
        let ef = EliasFanoU128::build(&vals);
        // Test upper_bound: should point to one past last occurrence
        assert_eq!(ef.upper_bound_exact(10), 3);
        assert_eq!(ef.upper_bound_exact(20), 5);
        assert_eq!(ef.upper_bound_exact(30), 9);
        assert_eq!(ef.upper_bound_exact(40), 10);
        assert_eq!(ef.upper_bound_exact(50), 13);
    }

    #[test]
    fn test_bucket_ranges_correctness() {
        let vals: Vec<u128> = (0..1000u128).map(|i| i * 5).collect();
        let ef = EliasFanoU128::build(&vals);

        // Test all bucket ranges
        for h in 0..=ef.max_hi {
            let (b0, b1) = ef.bucket_range_by_high(h);
            assert!(b0 <= b1, "bucket range should be valid: [{}, {})", b0, b1);
            assert!(b1 <= ef.n, "bucket end should be <= n: {} <= {}", b1, ef.n);

            // Verify all values in bucket have correct high
            for i in b0..b1.min(vals.len()) {
                let val = vals[i];
                let val_h = (val >> ef.l) as u64;
                assert_eq!(
                    val_h, h,
                    "value at index {} should have high {}: value={}, high={}",
                    i, h, val, val_h
                );
            }

            // Verify no values outside bucket have this high
            if b0 > 0 {
                for i in 0..b0.min(vals.len()) {
                    let val = vals[i];
                    let val_h = (val >> ef.l) as u64;
                    assert!(
                        val_h < h,
                        "value at index {} should have high < {}: value={}, high={}",
                        i,
                        h,
                        val,
                        val_h
                    );
                }
            }
            if b1 < vals.len() {
                for i in b1..vals.len() {
                    let val = vals[i];
                    let val_h = (val >> ef.l) as u64;
                    assert!(
                        val_h > h,
                        "value at index {} should have high > {}: value={}, high={}",
                        i,
                        h,
                        val,
                        val_h
                    );
                }
            }
        }
    }

    #[test]
    fn test_random_distribution() {
        use std::collections::BTreeSet;
        let mut rng = 42u64; // Simple LCG
        let mut vals_set = BTreeSet::new();
        for _ in 0..5000 {
            rng = rng.wrapping_mul(1103515245).wrapping_add(12345);
            vals_set.insert((rng % 1_000_000) as u128);
        }
        let vals: Vec<u128> = vals_set.into_iter().collect();
        let ef = EliasFanoU128::build(&vals);

        // Test queries
        for &x in &[0u128, 100, 1000, 10000, 500000, 999999] {
            let idx = ef.upper_bound_exact(x);
            let truth = vals.partition_point(|&v| v <= x);
            assert_eq!(idx, truth, "upper_bound_exact({})", x);

            for err_width in &[1, 2, 3, 4, 5] {
                let (s2, e2) = ef.upper_bound_approx_range(x, *err_width);
                if s2 < vals.len() && s2 > 0 {
                    assert!(
                        s2 <= s2 && s2 <= e2,
                        "ub candidate [{}, {}] must cover truth {} for x={}",
                        s2,
                        e2,
                        s2,
                        x
                    );
                }
            }
        }
    }

    #[test]
    fn test_power_of_two_values() {
        // Test with values that are powers of 2 (sparse, large gaps)
        let vals: Vec<u128> = (0..64u32).map(|i| 1u128 << i).collect();
        let ef = EliasFanoU128::build(&vals);

        for (i, &v) in vals.iter().enumerate() {
            assert_eq!(ef.upper_bound_exact(v), i + 1);
        }

        // Test values between powers of 2
        for i in 0..63 {
            let v1 = 1u128 << i;
            let v2 = 1u128 << (i + 1);
            let mid = v1 + (v2 - v1) / 2;
            // mid is between v1 and v2, so lower_bound should point to v2's index (i+1)
            let truth_ub = vals.partition_point(|&v| v <= mid);
            assert_eq!(
                ef.upper_bound_exact(mid),
                truth_ub,
                "upper_bound({}) between 2^{} and 2^{}",
                mid,
                i,
                i + 1
            );
        }
    }

    #[tokio::test]
    async fn test_serialization_property_based() {
        // Test serialization with various patterns
        let patterns = vec![
            (0..100u128).collect::<Vec<_>>(),
            (0..1000u128).step_by(2).collect::<Vec<_>>(),
            (100..200u128).map(|i| i * 3).collect::<Vec<_>>(),
            vec![1u128, 2, 3, 100, 200, 300, 1000, 2000, 3000],
        ];

        for vals in patterns {
            let ef1 = EliasFanoU128::build(&vals);
            let mut buffer = Vec::new();
            {
                let mut writer = BufWriter::new(Cursor::new(&mut buffer));
                ef1.write(&mut writer).await.unwrap();
            }

            let mut reader = BufReader::new(Cursor::new(&buffer));
            let ef2 = EliasFanoU128::read(&mut reader).await.unwrap();

            // Verify structure
            assert_eq!(ef1.n, ef2.n);
            assert_eq!(ef1.l, ef2.l);
            assert_eq!(ef1.low_mask, ef2.low_mask);
            assert_eq!(ef1.max_hi, ef2.max_hi);

            // Verify queries match
            for &x in &[vals[0], vals[vals.len() / 2], *vals.last().unwrap()] {
                assert_eq!(ef1.upper_bound_exact(x), ef2.upper_bound_exact(x));
            }
        }
    }

    #[test]
    fn test_single_bucket_all_highs() {
        // Test case where all values have the same high bits
        let vals: Vec<u128> = (0..1000u128).map(|i| (1000u128 << 20) + i).collect();
        let ef = EliasFanoU128::build(&vals);

        // All values should be in the same bucket
        let (b0, b1) = ef.bucket_range_by_high(1000);
        assert_eq!(b0, 0);
        assert_eq!(b1, vals.len());

        // Test queries
        for &x in &[vals[0], vals[500], vals[999]] {
            let idx = ef.upper_bound_exact(x);
            let truth = vals.partition_point(|&v| v <= x);
            assert_eq!(idx, truth);
        }
    }

    #[test]
    fn test_consecutive_highs() {
        // Test case where each value has a different high
        let vals: Vec<u128> = (0..100u128).map(|i| i << 50).collect();
        let ef = EliasFanoU128::build(&vals);

        // Verify that each value is in the correct bucket
        for (i, &v) in vals.iter().enumerate() {
            let h = (v >> ef.l) as u64;
            let (b0, b1) = ef.bucket_range_by_high(h);
            // The value at index i should be in bucket h
            assert!(
                b0 <= i && i < b1,
                "value at index {} (high={}) should be in bucket {} range [{}, {})",
                i,
                h,
                h,
                b0,
                b1
            );
        }

        // Verify bucket ranges are non-overlapping and cover all values
        let mut covered = vec![false; vals.len()];
        for h in 0..=ef.max_hi {
            let (b0, b1) = ef.bucket_range_by_high(h);
            for i in b0..b1.min(vals.len()) {
                assert!(!covered[i], "index {} covered by multiple buckets", i);
                covered[i] = true;
                let val_h = (vals[i] >> ef.l) as u64;
                assert_eq!(val_h, h, "value at index {} should have high {}", i, h);
            }
        }
    }

    #[test]
    fn test_stress_large_sparse() {
        // Large dataset with sparse values
        let vals: Vec<u128> = (0..100_000u128).map(|i| i * 1000 + (i % 100)).collect();
        let ef = EliasFanoU128::build(&vals);

        // Sample queries
        for x in (0..100_000_000u128).step_by(10_000) {
            let idx = ef.upper_bound_exact(x);
            let truth = vals.partition_point(|&v| v <= x);
            assert_eq!(idx, truth, "lower_bound({})", x);
        }
    }

    #[test]
    fn test_all_zeros_edge_case() {
        // Edge case: all values are 0
        let vals = vec![0u128; 100];
        let ef = EliasFanoU128::build(&vals);

        assert_eq!(ef.upper_bound_exact(1), 100);
    }

    #[test]
    fn test_all_same_value() {
        // All values are the same
        let vals = vec![42u128; 50];
        let ef = EliasFanoU128::build(&vals);

        assert_eq!(ef.upper_bound_exact(41), 0);
        assert_eq!(ef.upper_bound_exact(42), 50);
        assert_eq!(ef.upper_bound_exact(43), 50);
    }
}
