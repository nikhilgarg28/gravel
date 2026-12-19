//! Independent unsigned integer columns. A plan includes every byte,
//! including the tag. Measure candidates without serializing losers.
//! Decoding any lane takes one fixed-size computation and at most nine
//! packed bytes. There is no prefix sum or dependency on a previous row.
use anyhow::{Context, Result, ensure};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Plan {
    Packed(u8),
    Constant(u64),
    Linear(u64, u64),
    Frame(u64, u8),
    Sparse(u32, u8),
}

fn width(x: u64) -> u8 {
    (64 - x.leading_zeros()) as u8
}
fn bytes(x: u64) -> usize {
    width(x).div_ceil(8) as usize
}
fn packed(n: usize, w: u8) -> usize {
    (n * w as usize).div_ceil(8)
}

impl Plan {
    fn size(self, n: usize) -> usize {
        1 + match self {
            Self::Packed(w) => packed(n, w),
            Self::Constant(c) => bytes(c),
            Self::Linear(first, step) => 1 + bytes(first) + bytes(step),
            Self::Frame(base, w) => 2 + bytes(base) + packed(n, w),
            Self::Sparse(mask, w) => 5 + packed(mask.count_ones() as usize, w),
        }
    }

    fn choose(xs: &[u64]) -> Self {
        debug_assert!((1..=32).contains(&xs.len()));
        let (mut lo, mut hi, mut mask) = (u64::MAX, 0, 0);
        for (i, &x) in xs.iter().enumerate() {
            lo = lo.min(x);
            hi = hi.max(x);
            mask |= u32::from(x != 0) << i;
        }
        // One absolute value is never larger than its repeated packed form.
        if lo == hi {
            return Self::Constant(lo);
        }
        let w = width(hi);
        let mut best = Self::Packed(w);
        let mut consider = |plan: Self| {
            if plan.size(xs.len()) < best.size(xs.len()) {
                best = plan;
            }
        };
        if lo != 0 {
            consider(Self::Frame(lo, width(hi - lo)));
        }
        if mask.count_ones() < xs.len() as u32 {
            consider(Self::Sparse(mask, w));
        }
        if let Some(step) = xs[1].checked_sub(xs[0])
            && step != 0
            && xs.windows(2).all(|p| p[1].checked_sub(p[0]) == Some(step))
        {
            consider(Self::Linear(xs[0], step));
        }
        best
    }
}

fn put(out: &mut Vec<u8>, x: u64) {
    out.extend_from_slice(&x.to_le_bytes()[..bytes(x)]);
}

fn pack(out: &mut Vec<u8>, xs: impl Iterator<Item = u64>, w: u8) {
    let mut bits = 0u128;
    let mut used = 0;
    for x in xs {
        bits |= u128::from(x) << used;
        used += w;
        if used >= 64 {
            out.extend_from_slice(&(bits as u64).to_le_bytes());
            bits >>= 64;
            used -= 64;
        }
    }
    out.extend_from_slice(&bits.to_le_bytes()[..used.div_ceil(8) as usize]);
}

pub(super) fn encode(out: &mut Vec<u8>, xs: &[u64]) {
    let plan = Plan::choose(xs);
    let start = out.len();
    match plan {
        Plan::Packed(w) => {
            out.push(w);
            pack(out, xs.iter().copied(), w);
        }
        Plan::Constant(c) => {
            out.push(if c == 0 { 0 } else { 64 + bytes(c) as u8 });
            put(out, c);
        }
        Plan::Linear(first, step) => {
            out.extend_from_slice(&[73, ((bytes(first) << 4) | bytes(step)) as u8]);
            put(out, first);
            put(out, step);
        }
        Plan::Frame(base, w) => {
            out.extend_from_slice(&[74, bytes(base) as u8, w]);
            put(out, base);
            pack(out, xs.iter().map(|&x| x - base), w);
        }
        Plan::Sparse(mask, w) => {
            out.extend_from_slice(&[75, w]);
            out.extend_from_slice(&mask.to_le_bytes());
            pack(out, xs.iter().copied().filter(|&x| x != 0), w);
        }
    }
    debug_assert_eq!(out.len() - start, plan.size(xs.len()));
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    src.split_off(..n).context("truncated integer column")
}
fn one(src: &mut &[u8]) -> Result<u8> {
    Ok(take(src, 1)?[0])
}
#[inline]
fn uint(src: &mut &[u8], n: u8) -> Result<u64> {
    if n == 0 {
        return Ok(0);
    }
    if n == 1 {
        return Ok(u64::from(one(src)?));
    }
    ensure!(n <= 8, "bad integer size");
    let mut raw = [0; 8];
    raw[..n as usize].copy_from_slice(take(src, n as usize)?);
    Ok(u64::from_le_bytes(raw))
}

#[derive(Clone, Copy)]
pub(super) struct Column<'a> {
    plan: Plan,
    data: &'a [u8],
    n: usize,
}

impl<'a> Column<'a> {
    #[inline]
    pub(super) fn read(src: &mut &'a [u8], n: usize) -> Result<Self> {
        ensure!((1..=32).contains(&n), "invalid column length");
        let tag = one(src)?;
        if tag <= 72 {
            let (plan, data) = match tag {
                0 => (Plan::Constant(0), &[][..]),
                1..=64 => (Plan::Packed(tag), take(src, packed(n, tag))?),
                _ => (Plan::Constant(uint(src, tag - 64)?), &[][..]),
            };
            return Ok(Self { plan, data, n });
        }
        Self::extended(src, n, tag)
    }

    fn extended(src: &mut &'a [u8], n: usize, tag: u8) -> Result<Self> {
        let plan = match tag {
            73 => {
                let lens = one(src)?;
                let first = uint(src, lens >> 4)?;
                let step = uint(src, lens & 15)?;
                let _ = first
                    .checked_add(step.checked_mul((n - 1) as u64).context("step overflow")?)
                    .context("series overflow")?;
                Plan::Linear(first, step)
            }
            74 => {
                let len = one(src)?;
                let w = one(src)?;
                Plan::Frame(uint(src, len)?, w)
            }
            75 => {
                let w = one(src)?;
                let mask = uint(src, 4)? as u32;
                ensure!(u64::from(mask) >> n == 0, "invalid sparse mask");
                Plan::Sparse(mask, w)
            }
            _ => anyhow::bail!("unknown column encoding"),
        };
        let (count, w) = match plan {
            Plan::Frame(_, w) => (n, w),
            Plan::Sparse(mask, w) => (mask.count_ones() as usize, w),
            _ => (0, 1),
        };
        ensure!((1..=64).contains(&w), "bad bit width");
        Ok(Self {
            plan,
            data: take(src, packed(count, w))?,
            n,
        })
    }

    #[inline]
    pub(super) fn get(&self, i: usize) -> Result<u64> {
        ensure!(i < self.n, "bad column lane");
        let (i, base, w) = match self.plan {
            Plan::Constant(c) => return Ok(c),
            Plan::Linear(first, step) => return Ok(first + step * i as u64),
            Plan::Packed(w) => (i, 0, w),
            Plan::Frame(base, w) => (i, base, w),
            Plan::Sparse(mask, w) => {
                let bit = 1u32 << i;
                if mask & bit == 0 {
                    return Ok(0);
                }
                ((mask & (bit - 1)).count_ones() as usize, 0, w)
            }
        };
        let bit = i * w as usize;
        let start = bit / 8;
        // The column length was checked when its descriptor was read.
        // Avoid a variable-width copy for aligned fields and the common
        // case where the entire packed integer fits in the next word.
        if w == 32 {
            let v = u32::from_le_bytes(self.data[start..start + 4].try_into()?);
            return base.checked_add(v as u64).context("column overflow");
        }
        if w as usize + bit % 8 <= 64
            && let Some(word) = self.data[start..].first_chunk::<8>()
        {
            let delta = (u64::from_le_bytes(*word) >> (bit % 8)) & (u64::MAX >> (64 - w));
            return base.checked_add(delta).context("column overflow");
        }
        let end = (bit + w as usize).div_ceil(8);
        let mut buf = [0; 16];
        buf[..end - start].copy_from_slice(&self.data[start..end]);
        let delta = (u128::from_le_bytes(buf) >> (bit % 8)) as u64 & (u64::MAX >> (64 - w));
        base.checked_add(delta).context("column overflow")
    }
}

// Byte columns store cumulative offsets, plus lane IDs only if a
// dictionary including all of its metadata wins. A single entry is
// constant. Every reference points directly into the original bytes.
pub(super) struct Strings<'a> {
    items: [&'a [u8]; 28],
    len: usize,
}

impl<'a> Strings<'a> {
    pub(super) fn encode(out: &mut Vec<u8>, src: &[&'a [u8]]) -> Self {
        let n = src.len();
        let mut unique = Self {
            items: [&[]; 28],
            len: 0,
        };
        let mut raw = [0; 29];
        let mut ends = [0; 29];
        let mut ids = [0; 28];
        let mut slots = [None; 64];
        for (i, &item) in src.iter().enumerate() {
            let mut slot = crate::utils::hash(item) as usize % slots.len();
            let index = loop {
                match slots[slot] {
                    None => {
                        let j = unique.len;
                        slots[slot] = Some(j);
                        ends[j + 1] = ends[j] + item.len() as u64;
                        unique.items[j] = item;
                        unique.len += 1;
                        break j;
                    }
                    Some(j) if unique.items[j] == item => break j,
                    _ => slot = (slot + 1) % slots.len(),
                }
            };
            ids[i] = index as u64;
            raw[i + 1] = raw[i] + item.len() as u64;
        }
        let m = unique.len;
        let size = |xs: &[u64]| Plan::choose(xs).size(xs.len()) as u64;
        let cost = |ends: &[u64]| size(ends) + ends[ends.len() - 1];
        if m < n && (m == 1 || cost(&ends[..=m]) + size(&ids[..n]) < cost(&raw[..=n])) {
            out.push(m as u8);
            encode(out, &ends[..=m]);
            if m != 1 {
                encode(out, &ids[..n]);
            }
        } else {
            out.push(n as u8);
            encode(out, &raw[..=n]);
            unique.items[..n].copy_from_slice(src);
            unique.len = n;
        }
        unique
    }

    pub(super) fn write(&self, out: &mut Vec<u8>) {
        for &item in &self.items[..self.len] {
            out.extend_from_slice(item);
        }
    }
}

pub(super) struct ByteColumn<'a> {
    ends: Column<'a>,
    ids: Option<Column<'a>>,
    data: &'a [u8],
}

impl<'a> ByteColumn<'a> {
    #[inline]
    pub(super) fn read(meta: &mut &'a [u8], body: &mut &'a [u8], n: usize) -> Result<Self> {
        let m = one(meta)? as usize;
        ensure!((1..=n).contains(&m), "bad dictionary size");
        let ends = Column::read(meta, m + 1)?;
        ensure!(ends.get(0)? == 0, "bad first offset");
        let ids = if m != n && m != 1 {
            Some(Column::read(meta, n)?)
        } else {
            None
        };
        let data = take(body, usize::try_from(ends.get(m)?)?)?;
        Ok(Self { ends, ids, data })
    }

    pub(super) fn get(&self, i: usize) -> Result<&'a [u8]> {
        if self.ends.n == 2 {
            return Ok(self.data);
        }
        let j = match &self.ids {
            None => i,
            Some(ids) => usize::try_from(ids.get(i)?)?,
        };
        self.ends.slice(self.data, j)
    }
}

impl Column<'_> {
    pub(super) fn slice<'a>(&self, data: &'a [u8], i: usize) -> Result<&'a [u8]> {
        let start = usize::try_from(self.get(i)?)?;
        let end = usize::try_from(self.get(i + 1)?)?;
        data.get(start..end).context("invalid column offsets")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(xs: &[u64]) -> Plan {
        let mut buf = Vec::new();
        encode(&mut buf, xs);
        let plan = Plan::choose(xs);
        assert_eq!(buf.len(), plan.size(xs.len()));
        assert!(buf.len() <= 1 + packed(xs.len(), width(*xs.iter().max().unwrap())));
        let mut input = buf.as_slice();
        let column = Column::read(&mut input, xs.len()).unwrap();
        assert_eq!(plan, column.plan);
        assert!(input.is_empty());
        for i in (0..xs.len()).rev() {
            assert_eq!(column.get(i).unwrap(), xs[i]);
        }
        assert!(column.get(xs.len()).is_err());
        for cut in 0..buf.len() {
            assert!(Column::read(&mut &buf[..cut], xs.len()).is_err());
        }
        plan
    }

    #[test]
    fn every_bit_width_and_tail_round_trips() {
        for w in 1..=64 {
            let mask = u64::MAX >> (64 - w);
            let xs: [u64; 29] = std::array::from_fn(|i| match i {
                0 => 0,
                1 => mask,
                _ => crate::utils::hash(&i.to_le_bytes()) & mask,
            });
            for n in 1..=29 {
                check(&xs[..n]);
            }
        }
    }

    #[test]
    fn selector_charges_headers_and_handles_extreme_values() {
        assert_eq!(check(&[0; 28]), Plan::Constant(0));
        assert_eq!(check(&[u64::MAX; 28]), Plan::Constant(u64::MAX));
        assert_eq!(check(&[0, 1]), Plan::Packed(1));
        let series: [u64; 29] = std::array::from_fn(|i| 64 * i as u64);
        assert_eq!(check(&series), Plan::Linear(0, 64));
        let wide: [u64; 28] = std::array::from_fn(|i| u64::MAX - (i % 4) as u64);
        assert_eq!(check(&wide), Plan::Frame(u64::MAX - 3, 2));
        let mut rare = [0; 32];
        rare[31] = u64::MAX;
        assert_eq!(check(&rare), Plan::Sparse(1 << 31, 64));
    }

    #[test]
    fn malformed_columns_cannot_overflow_or_read_past_the_slice() {
        for bad in [
            &[255][..],
            &[73, 0x99],
            &[74, 0, 65],
            &[75, 4, 0, 0, 0, 128],
            &[74, 1, 0, 0],
        ] {
            assert!(Column::read(&mut &bad[..], 3).is_err());
        }
        let mut encoded = vec![73, 0x81];
        encoded.extend_from_slice(&u64::MAX.to_le_bytes());
        encoded.push(1);
        assert!(Column::read(&mut &encoded[..], 2).is_err());
        let mut bad = vec![74, 8, 1];
        bad.extend_from_slice(&u64::MAX.to_le_bytes());
        bad.push(1);
        assert!(Column::read(&mut &bad[..], 1).unwrap().get(0).is_err());
    }

    #[test]
    fn byte_dictionary_pays_for_its_ids() {
        fn verify(xs: &[&[u8]], want: usize) {
            let mut meta = Vec::new();
            let mut body = Vec::new();
            let strings = Strings::encode(&mut meta, xs);
            assert_eq!(strings.len, want);
            strings.write(&mut body);
            let column = ByteColumn::read(&mut &meta[..], &mut &body[..], xs.len()).unwrap();
            for (i, v) in xs.iter().enumerate().rev() {
                assert_eq!(column.get(i).unwrap(), *v);
            }
        }
        verify(&[b"", b"", b""], 1);
        verify(&[b"a", b"b", b"a"], 3);
        verify(&[b"one long string", b"", b"one long string"], 2);
        verify(&[b"a", b"b", b"c"], 3);
    }
}
