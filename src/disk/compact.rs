//! v7 ordered groups. The checked frame carries its own layout for scans,
//! merges and thin indexes. The checked index duplicates just enough to
//! locate a lane without a header load. The in-memory count has three
//! spare bits, so widths and offsets still fit the same 64-byte group.
//!
//! Index bytes 0..3 are [kind, key width, 0]. Kinds 0 and 1 retain
//! v5's variable and fixed rows. The width is zero outside compact
//! groups. On disk byte 7 is still just the count. At open, install()
//! derives a stride or body length from adjacent frame addresses.
//!
//! In the payload, v5's little-endian stride always has a zero high
//! byte. Compact groups use [stride lo, stride hi, width, 0x80] and
//! split groups use [0, 0, 0, 0x81] followed by a v6 payload. Compact
//! offsets are relative to the byte immediately after this header.
use super::*;

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;

const FIXED: u8 = 2;
const VARIABLE: u8 = 3;
const SPLIT: u8 = 4;
const TAG: u8 = 0x80;
pub(super) const COLUMNS: [u8; 4] = [0, 0, 0, 0x81];
const HEADER: usize = 12;

type Entry = (Bytes, u64, u64, Value);

/// None leaves the ordinary row writer in charge. Never buffer a second
/// copy of a large group just to compare encoding sizes.
pub(super) fn encode(
    out: &mut Vec<u8>,
    entries: &[Entry],
    base: u32,
) -> anyhow::Result<Option<[u8; 3]>> {
    let n = entries.len();
    let key = &entries[0].0;
    let mut ends = [0u16; 29];
    // Reserve the directory until all lengths are known.
    let mut total = 2 * (n + 1);
    ends[0] = total as u16;
    let mut fixed = true;
    let mut stride = 0;
    for (i, (k, _, ordinal, value)) in entries.iter().enumerate() {
        let Value::Data {
            bytes,
            expiry: None,
        } = value
        else {
            return repeated(out, entries, base);
        };
        if *ordinal != 0 || k.len() != key.len() || key.len() > 255 {
            return repeated(out, entries, base);
        }
        let size = 4 + k.len() + bytes.len();
        if i == 0 {
            stride = size;
        }
        fixed &= size == stride;
        total += size;
        if total > u16::MAX as usize {
            return Ok(None);
        }
        ends[i + 1] = total as u16;
    }
    let width = key.len() as u8;
    let step = if fixed { stride as u16 } else { 0 };
    out.reserve(total + 4);
    out.extend_from_slice(&step.to_le_bytes());
    out.extend_from_slice(&[width, TAG]);
    if !fixed {
        for end in &ends[..=n] {
            out.extend_from_slice(&end.to_le_bytes());
        }
    }
    for (i, (k, _, _, v)) in entries.iter().enumerate() {
        let Value::Data { bytes, .. } = v else {
            unreachable!()
        };
        let pos = out.len();
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(k);
        out.extend_from_slice(bytes);
        let sum = checksum(&out[pos + 4..], base, width, i);
        out[pos..pos + 4].copy_from_slice(&sum);
    }
    Ok(Some([if fixed { FIXED } else { VARIABLE }, width, 0]))
}

// Only consider the more expensive split decoder for a list sharing a
// single key, and only keep it if the complete frame saves at least 25%.
fn repeated(out: &mut Vec<u8>, entries: &[Entry], base: u32) -> anyhow::Result<Option<[u8; 3]>> {
    if entries.len() < 4 || entries.iter().any(|e| e.0 != entries[0].0) {
        return Ok(None);
    }
    let size = |e: &Entry| rows::size(&e.0, &e.3);
    let mut raw = HEADER + entries.iter().map(size).sum::<usize>();
    if raw > REUSE_LIMIT {
        return Ok(None);
    }
    if entries.iter().any(|e| size(e) != size(&entries[0])) {
        raw += 4 * (entries.len() + 1);
    }
    columns::write(out, entries, base, false)?;
    if HEADER + out.len() <= raw * 3 / 4 {
        return Ok(Some([SPLIT, 0, 0]));
    }
    out.clear();
    Ok(None)
}

pub(super) fn prefix(layout: [u8; 3]) -> &'static [u8] {
    if layout[0] == SPLIT { &COLUMNS } else { &[] }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Layout {
    Rows = 0,
    Fixed = 32,
    Variable = 64,
    Columns = 96,
}

impl GroupHeader {
    #[inline]
    pub(super) fn layout(&self) -> Layout {
        match self.count_and_layout >> 5 {
            0 => Layout::Rows,
            1 => Layout::Fixed,
            2 => Layout::Variable,
            _ => Layout::Columns,
        }
    }
    #[inline]
    pub(super) fn count(&self) -> u8 {
        self.count_and_layout & 31
    }
}

pub(super) fn install(g: &mut Group, wire: [u8; 3], end: u64) -> anyhow::Result<()> {
    let n = g.count() as usize;
    ensure!(n != 0, "empty v7 group");
    let len = usize::try_from(
        end.checked_sub(u64::from(g.l2_offset))
            .context("backwards v7 frame")?,
    )?;
    let [tag, width, _] = wire;
    let (kind, size) = match wire {
        [0 | 1, 0, 0] => return rows::set_layout(g, tag, end),
        [SPLIT, 0, 0] => {
            ensure!(len >= HEADER + 6, "short split frame");
            g.frame_bytes = residency::frame_size(g.l2_offset, end)?;
            g.count_and_layout |= Layout::Columns as u8;
            return Ok(());
        }
        [FIXED | VARIABLE, _, 0] => {
            let body = len.checked_sub(HEADER).context("short compact frame")?;
            let min = n * (4 + width as usize);
            if tag == FIXED {
                ensure!(body >= min && body % n == 0, "bad compact stride");
                (Layout::Fixed, body / n)
            } else {
                ensure!(body >= min + 2 * (n + 1), "short compact directory");
                (Layout::Variable, body)
            }
        }
        _ => anyhow::bail!("invalid v7 group descriptor"),
    };
    let [lo, hi] = u16::try_from(size)?.to_le_bytes();
    g.frame_bytes = [width, lo, hi];
    g.count_and_layout |= kind as u8;
    Ok(())
}

#[inline]
fn size(g: &GroupHeader) -> usize {
    let [_, lo, hi] = g.frame_bytes;
    u16::from_le_bytes([lo, hi]) as usize
}

pub(super) fn frame_len(g: &GroupHeader) -> usize {
    match g.layout() {
        Layout::Rows => rows::frame_len(g),
        Layout::Fixed => HEADER + size(g) * g.count() as usize,
        Layout::Variable => HEADER + size(g),
        Layout::Columns => {
            let [a, b, c] = g.frame_bytes;
            u32::from_le_bytes([a, b, c, 0]) as usize
        }
    }
}

#[inline]
pub(super) fn hint(g: &GroupHeader, i: usize) -> usize {
    g.l2_offset as usize
        + HEADER
        + i * if g.layout() == Layout::Fixed {
            size(g)
        } else {
            2
        }
}

/// Fetch a likely payload in parallel with its offset pair. With small
/// variation in row sizes, the mean stride predicts one or both cache
/// lines. Never interpret the predicted location as a row boundary.
#[inline]
#[cfg(target_arch = "x86_64")]
pub(super) fn predict(g: &GroupHeader, i: usize, hint: impl Fn(usize)) {
    let n = usize::from(g.count());
    let directory = 2 * (n + 1);
    let bytes = size(g) - directory;
    if bytes <= n * 256 {
        let start = g.l2_offset as usize + HEADER + directory;
        let offset = i * bytes / n;
        hint(start + offset);
        if offset + 64 < bytes {
            hint(start + offset + 64);
        }
    }
}

#[inline]
fn checksum(row: &[u8], base: u32, width: u8, i: usize) -> [u8; 4] {
    rows::checksum(row, base ^ (u32::from(width) << 24), i)
}

#[inline]
fn bounds(data: &[u8], stride: usize, i: usize) -> anyhow::Result<(usize, usize)> {
    if stride != 0 {
        return Ok((i * stride, (i + 1) * stride));
    }
    let pair = data
        .get(2 * i..2 * i + 4)
        .context("short compact directory")?;
    Ok((
        u16::from_le_bytes(pair[..2].try_into()?) as usize,
        u16::from_le_bytes(pair[2..].try_into()?) as usize,
    ))
}

pub(super) fn get(
    map: &Bytes,
    g: &GroupHeader,
    mut lanes: u64,
    key: &Bytes,
    ord: u64,
) -> anyhow::Result<Option<Value>> {
    let width = g.frame_bytes[0];
    let data = map
        .get(g.l2_offset as usize..)
        .and_then(|d| d.get(HEADER..))
        .context("bad compact address")?;
    let stride = if g.layout() == Layout::Fixed {
        size(g)
    } else {
        0
    };
    while lanes != 0 {
        let i = lanes.trailing_zeros() as usize / 2;
        lanes &= lanes - 1;
        let (a, b) = bounds(data, stride, i)?;
        if stride == 0 {
            ensure!(
                a >= 2 * (g.count() as usize + 1) && b <= size(g),
                "bad compact offsets"
            );
        }
        let (sum, row) = data
            .get(a..b)
            .and_then(|r| r.split_at_checked(4))
            .context("short compact row")?;
        ensure!(
            checksum(row, g.l2_offset, width, i) == sum,
            "compact checksum mismatch"
        );
        let (k, v) = row
            .split_at_checked(width as usize)
            .context("short compact key")?;
        if ord == 0 && k == key.as_ref() {
            return Ok(Some(Value::Data {
                expiry: None,
                bytes: map.slice_ref(v),
            }));
        }
    }
    Ok(None)
}

pub(super) fn decode<T>(
    payload: &[u8],
    map: Option<&Bytes>,
    n: usize,
    base: u32,
    select: impl Fn(&[u8], u64) -> Option<T>,
) -> anyhow::Result<Vec<(T, Value)>> {
    let (head, data) = payload.split_at_checked(4).context("short v7 header")?;
    if head == COLUMNS {
        return columns::decode(data, map, n, base, select);
    }
    if head[3] != TAG {
        return rows::decode(payload, map, n, select);
    }
    let stride = u16::from_le_bytes(head[..2].try_into()?) as usize;
    let mut next = if stride == 0 { 2 * (n + 1) } else { 0 };
    let mut result = Vec::new();
    for i in 0..n {
        let (a, b) = bounds(data, stride, i)?;
        ensure!(a == next, "noncontiguous compact rows");
        let row = data
            .get(a..b)
            .and_then(|r| r.get(4..))
            .context("short compact row")?;
        let (k, v) = row
            .split_at_checked(head[2] as usize)
            .context("short compact key")?;
        if let Some(t) = select(k, 0) {
            result.push((
                t,
                Value::Data {
                    expiry: None,
                    bytes: map.map_or_else(|| Bytes::copy_from_slice(v), |m| m.slice_ref(v)),
                },
            ));
        }
        next = b;
    }
    ensure!(next == data.len(), "extra compact data");
    Ok(result)
}
