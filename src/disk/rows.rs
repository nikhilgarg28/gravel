//! v5 ordered groups and the ordinary row fallback for v7. The index remains one 64-byte line per 28
//! fingerprints. A full resident group also describes how to find a
//! matching lane in the mapping. Scans, merges and ordinary file reads
//! use the checked frame, independently of the index residency policy.
use super::*;
use compact::Layout;

const VARIABLE: usize = 1 << 23;
const MIN_ROW: usize = 4 + 2 + 8 + 4 + 1 + 4;

pub(super) fn size(key: &Bytes, v: &Value) -> usize {
    MIN_ROW
        + key.len()
        + match v {
            Value::Tombstone => 0,
            Value::Data { bytes, .. } => bytes.len(),
        }
}

// Payload starts with a stride, or zero followed by n+1 relative offsets.
// The complete frame also has the traditional length and CRC prefix.
pub(super) fn directory(
    buf: &mut Vec<u8>,
    entries: &[(Bytes, u64, u64, Value)],
) -> anyhow::Result<bool> {
    let len = |(k, _, _, v): &(Bytes, u64, u64, Value)| size(k, v);
    let stride = len(&entries[0]);
    let uniform = stride < VARIABLE && entries.iter().all(|e| len(e) == stride);
    if uniform {
        buf.extend_from_slice(&(stride as u32).to_le_bytes());
    } else {
        buf.extend_from_slice(&[0; 4]);
        let mut pos = (entries.len() + 1) * 4;
        buf.extend_from_slice(&(pos as u32).to_le_bytes());
        for entry in entries {
            pos = pos
                .checked_add(len(entry))
                .context("row directory overflow")?;
            buf.extend_from_slice(&u32::try_from(pos)?.to_le_bytes());
        }
    }
    Ok(uniform)
}

// On disk one reserved group byte distinguishes fixed from variable.
// At open derive the stride from checked frame boundaries, so the point
// path can jump straight to a fixed row without fetching a data header.
pub(super) fn set_layout(g: &mut Group, uniform: u8, end: u64) -> anyhow::Result<()> {
    let n = usize::from(g.count());
    let len = usize::try_from(end - u64::from(g.l2_offset))?;
    ensure!(
        len >= 12 + n * MIN_ROW && uniform <= 1,
        "invalid ordered frame"
    );
    let info = if uniform == 1 {
        let stride = (len - 12) / n;
        ensure!(
            stride < VARIABLE && stride * n == len - 12,
            "invalid row stride"
        );
        stride
    } else {
        ensure!(len >= 12 + n * MIN_ROW + (n + 1) * 4, "short row directory");
        VARIABLE | if len < VARIABLE { len } else { 0 }
    };
    g.frame_bytes.copy_from_slice(&info.to_le_bytes()[..3]);
    Ok(())
}

fn layout(group: &GroupHeader) -> usize {
    let [a, b, c] = group.frame_bytes;
    u32::from_le_bytes([a, b, c, 0]) as usize
}

pub(super) fn frame_len(group: &GroupHeader) -> usize {
    let info = layout(group);
    if info < VARIABLE {
        12 + info * usize::from(group.count())
    } else {
        info - VARIABLE
    }
}

pub(super) fn checksum(row: &[u8], base: u32, lane: usize) -> [u8; 4] {
    (crc::hash(row) ^ base ^ lane as u32).to_le_bytes()
}

fn bounds(data: &[u8], stride: usize, lane: usize) -> anyhow::Result<(usize, usize)> {
    if stride != 0 {
        return Ok((lane * stride, (lane + 1) * stride));
    }
    let pos = lane * 4;
    let pair = data.get(pos..pos + 8).context("short row offsets")?;
    Ok((
        u32::from_le_bytes(pair[..4].try_into()?) as usize,
        u32::from_le_bytes(pair[4..].try_into()?) as usize,
    ))
}

fn parse<T>(
    bytes: &[u8],
    map: Option<&Bytes>,
    base: u32,
    lane: usize,
    select: impl FnOnce(&[u8], u64) -> Option<T>,
) -> anyhow::Result<Option<(T, Value)>> {
    let (crc, mut row) = bytes.split_at_checked(4).context("short ordered row")?;
    ensure!(
        checksum(row, base, lane) == crc,
        "ordered row checksum mismatch"
    );
    let result = parse_one(&mut row, map, select)?;
    ensure!(row.is_empty(), "extra ordered row data");
    Ok(result)
}

pub(super) fn decode<T>(
    payload: &[u8],
    map: Option<&Bytes>,
    count: usize,
    select: impl Fn(&[u8], u64) -> Option<T>,
) -> anyhow::Result<Vec<(T, Value)>> {
    let (head, data) = payload.split_at_checked(4).context("short ordered frame")?;
    let stride = u32::from_le_bytes(head.try_into()?) as usize;
    ensure!(stride < VARIABLE, "invalid row stride");
    let mut next = if stride == 0 { (count + 1) * 4 } else { 0 };
    let mut result = Vec::new();
    for lane in 0..count {
        let (start, end) = bounds(data, stride, lane)?;
        ensure!(start == next, "noncontiguous ordered rows");
        let row = data.get(start..end).context("invalid ordered row")?;
        // Frame::decode has already verified the entire payload, including
        // all row checksums and offsets. Only direct hits need the row CRC.
        let mut fields = row.get(4..).context("short ordered row")?;
        if let Some(item) = parse_one(&mut fields, map, &select)? {
            result.push(item);
        }
        ensure!(fields.is_empty(), "extra ordered row data");
        next = end;
    }
    ensure!(next == data.len(), "extra ordered frame data");
    Ok(result)
}

/// Borrows the data mapping and owns a copy of the group address.
#[derive(Clone, Copy)]
pub(crate) struct Probe<'a> {
    map: &'a Bytes,
    group: GroupHeader,
    lanes: u64,
    columns: bool,
}

pub(super) fn probe<'a, 'g>(
    map: &'a Bytes,
    ef: &EF,
    group: impl FnOnce(usize) -> anyhow::Result<std::borrow::Cow<'g, Group>>,
    hash: u64,
    ordinal: u64,
    columns: bool,
) -> anyhow::Result<Option<Probe<'a>>> {
    #[cfg(feature = "bench-metrics")]
    crate::metrics::record(|m| m.runs += 1);
    let end = ef.upper_bound_exact(combine(hash, ordinal));
    let Some(i) = end.checked_sub(1) else {
        return Ok(None);
    };
    #[cfg(feature = "bench-metrics")]
    crate::metrics::record(|m| m.groups += 1);
    let g = group(i)?;
    let lanes = g.matching_lanes::<0xffff>(utils::fingerprint(hash, ordinal));
    #[cfg(feature = "bench-metrics")]
    if lanes != 0 {
        crate::metrics::record(|m| m.reads += 1);
    }
    Ok((lanes != 0).then_some(Probe {
        map,
        group: g.header,
        lanes,
        columns,
    }))
}

impl Probe<'_> {
    /// Hint the first matching row, its offset pair or column metadata.
    /// Never dereference an unchecked on-disk address.
    #[inline]
    pub(crate) fn prefetch(self) {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            let info = layout(&self.group);
            let lane = self.lanes.trailing_zeros() as usize / 2;
            let start = self.group.l2_offset as usize;
            let hint = |pos| {
                if let Some(byte) = self.map.get(pos) {
                    // SAFETY: in bounds for the lifetime of this probe.
                    // SSE is baseline on x86-64. This only issues a hint.
                    unsafe { _mm_prefetch(byte as *const u8 as *const i8, _MM_HINT_T0) };
                }
            };
            if matches!(self.group.layout(), Layout::Fixed | Layout::Variable) {
                hint(compact::hint(&self.group, lane));
                if self.group.layout() == Layout::Variable {
                    compact::predict(&self.group, lane, hint);
                }
            } else if self.columns || self.group.layout() == Layout::Columns {
                // A 28-row checksum column alone typically occupies 112
                // bytes. The directory must be verified before use.
                hint(start);
                if info > 64 {
                    hint(start + 64);
                }
                if info > 128 {
                    hint(start + 128);
                }
                // For plain KV Hybrid, predict the payload before reading
                // the directory. Exact for one-byte linear steps, approximate
                // for mixed lengths. Never use the prediction for decoding.
                let n = usize::from(self.group.count());
                let prefix = 8 + 6 + 11 + 4 * n;
                if info > prefix && info - prefix <= n * 255 {
                    let predicted = start + prefix + lane * ((info - prefix) / n);
                    hint(predicted);
                    if predicted + 64 < start + info {
                        hint(predicted + 64);
                    }
                }
            } else {
                hint(start + 12 + lane * if info < VARIABLE { info } else { 4 });
            }
        }
    }

    pub(super) fn read_one(self, key: &Bytes, ordinal: u64) -> anyhow::Result<Option<Value>> {
        // Windows have already issued these hints during the probe phase.
        #[cfg(target_arch = "x86_64")]
        if self.group.layout() == Layout::Variable {
            self.prefetch();
        }
        self.read(key, ordinal)
    }

    pub(crate) fn read(self, key: &Bytes, ordinal: u64) -> anyhow::Result<Option<Value>> {
        let Self {
            map,
            group: ref g,
            mut lanes,
            columns,
        } = self;
        if matches!(g.layout(), Layout::Fixed | Layout::Variable) {
            return compact::get(map, g, lanes, key, ordinal);
        }
        if columns || g.layout() == Layout::Columns {
            return columns::get(map, g, lanes, key, ordinal);
        }
        while lanes != 0 {
            let lane = lanes.trailing_zeros() as usize / 2;
            lanes &= lanes - 1;
            let info = layout(g);
            let data = map
                .get(g.l2_offset as usize..)
                .and_then(|s| s.get(12..))
                .context("short ordered frame")?;
            let stride = if info < VARIABLE { info } else { 0 };
            let (start, end) = bounds(data, stride, lane)?;
            if stride == 0 {
                ensure!(
                    start >= (usize::from(g.count()) + 1) * 4
                        && (info == VARIABLE || end <= info - VARIABLE - 12),
                    "invalid ordered offsets"
                );
            }
            let row = data.get(start..end).context("bad ordered row range")?;
            if let Some(((), v)) = parse(row, Some(map), g.l2_offset, lane, |k, o| {
                (k == key.as_ref() && o == ordinal).then_some(())
            })? {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
pub(super) fn selected<'a>(map: &'a Bytes, group: &'a Group, lanes: u64) -> Probe<'a> {
    Probe {
        map,
        group: group.header,
        lanes,
        columns: false,
    }
}
