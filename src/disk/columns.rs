//! v6. A frame is still one fingerprint group. Its small metadata
//! section and each payload have independent integrity checks for mmap
//! point reads. Scans and merges verify the enclosing frame once.
use super::*;
mod encoding;
use encoding::{ByteColumn, Column, Strings, encode};

fn value(v: &Value) -> &[u8] {
    match v {
        Value::Tombstone => &[],
        Value::Data { bytes, .. } => bytes,
    }
}

fn checksum(key: &[u8], bytes: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(key);
    crc.update(bytes);
    crc.finalize()
}

pub(super) fn write(
    out: &mut Vec<u8>,
    entries: &[(Bytes, u64, u64, Value)],
    base: u32,
    hybrid: bool,
) -> anyhow::Result<()> {
    let n = entries.len();
    let mut ord = [0; 28];
    let mut expiry = [0; 28];
    let mut kind = [0; 28];
    let mut checks = [0; 28];
    for (i, (k, _, o, v)) in entries.iter().enumerate() {
        let bytes = value(v);
        ord[i] = *o;
        if let Value::Data { expiry: e, .. } = v {
            expiry[i] = e.map_or(0, |x| u64::from(x.get()));
            kind[i] = 1;
        }
        checks[i] = u64::from(checksum(k, bytes));
    }
    out.resize(6, 0);
    out.push(u8::from(hybrid));
    for xs in [&ord, &expiry, &kind, &checks] {
        encode(out, &xs[..n]);
    }
    let strings = if hybrid {
        let mut lengths = [0; 28];
        let mut ends = [0; 29];
        for (i, (k, _, _, v)) in entries.iter().enumerate() {
            lengths[i] = k.len() as u64;
            ends[i + 1] = ends[i] + (k.len() + value(v).len()) as u64;
        }
        encode(out, &lengths[..n]);
        encode(out, &ends[..=n]);
        None
    } else {
        let mut keys = [&[][..]; 28];
        let mut values = [&[][..]; 28];
        for (i, (k, _, _, v)) in entries.iter().enumerate() {
            keys[i] = k.as_ref();
            values[i] = value(v);
        }
        Some((
            Strings::encode(out, &keys[..n]),
            Strings::encode(out, &values[..n]),
        ))
    };
    let len = u16::try_from(out.len() - 6)?;
    let crc = crc32fast::hash(&out[6..]) ^ base ^ n as u32;
    out[..2].copy_from_slice(&len.to_le_bytes());
    out[2..6].copy_from_slice(&crc.to_le_bytes());
    if let Some((keys, values)) = strings {
        keys.write(out);
        values.write(out);
    } else {
        for (k, _, _, v) in entries {
            out.extend_from_slice(k);
            out.extend_from_slice(value(v));
        }
    }
    Ok(())
}

enum Payload<'a> {
    Split(ByteColumn<'a>, ByteColumn<'a>),
    Hybrid {
        lengths: Column<'a>,
        ends: Column<'a>,
        data: &'a [u8],
    },
}

struct BlockView<'a> {
    payload: Payload<'a>,
    ordinal: Column<'a>,
    expiry: Column<'a>,
    kind: Column<'a>,
    checks: Column<'a>,
}

impl<'a> BlockView<'a> {
    #[inline(always)]
    fn open(payload: &'a [u8], n: usize, base: u32) -> anyhow::Result<Self> {
        let (header, rest) = payload.split_at_checked(6).context("short column header")?;
        let size = u16::from_le_bytes(header[..2].try_into()?) as usize;
        let (mut meta, body) = rest.split_at_checked(size).context("short columns")?;
        let crc = crc32fast::hash(meta) ^ base ^ n as u32;
        ensure!(
            crc.to_le_bytes() == header[2..],
            "column metadata checksum mismatch"
        );
        let flags = meta
            .split_off_first()
            .copied()
            .context("missing column flags")?;
        let ordinal = Column::read(&mut meta, n)?;
        let expiry = Column::read(&mut meta, n)?;
        let kind = Column::read(&mut meta, n)?;
        let checks = Column::read(&mut meta, n)?;
        let payload = match flags {
            0 => {
                let mut data = body;
                let keys = ByteColumn::read(&mut meta, &mut data, n)?;
                let values = ByteColumn::read(&mut meta, &mut data, n)?;
                ensure!(data.is_empty(), "trailing column payload");
                Payload::Split(keys, values)
            }
            1 => {
                let lengths = Column::read(&mut meta, n)?;
                let ends = Column::read(&mut meta, n + 1)?;
                ensure!(
                    ends.get(0)? == 0 && ends.get(n)? == body.len() as u64,
                    "bad hybrid size"
                );
                Payload::Hybrid {
                    lengths,
                    ends,
                    data: body,
                }
            }
            _ => anyhow::bail!("unsupported column layout"),
        };
        ensure!(meta.is_empty(), "trailing column metadata");
        Ok(Self {
            payload,
            ordinal,
            expiry,
            kind,
            checks,
        })
    }

    fn row<T>(
        &self,
        i: usize,
        map: Option<&Bytes>,
        verify: bool,
        select: impl FnOnce(&[u8], u64) -> Option<T>,
    ) -> anyhow::Result<Option<(T, Value)>> {
        let (key, v, crc) = match &self.payload {
            Payload::Split(keys, values) => {
                let k = keys.get(i)?;
                let v = values.get(i)?;
                (k, v, verify.then(|| checksum(k, v)))
            }
            Payload::Hybrid {
                lengths,
                ends,
                data,
            } => {
                let row = ends.slice(data, i)?;
                let (k, v) = row
                    .split_at_checked(usize::try_from(lengths.get(i)?)?)
                    .context("short hybrid key")?;
                (k, v, verify.then(|| crc32fast::hash(row)))
            }
        };
        if let Some(crc) = crc {
            ensure!(
                self.checks.get(i)? == u64::from(crc),
                "column row checksum mismatch"
            );
        }
        let expiry = std::num::NonZeroU32::new(u32::try_from(self.expiry.get(i)?)?);
        let kind = self.kind.get(i)?;
        ensure!(
            kind == 1 || (kind == 0 && expiry.is_none() && v.is_empty()),
            "bad column row kind"
        );
        let Some(t) = select(key, self.ordinal.get(i)?) else {
            return Ok(None);
        };
        let value = if kind == 0 {
            Value::Tombstone
        } else {
            Value::Data {
                expiry,
                bytes: map.map_or_else(|| Bytes::copy_from_slice(v), |m| m.slice_ref(v)),
            }
        };
        Ok(Some((t, value)))
    }
}

pub(super) fn decode<T>(
    payload: &[u8],
    map: Option<&Bytes>,
    count: usize,
    base: u32,
    select: impl Fn(&[u8], u64) -> Option<T>,
) -> anyhow::Result<Vec<(T, Value)>> {
    let block = BlockView::open(payload, count, base)?;
    let mut out = Vec::new();
    for i in 0..count {
        if let Some(row) = block.row(i, map, false, &select)? {
            out.push(row);
        }
    }
    Ok(out)
}

pub(super) fn get(
    map: &Bytes,
    g: &Group,
    mut lanes: u64,
    key: &Bytes,
    ord: u64,
) -> anyhow::Result<Option<Value>> {
    let frame = map
        .get(g.l2_offset as usize..)
        .context("bad column address")?;
    let (head, data) = frame.split_at_checked(8).context("short column frame")?;
    let len = u32::from_le_bytes(head[..4].try_into()?) as usize;
    let [a, b, c] = g.frame_bytes;
    let expected = u32::from_le_bytes([a, b, c, 0]) as usize;
    ensure!(
        len.checked_add(8).is_some_and(|s| if expected == 0 {
            s >= 1 << 24
        } else {
            s == expected
        }),
        "invalid column length"
    );
    let block = BlockView::open(
        data.get(..len).context("short column data")?,
        g.num_entries as usize,
        g.l2_offset,
    )?;
    while lanes != 0 {
        let i = lanes.trailing_zeros() as usize / 2;
        lanes &= lanes - 1;
        if let Some(((), v)) = block.row(i, Some(map), true, |k, o| {
            (k == key.as_ref() && o == ord).then_some(())
        })? {
            return Ok(Some(v));
        }
    }
    Ok(None)
}
