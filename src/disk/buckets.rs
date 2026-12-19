//! Key-only v4. High hash bits address a cache line directly. Sorted
//! overflow continues forward, never wraps, and never needs a second
//! directory. Keep the same order as the streaming compaction merger.
use super::*;
use std::num::NonZeroU32;

const TARGET: usize = 23;
const MORE: u32 = 1 << 23;
const HEADER: usize = 11; // checksum, key length, tombstone, expiry

fn home(hash: u64, homes: usize) -> usize {
    (((hash >> 32) * homes as u64) >> 32) as usize
}

fn tag(hash: u64) -> u16 {
    (hash >> 16) as u16
}

// In v4 the three frame bytes encode a continuation bit and a stride.
// Zero stride means the bucket's data starts with a local offset array.
fn meta(g: &Group) -> u32 {
    let [a, b, c] = g.frame_bytes;
    u32::from_le_bytes([a, b, c, 0])
}

struct Partition {
    homes: usize,
    groups: Box<[Group]>,
}
pub(super) struct Buckets(Box<[Partition]>);
impl Buckets {
    pub fn bytes(&self) -> usize {
        size_of_val(&*self.0)
            + self
                .0
                .iter()
                .map(|p| size_of_val(&*p.groups))
                .sum::<usize>()
    }

    pub fn group(&self, partition: usize, index: usize) -> Option<&Group> {
        self.0[partition].groups.get(index)
    }

    pub fn read(
        file: &std::fs::File,
        parts: &[PartitionIndexFooter],
        end: usize,
        data_len: u64,
        keys: u64,
    ) -> anyhow::Result<Self> {
        let mut pos = 0usize;
        let mut count = 0u64;
        let mut partitions = Vec::with_capacity(parts.len());
        let mut buf = [0; 64 * 256];
        let mut min_offset = 0u64;
        for part in parts {
            // V4 reuses the last directory word for the home bucket count.
            let homes = part.num_ef_bytes as usize;
            let n = part.num_groups as usize;
            ensure!(
                pos == part.offset as usize
                    && homes <= n
                    && (homes == 0) == (n == 0)
                    && n <= (end - pos) / 64,
                "invalid bucket directory"
            );
            let mut groups = Vec::with_capacity(n);
            for i in (0..n).step_by(256) {
                let chunk = &mut buf[..(n - i).min(256) * 64];
                read_at(file, chunk, pos as u64)?;
                pos += chunk.len();
                for bytes in chunk.chunks_exact(64) {
                    let mut g = Group::read_sync(&mut Cursor::new(bytes))?;
                    g.frame_bytes.copy_from_slice(&bytes[..3]);
                    let rows = u64::from(g.num_entries);
                    let stride = u64::from(meta(&g) & (MORE - 1));
                    let start = u64::from(g.l2_offset);
                    ensure!(
                        rows <= 28
                            && start >= min_offset
                            && (stride == 0 || stride >= HEADER as u64)
                            && (meta(&g) & MORE == 0 || (rows == 28 && groups.len() + 1 < n)),
                        "invalid bucket"
                    );
                    min_offset = start + rows * stride.max(HEADER as u64);
                    ensure!(min_offset <= data_len, "bucket outside data");
                    count += rows;
                    groups.push(g);
                }
            }
            partitions.push(Partition {
                homes,
                groups: groups.into_boxed_slice(),
            });
        }
        ensure!(pos == end && count == keys, "inconsistent bucket index");
        Ok(Self(partitions.into_boxed_slice()))
    }

    pub fn get(&self, map: Option<&Bytes>, key: &[u8], hash: u64) -> anyhow::Result<Option<Value>> {
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.runs += 1);
        let part = &self.0[utils::partition_from_hash(hash, self.0.len() as u64) as usize];
        for g in &part.groups[home(hash, part.homes)..] {
            #[cfg(feature = "bench-metrics")]
            crate::metrics::record(|m| m.groups += 1);
            let mut mask = g.matching_lanes::<0xffff>(tag(hash));
            #[cfg(feature = "bench-metrics")]
            if mask != 0 {
                crate::metrics::record(|m| m.reads += 1);
            }
            while mask != 0 {
                let lane = mask.trailing_zeros() as usize / 2;
                let (k, v) = row(map.context("missing bucket data")?, g, lane)?;
                if k == key {
                    return Ok(Some(v));
                }
                mask &= mask - 1;
            }
            if meta(g) & MORE == 0 {
                break;
            }
        }
        Ok(None)
    }
}

pub(super) fn row<'a>(map: &'a Bytes, g: &Group, lane: usize) -> anyhow::Result<(&'a [u8], Value)> {
    let stride = (meta(g) & (MORE - 1)) as usize;
    let base = g.l2_offset as usize;
    let (start, end) = if stride != 0 {
        (lane * stride, (lane + 1) * stride)
    } else {
        let p = base + lane * 4;
        let offsets = map.get(p..p + 8).context("short bucket directory")?;
        (
            u32::from_le_bytes(offsets[..4].try_into()?) as usize,
            u32::from_le_bytes(offsets[4..].try_into()?) as usize,
        )
    };
    let data = map
        .get(base..)
        .and_then(|d| d.get(start..end))
        .context("bad bucket range")?;
    ensure!(data.len() >= HEADER, "short bucket row");
    // Bind the checksum to the lane so a damaged offset array cannot
    // silently substitute another otherwise valid record.
    ensure!(
        data[..4] == (crc32fast::hash(&data[4..]) ^ g.l2_offset ^ lane as u32).to_le_bytes(),
        "bucket row checksum mismatch"
    );
    let n = u16::from_le_bytes(data[4..6].try_into()?) as usize;
    let key = data
        .get(HEADER..HEADER + n)
        .context("bad bucket key length")?;
    let value = match data[6] {
        0 => Value::Data {
            bytes: map.slice_ref(&data[HEADER + n..]),
            expiry: NonZeroU32::new(u32::from_le_bytes(data[7..11].try_into()?)),
        },
        1 => Value::Tombstone,
        _ => anyhow::bail!("invalid bucket row"),
    };
    Ok((key, value))
}

pub(super) struct Written {
    pub footer: PartitionIndexFooter,
    pub row_bytes: u64,
    pub keys: u64,
}

type Entry = (u64, Bytes, Value);

fn encode(buf: &mut Vec<u8>, rows: &[Entry], base: u32, more: bool) -> anyhow::Result<[u8; 64]> {
    let mut index = [0; 64];
    let size = |(_, key, value): &Entry| {
        HEADER
            + key.len()
            + match value {
                Value::Data { bytes, .. } => bytes.len(),
                Value::Tombstone => 0,
            }
    };
    let stride = rows
        .first()
        .map(size)
        .filter(|&n| n < MORE as usize && rows.iter().all(|r| size(r) == n))
        .unwrap_or(0);
    let info = stride as u32 | if more { MORE } else { 0 };
    index[..3].copy_from_slice(&info.to_le_bytes()[..3]);
    index[3..7].copy_from_slice(&base.to_le_bytes());
    index[7] = rows.len() as u8;
    buf.clear();
    if stride == 0 && !rows.is_empty() {
        let mut off = (rows.len() + 1) as u64 * 4;
        buf.extend_from_slice(&(off as u32).to_le_bytes());
        for r in rows {
            off += size(r) as u64;
            buf.extend_from_slice(&u32::try_from(off)?.to_le_bytes());
        }
    }
    for (lane, (h, key, value)) in rows.iter().enumerate() {
        index[8 + lane * 2..10 + lane * 2].copy_from_slice(&tag(*h).to_le_bytes());
        let start = buf.len();
        buf.extend_from_slice(&[0; 4]);
        buf.extend_from_slice(&u16::try_from(key.len())?.to_le_bytes());
        let (expiry, data) = match value {
            Value::Tombstone => (0, None),
            Value::Data { bytes, expiry } => (expiry.map_or(0, NonZeroU32::get), Some(bytes)),
        };
        buf.push(u8::from(data.is_none()));
        buf.extend_from_slice(&expiry.to_le_bytes());
        buf.extend_from_slice(key);
        if let Some(data) = data {
            buf.extend_from_slice(data);
        }
        let crc = crc32fast::hash(&buf[start + 4..]) ^ base ^ lane as u32;
        buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
    }
    Ok(index)
}

pub(super) async fn write_partition(
    data: &mut BufWriter<File>,
    index: &mut BufWriter<CheckedIndex>,
    data_offset: &mut u32,
    index_offset: &mut u32,
    part: u64,
    memtable: &Memtable,
    inputs: &[Arc<DiskTable>],
    bottom: bool,
) -> anyhow::Result<Written> {
    let mut stream = merge::Rows::start(part, memtable, inputs, bottom).await?;
    // Only surviving keys determine the home count, even after a merge
    // that drops most inputs. Stage shared handles up to a fixed ceiling.
    // Larger partitions fall back to a counting pass and streaming replay.
    const STAGED: usize = 1 << 16;
    let mut rows = Vec::new();
    let mut count = 0usize;
    while let Some(((h, key, ordinal), v)) = stream.next().await? {
        ensure!(ordinal == 0, "unexpected ordinal in key-only database");
        if count < STAGED {
            rows.push((h, key, v));
        }
        count += 1;
        if count % 4096 == 0 {
            tokio::task::yield_now().await;
        }
    }
    if count > STAGED {
        rows.clear();
        stream = merge::Rows::start(part, memtable, inputs, bottom).await?;
    }
    let homes = count.div_ceil(TARGET);
    let mut footer = PartitionIndexFooter {
        offset: *index_offset,
        num_groups: 0,
        num_ef_bytes: homes.try_into()?,
    };
    let start = *data_offset;
    let mut buf = Vec::new();
    let mut first = 0;
    let mut keys = 0;
    let mut replay = count > STAGED;
    loop {
        // Keep one lookahead row to decide the continuation bit. Expiry
        // may change between passes, so count the rows actually emitted.
        if replay && rows.len() - first <= 28 {
            rows.drain(..first);
            first = 0;
            while rows.len() < STAGED {
                let Some(((h, key, _), v)) = stream.next().await? else {
                    replay = false;
                    break;
                };
                rows.push((h, key, v));
                if rows.len() % 4096 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }
        let pending = &rows[first..];
        if pending.is_empty() && footer.num_groups as usize >= homes {
            break;
        }
        let i = footer.num_groups as usize;
        let n = pending
            .iter()
            .take(28)
            .take_while(|r| home(r.0, homes) <= i)
            .count();
        let (group, rest) = pending.split_at(n);
        // Every key is at or after home. A lookup may stop at the
        // first boundary with no spill across it, even for long chains.
        let more = rest.first().is_some_and(|r| home(r.0, homes) <= i);
        let bytes = encode(&mut buf, group, *data_offset, more)?;
        *data_offset = data_offset
            .checked_add(buf.len().try_into()?)
            .context("bucket data too large")?;
        *index_offset = index_offset
            .checked_add(64)
            .context("bucket index too large")?;
        data.write_all(&buf).await?;
        index.write_all(&bytes).await?;
        first += n;
        keys += n as u64;
        footer.num_groups += 1;
    }
    Ok(Written {
        footer,
        row_bytes: u64::from(*data_offset - start),
        keys,
    })
}
