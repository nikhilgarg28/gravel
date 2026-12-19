//! Optional point index for raw runs. Each partition has its own linear
//! probing table stored between its Elias–Fano directory and the next
//! partition. The checked index footer identifies the layout. Old readers
//! seek to explicit partition offsets and simply skip these tables.
use super::*;

const SLOT: usize = 16;
const TAG: &[u8; 4] = b"PT01";

// Avalanche the pair independently of the shard, partition and Bloom bits.
#[inline]
fn mix(hash: u64, ordinal: u64) -> u64 {
    let mut x = hash ^ ordinal.wrapping_mul(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

#[inline]
fn home(hash: u64, n: usize) -> usize {
    (((hash >> 32) * n as u64) >> 32) as usize
}

// Slot layout in little endian: tag, absolute offset, row length, CRC.
// Zero length denotes an empty slot. Even a tombstone occupies 19 bytes.
#[derive(Default)]
pub(super) struct Builder {
    rows: Vec<(u64, u32, u32, u32)>,
}

impl Builder {
    pub fn push(&mut self, h: u64, o: u64, offset: u64, row: &[u8]) -> anyhow::Result<()> {
        self.rows.push((
            mix(h, o),
            offset.try_into()?,
            row.len().try_into()?,
            crc32fast::hash(row),
        ));
        Ok(())
    }

    pub fn finish(&mut self) -> anyhow::Result<Vec<u8>> {
        let n = self.rows.len() + self.rows.len().div_ceil(3);
        let bytes = n.checked_mul(SLOT).context("point index overflow")?;
        ensure!(bytes <= u32::MAX as usize, "point index too large");
        let mut slots = vec![0; bytes];
        for (hash, offset, len, crc) in self.rows.drain(..) {
            let mut i = home(hash, n);
            loop {
                let s = &mut slots[i * SLOT..][..SLOT];
                if s[8..12] == [0; 4] {
                    s[..4].copy_from_slice(&(hash as u32).to_le_bytes());
                    s[4..8].copy_from_slice(&offset.to_le_bytes());
                    s[8..12].copy_from_slice(&len.to_le_bytes());
                    s[12..].copy_from_slice(&crc.to_le_bytes());
                    break;
                }
                i = if i + 1 == n { 0 } else { i + 1 };
            }
        }
        Ok(slots)
    }
}

pub(super) struct Points(Vec<Box<[u8]>>);

impl Points {
    pub fn mark(padding: &mut [u8]) {
        padding[33..37].copy_from_slice(TAG);
    }

    pub fn read(
        file: &std::fs::File,
        footer: &Footer,
        parts: &[PartitionIndexFooter],
        end: usize,
    ) -> anyhow::Result<Option<Arc<Self>>> {
        if &footer._padding[33..37] != TAG {
            return Ok(None);
        }
        ensure!(footer.version == 3, "invalid point index format");
        let mut tables = Vec::with_capacity(parts.len());
        for (i, p) in parts.iter().enumerate() {
            let start =
                u64::from(p.offset) + u64::from(p.num_groups) * 64 + u64::from(p.num_ef_bytes);
            let stop = parts.get(i + 1).map_or(end as u64, |p| u64::from(p.offset));
            let len = stop.checked_sub(start).context("overlapping point index")?;
            ensure!(
                len % SLOT as u64 == 0 && stop <= end as u64,
                "invalid point index bounds"
            );
            let n = len / SLOT as u64;
            let groups = u64::from(p.num_groups);
            ensure!(
                n >= groups + groups.div_ceil(3) && n <= groups * 28 + (groups * 28).div_ceil(3),
                "invalid point index size"
            );
            let mut slots = vec![0; usize::try_from(len)?].into_boxed_slice();
            read_at(file, &mut slots, start)?;
            tables.push(slots);
        }
        Ok(Some(Arc::new(Self(tables))))
    }

    pub fn heap_bytes(&self) -> usize {
        self.bytes() + self.0.capacity() * size_of::<Box<[u8]>>()
    }

    pub fn bytes(&self) -> usize {
        self.0.iter().map(|t| t.len()).sum()
    }

    pub fn get(
        &self,
        map: &Bytes,
        key: &Bytes,
        hash: u64,
        ordinal: u64,
    ) -> anyhow::Result<Option<Value>> {
        let part = utils::partition_from_hash(hash, self.0.len() as u64);
        let table = &self.0[part as usize];
        let n = table.len() / SLOT;
        if n == 0 {
            return Ok(None);
        }
        let h = mix(hash, ordinal);
        let mut i = home(h, n);
        // Bound probes even for malformed files with no empty slot.
        for _ in 0..n {
            let s = &table[i * SLOT..][..SLOT];
            let len = u32::from_le_bytes(s[8..12].try_into()?) as usize;
            if len == 0 {
                return Ok(None);
            }
            if s[..4] == (h as u32).to_le_bytes() {
                let offset = u32::from_le_bytes(s[4..8].try_into()?) as usize;
                let mut row = map
                    .get(offset..)
                    .and_then(|data| data.get(..len))
                    .context("bad point offset")?;
                ensure!(
                    crc32fast::hash(row).to_le_bytes() == s[12..],
                    "row checksum mismatch"
                );
                let found = parse_one(&mut row, Some(map), |k, o| {
                    (o == ordinal && k == key.as_ref()).then_some(())
                })?;
                ensure!(row.is_empty(), "extra point data");
                if let Some(((), v)) = found {
                    return Ok(Some(v));
                }
            }
            i = if i + 1 == n { 0 } else { i + 1 };
        }
        anyhow::bail!("invalid full point index")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matching_tags_still_require_full_key_and_ordinal_and_wrap_around() {
        let mut builder = Builder::default();
        let mut data = Vec::new();
        // Force all three rows into the last slot with identical tags.
        let h = (0..).find(|&x| home(mix(x, 5), 4) == 3).unwrap();
        for (key, ordinal) in [(b'a', 5u64), (b'b', 4), (b'b', 5)] {
            let start = data.len();
            data.extend_from_slice(&[1, 0, key]);
            data.extend_from_slice(&ordinal.to_le_bytes());
            data.extend_from_slice(&[0, 0, 0, 0, 1, 1, 0, 0, 0, key]);
            builder.push(h, 5, start as u64, &data[start..]).unwrap();
        }
        let slots = builder.finish().unwrap();
        let map = Bytes::from(data);
        let index = Points(vec![slots.into_boxed_slice()]);
        let v = index.get(&map, &Bytes::from("b"), h, 5).unwrap().unwrap();
        assert_eq!(v.into_data().unwrap(), "b");
        assert!(
            index
                .get(&map, &Bytes::from("absent"), h, 5)
                .unwrap()
                .is_none()
        );
    }
}
