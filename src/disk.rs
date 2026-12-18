use crate::ef::EliasFanoU128 as EF;
use crate::error::GravelResult;
use crate::memtable::Memtable;
use crate::table::{ROTable, TableId, Value};
use crate::utils;
use anyhow::{Context, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use uuid::Uuid;

pub struct DiskTable {
    pub(crate) file_bytes: u64,
    pub(crate) filter: Vec<u64>,
    id: TableId,
    num_partitions: u64,
    l0_efs: Vec<EF>,
    l1_groups: Vec<Vec<Group>>,
    data_file: Arc<std::fs::File>,
    data_len: u64,
}

impl DiskTable {
    pub async fn open(id: TableId, dir: PathBuf) -> anyhow::Result<Self> {
        let index_path = dir.join(format!("{}.index.grvl", id.as_u64()));
        let data_path = dir.join(format!("{}.data.grvl", id.as_u64()));

        let index = tokio::fs::read(&index_path).await?;
        ensure!(index.len() >= 64 + 12, "short index file");
        let (body, checksum) = index.split_at(index.len() - 4);
        ensure!(
            crc32fast::hash(body).to_le_bytes() == checksum,
            "index checksum mismatch"
        );
        let (index, size) = body.split_at(body.len() - 8);
        let data_len = u64::from_le_bytes(size.try_into()?);
        let data_file = Arc::new(File::open(data_path).await?.into_std().await);
        ensure!(
            data_file.metadata()?.len() == data_len,
            "data file length mismatch"
        );

        // Read footer from end of index file (last 64 bytes)
        let footer_slice = &index[index.len() - 64..];
        let mut footer_reader = Cursor::new(footer_slice);
        let footer = Footer::read_sync(&mut footer_reader)?;

        // Read partition positions array
        ensure!(
            footer.version == 2 && footer.num_partitions > 0,
            "unsupported index format"
        );
        let pos_offset = footer.partition_pos_offset as usize;
        ensure!(
            pos_offset + 4 + 12 * footer.num_partitions as usize == index.len() - 64,
            "bad partition offsets"
        );
        // V2 readers use explicit offsets, so a checksummed filter before
        // the partition directory is backwards compatible. Old footers are zero.
        let filter_len = if &footer._padding[..4] == b"BLM1" {
            let bytes = u32::from_le_bytes(footer._padding[4..8].try_into()?) as usize;
            ensure!(
                bytes <= pos_offset && bytes % 8 == 0,
                "invalid run filter length"
            );
            bytes
        } else {
            0
        };
        let filter = index[pos_offset - filter_len..pos_offset]
            .chunks_exact(8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
            .collect();
        let mut partition_index_footer_reader = Cursor::new(&index[pos_offset..]);
        let mut count_buf = [0u8; 4];
        std::io::Read::read_exact(&mut partition_index_footer_reader, &mut count_buf)?;
        let count = u32::from_le_bytes(count_buf) as usize;

        ensure!(
            count == footer.num_partitions as usize,
            "bad partition count"
        );
        let mut partition_index_footers = Vec::with_capacity(count);
        for _ in 0..count {
            let footer = PartitionIndexFooter::read(&mut partition_index_footer_reader)?;
            partition_index_footers.push(footer);
        }
        let num_partitions = footer.num_partitions as u64;
        let mut l0_efs = Vec::with_capacity(num_partitions as usize);
        let mut l1_groups = Vec::with_capacity(num_partitions as usize);

        // Read each partition's L1 groups and L0 EF from index file
        for footer in &partition_index_footers {
            let part_start = footer.offset as usize;
            ensure!(
                part_start + footer.num_groups as usize * 64 + footer.num_ef_bytes as usize
                    <= pos_offset - filter_len,
                "bad index range"
            );
            let mut groups = Vec::with_capacity(footer.num_groups as usize);
            for i in 0..footer.num_groups {
                let start = part_start + i as usize * 64;
                let end = start + 64;
                let group_slice = &index[start..end];
                let mut group_reader = Cursor::new(group_slice);
                let group = Group::read_sync(&mut group_reader)?;
                ensure!((1..=28).contains(&group.num_entries), "invalid group size");
                groups.push(group);
            }
            let ef = if footer.num_ef_bytes > 0 {
                let ef_start = part_start + footer.num_groups as usize * 64;
                let ef_slice = &index[ef_start..ef_start + footer.num_ef_bytes as usize];
                let mut ef_reader = Cursor::new(ef_slice);
                EF::read_from_slice(&mut ef_reader)?
            } else {
                EF::build(&[])
            };

            ensure!(ef.len() == groups.len(), "inconsistent group index");
            l0_efs.push(ef);
            l1_groups.push(groups);
        }
        // Consecutive blocks are contiguous, including across partitions.
        // Use three spare in-memory bytes for a one-read fast path. The
        // original v2 representation stays unchanged on disk.
        let mut end = data_len;
        for group in l1_groups.iter_mut().flatten().rev() {
            let start = u64::from(group.l2_offset);
            ensure!(start + 8 < end, "invalid block offsets");
            let len = end - start;
            group.frame_bytes = if len < 1 << 24 {
                len.to_le_bytes()[..3].try_into()?
            } else {
                [0; 3]
            };
            end = start;
        }
        ensure!(end == 0, "invalid first block offset");
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| {
            m.index_bytes += l0_efs.capacity() * size_of::<EF>()
                + l0_efs.iter().map(EF::heap_bytes).sum::<usize>()
                + l1_groups.capacity() * size_of::<Vec<Group>>()
                + l1_groups
                    .iter()
                    .map(|v| v.capacity() * size_of::<Group>())
                    .sum::<usize>();
        });
        Ok(Self {
            file_bytes: data_len + index.len() as u64 + 12,
            filter,
            id,
            num_partitions,
            l0_efs,
            l1_groups,
            data_file,
            data_len,
        })
    }
    pub(crate) async fn build(
        dir: PathBuf,
        id: TableId,
        memtable: &Memtable,
    ) -> anyhow::Result<()> {
        // create the directory if it doesn't exist
        tokio::fs::create_dir_all(&dir).await?;
        tokio::fs::create_dir_all(dir.join("tmp")).await?;
        let uuid = Uuid::new_v4();

        // Two files: data file and index file
        let temp_data_path = dir.join(format!("tmp/{}.data.grvl", uuid));
        let temp_index_path = dir.join(format!("tmp/{}.index.grvl", uuid));
        let final_data_path = dir.join(format!("{}.data.grvl", id.as_u64()));
        let final_index_path = dir.join(format!("{}.index.grvl", id.as_u64()));

        // Open data file for L2 writes
        let data_file = tokio::fs::File::create(&temp_data_path).await?;
        let mut data_writer = BufWriter::new(data_file);

        // Open index file for L1/L0 writes
        let index_file = tokio::fs::File::create(&temp_index_path).await?;
        let mut index_writer = BufWriter::new(index_file);

        let num_partitions = memtable.num_partitions;
        let mut cur_partition = 0u64;
        let mut partition_footers = vec![
            PartitionIndexFooter {
                offset: 0,
                num_groups: 0,
                num_ef_bytes: 0,
            };
            num_partitions as usize
        ];
        let mut data_offset = 0u32; // Offset in data file
        let mut index_offset = 0u32; // Offset in index file

        // Initialize first partition
        partition_footers[0] = PartitionIndexFooter {
            offset: 0,
            num_groups: 0,
            num_ef_bytes: 0,
        };
        let mut sigs = Vec::new();
        let mut groups = Vec::new();

        let mut iter = memtable.inner().iter();
        let mut next = iter.next();
        while next.is_some() {
            let ((partition, hash, key, ordinal), value) = next.unwrap();
            next = iter.next();
            // Check if partition changed
            if *partition != cur_partition {
                // Finalize previous partition in index file
                if !groups.is_empty() {
                    let groups_size = write_groups(&mut index_writer, &groups).await?;
                    index_offset = index_offset
                        .checked_add(groups_size.try_into()?)
                        .context("index too large")?;
                    let ef = EF::build(&sigs);
                    let ef_size = ef.write(&mut index_writer).await?;
                    partition_footers[cur_partition as usize].num_groups = groups.len() as u32;
                    partition_footers[cur_partition as usize].num_ef_bytes = ef_size as u32;
                    index_offset = index_offset
                        .checked_add(ef_size.try_into()?)
                        .context("index too large")?;
                }

                // Set partition positions for skipped partitions
                for p in (cur_partition + 1)..=*partition {
                    partition_footers[p as usize] = PartitionIndexFooter {
                        offset: index_offset,
                        num_groups: 0,
                        num_ef_bytes: 0,
                    };
                }

                // Start new partition
                cur_partition = *partition;
                sigs.clear();
                groups.clear();
                // partition_positions[*partition as usize] = index_offset;
            }

            // Build a group (up to 28 entries)
            let mut entries = Vec::with_capacity(28);
            let mut fps = [0u16; 28];
            let mut idx = 0;

            // Add first entry
            entries.push((key.clone(), *hash, *ordinal, value.clone()));
            sigs.push(combine(*hash, *ordinal));
            fps[idx] = utils::fingerprint(*hash, *ordinal);
            idx += 1;

            // Collect more entries for this group (up to 28 total)
            while entries.len() < 28 && next.is_some() {
                if next.unwrap().0.0 != cur_partition {
                    break;
                }
                let ((_, h, k, o), v) = next.unwrap();
                next = iter.next();
                entries.push((k.clone(), *h, *o, v.clone()));
                fps[idx] = utils::fingerprint(*h, *o);
                idx += 1;
            }

            // Write L2 data group to data file
            let l2_offset = data_offset;
            let data_size = write_data(&mut data_writer, &entries).await?;
            data_offset = data_offset
                .checked_add(data_size.try_into()?)
                .context("table exceeds 32-bit offsets")?;

            // Create and store group metadata (l2_offset points into data file)
            let group = Group {
                l2_offset,
                num_entries: entries.len() as u8,
                fps,
                frame_bytes: [0; 3],
            };
            groups.push(group);
        }

        // Finalize last partition in index file
        if !groups.is_empty() {
            let groups_size = write_groups(&mut index_writer, &groups).await?;
            index_offset = index_offset
                .checked_add(groups_size.try_into()?)
                .context("index too large")?;
            let ef = EF::build(&sigs);
            let ef_size = ef.write(&mut index_writer).await?;
            index_offset = index_offset
                .checked_add(ef_size.try_into()?)
                .context("index too large")?;
            partition_footers[cur_partition as usize].num_groups = groups.len() as u32;
            partition_footers[cur_partition as usize].num_ef_bytes = ef_size as u32;
        }

        // Set partition positions for any remaining empty partitions
        for p in (cur_partition + 1)..num_partitions {
            partition_footers[p as usize] = PartitionIndexFooter {
                offset: index_offset,
                num_groups: 0,
                num_ef_bytes: 0,
            };
        }

        // Write partition positions array to index file
        let filter = crate::links::build(memtable.inner().keys().map(|k| k.1));
        let filter_len = u32::try_from(filter.len() * 8)?;
        let partition_pos_offset = index_offset
            .checked_add(filter_len)
            .context("index too large")?;
        for word in filter {
            index_writer.write_u64_le(word).await?;
        }
        write_partition_footers(&mut index_writer, &partition_footers).await?;

        // Write footer to index file
        write_footer(
            &mut index_writer,
            partition_pos_offset,
            num_partitions,
            filter_len,
        )
        .await?;

        // Flush and close both files
        data_writer.flush().await?;
        index_writer.flush().await?;
        data_writer.get_ref().sync_all().await?;
        // The index includes the expected data size. Verify it on open
        // without having to read the whole data file.
        index_writer.write_u64_le(data_offset as u64).await?;
        index_writer.flush().await?;
        let crc = crc32fast::hash(&tokio::fs::read(&temp_index_path).await?);
        index_writer.write_u32_le(crc).await?;
        index_writer.flush().await?;
        index_writer.get_ref().sync_all().await?;
        drop(data_writer);
        drop(index_writer);

        // Rename both temp files to final paths
        tokio::fs::rename(&temp_data_path, &final_data_path).await?;
        tokio::fs::rename(&temp_index_path, &final_index_path).await?;

        Ok(())
    }
}

async fn write_data(
    file: &mut BufWriter<File>,
    entries: &[(Bytes, u64, u64, Value)],
) -> anyhow::Result<u64> {
    // Serialize entries in row-order format
    let mut buffer = Vec::new();

    for (key, _hash, ordinal, value) in entries {
        // key_len: u16
        buffer.extend_from_slice(&(key.len() as u16).to_le_bytes());
        // key_bytes
        buffer.extend_from_slice(key);
        // ordinal: u64
        buffer.extend_from_slice(&ordinal.to_le_bytes());

        match value {
            Value::Tombstone => {
                // expiry: u32 (0 for tombstone)
                buffer.extend_from_slice(&0u32.to_le_bytes());
                // value_kind: u8 (0 = Tombstone)
                buffer.push(0);
                // value_len: u32 (0 for tombstone)
                buffer.extend_from_slice(&0u32.to_le_bytes());
            }
            Value::Data { bytes, expiry } => {
                // expiry: u32
                let expiry_val = expiry.map(|e| e.get()).unwrap_or(0);
                buffer.extend_from_slice(&expiry_val.to_le_bytes());
                // value_kind: u8 (1 = Data)
                buffer.push(1);
                // value_len: u32
                buffer.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                // value_bytes
                buffer.extend_from_slice(bytes);
            }
        }
    }

    // Compress with zstd (level 3)
    let compressed = zstd::encode_all(Cursor::new(&buffer), 3)?;

    // Write compressed size (u32) then compressed data
    file.write_u32_le(u32::try_from(compressed.len())?).await?;
    file.write_u32_le(crc32fast::hash(&compressed)).await?;
    file.write_all(&compressed).await?;

    Ok(8 + compressed.len() as u64)
}

// compile time assert that the struct is exactly 64 bytes
const _: () = assert!(std::mem::size_of::<Group>() == 64, "Group must be 64 bytes",);
#[derive(Debug, Clone)]
// Align each in-memory group to one cache line. The v2 wire layout
// is encoded explicitly by write/read_sync and remains unchanged.
#[repr(C, align(64))]
struct Group {
    l2_offset: u32,
    num_entries: u8,
    frame_bytes: [u8; 3],
    fps: [u16; 28],
}
impl Group {
    // The last vector overlaps the preceding four lanes. OR'ing the masks
    // keeps the result identical to a scalar comparison of the occupied slots.
    #[inline]
    fn contains<const MASK: u16>(&self, needle: u16) -> bool {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::*;
            // SAFETY: SSE2 is baseline on x86-64. Each unaligned load reads
            // eight initialized u16s at a fixed offset in a 28-element array.
            // The final load covers elements 20..28, including any padding.
            let matches = unsafe {
                let mask = _mm_set1_epi16(MASK as i16);
                let target = _mm_set1_epi16((needle & MASK) as i16);
                let compare = |offset: usize| {
                    let lanes = _mm_loadu_si128(self.fps.as_ptr().add(offset).cast());
                    _mm_movemask_epi8(_mm_cmpeq_epi16(_mm_and_si128(lanes, mask), target)) as u64
                };
                compare(0) | (compare(8) << 16) | (compare(16) << 32) | (compare(20) << 40)
            };
            // Two bits per lane. A real zero fingerprint must never match padding.
            matches & ((1u64 << (2 * self.num_entries)) - 1) != 0
        }
        #[cfg(not(target_arch = "x86_64"))]
        self.contains_scalar::<MASK>(needle)
    }

    #[inline]
    fn may_contain_range(&self, key_hash: u64, min: u64, max: u64) -> bool {
        debug_assert!(min <= max);
        if !self.contains::<0xff00>(utils::key_tag(key_hash)) {
            return false;
        }
        // For short ranges, pay a bounded amount of CPU to avoid fetching
        // an entire block on a tag collision. Use the span, not the result
        // limit: sparse keys can have a hit anywhere in the requested range.
        const MAX_PROBES: u64 = 16;
        max - min >= MAX_PROBES
            || (min..=max).any(|o| self.contains::<0xffff>(utils::fingerprint(key_hash, o)))
    }

    #[cfg(any(test, not(target_arch = "x86_64")))]
    fn contains_scalar<const MASK: u16>(&self, needle: u16) -> bool {
        self.fps[..usize::from(self.num_entries)]
            .iter()
            .any(|&fp| (fp & MASK) == (needle & MASK))
    }

    /// Write takes a writer
    async fn write(&self, writer: &mut BufWriter<File>) -> anyhow::Result<u64> {
        writer.write_all(&[0; 3]).await?;
        writer
            .write_all(self.l2_offset.to_le_bytes().as_slice())
            .await?;
        writer.write_all(&self.num_entries.to_le_bytes()).await?;
        for i in 0..28 {
            writer
                .write_all(self.fps[i].to_le_bytes().as_slice())
                .await?;
        }
        Ok(std::mem::size_of::<Self>() as u64)
    }
    /// Synchronous read from a cursor
    fn read_sync(reader: &mut Cursor<&[u8]>) -> anyhow::Result<Self> {
        let mut buf = [0u8; std::mem::size_of::<Self>()];
        std::io::Read::read_exact(reader, &mut buf)?;
        let mut fps = [0u16; 28];
        for i in 0..28 {
            let mut data = [0u8; 2];
            data[0] = buf[8 + i * 2];
            data[1] = buf[9 + i * 2];
            fps[i] = u16::from_le_bytes(data);
        }
        Ok(Self {
            frame_bytes: [0; 3],
            l2_offset: u32::from_le_bytes(buf[3..7].try_into().unwrap()),
            num_entries: buf[7],
            fps,
        })
    }
}

async fn write_groups(writer: &mut BufWriter<File>, groups: &[Group]) -> anyhow::Result<u64> {
    for group in groups {
        group.write(writer).await?;
    }
    Ok(groups.len() as u64 * std::mem::size_of::<Group>() as u64)
}

async fn write_partition_footers(
    writer: &mut BufWriter<File>,
    footers: &[PartitionIndexFooter],
) -> anyhow::Result<u64> {
    // Write count as u32
    let mut size = 0;
    writer
        .write_all(&(footers.len() as u32).to_le_bytes())
        .await?;
    size += 4;
    for footer in footers {
        size += footer.write(writer).await?;
    }
    Ok(size)
}

async fn write_footer(
    writer: &mut BufWriter<File>,
    offset: u32,
    num_partitions: u64,
    filter_len: u32,
) -> anyhow::Result<u64> {
    let mut padding = [0; 57];
    padding[..4].copy_from_slice(b"BLM1");
    padding[4..8].copy_from_slice(&filter_len.to_le_bytes());
    let footer = Footer {
        version: 2,
        num_partitions: num_partitions as u16,
        partition_pos_offset: offset,
        _padding: padding,
    };
    footer.write(writer).await
}

// compile time assert that the struct is exactly 64 bytes
const _: () = assert!(
    std::mem::size_of::<Footer>() == 64,
    "Footer must be 64 bytes",
);
#[derive(Debug, Clone)]
#[repr(C, packed)]
struct Footer {
    version: u8,               // 1 byte
    num_partitions: u16,       // 2 bytes
    partition_pos_offset: u32, // 4 bytes
    _padding: [u8; 57],        // 57 bytes to make it 64 bytes
}

impl Footer {
    async fn write(&self, writer: &mut BufWriter<File>) -> anyhow::Result<u64> {
        writer
            .write_all(&self.version.to_le_bytes().as_slice())
            .await?;
        writer
            .write_all(&self.num_partitions.to_le_bytes().as_slice())
            .await?;
        writer
            .write_all(&self.partition_pos_offset.to_le_bytes().as_slice())
            .await?;
        writer.write_all(&self._padding.as_slice()).await?;
        Ok(std::mem::size_of::<Self>() as u64)
    }
    /// Synchronous read from a cursor
    fn read_sync(reader: &mut Cursor<&[u8]>) -> anyhow::Result<Self> {
        let mut buf = [0u8; std::mem::size_of::<Self>()];
        std::io::Read::read_exact(reader, &mut buf)?;
        Ok(Self {
            version: buf[0],
            num_partitions: u16::from_le_bytes(buf[1..3].try_into().unwrap()),
            partition_pos_offset: u32::from_le_bytes(buf[3..7].try_into().unwrap()),
            _padding: buf[7..64].try_into().unwrap(),
        })
    }
}

#[inline]
fn combine(a: u64, b: u64) -> u128 {
    let ret = (a as u128) << 64 | (b as u128);
    // println!("combining {} and {} gives {}", a, b, ret);
    ret
}

// A cloned descriptor shares its seek position. Use positional reads so
// concurrent lookups cannot redirect one another between header and payload.
#[cfg(unix)]
fn read_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_at(file: &std::fs::File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

impl DiskTable {
    async fn read_group(
        &self,
        group: &Group,
        key: &Bytes,
        min: u64,
        max: u64,
    ) -> anyhow::Result<Vec<(u64, Value)>> {
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.reads += 1);
        let file = self.data_file.clone();
        let offset = u64::from(group.l2_offset);
        let data_len = self.data_len;
        let count = group.num_entries as usize;
        let [a, b, c] = group.frame_bytes;
        let size = u32::from_le_bytes([a, b, c, 0]) as usize;
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        if size != 0 && crate::IoBackend::current() == crate::IoBackend::IoUring {
            let frame = crate::io_backend::ring_read(&file, offset, size).await?;
            return decode(&frame, count, key, min, max);
        }
        let key = key.clone();
        tokio::task::spawn_blocking(move || {
            let size = if size == 0 {
                // Rare oversized frames cannot fit the inline length.
                let mut header = [0; 4];
                read_at(&file, &mut header, offset)?;
                let len = u32::from_le_bytes(header) as u64 + 8;
                ensure!(offset + len <= data_len, "invalid group length");
                usize::try_from(len)?
            } else {
                size
            };
            let mut frame = vec![0; size];
            read_at(&file, &mut frame, offset)?;
            decode(&frame, count, &key, min, max)
        })
        .await?
    }
}

// Validate every row but only allocate values for exact, in-range matches.
// No returned slice keeps an entire decompressed group alive.
fn decode(
    frame: &[u8],
    count: usize,
    key: &[u8],
    min: u64,
    max: u64,
) -> anyhow::Result<Vec<(u64, Value)>> {
    let (header, compressed) = frame.split_at_checked(8).context("short group")?;
    ensure!(
        u32::from_le_bytes(header[..4].try_into()?) as usize == compressed.len(),
        "invalid group length"
    );
    ensure!(
        crc32fast::hash(compressed).to_le_bytes() == header[4..],
        "group checksum mismatch"
    );
    let buffer = zstd::decode_all(compressed)?;
    let mut data = buffer.as_slice();
    let mut rows = Vec::new();
    for _ in 0..count {
        let key_len = u16::from_le_bytes(
            data.split_off(..2)
                .context("short key length")?
                .try_into()?,
        ) as usize;
        let row_key = data.split_off(..key_len).context("short key")?;
        let fields = data.split_off(..17).context("short record")?;
        let ordinal = u64::from_le_bytes(fields[..8].try_into()?);
        let expiry = u32::from_le_bytes(fields[8..12].try_into()?);
        let size = u32::from_le_bytes(fields[13..17].try_into()?) as usize;
        ensure!(
            fields[12] == 1 || (fields[12] == 0 && expiry == 0 && size == 0),
            "bad row kind"
        );
        let bytes = data.split_off(..size).context("short value")?;
        if row_key == key && (min..=max).contains(&ordinal) {
            let value = if fields[12] == 0 {
                Value::Tombstone
            } else {
                Value::Data {
                    bytes: Bytes::copy_from_slice(bytes),
                    expiry: std::num::NonZeroU32::new(expiry),
                }
            };
            rows.push((ordinal, value));
        }
    }
    ensure!(data.is_empty(), "extra group data");
    Ok(rows)
}

#[derive(Debug, Clone)]
#[repr(C, packed)]
struct PartitionIndexFooter {
    offset: u32,
    num_groups: u32,
    num_ef_bytes: u32,
}
impl PartitionIndexFooter {
    async fn write(&self, writer: &mut BufWriter<File>) -> anyhow::Result<u64> {
        writer
            .write_all(&self.offset.to_le_bytes().as_slice())
            .await?;
        writer
            .write_all(&self.num_groups.to_le_bytes().as_slice())
            .await?;
        writer
            .write_all(&self.num_ef_bytes.to_le_bytes().as_slice())
            .await?;
        Ok(std::mem::size_of::<Self>() as u64)
    }
    fn read(reader: &mut dyn std::io::Read) -> anyhow::Result<Self> {
        let mut buf = [0u8; std::mem::size_of::<Self>()];
        std::io::Read::read_exact(reader, &mut buf)?;
        Ok(Self {
            offset: u32::from_le_bytes(buf[0..4].try_into().unwrap()),
            num_groups: u32::from_le_bytes(buf[4..8].try_into().unwrap()),
            num_ef_bytes: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
        })
    }
}

impl DiskTable {
    pub(crate) async fn lookup(
        &self,
        key: &Bytes,
        key_hash: u64,
        ordinal: u64,
    ) -> GravelResult<Option<Value>> {
        // Compute partition and hash
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.runs += 1);
        let partition = utils::partition_from_hash(key_hash, self.num_partitions);

        // Compute signature
        let signature = combine(key_hash, ordinal);
        let fp = utils::fingerprint(key_hash, ordinal);

        // Get partition's EF and groups
        let ef = &self.l0_efs[partition as usize];
        let groups = &self.l1_groups[partition as usize];

        // Find candidate groups using EF
        let (start, end) = ef.upper_bound_approx_range(signature, 4);
        assert!(
            start <= end && end <= groups.len(),
            "start: {}, end: {}, groups.len: {}",
            start,
            end,
            groups.len()
        );
        let start = start.saturating_sub(1);
        for group in &groups[start..end] {
            #[cfg(feature = "bench-metrics")]
            crate::metrics::record(|m| m.groups += 1);
            if group.contains::<0xffff>(fp) {
                if let Some((_, value)) = self.read_group(group, key, ordinal, ordinal).await?.pop()
                {
                    return Ok(Some(value));
                }
            }
        }

        Ok(None)
    }

    pub(crate) async fn range(
        &self,
        key: &Bytes,
        key_hash: u64,
        o_min: u64,
        o_max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Value)>> {
        if o_min > o_max || limit == Some(0) {
            return Ok(Vec::new());
        }
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.runs += 1);
        let partition = utils::partition_from_hash(key_hash, self.num_partitions);

        // Compute signature range
        let sig_min = combine(key_hash, o_min);
        let sig_max = combine(key_hash, o_max);

        // Get partition's EF and groups
        let ef = &self.l0_efs[partition as usize];
        let groups = &self.l1_groups[partition as usize];

        // Find candidate groups using EF
        let start = ef.upper_bound_exact(sig_min).saturating_sub(1);
        let end = ef.upper_bound_exact(sig_max).min(groups.len());

        let mut results = Vec::new();

        // Check each candidate group
        for group in &groups[start..end] {
            #[cfg(feature = "bench-metrics")]
            crate::metrics::record(|m| m.groups += 1);
            // The predecessor group often belongs to an unrelated key,
            // especially in older runs. Only a full key comparison proves a hit.
            if !group.may_contain_range(key_hash, o_min, o_max) {
                continue;
            }
            results.extend(self.read_group(group, key, o_min, o_max).await?);
            // Check if we've hit the limit
            if let Some(lim) = limit {
                if results.len() >= lim {
                    break;
                }
            }
        }

        // Sort by ordinal (should already be sorted, but ensure it)
        results.sort_by_key(|(o, _)| *o);

        // Apply limit again after sorting (in case we collected more than needed)
        if let Some(lim) = limit {
            results.truncate(lim);
        }

        Ok(results)
    }
}

#[async_trait]
impl ROTable for DiskTable {
    async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Value>> {
        self.lookup(key, utils::hash(key), ordinal).await
    }
    async fn scan(
        &self,
        key: &Bytes,
        min: u64,
        max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Value)>> {
        self.range(key, utils::hash(key), min, max, limit).await
    }
    fn id(&self) -> TableId {
        self.id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memtable::Memtable;
    use crate::table::{TableId, Value};
    use bytes::Bytes;
    use std::collections::BTreeMap;
    use std::num::NonZeroU32;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tempfile::TempDir;

    #[test]
    fn fingerprint_filter_matches_scalar_for_every_length_and_lane() {
        assert_eq!(std::mem::align_of::<Group>(), 64);
        for n in 0..=28 {
            let mut group = Group {
                num_entries: n,
                l2_offset: 0,
                frame_bytes: [0; 3],
                fps: [0; 28],
            };
            for (i, fp) in group.fps[..n as usize].iter_mut().enumerate() {
                *fp = (i as u16 + 1) * 0x0101;
            }
            for i in 0..=29u16 {
                for needle in [i * 0x0101, i << 8, 0xffff] {
                    assert_eq!(
                        group.contains::<0xffff>(needle),
                        group.contains_scalar::<0xffff>(needle)
                    );
                    assert_eq!(
                        group.contains::<0xff00>(needle),
                        group.contains_scalar::<0xff00>(needle)
                    );
                }
            }
            for slot in 0..n as usize {
                let old = group.fps[slot];
                group.fps[slot] = 0;
                assert!(group.contains::<0xffff>(0));
                assert!(group.contains::<0xff00>(0x00ff));
                group.fps[slot] = old;
            }
        }
    }

    fn create_test_memtable(
        id: TableId,
        num_partitions: u64,
        entries: Vec<((Bytes, u64), Value)>,
    ) -> Memtable {
        let mut data = BTreeMap::new();
        for ((key, ordinal), value) in entries {
            let partition = utils::partition(&key, num_partitions);
            let key_hash = utils::hash(&key);
            data.insert((partition, key_hash, key, ordinal), value);
        }
        Memtable {
            id,
            num_partitions,
            data,
        }
    }

    #[test]
    fn short_scans_filter_on_both_bytes_including_the_last_ordinal() {
        let hash = utils::hash(b"sparse");
        let mut group = Group {
            num_entries: 1,
            l2_offset: 0,
            frame_bytes: [0; 3],
            fps: [0; 28],
        };
        group.fps[0] = utils::fingerprint(hash, u64::MAX);
        assert!(group.may_contain_range(hash, u64::MAX, u64::MAX));
        assert!(group.may_contain_range(hash, u64::MAX - 15, u64::MAX));
        assert!(group.may_contain_range(hash, 0, u64::MAX));
        // Same key tag, but no matching ordinal in a short range.
        assert!(!group.may_contain_range(hash, 0, 15));
        // Wide scans use only the key tag, even for sparse ranges.
        assert!(group.may_contain_range(hash, 0, 16));
    }

    #[tokio::test]
    async fn fingerprint_collisions_still_require_an_exact_key() {
        // Both keys have v2 fingerprint 0x5822 at ordinal zero. With one
        // partition the stored key precedes the missing key in the same group.
        let stored = Bytes::from("key126");
        let absent = Bytes::from("key343");
        assert!(utils::hash(&stored) < utils::hash(&absent));
        for key in [&stored, &absent] {
            assert_eq!(utils::fingerprint(utils::hash(key), 0), 0x5822);
        }

        let dir = TempDir::new().unwrap();
        let id = TableId::new();
        let memtable = create_test_memtable(id, 1, vec![((stored, 0), Value::Tombstone)]);
        DiskTable::build(dir.path().to_owned(), id, &memtable)
            .await
            .unwrap();
        let table = DiskTable::open(id, dir.path().to_owned()).await.unwrap();
        #[cfg(feature = "bench-metrics")]
        crate::metrics::take();
        assert!(table.get(&absent, 0).await.unwrap().is_none());
        assert!(table.scan(&absent, 0, 7, None).await.unwrap().is_empty());
        #[cfg(feature = "bench-metrics")]
        {
            assert_eq!(crate::metrics::take().reads, 2);
            let unrelated = Bytes::from("key0");
            assert!(
                table
                    .scan(&unrelated, 0, u64::MAX, None)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let counts = crate::metrics::take();
            assert_eq!((counts.groups, counts.reads), (1, 0));
        }
    }

    #[tokio::test]
    async fn test_basic_build_and_open() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 1),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key2"), 2),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: None,
                    },
                ),
            ],
        );

        // Build
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        // Open
        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        assert_eq!(disk_table.id(), id);
        assert_eq!(disk_table.num_partitions, num_partitions);
    }

    #[tokio::test]
    async fn test_get_existing_entry() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 10).await.unwrap();
        assert!(result.is_some());
        match result.unwrap() {
            Value::Data { bytes, .. } => assert_eq!(bytes, Bytes::from("value1")),
            _ => panic!("Expected Data variant"),
        }
    }

    #[tokio::test]
    async fn test_get_nonexistent_key() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table
            .get(&Bytes::from("nonexistent"), 10)
            .await
            .unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_nonexistent_ordinal() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 99).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_tombstone() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![((Bytes::from("key1"), 10), Value::Tombstone)],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 10).await.unwrap();
        assert!(result.is_some());
        match result.unwrap() {
            Value::Tombstone => {}
            _ => panic!("Expected Tombstone variant"),
        }
    }

    #[tokio::test]
    async fn test_scan_single_entry() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 10, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 10);
    }

    #[tokio::test]
    async fn test_scan_multiple_entries_same_key() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 10),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 20),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 30),
                    Value::Data {
                        bytes: Bytes::from("value3"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 30, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, 10);
        assert_eq!(results[1].0, 20);
        assert_eq!(results[2].0, 30);
    }

    #[tokio::test]
    async fn test_scan_partial_range() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 10),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 20),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 30),
                    Value::Data {
                        bytes: Bytes::from("value3"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Scan middle range
        let results = disk_table
            .scan(&Bytes::from("key1"), 15, 25, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 20);
    }

    #[tokio::test]
    async fn test_scan_with_limit() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 10),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 20),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 30),
                    Value::Data {
                        bytes: Bytes::from("value3"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 30, Some(2))
            .await
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, 10);
        assert_eq!(results[1].0, 20);
        // do one more scan starting from 21 with limit 2
        let results = disk_table
            .scan(&Bytes::from("key1"), 21, 30, Some(2))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 30);
    }

    #[tokio::test]
    async fn test_scan_empty_range() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 50, 60, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 0);
    }

    #[tokio::test]
    async fn test_scan_different_keys() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 10),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key2"), 20),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 10, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);

        let results = disk_table
            .scan(&Bytes::from("key2"), 20, 20, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_multiple_partitions() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 2;
        let num_keys = 3;

        // Create entries that will hash to different partitions
        let mut entries = Vec::new();
        for i in 0..num_keys {
            let key = Bytes::from(format!("key{}", i));
            entries.push((
                (key.clone(), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify we can get entries from different partitions
        for i in 0..num_keys {
            let key = Bytes::from(format!("key{}", i));
            let result = disk_table.get(&key, i as u64).await.unwrap();
            assert!(result.is_some());
        }
    }

    #[tokio::test]
    async fn test_empty_partitions() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Only add entries to partition 0
        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Should still work even with empty partitions
        let result = disk_table.get(&Bytes::from("key1"), 10).await.unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn test_large_group() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create 28 entries (max group size) for same key
        let mut entries = Vec::new();
        for i in 0..28 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 27, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 28);
    }

    #[tokio::test]
    async fn test_multiple_groups() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 2;

        // Create 100 entries (will span multiple groups)
        let mut entries = Vec::new();
        for i in 0..100 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 100, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 100);
    }

    #[tokio::test]
    async fn test_scan_with_tombstones() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 10),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                ((Bytes::from("key1"), 20), Value::Tombstone),
                (
                    (Bytes::from("key1"), 30),
                    Value::Data {
                        bytes: Bytes::from("value3"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 30, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 3);
        // Check that tombstone is included
        let tombstone_count = results
            .iter()
            .filter(|(_, v)| matches!(v, Value::Tombstone))
            .count();
        assert_eq!(tombstone_count, 1);
    }

    #[tokio::test]
    async fn test_expiry_storage() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let future_expiry = NonZeroU32::new(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as u32
                + 3600, // 1 hour from now
        );

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 10),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: future_expiry,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 10).await.unwrap();
        assert!(result.is_some());
        match result.unwrap() {
            Value::Data { expiry, .. } => assert_eq!(expiry, future_expiry),
            _ => panic!("Expected Data variant with expiry"),
        }
    }

    #[tokio::test]
    async fn test_scan_boundary_conditions() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 10),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 20),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Exact boundaries
        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 20, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 2);

        // o_min == o_max, single entry
        let results = disk_table
            .scan(&Bytes::from("key1"), 10, 10, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);

        // Range that includes both
        let results = disk_table
            .scan(&Bytes::from("key1"), 5, 25, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn test_large_table_many_entries() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 16;

        // Create a large table with 1000 entries
        let mut entries = Vec::new();
        for i in 0..1000 {
            entries.push((
                (Bytes::from(format!("key{}", i)), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Test random lookups
        for i in (0..1000).step_by(17) {
            let result = disk_table
                .get(&Bytes::from(format!("key{}", i)), i as u64)
                .await
                .unwrap();
            assert!(result.is_some());
            if let Some(Value::Data { bytes, .. }) = result {
                assert_eq!(bytes, Bytes::from(format!("value{}", i)));
            } else {
                panic!("Expected Data value");
            }
        }

        // Test large scan
        let results = disk_table
            .scan(&Bytes::from("key500"), 500, 600, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_exactly_28_entries_per_group() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create exactly 28 entries (one full group)
        let mut entries = Vec::new();
        for i in 0..28 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify all entries
        for i in 0..28 {
            let result = disk_table
                .get(&Bytes::from("key1"), i as u64)
                .await
                .unwrap();
            assert!(result.is_some());
        }

        // Scan all
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 27, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 28);
    }

    #[tokio::test]
    async fn test_29_entries_spans_two_groups() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create 29 entries (spans two groups: 28 + 1)
        let mut entries = Vec::new();
        for i in 0..29 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify all entries
        for i in 0..29 {
            let result = disk_table
                .get(&Bytes::from("key1"), i as u64)
                .await
                .unwrap();
            assert!(result.is_some());
        }

        // Scan all
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 28, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 29);
    }

    #[tokio::test]
    async fn test_56_entries_exactly_two_groups() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create exactly 56 entries (two full groups)
        let mut entries = Vec::new();
        for i in 0..56 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Scan all
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 55, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 56);

        // Test boundary between groups
        let results = disk_table
            .scan(&Bytes::from("key1"), 27, 28, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn test_very_large_ordinals() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), u64::MAX),
                    Value::Data {
                        bytes: Bytes::from("value_max"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), u64::MAX - 1),
                    Value::Data {
                        bytes: Bytes::from("value_max_minus_one"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 1u64 << 63),
                    Value::Data {
                        bytes: Bytes::from("value_large"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table
            .get(&Bytes::from("key1"), u64::MAX)
            .await
            .unwrap();
        assert!(result.is_some());

        let result = disk_table
            .get(&Bytes::from("key1"), u64::MAX - 1)
            .await
            .unwrap();
        assert!(result.is_some());

        let result = disk_table
            .get(&Bytes::from("key1"), 1u64 << 63)
            .await
            .unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn test_very_large_keys_and_values() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let large_key = Bytes::from(vec![b'x'; 10000]);
        let large_value = Bytes::from(vec![b'y'; 50000]);

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (large_key.clone(), 1),
                Value::Data {
                    bytes: large_value.clone(),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&large_key, 1).await.unwrap();
        assert!(result.is_some());
        if let Some(Value::Data { bytes, .. }) = result {
            assert_eq!(bytes, large_value);
        }
    }

    #[tokio::test]
    async fn test_all_partitions_populated() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 8;

        // Create entries that will hash to different partitions
        let mut entries = Vec::new();
        for i in 0..100 {
            // Use different keys to ensure different partitions
            let key = Bytes::from(format!("key{}", i));
            entries.push((
                (key.clone(), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify we can read from all partitions
        for i in 0..100 {
            let key = Bytes::from(format!("key{}", i));
            let result = disk_table.get(&key, i as u64).await.unwrap();
            assert!(result.is_some(), "Failed to get entry {} from partition", i);
        }
    }

    #[tokio::test]
    async fn test_scan_with_various_limits() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let mut entries = Vec::new();
        for i in 0..100 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Test limit = 1
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 99, Some(1))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);

        // Test limit = 10
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 99, Some(10))
            .await
            .unwrap();
        assert_eq!(results.len(), 10);

        // Test limit = 50
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 99, Some(50))
            .await
            .unwrap();
        assert_eq!(results.len(), 50);

        // Test limit larger than available
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 99, Some(200))
            .await
            .unwrap();
        assert_eq!(results.len(), 100);

        // Test limit = 0 (should return empty)
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 99, Some(0))
            .await
            .unwrap();
        assert_eq!(results.len(), 0);
    }

    #[tokio::test]
    async fn test_expiry_edge_cases() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as u32;

        // Entry that just expired (1 second ago)
        let expired_secs = now - 1;
        // Entry that expires in 1 second
        let expires_soon = now + 1;
        // Entry that expires far in the future
        let expires_far = now + 1000;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("expired"), 1),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: NonZeroU32::new(expired_secs),
                    },
                ),
                (
                    (Bytes::from("expires_soon"), 1),
                    Value::Data {
                        bytes: Bytes::from("value2"),
                        expiry: NonZeroU32::new(expires_soon),
                    },
                ),
                (
                    (Bytes::from("expires_far"), 1),
                    Value::Data {
                        bytes: Bytes::from("value3"),
                        expiry: NonZeroU32::new(expires_far),
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Expired entry should still be readable (expiry check is in DB layer)
        let result = disk_table.get(&Bytes::from("expired"), 1).await.unwrap();
        assert!(result.is_some());
        if let Some(Value::Data { expiry, .. }) = result {
            assert_eq!(expiry, NonZeroU32::new(expired_secs));
        }

        // Non-expired entries should be readable
        let result = disk_table
            .get(&Bytes::from("expires_soon"), 1)
            .await
            .unwrap();
        assert!(result.is_some());

        let result = disk_table
            .get(&Bytes::from("expires_far"), 1)
            .await
            .unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn test_mixed_tombstones_and_data() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 1),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
                ((Bytes::from("key1"), 2), Value::Tombstone),
                (
                    (Bytes::from("key1"), 3),
                    Value::Data {
                        bytes: Bytes::from("value3"),
                        expiry: None,
                    },
                ),
                ((Bytes::from("key1"), 4), Value::Tombstone),
                ((Bytes::from("key1"), 5), Value::Tombstone),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify tombstones are stored
        let result = disk_table.get(&Bytes::from("key1"), 2).await.unwrap();
        assert!(matches!(result, Some(Value::Tombstone)));

        // Scan should return all entries including tombstones
        let results = disk_table
            .scan(&Bytes::from("key1"), 1, 5, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 5);
        assert!(matches!(results[1].1, Value::Tombstone));
        assert!(matches!(results[3].1, Value::Tombstone));
        assert!(matches!(results[4].1, Value::Tombstone));
    }

    #[tokio::test]
    async fn test_sparse_ordinals() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create entries with large gaps between ordinals
        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 0),
                    Value::Data {
                        bytes: Bytes::from("value0"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 1000),
                    Value::Data {
                        bytes: Bytes::from("value1000"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 1000000),
                    Value::Data {
                        bytes: Bytes::from("value1000000"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 1000000000),
                    Value::Data {
                        bytes: Bytes::from("value1000000000"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify all entries
        let result = disk_table.get(&Bytes::from("key1"), 0).await.unwrap();
        assert!(result.is_some());

        let result = disk_table.get(&Bytes::from("key1"), 1000).await.unwrap();
        assert!(result.is_some());

        let result = disk_table.get(&Bytes::from("key1"), 1000000).await.unwrap();
        assert!(result.is_some());

        let result = disk_table
            .get(&Bytes::from("key1"), 1000000000)
            .await
            .unwrap();
        assert!(result.is_some());

        // Scan across sparse range
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 1000000000, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 4);
    }

    #[tokio::test]
    async fn test_dense_ordinals() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create entries with consecutive ordinals
        let mut entries = Vec::new();
        for i in 0..200 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Scan all
        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 199, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 200);

        // Scan middle range
        let results = disk_table
            .scan(&Bytes::from("key1"), 50, 150, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 101);
    }

    #[tokio::test]
    async fn test_overlapping_scan_ranges() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let mut entries = Vec::new();
        for i in 0..50 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Overlapping ranges
        let results1 = disk_table
            .scan(&Bytes::from("key1"), 10, 30, None)
            .await
            .unwrap();
        let results2 = disk_table
            .scan(&Bytes::from("key1"), 20, 40, None)
            .await
            .unwrap();

        assert_eq!(results1.len(), 21);
        assert_eq!(results2.len(), 21);

        // Verify overlap region
        let overlap = disk_table
            .scan(&Bytes::from("key1"), 20, 30, None)
            .await
            .unwrap();
        assert_eq!(overlap.len(), 11);
    }

    #[tokio::test]
    async fn test_single_entry_in_partition() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 16;

        // Create a single entry that will hash to a specific partition
        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 1),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 1).await.unwrap();
        assert!(result.is_some());

        let results = disk_table
            .scan(&Bytes::from("key1"), 1, 1, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_max_groups_per_partition() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        // Create enough entries to fill many groups in one partition
        // We'll use the same key to ensure they all go to the same partition
        let mut entries = Vec::new();
        for i in 0..(28 * 10) {
            // 10 full groups
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify entries from different groups
        let result = disk_table.get(&Bytes::from("key1"), 0).await.unwrap();
        assert!(result.is_some());

        let result = disk_table.get(&Bytes::from("key1"), 27).await.unwrap();
        assert!(result.is_some());

        let result = disk_table.get(&Bytes::from("key1"), 28).await.unwrap();
        assert!(result.is_some());

        let result = disk_table.get(&Bytes::from("key1"), 279).await.unwrap();
        assert!(result.is_some());

        // Scan across group boundaries
        let results = disk_table
            .scan(&Bytes::from("key1"), 25, 35, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 11);
    }

    #[tokio::test]
    async fn test_zero_length_key() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::new(), 1),
                Value::Data {
                    bytes: Bytes::from("value1"),
                    expiry: None,
                },
            )],
        );

        let result = DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable).await;
        // Should handle zero-length keys
        assert!(result.is_ok());

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::new(), 1).await.unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn test_zero_length_value() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![(
                (Bytes::from("key1"), 1),
                Value::Data {
                    bytes: Bytes::new(),
                    expiry: None,
                },
            )],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 1).await.unwrap();
        assert!(result.is_some());
        if let Some(Value::Data { bytes, .. }) = result {
            assert_eq!(bytes.len(), 0);
        }
    }

    #[tokio::test]
    async fn test_ordinal_zero() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let memtable = create_test_memtable(
            id,
            num_partitions,
            vec![
                (
                    (Bytes::from("key1"), 0),
                    Value::Data {
                        bytes: Bytes::from("value0"),
                        expiry: None,
                    },
                ),
                (
                    (Bytes::from("key1"), 1),
                    Value::Data {
                        bytes: Bytes::from("value1"),
                        expiry: None,
                    },
                ),
            ],
        );

        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        let result = disk_table.get(&Bytes::from("key1"), 0).await.unwrap();
        assert!(result.is_some());

        let results = disk_table
            .scan(&Bytes::from("key1"), 0, 1, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn test_scan_reverse_order() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 4;

        let mut entries = Vec::new();
        for i in 0..20 {
            entries.push((
                (Bytes::from("key1"), i as u64),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Scan should return results in ordinal order even if we scan backwards
        let results = disk_table
            .scan(&Bytes::from("key1"), 19, 0, None)
            .await
            .unwrap();
        // Should return empty because o_min > o_max
        assert_eq!(results.len(), 0);
    }

    #[tokio::test]
    async fn test_many_different_keys() {
        let temp_dir = TempDir::new().unwrap();
        let id = TableId::new();
        let num_partitions = 8;

        // Create 100 different keys, each with one entry
        let mut entries = Vec::new();
        for i in 0..100 {
            entries.push((
                (Bytes::from(format!("key{}", i)), 1),
                Value::Data {
                    bytes: Bytes::from(format!("value{}", i)),
                    expiry: None,
                },
            ));
        }

        let memtable = create_test_memtable(id, num_partitions, entries);
        DiskTable::build(temp_dir.path().to_path_buf(), id, &memtable)
            .await
            .unwrap();

        let disk_table = DiskTable::open(id, temp_dir.path().to_path_buf())
            .await
            .unwrap();

        // Verify random keys
        for i in (0..100).step_by(7) {
            let key = Bytes::from(format!("key{}", i));
            let result = disk_table.get(&key, 1).await.unwrap();
            assert!(result.is_some());
        }
    }
}
