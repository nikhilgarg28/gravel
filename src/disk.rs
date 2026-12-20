use crate::block_cache::Block;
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

// SAFETY: the caller enforces the open_mmap immutability contract.
unsafe fn random_map(file: &std::fs::File) -> std::io::Result<memmap2::Mmap> {
    // SAFETY: the mapped file stays immutable, including after unlink.
    let map = unsafe { memmap2::Mmap::map(file)? };
    #[cfg(unix)]
    map.advise(memmap2::Advice::Random)?;
    Ok(map)
}

pub struct DiskTable {
    incarnation: u64,
    pub(crate) last_use: std::sync::atomic::AtomicU64,
    pub(crate) file_bytes: u64,
    pub(crate) level: u8,
    pub(crate) row_bytes: u64,
    pub(crate) filter: Vec<u64>,
    key_count: u64,
    id: TableId,
    num_partitions: u64,
    l0_efs: Arc<[EF]>,
    l1_groups: Index,
    data_file: Arc<std::fs::File>,
    mapped: Option<Bytes>,
    version: u8,
    points: Option<Arc<points::Points>>,
    buckets: Option<buckets::Buckets>,
    data_len: u64,
}

pub(crate) enum Build<'a> {
    Flush,
    Full(&'a crate::links::Runs),
    Tier {
        inputs: Vec<Arc<DiskTable>>,
        bottom: bool,
    },
}

pub(crate) mod batch;
mod buckets;
mod columns;
mod compact;
mod crc;
mod points;
mod residency;
mod rows;
use residency::{Index, Scratch};
pub(crate) use rows::Probe;
mod merge;

pub(crate) fn timestamp(time: std::time::SystemTime) -> u64 {
    time.duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

impl DiskTable {
    pub(crate) fn partitions(&self) -> u64 {
        self.num_partitions
    }

    pub async fn open(id: TableId, dir: PathBuf) -> anyhow::Result<Self> {
        Self::open_with_index(
            id,
            dir,
            (crate::IndexResidency::Offsets { min_level: 0 }, None),
            false,
            false,
            false,
        )
        .await
    }

    pub(crate) fn stats(&self) -> crate::RunStats {
        crate::RunStats {
            id: self.id.as_u64(),
            level: self.level,
            file_bytes: self.file_bytes,
            row_bytes: (self.row_bytes != u64::MAX).then_some(self.row_bytes),
            group_bytes: self
                .buckets
                .as_ref()
                .map_or_else(|| self.l1_groups.heap_bytes(), |b| b.bytes()),
            point_bytes: self.points.as_ref().map_or(0, |p| p.bytes()),
            index_bytes: self.buckets.as_ref().map_or_else(
                || {
                    self.l1_groups.heap_bytes()
                        + size_of_val(&*self.l0_efs)
                        + self.l0_efs.iter().map(EF::heap_bytes).sum::<usize>()
                        + self.points.as_ref().map_or(0, |p| p.heap_bytes())
                },
                |b| b.bytes(),
            ),
            index: if self.buckets.is_some() {
                crate::ResidentIndex::Buckets
            } else {
                self.l1_groups.mode()
            },
        }
    }

    pub(crate) async fn recover(
        id: TableId,
        options: &crate::DBOptions,
        deepest_seen: Option<u8>,
    ) -> anyhow::Result<Self> {
        let dir = options.data_dir.clone();
        let policy = (options.index_residency, deepest_seen);
        let (links, mmap) = (options.link_runs, options.mmap);
        let table =
            crate::IoBackend::opening(move || Self::read_index(id, dir, policy, links, mmap))
                .await??;
        table.check_layout(options.point_only)
    }

    pub(crate) async fn open_for_db(
        id: TableId,
        options: &crate::DBOptions,
        bottom: bool,
    ) -> anyhow::Result<Self> {
        use crate::IndexResidency;
        let policy = match options.index_residency {
            IndexResidency::Bottommost if !bottom => IndexResidency::Full,
            policy => policy,
        };
        Self::open_with_index(
            id,
            options.data_dir.clone(),
            (policy, None),
            options.link_runs,
            options.mmap,
            options.point_only,
        )
        .await
    }

    /// Build a replacement for a changed role without touching the
    /// index held by readers of the previous snapshot. The band's Bloom
    /// words already belong to the run and need no replacement.
    pub(crate) async fn change_role(
        &self,
        bottom: bool,
        options: &crate::DBOptions,
    ) -> anyhow::Result<Option<Self>> {
        if self.buckets.is_some() {
            return Ok(None);
        }
        match (&self.l1_groups, bottom) {
            (Index::Full(_), true) if options.mmap && matches!(self.version, 5..=7) => {
                let table = Self::open_with_index(
                    self.id,
                    options.data_dir.clone(),
                    (crate::IndexResidency::Bottommost, None),
                    false,
                    true,
                    false,
                )
                .await?;
                table.last_use.store(
                    self.last_use.load(std::sync::atomic::Ordering::Relaxed),
                    std::sync::atomic::Ordering::Relaxed,
                );
                Ok(Some(table))
            }
            (Index::Full(_), true) => {
                let Some(l1_groups) = self.l1_groups.to_offsets(self.data_len) else {
                    return Ok(None);
                };
                Ok(Some(Self {
                    incarnation: self.incarnation,
                    last_use: self
                        .last_use
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .into(),
                    file_bytes: self.file_bytes,
                    level: self.level,
                    row_bytes: self.row_bytes,
                    filter: Vec::new(),
                    key_count: self.key_count,
                    id: self.id,
                    num_partitions: self.num_partitions,
                    l0_efs: self.l0_efs.clone(),
                    l1_groups,
                    data_file: self.data_file.clone(),
                    mapped: self.mapped.clone(),
                    version: self.version,
                    points: self.points.clone(),
                    buckets: None,
                    data_len: self.data_len,
                }))
            }
            (Index::Offsets(_) | Index::Mapped(_), false) => {
                // A previously skipped run can be overtaken by a deeper
                // promotion. Recover its fingerprints from the checked file.
                let table = Self::open_with_index(
                    self.id,
                    options.data_dir.clone(),
                    (crate::IndexResidency::Full, None),
                    false,
                    options.mmap,
                    false,
                )
                .await?;
                table.last_use.store(
                    self.last_use.load(std::sync::atomic::Ordering::Relaxed),
                    std::sync::atomic::Ordering::Relaxed,
                );
                Ok(Some(table))
            }
            _ => Ok(None),
        }
    }

    async fn open_with_index(
        id: TableId,
        dir: PathBuf,
        policy: (crate::IndexResidency, Option<u8>),
        link_runs: bool,
        mmap: bool,
        point_only: bool,
    ) -> anyhow::Result<Self> {
        let table =
            tokio::task::spawn_blocking(move || Self::read_index(id, dir, policy, link_runs, mmap))
                .await??;
        table.check_layout(point_only)
    }

    fn check_layout(self, point_only: bool) -> anyhow::Result<Self> {
        ensure!(
            self.buckets.is_some() == point_only,
            "unexpected run layout"
        );
        #[cfg(feature = "bench-metrics")]
        {
            crate::metrics::observe(self.id, |m| {
                m.groups += self.l0_efs.iter().map(EF::len).sum::<usize>();
            });
            crate::metrics::record(|m| {
                m.index_bytes += self.stats().index_bytes;
            });
        }
        Ok(self)
    }

    fn read_index(
        id: TableId,
        dir: PathBuf,
        policy: (crate::IndexResidency, Option<u8>),
        link_runs: bool,
        mmap: bool,
    ) -> anyhow::Result<Self> {
        let index_file = std::fs::File::open(dir.join(format!("{}.index.grvl", id.as_u64())))?;
        let index_len = index_file.metadata()?.len();
        let mut tail = [0; 64 + 12];
        ensure!(index_len >= tail.len() as u64, "short index file");
        let footer_start = index_len - tail.len() as u64;
        read_at(&index_file, &mut tail, footer_start)?;
        // Validate before trusting any sizes. All subsequent reads are from
        // this same immutable file, including after an atomic replacement.
        let mut buffer = vec![0; 64 * 1024];
        let mut hasher = crc32fast::Hasher::new();
        let mut pos = 0;
        while pos < index_len - 4 {
            let len = (index_len - 4 - pos).min(buffer.len() as u64) as usize;
            read_at(&index_file, &mut buffer[..len], pos)?;
            hasher.update(&buffer[..len]);
            pos += len as u64;
        }
        ensure!(
            hasher.finalize().to_le_bytes() == tail[72..],
            "index checksum mismatch"
        );
        let data_len = u64::from_le_bytes(tail[64..72].try_into()?);
        let data_file = Arc::new(std::fs::File::open(
            dir.join(format!("{}.data.grvl", id.as_u64())),
        )?);
        let metadata = data_file.metadata()?;
        let last_use = std::sync::atomic::AtomicU64::new(
            metadata.modified().map(timestamp).unwrap_or_default(),
        );
        ensure!(metadata.len() == data_len, "data file length mismatch");
        let footer = Footer::read_sync(&mut Cursor::new(&tail[..64]))?;

        // Read partition positions array
        ensure!(
            matches!(footer.version, 2..=7) && footer.num_partitions > 0,
            "unsupported index format"
        );
        let pos_offset = footer.partition_pos_offset as usize;
        ensure!(
            pos_offset as u64 + 4 + 12 * u64::from(footer.num_partitions) == footer_start,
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
        // Optional metadata in the checksummed v2 footer. Legacy runs
        // have no decoded length and cannot safely enter a bounded job.
        let (level, row_bytes) = if &footer._padding[8..12] == b"LVL1" {
            (
                footer._padding[12],
                u64::from_le_bytes(footer._padding[13..21].try_into()?),
            )
        } else {
            (0, u64::MAX)
        };
        // Still check all bytes and honor the on-disk length when
        // linking is disabled, but skip allocating an unused copy.
        let load_len = if link_runs { filter_len } else { 0 };
        let mut filter = Vec::with_capacity(load_len / 8);
        let mut pos = pos_offset - load_len;
        while pos < pos_offset {
            let len = (pos_offset - pos).min(buffer.len());
            read_at(&index_file, &mut buffer[..len], pos as u64)?;
            filter.extend(
                buffer[..len]
                    .chunks_exact(8)
                    .map(|b| u64::from_le_bytes(b.try_into().unwrap())),
            );
            pos += len;
        }
        buffer.resize(4 + 12 * footer.num_partitions as usize, 0);
        read_at(&index_file, &mut buffer, pos_offset as u64)?;
        let mut partition_index_footer_reader = Cursor::new(&buffer[..]);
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
        let mapped = if mmap && data_len != 0 {
            // SAFETY: open_mmap requires exclusive control of the files.
            // Gravel only unlinks old runs. Bytes owns the read-only mapping.
            Some(Bytes::from_owner(unsafe { random_map(&data_file)? }))
        } else {
            None
        };
        if footer.version == 4 {
            ensure!(
                mmap && filter_len == 0 && &footer._padding[21..25] == b"KEY1",
                "expected mmap key-only run"
            );
            let key_count = u64::from_le_bytes(footer._padding[25..33].try_into()?);
            let buckets = buckets::Buckets::read(
                &index_file,
                &partition_index_footers,
                pos_offset,
                data_len,
                key_count,
            )?;
            return Ok(Self {
                incarnation: crate::block_cache::incarnation(),
                last_use,
                level,
                row_bytes,
                file_bytes: data_len + index_len,
                filter,
                key_count,
                id,
                num_partitions,
                l0_efs: Arc::default(),
                l1_groups: Index::Full(Vec::new()),
                mapped,
                version: footer.version,
                points: None,
                buckets: Some(buckets),
                data_file,
                data_len,
            });
        }
        let mut l0_efs = Vec::with_capacity(num_partitions as usize);
        // Only the current partition's encoded Elias–Fano directory is
        // needed in addition to the final heap representation.
        for part in &partition_index_footers {
            let ef_start = u64::from(part.offset) + u64::from(part.num_groups) * 64;
            ensure!(
                ef_start + u64::from(part.num_ef_bytes) <= (pos_offset - filter_len) as u64,
                "bad index range"
            );
            let ef = if part.num_ef_bytes > 0 {
                buffer.resize(part.num_ef_bytes as usize, 0);
                read_at(&index_file, &mut buffer, ef_start)?;
                EF::read_from_slice(&mut Cursor::new(&buffer))?
            } else {
                EF::build(&[])
            };
            ensure!(
                ef.len() == part.num_groups as usize,
                "inconsistent group index"
            );
            l0_efs.push(ef);
        }
        drop(buffer);
        let points = if mmap {
            points::Points::read(
                &index_file,
                &footer,
                &partition_index_footers,
                pos_offset - filter_len,
            )?
        } else {
            None
        };
        let (l1_groups, rows) = Index::read(
            Arc::new(index_file),
            &partition_index_footers,
            data_len,
            policy,
            level,
            footer.version,
            mmap,
        )?;
        let key_count = if &footer._padding[21..25] == b"KEY1" {
            let keys = u64::from_le_bytes(footer._padding[25..33].try_into()?);
            ensure!(keys <= rows, "invalid key count");
            keys
        } else if filter_len > 0 {
            // Older filters allocated at least ten bits per distinct hash.
            rows.min(filter_len as u64 * 8 / 10)
        } else {
            rows
        };
        Ok(Self {
            incarnation: crate::block_cache::incarnation(),
            last_use,
            level,
            row_bytes,
            file_bytes: data_len + index_len,
            filter,
            key_count,
            id,
            num_partitions,
            l0_efs: l0_efs.into(),
            l1_groups,
            mapped,
            buckets: None,
            version: footer.version,
            points,
            data_file,
            data_len,
        })
    }
    #[cfg(test)]
    pub(crate) async fn build(
        dir: PathBuf,
        id: TableId,
        memtable: &Memtable,
    ) -> anyhow::Result<()> {
        Self::build_from(dir, id, memtable, Build::Flush, Default::default(), false).await
    }

    pub(crate) async fn build_from(
        dir: PathBuf,
        id: TableId,
        memtable: &Memtable,
        build: Build<'_>,
        blocks: crate::BlockOptions,
        point_only: bool,
    ) -> anyhow::Result<()> {
        let (level, inputs, bottom) = match build {
            Build::Flush => (0, vec![], false),
            Build::Full(runs) => (
                runs.tables()
                    .map(|t| t.level)
                    .max()
                    .unwrap_or(0)
                    .saturating_add(1),
                runs.tables().cloned().collect(),
                true,
            ),
            Build::Tier { inputs, bottom } => (
                inputs[0].level.checked_add(1).context("tier overflow")?,
                inputs,
                bottom,
            ),
        };
        let inputs = inputs
            .into_iter()
            .map(merge::Source::new)
            .collect::<std::io::Result<Vec<_>>>()?;
        let mut row_bytes = 0u64;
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
        // A raw 28-row block of 256-byte values and 32-byte keys exceeds
        // Tokio's 8 KiB default. Buffer several groups per helper handoff.
        let mut data_writer = BufWriter::with_capacity(256 << 10, data_file);

        // Open index file for L1/L0 writes
        let index_file = tokio::fs::File::create(&temp_index_path).await?;
        let mut index_writer = BufWriter::with_capacity(
            64 << 10,
            CheckedIndex {
                file: index_file,
                crc: crc32fast::Hasher::new(),
            },
        );

        let num_partitions = memtable.num_partitions;
        let mut partition_footers = Vec::with_capacity(num_partitions as usize);
        let mut data_offset = 0u32;
        let mut index_offset = 0u32;
        let (filter, key_count) = if point_only {
            let mut keys = 0;
            for partition in 0..num_partitions {
                let part = buckets::write_partition(
                    &mut data_writer,
                    &mut index_writer,
                    &mut data_offset,
                    &mut index_offset,
                    partition,
                    memtable,
                    &inputs,
                    bottom,
                )
                .await?;
                row_bytes += part.row_bytes;
                keys += part.keys;
                partition_footers.push(part.footer);
            }
            (Vec::new(), keys)
        } else {
            let (d, i, filter) = write_groups(
                &mut data_writer,
                &mut index_writer,
                &mut partition_footers,
                &mut row_bytes,
                memtable,
                &inputs,
                bottom,
                blocks,
            )
            .await?;
            data_offset = d;
            index_offset = i;
            filter.finish()
        };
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
            level,
            row_bytes,
            key_count,
            blocks,
            point_only,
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
        let crc = index_writer.get_ref().crc.clone().finalize();
        index_writer.write_u32_le(crc).await?;
        index_writer.flush().await?;
        index_writer.get_ref().file.sync_all().await?;
        drop(data_writer);
        drop(index_writer);

        // Rename both temp files to final paths
        tokio::fs::rename(&temp_data_path, &final_data_path).await?;
        tokio::fs::rename(&temp_index_path, &final_index_path).await?;

        Ok(())
    }
}

async fn write_groups(
    data_writer: &mut BufWriter<File>,
    index_writer: &mut BufWriter<CheckedIndex>,
    partition_footers: &mut Vec<PartitionIndexFooter>,
    row_bytes: &mut u64,
    memtable: &Memtable,
    inputs: &[merge::Source],
    bottom: bool,
    blocks: crate::BlockOptions,
) -> anyhow::Result<(u32, u32, crate::links::FilterBuilder)> {
    let num_partitions = memtable.num_partitions;
    let mut data_offset = 0u32;
    let mut index_offset = 0u32;
    let active_keys = memtable.key_count();
    let bound = inputs.iter().map(|t| t.table.key_count).sum::<u64>() + active_keys;
    let mut filter = crate::links::FilterBuilder::new(bound)?;
    let mut sigs = Vec::new();
    let mut entries = Vec::with_capacity(28);
    let mut encoder = Encoder::new(blocks)?;

    for partition in 0..num_partitions {
        let offset = index_offset;
        sigs.clear();
        let mut rows = merge::Rows::start(partition, memtable, inputs, bottom).await?;
        let mut pending = None;
        loop {
            entries.clear();
            let mut fps = [0u16; 28];
            let mut bytes = 0u64;
            while entries.len() < 28 {
                let ((h, k, o), v) = if let Some(row) = pending.take() {
                    row
                } else {
                    let Some(row) = rows.next().await? else { break };
                    row
                };
                let len = if blocks.compression.version() >= 5 {
                    rows::size(&k, &v) as u64
                } else {
                    14 + k.len() as u64 + v.size()
                };
                if !entries.is_empty() && bytes + len > blocks.target_bytes as u64 {
                    pending = Some(((h, k, o), v));
                    break;
                }
                bytes += len;
                filter.insert(h);
                if entries.is_empty() {
                    sigs.push(combine(h, o));
                }
                fps[entries.len()] = utils::fingerprint(h, o);
                *row_bytes += len;
                entries.push((k, h, o, v));
            }
            if entries.is_empty() {
                break;
            }
            let l2_offset = data_offset;
            let (size, layout) = encoder.write(data_writer, &entries, data_offset).await?;
            data_offset = data_offset
                .checked_add(size.try_into()?)
                .context("table exceeds 32-bit offsets")?;
            let group = Group {
                header: GroupHeader {
                    l2_offset,
                    count_and_layout: entries.len() as u8,
                    frame_bytes: layout,
                },
                fps,
            };
            group.write(index_writer).await?;
        }
        let mut num_ef_bytes = 0;
        if !sigs.is_empty() {
            let bytes = sigs.len() * size_of::<Group>();
            num_ef_bytes = u32::try_from(EF::build(&sigs).write(index_writer).await?)?;
            index_offset = index_offset
                .checked_add(bytes.try_into()?)
                .and_then(|n| n.checked_add(num_ef_bytes))
                .context("index too large")?;
        }
        if let Some(builder) = &mut encoder.points {
            let bytes = builder.finish()?;
            index_offset = index_offset
                .checked_add(bytes.len().try_into()?)
                .context("index too large")?;
            index_writer.write_all(&bytes).await?;
        }
        partition_footers.push(PartitionIndexFooter {
            offset,
            num_groups: sigs.len().try_into()?,
            num_ef_bytes,
        });
    }
    drop(sigs);
    Ok((data_offset, index_offset, filter))
}

/// Hash the exact prefix accepted by each buffered write. Finalize after
/// flushing the size trailer and before appending the checksum itself.
struct CheckedIndex {
    file: File,
    crc: crc32fast::Hasher,
}

impl tokio::io::AsyncWrite for CheckedIndex {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let n = std::task::ready!(std::pin::Pin::new(&mut self.file).poll_write(cx, buf))?;
        self.crc.update(&buf[..n]);
        std::task::Poll::Ready(Ok(n))
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.file).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.file).poll_shutdown(cx)
    }
}

// v2 payloads are Zstandard frames. v3 prefixes each payload with a
// checksummed codec byte, retaining the length + CRC outer envelope.
const RAW: u8 = 0;
const ZSTD: u8 = 1;

struct Encoder {
    points: Option<points::Builder>,
    mode: crate::Compression,
    codec: zstd::bulk::Compressor<'static>,
    plain: Vec<u8>,
    compressed: Vec<u8>,
}
impl Encoder {
    fn new(blocks: crate::BlockOptions) -> anyhow::Result<Self> {
        Ok(Self {
            mode: blocks.compression,
            points: blocks.point_index.then(points::Builder::default),
            codec: zstd::bulk::Compressor::new(blocks.zstd_level)?,
            plain: Vec::new(),
            compressed: Vec::new(),
        })
    }

    async fn write(
        &mut self,
        file: &mut BufWriter<File>,
        entries: &[(Bytes, u64, u64, Value)],
        offset: u32,
    ) -> anyhow::Result<(u64, [u8; 3])> {
        let buffer = &mut self.plain;
        buffer.clear();

        use crate::Compression;
        if matches!(self.mode, Compression::Columns | Compression::Hybrid) {
            columns::write(buffer, entries, offset, self.mode == Compression::Hybrid)?;
            let size = write_frame(file, &[], buffer).await?;
            if buffer.capacity() > REUSE_LIMIT {
                *buffer = Vec::new();
            }
            return Ok((size, [0; 3]));
        }
        if self.mode == Compression::RawRows
            && let Some(layout) = compact::encode(buffer, entries, offset)?
        {
            let size = write_frame(file, compact::prefix(layout), buffer).await?;
            return Ok((size, layout));
        }
        let direct = matches!(self.mode.version(), 5 | 7);
        let uniform = direct && rows::directory(buffer, entries)?;
        for (lane, (key, hash, ordinal, value)) in entries.iter().enumerate() {
            let start = buffer.len();
            if direct {
                buffer.extend_from_slice(&[0; 4]);
            }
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
            if direct {
                let crc = rows::checksum(&buffer[start + 4..], offset, lane);
                buffer[start..start + 4].copy_from_slice(&crc);
            }
            if let Some(points) = &mut self.points {
                // Absolute position past the outer length, CRC and raw codec.
                points.push(
                    *hash,
                    *ordinal,
                    u64::from(offset) + 9 + start as u64,
                    &buffer[start..],
                )?;
            }
        }

        let compressed = &mut self.compressed;
        compressed.clear();
        if !direct && self.mode != Compression::Raw {
            compressed.try_reserve_exact(zstd::zstd_safe::compress_bound(buffer.len()))?;
            self.codec.compress_to_buffer(buffer, compressed)?;
        }
        let raw = direct
            || self.mode == Compression::Raw
            || (self.mode == Compression::Adaptive
                && compressed.len() > buffer.len() - buffer.len().div_ceil(8));
        let (codec, payload) = if raw {
            (RAW, &buffer[..])
        } else {
            (ZSTD, &compressed[..])
        };
        let prefix = [codec];
        let tag = if direct || self.mode == Compression::Zstd {
            &[][..]
        } else {
            &prefix[..]
        };
        let size = write_frame(file, tag, payload).await?;
        if buffer.capacity() > REUSE_LIMIT {
            *buffer = Vec::new();
            *compressed = Vec::new();
        }
        Ok((size, [uniform as u8, 0, 0]))
    }
}

async fn write_frame(
    file: &mut BufWriter<File>,
    tag: &[u8],
    payload: &[u8],
) -> anyhow::Result<u64> {
    let len = u32::try_from(tag.len() + payload.len())?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(tag);
    crc.update(payload);
    file.write_u32_le(len).await?;
    file.write_u32_le(crc.finalize()).await?;
    if !tag.is_empty() {
        file.write_all(tag).await?;
    }
    file.write_all(payload).await?;
    let size = 8 + u64::from(len);
    Ok(size)
}

// compile time assert that the struct is exactly 64 bytes
const _: () = assert!(std::mem::size_of::<Group>() == 64, "Group must be 64 bytes",);
#[derive(Debug, Clone)]
// Align each in-memory group to one cache line. The v2 wire layout
// is encoded explicitly by write/read_sync and remains unchanged.
#[repr(C, align(64))]
struct Group {
    header: GroupHeader,
    fps: [u16; 28],
}

// A staged probe only needs these eight bytes once it has the lane mask.
// No pointer to a temporary decoded mmap group escapes the lookup.
#[derive(Clone, Copy, Debug)]
#[repr(C)]
struct GroupHeader {
    l2_offset: u32,
    count_and_layout: u8,
    frame_bytes: [u8; 3],
}
impl std::ops::Deref for Group {
    type Target = GroupHeader;
    fn deref(&self) -> &GroupHeader {
        &self.header
    }
}
impl std::ops::DerefMut for Group {
    fn deref_mut(&mut self) -> &mut GroupHeader {
        &mut self.header
    }
}
impl Group {
    // The last vector overlaps the preceding four lanes. OR'ing the masks
    // keeps the result identical to a scalar comparison of the occupied slots.
    #[inline]
    fn contains<const MASK: u16>(&self, needle: u16) -> bool {
        self.matching_lanes::<MASK>(needle) != 0
    }

    // Two bits per occupied lane. Keep the low bit for iteration.
    #[inline]
    fn matching_lanes<const MASK: u16>(&self, needle: u16) -> u64 {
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
            matches & ((1u64 << (2 * self.count())) - 1) & 0x5555_5555_5555_5555
        }
        #[cfg(not(target_arch = "x86_64"))]
        self.fps[..self.count() as usize]
            .iter()
            .enumerate()
            .fold(0, |bits, (i, fp)| {
                bits | (u64::from(fp & MASK == needle & MASK) << (2 * i))
            })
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

    #[cfg(test)]
    fn contains_scalar<const MASK: u16>(&self, needle: u16) -> bool {
        self.fps[..usize::from(self.count())]
            .iter()
            .any(|&fp| (fp & MASK) == (needle & MASK))
    }

    /// Write takes a writer
    async fn write(&self, writer: &mut BufWriter<CheckedIndex>) -> anyhow::Result<u64> {
        writer.write_all(&self.frame_bytes).await?;
        writer
            .write_all(self.l2_offset.to_le_bytes().as_slice())
            .await?;
        writer.write_all(&self.count().to_le_bytes()).await?;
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
        ensure!(buf[7] <= 28, "invalid group count");
        Ok(Self {
            header: GroupHeader {
                frame_bytes: [0; 3],
                l2_offset: u32::from_le_bytes(buf[3..7].try_into().unwrap()),
                count_and_layout: buf[7],
            },
            fps,
        })
    }
}

async fn write_partition_footers(
    writer: &mut BufWriter<CheckedIndex>,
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
    writer: &mut BufWriter<CheckedIndex>,
    offset: u32,
    num_partitions: u64,
    filter_len: u32,
    level: u8,
    row_bytes: u64,
    key_count: u64,
    blocks: crate::BlockOptions,
    point_only: bool,
) -> anyhow::Result<u64> {
    let mut padding = [0; 57];
    padding[..4].copy_from_slice(b"BLM1");
    padding[4..8].copy_from_slice(&filter_len.to_le_bytes());
    padding[8..12].copy_from_slice(b"LVL1");
    padding[12] = level;
    padding[13..21].copy_from_slice(&row_bytes.to_le_bytes());
    padding[21..25].copy_from_slice(b"KEY1");
    padding[25..33].copy_from_slice(&key_count.to_le_bytes());
    if blocks.point_index {
        points::Points::mark(&mut padding);
    }
    let footer = Footer {
        version: if point_only {
            4
        } else {
            blocks.compression.version()
        },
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
    async fn write(&self, writer: &mut BufWriter<CheckedIndex>) -> anyhow::Result<u64> {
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
        let cache_key = (self.incarnation, group.l2_offset);
        let (capacity, hit) = crate::block_cache::lookup(cache_key, |block| {
            let select = |k: &[u8], o| (k == key.as_ref() && (min..=max).contains(&o)).then_some(o);
            if self.version == 7 {
                block.ordered(group, select)
            } else {
                parse_rows(
                    &block.data,
                    Some(&block.data),
                    None,
                    group.count() as usize,
                    select,
                )
            }
        });
        if let Some(rows) = hit {
            return rows;
        }
        self.load_group(group, key, min, max, capacity).await
    }

    async fn load_group(
        &self,
        group: &Group,
        key: &Bytes,
        min: u64,
        max: u64,
        capacity: usize,
    ) -> anyhow::Result<Vec<(u64, Value)>> {
        let cache_key = (self.incarnation, group.l2_offset);
        let key = key.clone();
        let select =
            move |k: &[u8], o| (k == key.as_ref() && (min..=max).contains(&o)).then_some(o);
        let (rows, block) = self
            .read_selected(group, self.mapped.as_ref(), capacity, select)
            .await?;
        if let Some(block) = block {
            crate::block_cache::insert(cache_key, block);
        }
        Ok(rows)
    }

    async fn read_selected<T: Send + 'static>(
        &self,
        group: &Group,
        mapping: Option<&Bytes>,
        capacity: usize,
        select: impl Fn(&[u8], u64) -> Option<T> + Send + 'static,
    ) -> anyhow::Result<(Vec<(T, Value)>, Option<Block>)> {
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.reads += 1);
        let frame = Frame::new(self, group, mapping);
        let count = group.count() as usize;
        if frame.mapped.is_some() || crate::IoBackend::current() == crate::IoBackend::Inline {
            return frame.read(|bytes| frame.decode(bytes, count, capacity, select));
        }
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        if frame.size != 0 && crate::IoBackend::current() == crate::IoBackend::IoUring {
            let bytes = frame.ring().await?;
            return frame.decode(&bytes, count, capacity, select);
        }
        tokio::task::spawn_blocking(move || {
            frame.read(|bytes| frame.decode(bytes, count, capacity, select))
        })
        .await?
    }
}

struct Frame {
    mapped: Option<Bytes>,
    version: u8,
    file: Arc<std::fs::File>,
    offset: u64,
    size: usize,
    data_len: u64,
}

impl Frame {
    fn new(table: &DiskTable, group: &Group, mapping: Option<&Bytes>) -> Self {
        let [a, b, c] = group.frame_bytes;
        Self {
            file: table.data_file.clone(),
            mapped: mapping.cloned(),
            version: table.version,
            offset: group.l2_offset.into(),
            size: if matches!(table.version, 5 | 7)
                && matches!(table.l1_groups, Index::Full(_) | Index::Mapped(_))
            {
                compact::frame_len(group)
            } else {
                u32::from_le_bytes([a, b, c, 0]) as usize
            },
            data_len: table.data_len,
        }
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    async fn ring(&self) -> anyhow::Result<Vec<u8>> {
        crate::io_backend::ring_read(&self.file, self.offset, self.size).await
    }

    fn read<T>(&self, decode_frame: impl FnOnce(&[u8]) -> anyhow::Result<T>) -> anyhow::Result<T> {
        let (file, offset, size, data_len) = (&self.file, self.offset, self.size, self.data_len);
        let size = if size == 0 {
            // Rare oversized frames cannot fit the inline length.
            let mut header = [0; 4];
            if let Some(map) = &self.mapped {
                header.copy_from_slice(
                    map.get(offset as usize..)
                        .and_then(|s| s.get(..4))
                        .context("short frame header")?,
                );
            } else {
                read_at(file, &mut header, offset)?;
            }
            let len = u32::from_le_bytes(header) as u64 + 8;
            ensure!(offset + len <= data_len, "invalid group length");
            usize::try_from(len)?
        } else {
            size
        };
        if let Some(map) = &self.mapped {
            let bytes = map
                .get(offset as usize..)
                .and_then(|s| s.get(..size))
                .context("short mapped frame")?;
            return decode_frame(bytes);
        }
        FRAME.with(|cell| {
            let mut frame = cell.borrow_mut();
            if size > REUSE_LIMIT {
                let mut large = vec![0; size];
                read_at(file, &mut large, offset)?;
                return decode_frame(&large);
            }
            if frame.len() < size {
                frame.resize(size, 0);
            }
            read_at(file, &mut frame[..size], offset)?;
            decode_frame(&frame[..size])
        })
    }
}

// Per-thread scratch is never borrowed across an await. Oversized buffers
// are transient, so one exceptional read cannot grow every helper forever.
const REUSE_LIMIT: usize = 1 << 20;
thread_local! {
    static FRAME: std::cell::RefCell<Vec<u8>>=const {std::cell::RefCell::new(Vec::new())};
    static DECODER:std::cell::RefCell<zstd::bulk::Decompressor<'static>>=std::cell::RefCell::default();
    static OUTPUT: std::cell::RefCell<Vec<u8>>=const {std::cell::RefCell::new(Vec::new())};
}

fn payload(frame: &[u8]) -> anyhow::Result<&[u8]> {
    let (header, compressed) = frame.split_at_checked(8).context("short group")?;
    ensure!(
        u32::from_le_bytes(header[..4].try_into()?) as usize == compressed.len(),
        "invalid group length"
    );
    ensure!(
        crc32fast::hash(compressed).to_le_bytes() == header[4..],
        "group checksum mismatch"
    );
    Ok(compressed)
}

fn unpack(compressed: &[u8], buffer: &mut Vec<u8>) -> anyhow::Result<()> {
    buffer.clear();
    match zstd::zstd_safe::get_frame_content_size(compressed) {
        Ok(Some(n)) if n <= REUSE_LIMIT as u64 => {
            buffer.try_reserve_exact(n as usize)?;
            let len = DECODER.with(|d| d.borrow_mut().decompress_to_buffer(compressed, buffer))?;
            ensure!(len as u64 == n, "decoded group length mismatch");
        }
        // Older v2 streaming frames may omit the uncompressed size. Do not
        // preallocate from an untrusted or arbitrarily large frame header.
        _ => *buffer = zstd::decode_all(compressed)?,
    }
    Ok(())
}

impl Frame {
    fn decode<T>(
        &self,
        frame: &[u8],
        count: usize,
        capacity: usize,
        select: impl Fn(&[u8], u64) -> Option<T>,
    ) -> anyhow::Result<(Vec<(T, Value)>, Option<Block>)> {
        let data = payload(frame)?;
        if self.version == 7 {
            // Non-mapped readers may opt into the worker cache. Keep the
            // checked payload intact so hits and scans share its slices.
            if self.mapped.is_none() && data.len() <= capacity {
                let data = Bytes::copy_from_slice(data);
                let rows = compact::decode(&data, Some(&data), count, self.offset as u32, select)?;
                return Ok((
                    rows,
                    Some(Block {
                        data,
                        starts: [0; 28],
                    }),
                ));
            }
            return Ok((
                compact::decode(
                    data,
                    self.mapped.as_ref(),
                    count,
                    self.offset as u32,
                    select,
                )?,
                None,
            ));
        }
        if self.version == 6 {
            return Ok((
                columns::decode(
                    data,
                    self.mapped.as_ref(),
                    count,
                    self.offset as u32,
                    select,
                )?,
                None,
            ));
        }
        if self.version == 5 {
            return Ok((
                rows::decode(data, self.mapped.as_ref(), count, select)?,
                None,
            ));
        }
        let compressed = if self.version == 3 {
            match data.split_first() {
                Some((&RAW, bytes)) => {
                    if let Some(map) = &self.mapped {
                        // Share the underlying run, even if decoded caching is off.
                        return Ok((parse_rows(bytes, Some(map), None, count, select)?, None));
                    }
                    if capacity != 0 && bytes.len() <= capacity {
                        let data = Bytes::copy_from_slice(bytes);
                        let mut starts = [0; 28];
                        let rows =
                            parse_rows(&data, Some(&data), Some(&mut starts), count, select)?;
                        return Ok((rows, Some(Block { data, starts })));
                    }
                    return Ok((parse_rows(bytes, None, None, count, select)?, None));
                }
                Some((&ZSTD, bytes)) => bytes,
                _ => anyhow::bail!("unsupported block codec"),
            }
        } else {
            data
        };
        OUTPUT.with(|cell| {
            let mut buffer = cell.borrow_mut();
            unpack(compressed, &mut buffer)?;
            if capacity != 0 && buffer.len() <= capacity.min(u32::MAX as usize) {
                // Transfer the allocation to Bytes. Shrink the backing allocation
                // to the charged payload length before retaining it.
                let data = Bytes::from(std::mem::take(&mut *buffer).into_boxed_slice());
                let mut starts = [0; 28];
                let rows = parse_rows(&data, Some(&data), Some(&mut starts), count, select)?;
                Ok((rows, Some(Block { data, starts })))
            } else if self.mapped.is_some() {
                // Return slices of the decoder output without a second value copy.
                let data = Bytes::from(std::mem::take(&mut *buffer));
                Ok((parse_rows(&data, Some(&data), None, count, select)?, None))
            } else {
                let rows = parse_rows(&buffer, None, None, count, select);
                if buffer.capacity() > REUSE_LIMIT {
                    *buffer = Vec::new();
                }
                Ok((rows?, None))
            }
        })
    }
}

// Validate every row before exposing any selected slices.
fn parse_rows<T>(
    mut data: &[u8],
    backing: Option<&Bytes>,
    mut starts: Option<&mut [u32; 28]>,
    count: usize,
    select: impl Fn(&[u8], u64) -> Option<T>,
) -> anyhow::Result<Vec<(T, Value)>> {
    let mut rows = Vec::new();
    let len = data.len();
    for i in 0..count {
        if let Some(offsets) = starts.as_mut() {
            offsets[i] = (len - data.len()).try_into()?;
        }
        if let Some(row) = parse_one(&mut data, backing, &select)? {
            rows.push(row);
        }
    }
    ensure!(data.is_empty(), "extra group data");
    Ok(rows)
}

fn parse_one<T>(
    data: &mut &[u8],
    backing: Option<&Bytes>,
    select: impl FnOnce(&[u8], u64) -> Option<T>,
) -> anyhow::Result<Option<(T, Value)>> {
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
    if let Some(selected) = select(row_key, ordinal) {
        let value = if fields[12] == 0 {
            Value::Tombstone
        } else {
            Value::Data {
                bytes: backing.map_or_else(
                    || Bytes::copy_from_slice(bytes),
                    |block| block.slice_ref(bytes),
                ),
                expiry: std::num::NonZeroU32::new(expiry),
            }
        };
        Ok(Some((selected, value)))
    } else {
        Ok(None)
    }
}

impl Block {
    fn ordered<T>(
        &self,
        group: &Group,
        select: impl Fn(&[u8], u64) -> Option<T>,
    ) -> anyhow::Result<Vec<(T, Value)>> {
        compact::decode(
            &self.data,
            Some(&self.data),
            group.count() as usize,
            group.l2_offset,
            select,
        )
    }

    fn point(&self, mut lanes: u64, key: &[u8], ordinal: u64) -> anyhow::Result<Option<Value>> {
        // Fingerprints can collide. Check every matching lane against the
        // complete key and ordinal using the same parser as the cache fill.
        while lanes != 0 {
            let i = lanes.trailing_zeros() as usize / 2;
            lanes &= lanes - 1;
            let mut row = &self.data[self.starts[i] as usize..];
            if let Some(((), value)) = parse_one(&mut row, Some(&self.data), |k, o| {
                (key == k && o == ordinal).then_some(())
            })? {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }
}

#[derive(Debug, Clone)]
#[repr(C, packed)]
struct PartitionIndexFooter {
    offset: u32,
    num_groups: u32,
    num_ef_bytes: u32,
}
impl PartitionIndexFooter {
    async fn write(&self, writer: &mut BufWriter<CheckedIndex>) -> anyhow::Result<u64> {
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
    pub(crate) fn point(
        &self,
        key: &Bytes,
        hash: u64,
        ordinal: u64,
    ) -> Option<GravelResult<Option<Value>>> {
        if let Some(buckets) = &self.buckets {
            if ordinal != 0 {
                return Some(Err(crate::GravelError::PointOnly));
            }
            return Some(
                buckets
                    .get(self.mapped.as_ref(), key, hash)
                    .map_err(Into::into),
            );
        }
        let index = self.points.as_ref()?;
        let map = self.mapped.as_ref()?;
        Some(index.get(map, key, hash, ordinal).map_err(Into::into))
    }

    /// Outer None requests ordinary lookup for another layout. Inner
    /// None rules out this run with no data access.
    pub(crate) fn row_probe(&self, hash: u64, ordinal: u64) -> Option<Option<Probe<'_>>> {
        if !matches!(self.version, 5..=7) {
            return None;
        }
        let map = self.mapped.as_ref()?;
        let p = utils::partition_from_hash(hash, self.num_partitions) as usize;
        let ef = &self.l0_efs[p];
        let group = match &self.l1_groups {
            Index::Full(parts) => rows::probe(
                map,
                ef,
                |i| Ok(std::borrow::Cow::Borrowed(&parts[p][i])),
                hash,
                ordinal,
                self.version == 6,
            ),
            Index::Mapped(index) => rows::probe(
                map,
                ef,
                |i| index.group(p, i, ef.len()).map(std::borrow::Cow::Owned),
                hash,
                ordinal,
                self.version == 6,
            ),
            _ => return None,
        };
        // A decode error must retry the ordinary checked path, never become a miss.
        group.ok()
    }

    // This entry is only reached after the cross-run Bloom check. The
    // single-run bypass above remains limited to the two hash layouts.
    pub(crate) fn filtered_point(
        &self,
        key: &Bytes,
        hash: u64,
        ordinal: u64,
    ) -> Option<GravelResult<Option<Value>>> {
        if let Some(probe) = self.row_probe(hash, ordinal) {
            return Some(match probe {
                Some(hit) => hit.read_one(key, ordinal).map_err(Into::into),
                None => Ok(None),
            });
        }
        self.point(key, hash, ordinal)
    }

    pub(crate) async fn lookup(
        &self,
        key: &Bytes,
        key_hash: u64,
        ordinal: u64,
    ) -> GravelResult<Option<Value>> {
        if let Some(found) = self.filtered_point(key, key_hash, ordinal) {
            return found;
        }
        // Compute partition and hash
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.runs += 1);
        let partition = utils::partition_from_hash(key_hash, self.num_partitions);

        // Compute signature
        let signature = combine(key_hash, ordinal);
        let fp = utils::fingerprint(key_hash, ordinal);

        // Get partition's EF and groups
        let ef = &self.l0_efs[partition as usize];
        let mut scratch = Scratch::default();

        // Find candidate groups using EF
        #[cfg(feature = "bench-metrics")]
        crate::metrics::observe(self.id, |m| {
            m.probes += 1;
            m.predecessors += u64::from(ef.upper_bound_exact(signature) > 0);
        });
        // Only the fully resident index benefits from trading extra
        // fingerprint probes for skipping Elias–Fano low-bit refinement.
        let width = if matches!(self.l1_groups, Index::Full(_)) {
            4
        } else {
            0
        };
        let (start, end) = ef.upper_bound_approx_range(signature, width);
        for i in start.saturating_sub(1)..end {
            let group = self
                .l1_groups
                .group(partition as usize, i, ef.len(), &mut scratch)
                .await?;
            #[cfg(feature = "bench-metrics")]
            crate::metrics::record(|m| m.groups += 1);
            let lanes = if matches!(self.l1_groups, Index::Offsets(_)) {
                ((1u64 << (2 * group.count())) - 1) & 0x5555_5555_5555_5555
            } else {
                group.matching_lanes::<0xffff>(fp)
            };
            if lanes == 0 {
                continue;
            }
            let (capacity, hit) =
                crate::block_cache::lookup((self.incarnation, group.l2_offset), |block| {
                    if self.version == 7 {
                        Ok(block
                            .ordered(&group, |k, o| {
                                (k == key.as_ref() && o == ordinal).then_some(())
                            })?
                            .pop()
                            .map(|(_, v)| v))
                    } else {
                        block.point(lanes, key, ordinal)
                    }
                });
            let value = if let Some(row) = hit {
                row?
            } else {
                #[cfg(feature = "bench-metrics")]
                crate::metrics::observe(self.id, |m| m.reads += 1);
                if let Some(reply) = batch::enqueue(self, &group, key, ordinal, capacity) {
                    reply.await.context("batch read cancelled")?
                } else {
                    self.load_group(&group, key, ordinal, ordinal, capacity)
                        .await?
                        .pop()
                        .map(|(_, v)| v)
                }
            };
            if value.is_some() {
                return Ok(value);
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
        if self.buckets.is_some() {
            return Err(crate::GravelError::PointOnly);
        }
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
        let mut scratch = Scratch::default();

        // Find candidate groups using EF
        let start = ef.upper_bound_exact(sig_min).saturating_sub(1);
        let end = ef.upper_bound_exact(sig_max);

        let mut results = Vec::new();

        // Check each candidate group
        for i in start..end {
            let group = self
                .l1_groups
                .group(partition as usize, i, ef.len(), &mut scratch)
                .await?;
            #[cfg(feature = "bench-metrics")]
            crate::metrics::record(|m| m.groups += 1);
            // The predecessor group often belongs to an unrelated key,
            // especially in older runs. Only a full key comparison proves a hit.
            if !matches!(self.l1_groups, Index::Offsets(_))
                && !group.may_contain_range(key_hash, o_min, o_max)
            {
                continue;
            }
            results.extend(self.read_group(&group, key, o_min, o_max).await?);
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
    use std::num::NonZeroU32;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tempfile::TempDir;

    #[test]
    fn fingerprint_filter_matches_scalar_for_every_length_and_lane() {
        assert_eq!(std::mem::align_of::<Group>(), 64);
        for n in 0..=28 {
            let mut group = Group {
                header: GroupHeader {
                    count_and_layout: n,
                    l2_offset: 0,
                    frame_bytes: [0; 3],
                },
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
                assert_eq!(group.matching_lanes::<0xffff>(0), 1u64 << (slot * 2));
                assert!(group.contains::<0xffff>(0));
                assert!(group.contains::<0xff00>(0x00ff));
                group.fps[slot] = old;
            }
        }
    }

    #[test]
    fn cached_lanes_check_colliding_keys_ordinals_and_tombstones() {
        let group = Group {
            header: GroupHeader {
                count_and_layout: 28,
                l2_offset: 0,
                frame_bytes: [0; 3],
            },
            fps: [17; 28],
        };
        let lanes = group.matching_lanes::<0xffff>(17);
        let mut data = Vec::new();
        for i in 0..28u64 {
            data.extend_from_slice(&1u16.to_le_bytes());
            data.push(if i == 0 { b'x' } else { b'y' });
            data.extend_from_slice(&i.to_le_bytes());
            data.extend_from_slice(&0u32.to_le_bytes());
            let live = i != 20;
            data.push(live as u8);
            data.extend_from_slice(&u32::from(live).to_le_bytes());
            if live {
                data.push(i as u8);
            }
        }
        let data = Bytes::from(data);
        let mut starts = [0; 28];
        parse_rows(&data, Some(&data), Some(&mut starts), 28, |_, _| None::<()>).unwrap();
        let block = Block { data, starts };
        assert!(block.point(lanes, b"y", 0).unwrap().is_none());
        assert!(block.point(lanes, b"x", 27).unwrap().is_none());
        for i in 1..28 {
            let value = block.point(lanes, b"y", i).unwrap().unwrap();
            if i == 20 {
                assert!(matches!(value, Value::Tombstone));
            } else {
                assert_eq!(value.into_data().unwrap().as_ref(), &[i as u8]);
            }
        }
    }

    fn create_test_memtable(
        id: TableId,
        num_partitions: u64,
        entries: Vec<((Bytes, u64), Value)>,
    ) -> Memtable {
        let mut table = Memtable::new(id, num_partitions);
        table.apply(
            entries
                .into_iter()
                .map(|((key, ordinal), value)| (key, ordinal, value)),
        );
        table
    }

    #[test]
    fn short_scans_filter_on_both_bytes_including_the_last_ordinal() {
        let hash = utils::hash(b"sparse");
        let mut group = Group {
            header: GroupHeader {
                count_and_layout: 1,
                l2_offset: 0,
                frame_bytes: [0; 3],
            },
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
        let table = DiskTable::open_with_index(
            id,
            dir.path().to_owned(),
            (crate::IndexResidency::Full, None),
            false,
            false,
            false,
        )
        .await
        .unwrap();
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

#[cfg(test)]
mod frame_tests {
    #[test]
    fn streaming_and_sized_frames_decode_with_the_same_scratch() {
        let mut scratch = Vec::new();
        for len in [8192, 127, 1 << 16, 1] {
            let raw = vec![42; len];
            for encoded in [
                zstd::encode_all(raw.as_slice(), 3).unwrap(),
                zstd::bulk::compress(&raw, 3).unwrap(),
            ] {
                let mut frame = (encoded.len() as u32).to_le_bytes().to_vec();
                frame.extend_from_slice(&crc32fast::hash(&encoded).to_le_bytes());
                frame.extend_from_slice(&encoded);
                super::unpack(super::payload(&frame).unwrap(), &mut scratch).unwrap();
                assert_eq!(scratch, raw);
                frame[4] ^= 1;
                assert!(super::payload(&frame).is_err());
            }
        }
    }
}
