//! Keep the Elias–Fano directory resident. The choice below concerns
//! fingerprint groups only. Derive page checksums and boundary offsets
//! from the validated index at open, so existing v2 files need no rewrite.
use super::*;
use crate::IndexResidency;
use std::borrow::Cow;

const PAGE_GROUPS: usize = 64;
const GROUP_BYTES: usize = 64;

pub(super) enum Index {
    Full(Vec<Vec<Group>>),
    Mapped(Mapped),
    Offsets(Vec<Offsets>),
    Paged {
        file: Arc<std::fs::File>,
        parts: Vec<Vec<Page>>,
    },
}

pub(super) struct Mapped {
    file: memmap2::Mmap,
    parts: Vec<Part>,
    version: u8,
}

struct Part {
    start: u32,
    // End of this partition’s last data frame (also across empty partitions).
    end: u64,
}

impl Mapped {
    #[inline]
    pub(super) fn group(&self, part: usize, i: usize, count: usize) -> anyhow::Result<Group> {
        let part = &self.parts[part];
        let pos = part.start as usize + i * GROUP_BYTES;
        let raw = self.file.get(pos..).context("missing mapped index group")?;
        let mut g = Group::read_sync(&mut Cursor::new(raw))?;
        let end = if i + 1 == count {
            part.end
        } else {
            let offset = raw
                .get(GROUP_BYTES + 3..GROUP_BYTES + 7)
                .context("missing mapped boundary")?;
            u32::from_le_bytes(offset.try_into()?) as u64
        };
        prepare(&mut g, raw, end, self.version)?;
        Ok(g)
    }
}

// The initial walk validates every descriptor against its data boundaries.
// Decode the same eight-byte address on demand for mapped fingerprints.
#[inline]
fn prepare(g: &mut Group, raw: &[u8], end: u64, version: u8) -> anyhow::Result<()> {
    ensure!(g.count() != 0, "invalid group size");
    g.frame_bytes = frame_size(g.l2_offset, end)?;
    match version {
        5 => rows::set_layout(g, raw[0], end)?,
        7 => compact::install(g, raw[..3].try_into()?, end)?,
        _ => {}
    }
    Ok(())
}

pub(super) struct Offsets {
    positions: Vec<u32>,
    end: u64,
    last_count: u8,
    // Empty for dense partitions. Variable-sized groups need one count
    // byte each in addition to their four-byte offsets.
    counts: Vec<u8>,
}

pub(super) struct Page {
    position: u32,
    crc: u32,
    end: u64,
}

/// Local to one iterator over one partition. Consecutive groups read
/// the page only once, even during a full compaction.
#[derive(Default)]
pub(super) struct Scratch {
    position: Option<u32>,
    data: Vec<u8>,
}

impl Index {
    /// Walk pages backwards so the next block boundary is known even at
    /// a partition edge. Decode directly into the requested representation.
    pub fn read(
        file: Arc<std::fs::File>,
        footers: &[PartitionIndexFooter],
        data_len: u64,
        (policy, deepest): (IndexResidency, Option<u8>),
        level: u8,
        version: u8,
        mmap: bool,
    ) -> anyhow::Result<(Self, u64)> {
        let bottom = policy == IndexResidency::Bottommost && deepest.is_none_or(|d| level > d);
        let mut index = match policy {
            IndexResidency::Bottommost if bottom && mmap && matches!(version, 5..=7) => {
                // SAFETY: open_mmap requires that published run files remain
                // immutable for the lifetime of all reader snapshots.
                let file = unsafe { memmap2::Mmap::map(&*file)? };
                Self::Mapped(Mapped {
                    file,
                    parts: Vec::with_capacity(footers.len()),
                    version,
                })
            }
            _ if bottom
                || matches!(policy,IndexResidency::Offsets{min_level} if level>=min_level) =>
            {
                Self::Offsets(Vec::with_capacity(footers.len()))
            }
            IndexResidency::Paged { min_level } if level >= min_level => Self::Paged {
                file: file.clone(),
                parts: Vec::with_capacity(footers.len()),
            },
            _ => Self::Full(Vec::with_capacity(footers.len())),
        };
        let mut end = data_len;
        let mut rows = 0;
        let mut buffer = [0; PAGE_GROUPS * GROUP_BYTES];
        for footer in footers.iter().rev() {
            let count = footer.num_groups as usize;
            let part_end = end;
            let mut groups = Vec::new();
            let mut pages = Vec::new();
            let mut offsets = Offsets {
                positions: Vec::new(),
                end,
                last_count: 0,
                counts: Vec::new(),
            };
            match &index {
                Self::Full(_) => groups.reserve_exact(count),
                Self::Mapped(_) => {}
                Self::Offsets(_) => offsets.positions.reserve_exact(count),
                Self::Paged { .. } => pages.reserve_exact(count.div_ceil(PAGE_GROUPS)),
            }
            for first in (0..count).step_by(PAGE_GROUPS).rev() {
                let position = u64::from(footer.offset) + (first * GROUP_BYTES) as u64;
                let raw = &mut buffer[..(count - first).min(PAGE_GROUPS) * GROUP_BYTES];
                read_at(&file, raw, position)?;
                if matches!(index, Self::Paged { .. }) {
                    pages.push(Page {
                        position: position.try_into()?,
                        crc: crc32fast::hash(raw),
                        end,
                    });
                }
                for bytes in raw.chunks_exact(GROUP_BYTES).rev() {
                    let mut group = Group::read_sync(&mut Cursor::new(bytes))?;
                    prepare(&mut group, bytes, end, version)?;
                    rows += u64::from(group.count());
                    end = group.l2_offset.into();
                    match &index {
                        Self::Full(_) => groups.push(group),
                        Self::Offsets(_) => {
                            if offsets.positions.is_empty() {
                                offsets.last_count = group.count();
                            } else if group.count() != 28 && offsets.counts.is_empty() {
                                offsets.counts = Vec::with_capacity(count);
                                offsets.counts.resize(offsets.positions.len(), 28);
                                offsets.counts[0] = offsets.last_count;
                            }
                            if !offsets.counts.is_empty() {
                                offsets.counts.push(group.count());
                            }
                            offsets.positions.push(group.l2_offset);
                        }
                        Self::Paged { .. } | Self::Mapped(_) => {}
                    }
                }
            }
            match &mut index {
                Self::Mapped(index) => index.parts.push(Part {
                    start: footer.offset,
                    end: part_end,
                }),
                Self::Full(parts) => {
                    groups.reverse();
                    parts.push(groups);
                }
                Self::Offsets(parts) => {
                    offsets.positions.reverse();
                    offsets.counts.reverse();
                    parts.push(offsets);
                }
                Self::Paged { parts, .. } => {
                    pages.reverse();
                    parts.push(pages);
                }
            }
        }
        ensure!(end == 0, "invalid first block offset");
        match &mut index {
            Self::Full(parts) => parts.reverse(),
            Self::Mapped(index) => index.parts.reverse(),
            Self::Offsets(parts) => parts.reverse(),
            Self::Paged { parts, .. } => parts.reverse(),
        }
        Ok((index, rows))
    }

    /// FIFO retirement can expose a previously full run. Copy offsets
    /// from its resident groups instead of reading its index again.
    pub fn to_offsets(&self, mut end: u64) -> Option<Self> {
        let Self::Full(parts) = self else { return None };
        let mut result = Vec::with_capacity(parts.len());
        for groups in parts.iter().rev() {
            let counts = if groups
                .iter()
                .take(groups.len().saturating_sub(1))
                .any(|g| g.count() != 28)
            {
                groups.iter().map(|g| g.count()).collect()
            } else {
                Vec::new()
            };
            result.push(Offsets {
                positions: groups.iter().map(|g| g.l2_offset).collect(),
                end,
                counts,
                last_count: groups.last().map_or(0, |g| g.count()),
            });
            if let Some(first) = groups.first() {
                end = first.l2_offset.into();
            }
        }
        result.reverse();
        Some(Self::Offsets(result))
    }

    pub fn mode(&self) -> crate::ResidentIndex {
        match self {
            Self::Full(_) => crate::ResidentIndex::Full,
            Self::Mapped(_) => crate::ResidentIndex::Mapped,
            Self::Offsets(_) => crate::ResidentIndex::Offsets,
            Self::Paged { .. } => crate::ResidentIndex::Paged,
        }
    }

    pub fn heap_bytes(&self) -> usize {
        fn bytes<T>(v: &Vec<Vec<T>>) -> usize {
            v.capacity() * size_of::<Vec<T>>()
                + v.iter()
                    .map(|p| p.capacity() * size_of::<T>())
                    .sum::<usize>()
        }
        match self {
            Self::Full(parts) => bytes(parts),
            Self::Mapped(index) => index.parts.capacity() * size_of::<Part>(),
            Self::Offsets(parts) => {
                parts.capacity() * size_of::<Offsets>()
                    + parts
                        .iter()
                        .map(|p| p.positions.capacity() * size_of::<u32>() + p.counts.capacity())
                        .sum::<usize>()
            }
            Self::Paged { parts, .. } => bytes(parts),
        }
    }

    pub async fn group<'a>(
        &'a self,
        part: usize,
        i: usize,
        count: usize,
        scratch: &mut Scratch,
    ) -> anyhow::Result<Cow<'a, Group>> {
        let (mut group, end) = match self {
            Self::Full(parts) => return Ok(Cow::Borrowed(&parts[part][i])),
            Self::Mapped(index) => return Ok(Cow::Owned(index.group(part, i, count)?)),
            Self::Offsets(parts) => {
                let offsets = &parts[part];
                let next = offsets.positions.get(i + 1);
                (
                    Group {
                        header: GroupHeader {
                            frame_bytes: [0; 3],
                            l2_offset: offsets.positions[i],
                            count_and_layout: if !offsets.counts.is_empty() {
                                offsets.counts[i]
                            } else if next.is_some() {
                                28
                            } else {
                                offsets.last_count
                            },
                        },
                        fps: [0; 28],
                    },
                    next.map_or(offsets.end, |&n| n.into()),
                )
            }
            Self::Paged { file, parts } => {
                let page = &parts[part][i / PAGE_GROUPS];
                let size = (count - i / PAGE_GROUPS * PAGE_GROUPS).min(PAGE_GROUPS) * GROUP_BYTES;
                if scratch.position != Some(page.position) {
                    let data = read_page(file.clone(), page.position.into(), size).await?;
                    ensure!(
                        crc32fast::hash(&data) == page.crc,
                        "index page checksum mismatch"
                    );
                    scratch.data = data;
                    scratch.position = Some(page.position);
                }
                let raw = &scratch.data[(i % PAGE_GROUPS) * GROUP_BYTES..];
                let group = Group::read_sync(&mut Cursor::new(raw))?;
                let end = if raw.len() > GROUP_BYTES {
                    u32::from_le_bytes(raw[GROUP_BYTES + 3..GROUP_BYTES + 7].try_into()?) as u64
                } else {
                    page.end
                };
                (group, end)
            }
        };
        group.frame_bytes = frame_size(group.l2_offset, end)?;
        Ok(Cow::Owned(group))
    }
}

pub(super) fn frame_size(offset: u32, end: u64) -> anyhow::Result<[u8; 3]> {
    let start = u64::from(offset);
    ensure!(start + 8 < end, "invalid block offsets");
    let len = end - start;
    Ok(if len < 1 << 24 {
        len.to_le_bytes()[..3].try_into()?
    } else {
        [0; 3]
    })
}

async fn read_page(file: Arc<std::fs::File>, offset: u64, size: usize) -> anyhow::Result<Vec<u8>> {
    #[cfg(feature = "bench-metrics")]
    crate::metrics::record(|m| m.index_reads += 1);
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    if crate::IoBackend::current() == crate::IoBackend::IoUring {
        return crate::io_backend::ring_read(&file, offset, size).await;
    }
    let read = move || {
        let mut page = vec![0; size];
        read_at(&file, &mut page, offset)?;
        Ok(page)
    };
    if crate::IoBackend::current() == crate::IoBackend::Inline {
        read()
    } else {
        tokio::task::spawn_blocking(read).await?
    }
}
