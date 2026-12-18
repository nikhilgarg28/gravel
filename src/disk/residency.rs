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
    Offsets(Vec<Offsets>),
    Paged {
        file: Arc<std::fs::File>,
        parts: Vec<Vec<Page>>,
    },
}

pub(super) struct Offsets {
    positions: Vec<u32>,
    end: u64,
    last_count: u8,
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
    pub fn build(
        groups: Vec<Vec<Group>>,
        footers: &[PartitionIndexFooter],
        bytes: &[u8],
        file: std::fs::File,
        data_len: u64,
        policy: IndexResidency,
        level: u8,
    ) -> anyhow::Result<Self> {
        match policy {
            IndexResidency::Offsets { min_level } if level >= min_level => {
                let mut parts = Vec::with_capacity(groups.len());
                let mut end = data_len;
                for part in groups.iter().rev() {
                    // The v2 writer packs groups densely except the tail.
                    // For a non-dense legacy partition use the full index.
                    if part
                        .iter()
                        .take(part.len().saturating_sub(1))
                        .any(|g| g.num_entries != 28)
                    {
                        return Ok(Self::Full(groups));
                    }
                    parts.push(Offsets {
                        positions: part.iter().map(|g| g.l2_offset).collect(),
                        end,
                        last_count: part.last().map_or(0, |g| g.num_entries),
                    });
                    if let Some(first) = part.first() {
                        end = first.l2_offset.into();
                    }
                }
                parts.reverse();
                Ok(Self::Offsets(parts))
            }
            IndexResidency::Paged { min_level } if level >= min_level => {
                let mut parts = Vec::with_capacity(groups.len());
                let mut end = data_len;
                for (part, footer) in groups.iter().zip(footers).rev() {
                    let mut pages = Vec::with_capacity(part.len().div_ceil(PAGE_GROUPS));
                    for (i, chunk) in part.chunks(PAGE_GROUPS).enumerate().rev() {
                        let offset = footer.offset as usize + i * PAGE_GROUPS * GROUP_BYTES;
                        let raw = &bytes[offset..offset + chunk.len() * GROUP_BYTES];
                        pages.push(Page {
                            position: offset.try_into()?,
                            crc: crc32fast::hash(raw),
                            end,
                        });
                        end = chunk[0].l2_offset.into();
                    }
                    pages.reverse();
                    parts.push(pages);
                }
                parts.reverse();
                Ok(Self::Paged {
                    file: Arc::new(file),
                    parts,
                })
            }
            _ => Ok(Self::Full(groups)),
        }
    }

    pub fn mode(&self) -> crate::ResidentIndex {
        match self {
            Self::Full(_) => crate::ResidentIndex::Full,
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
            Self::Offsets(parts) => {
                parts.capacity() * size_of::<Offsets>()
                    + parts
                        .iter()
                        .map(|p| p.positions.capacity() * size_of::<u32>())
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
            Self::Offsets(parts) => {
                let offsets = &parts[part];
                let next = offsets.positions.get(i + 1);
                (
                    Group {
                        l2_offset: offsets.positions[i],
                        num_entries: if next.is_some() {
                            28
                        } else {
                            offsets.last_count
                        },
                        fps: [0; 28],
                        frame_bytes: [0; 3],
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
    tokio::task::spawn_blocking(move || {
        let mut page = vec![0; size];
        read_at(&file, &mut page, offset)?;
        Ok(page)
    })
    .await?
}
