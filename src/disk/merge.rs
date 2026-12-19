//! Sorted merge of one partition. At most one decoded group per input
//! is live. The heap key includes the source number to resolve duplicates
//! in publication order, independent of physical file IDs.
use super::*;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

// Give a streaming merge its own normal read-ahead policy without
// changing the mapping used by concurrent point reads. The mappings
// share the same page cache. Reuse one view per input across partitions.
pub(super) struct Source {
    pub(super) table: Arc<DiskTable>,
    mapping: Option<Bytes>,
}

impl Source {
    pub(super) fn new(table: Arc<DiskTable>) -> std::io::Result<Self> {
        #[cfg(unix)]
        let mapping = if table.mapped.is_some() {
            // SAFETY: same immutable file and descriptor as the live mapping.
            Some(Bytes::from_owner(unsafe {
                memmap2::Mmap::map(&*table.data_file)?
            }))
        } else {
            None
        };
        #[cfg(not(unix))]
        let mapping = table.mapped.clone();
        Ok(Self { table, mapping })
    }
}

type Key = (u64, Bytes, u64);
struct Input<'a> {
    table: &'a DiskTable,
    mapping: Option<&'a Bytes>,
    group: usize,
    scratch: Scratch,
    rows: VecDeque<(Key, Value)>,
}

struct Merge<'a> {
    partition: usize,
    inputs: Vec<Input<'a>>,
    heads: BinaryHeap<Reverse<(Key, usize)>>,
}

impl<'a> Merge<'a> {
    pub async fn start(tables: &'a [Source], partition: usize) -> anyhow::Result<Self> {
        let mut merge = Self {
            partition,
            inputs: Vec::with_capacity(tables.len()),
            heads: BinaryHeap::new(),
        };
        for (i, source) in tables.iter().enumerate() {
            merge.inputs.push(Input {
                table: &source.table,
                mapping: source.mapping.as_ref(),
                group: 0,
                scratch: Scratch::default(),
                rows: VecDeque::new(),
            });
            merge.advance(i).await?;
        }
        Ok(merge)
    }

    async fn advance(&mut self, i: usize) -> anyhow::Result<()> {
        let src = &mut self.inputs[i];
        if let Some(buckets) = &src.table.buckets {
            while src.rows.is_empty() {
                let Some(group) = buckets.group(self.partition, src.group) else {
                    return Ok(());
                };
                for lane in 0..group.count() as usize {
                    let map = src.mapping.context("missing bucket data")?;
                    let (key, value) = buckets::row(map, group, lane)?;
                    src.rows
                        .push_back(((utils::hash(key), map.slice_ref(key), 0), value));
                }
                src.group += 1;
            }
        } else if src.rows.is_empty() {
            let count = src.table.l0_efs[self.partition].len();
            if src.group == count {
                return Ok(());
            }
            let group = src
                .table
                .l1_groups
                .group(self.partition, src.group, count, &mut src.scratch)
                .await?;
            let (rows, _) = src
                .table
                .read_selected(&group, src.mapping, 0, |key, ord| {
                    Some((utils::hash(key), Bytes::copy_from_slice(key), ord))
                })
                .await?;
            src.rows = rows.into();
            src.group += 1;
        }
        let key = &src.rows.front().context("empty merge group")?.0;
        self.heads.push(Reverse((key.clone(), i)));
        Ok(())
    }

    pub async fn next(&mut self) -> anyhow::Result<Option<(Key, Value)>> {
        let Some(Reverse((key, mut source))) = self.heads.pop() else {
            return Ok(None);
        };
        loop {
            let (_, value) = self.inputs[source].rows.pop_front().unwrap();
            self.advance(source).await?;
            if !self.heads.peek().is_some_and(|Reverse((k, _))| *k == key) {
                return Ok(Some((key, value)));
            }
            source = self.heads.pop().unwrap().0.1;
        }
    }
}

// Resolve a sealed memtable over a sorted run merge, including tombstone
// retention at non-bottom tiers. Both immutable layouts consume this stream.
pub(super) struct Rows<'a> {
    current:
        std::iter::Peekable<std::collections::btree_map::Range<'a, (u64, u64, Bytes, u64), Value>>,
    merge: Merge<'a>,
    next: Option<(Key, Value)>,
    bottom: bool,
}
impl<'a> Rows<'a> {
    pub async fn start(
        partition: u64,
        memtable: &'a Memtable,
        inputs: &'a [Source],
        bottom: bool,
    ) -> anyhow::Result<Self> {
        let start = (partition, 0, Bytes::new(), 0);
        let end = (partition + 1, 0, Bytes::new(), 0);
        let current = memtable.inner().range(start..end).peekable();
        let mut merge = Merge::start(inputs, partition as usize).await?;
        let next = merge.next().await?;

        Ok(Self {
            current,
            merge,
            next,
            bottom,
        })
    }

    pub async fn next(&mut self) -> anyhow::Result<Option<(Key, Value)>> {
        let Self {
            current,
            merge,
            next,
            bottom,
        } = self;
        loop {
            // The sealed memtable is always newer than every run.
            let ordering = match (current.peek(), &*next) {
                (Some(((.., h, k, o), _)), Some(((hash, key, ordinal), _))) => {
                    (h, k, o).cmp(&(hash, key, ordinal))
                }
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => return Ok(None),
            };
            let ((h, k, o), mut v) = if ordering.is_gt() {
                std::mem::replace(next, merge.next().await?).unwrap()
            } else {
                if ordering.is_eq() {
                    *next = merge.next().await?;
                }
                let ((_, h, k, o), v) = current.next().unwrap();
                ((*h, k.clone(), *o), v.clone())
            };
            if !merge.inputs.is_empty() || *bottom {
                if v.is_expired() {
                    v = Value::Tombstone;
                }
                if *bottom && matches!(v, Value::Tombstone) {
                    continue;
                }
            }

            return Ok(Some(((h, k, o), v)));
        }
    }
}
