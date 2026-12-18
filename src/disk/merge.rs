//! Sorted merge of one partition. At most one decoded group per input
//! is live. The heap key includes the source number to resolve duplicates
//! in publication order, independent of physical file IDs.
use super::*;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

type Key = (u64, Bytes, u64);
struct Input<'a> {
    table: &'a DiskTable,
    group: usize,
    scratch: Scratch,
    rows: VecDeque<(Key, Value)>,
}

pub(super) struct Merge<'a> {
    partition: usize,
    inputs: Vec<Input<'a>>,
    heads: BinaryHeap<Reverse<(Key, usize)>>,
}

impl<'a> Merge<'a> {
    pub async fn start(tables: &'a [Arc<DiskTable>], partition: usize) -> anyhow::Result<Self> {
        let mut merge = Self {
            partition,
            inputs: Vec::with_capacity(tables.len()),
            heads: BinaryHeap::new(),
        };
        for (i, table) in tables.iter().enumerate() {
            merge.inputs.push(Input {
                table,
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
        if src.rows.is_empty() {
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
                .read_selected(&group, 0, |key, ord| {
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
