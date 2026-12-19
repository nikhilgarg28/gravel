//! Independent shard writes and explicitly shard-scoped consistency.
use super::*;
use std::collections::BTreeMap;

/// Every shard that returned an error, in shard order. Other participating
/// shards acknowledged their writes. An I/O or transport error can have
/// an ambiguous outcome, so read back before retrying a non-idempotent put.
#[derive(Debug, thiserror::Error)]
#[error("put_many failed on shards {ids:?}",ids=.failures.keys())]
pub struct PutManyError {
    pub failures: BTreeMap<usize, GravelError>,
}

impl ShardedDB {
    /// Group plain puts into one independent WAL batch per shard.
    /// Last duplicate wins. Waits for all groups, even if one fails.
    /// Cancellation can leave a subset submitted or applied.
    pub async fn put_many(
        &self,
        entries: impl IntoIterator<Item = (Bytes, Bytes)>,
    ) -> Result<(), PutManyError> {
        let mut groups = BTreeMap::new();
        for (key, value) in entries {
            groups
                .entry(self.shard_for(&key))
                .or_insert_with(WriteBatch::new)
                .put(key, value);
        }
        let results =
            futures::future::join_all(groups.into_iter().map(|(shard, batch)| async move {
                (
                    shard,
                    self.call(shard, |tx| Request::Update(batch, Condition::Always, tx))
                        .await,
                )
            }))
            .await;
        let failures: BTreeMap<_, _> = results
            .into_iter()
            .filter_map(|(shard, r)| r.err().map(|e| (shard, e)))
            .collect();
        if failures.is_empty() {
            Ok(())
        } else {
            Err(PutManyError { failures })
        }
    }

    /// Atomic plain-key comparison. None means absence for expected and
    /// deletion for replacement. Only a mismatch returns Ok(false).
    pub async fn compare_and_swap(
        &self,
        key: Bytes,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> GravelResult<bool> {
        self.compare_and_swap_at(key, 0, expected, replacement)
            .await
    }

    /// Like [Self::compare_and_swap] for one ordinal.
    pub async fn compare_and_swap_at(
        &self,
        key: Bytes,
        ordinal: u64,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> GravelResult<bool> {
        if self.point_only && ordinal != 0 {
            return Err(GravelError::PointOnly);
        }
        let shard = self.shard_for(&key);
        let batch = WriteBatch::replacement(key, ordinal, replacement);
        // Validate before an unopened shard can report a mismatch.
        batch.validate(self.point_only)?;
        self.call(shard, |tx| {
            Request::Update(batch, Condition::Matches(expected), tx)
        })
        .await
    }

    /// All points must belong to one logical shard, even with one worker.
    /// Returns a single snapshot in request order, including duplicates.
    pub async fn get_many_consistent(
        &self,
        points: &[(Bytes, u64)],
    ) -> GravelResult<Vec<Option<Bytes>>> {
        let Some((first, _)) = points.first() else {
            return Ok(Vec::new());
        };
        let shard = self.shard_for(first);
        if points[1..].iter().any(|(k, _)| self.shard_for(k) != shard) {
            return Err(GravelError::CrossShardBatch);
        }
        let points = points.to_vec();
        self.shard(shard)?
            .read_on_owner(async move |reader| reader.get_many_consistent(&points).await)
            .await
    }
}
