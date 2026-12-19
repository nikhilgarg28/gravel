//! Hold each dispatcher's maintenance barrier from snapshot through eviction.
use super::*;
use crate::TrimStats;
use std::{cmp::Reverse, collections::BinaryHeap};

// Per owner slot, oldest first, (last point hit or modification time, bytes).
type Snapshot = Vec<Vec<(u64, u64)>>;
pub(super) struct Barrier {
    ready: Reply<Snapshot>,
    targets: oneshot::Receiver<Vec<u64>>,
    done: Reply<()>,
}

impl Barrier {
    async fn snapshot(shards: &[Slot]) -> GravelResult<Snapshot> {
        let mut runs = Vec::with_capacity(shards.len());
        for shard in shards {
            runs.push(if let Some(db) = shard.resolve(false).await? {
                db.flush().await?;
                db.trim_candidates().await
            } else {
                Vec::new()
            });
        }
        Ok(runs)
    }

    pub(super) async fn run(self, shards: &[Slot]) {
        // A cancelled coordinator releases all workers waiting for targets.
        let snapshot = Self::snapshot(shards).await;
        let failed = snapshot.is_err();
        if self.ready.send(snapshot).is_err() || failed {
            return;
        }
        let Ok(targets) = self.targets.await else {
            return;
        };
        for (shard, target) in shards.iter().zip(targets) {
            if let Some(db) = shard.db.get()
                && target != u64::MAX
                && let Err(e) = db.trim_published(target).await
            {
                let _ = self.done.send(Err(e));
                return;
            }
        }
        let _ = self.done.send(Ok(()));
    }
}

// Only the oldest visible run of each shard is eligible. After removing
// it, reconsider the next candidate against *all* remaining shards.
fn plan(shards: &Snapshot, max_bytes: u64) -> (TrimStats, Vec<u64>) {
    let mut queue = BinaryHeap::new();
    let mut totals = Vec::with_capacity(shards.len());
    for (i, runs) in shards.iter().enumerate() {
        if let Some(&(time, _)) = runs.first() {
            queue.push(Reverse((time, i, 0)));
        }
        totals.push(runs.iter().map(|&(_, bytes)| bytes).sum::<u64>());
    }
    let before_bytes = totals.iter().sum();
    let mut stats = TrimStats {
        before_bytes,
        after_bytes: before_bytes,
        retired_runs: 0,
    };
    let mut targets = vec![u64::MAX; shards.len()];
    while stats.after_bytes > max_bytes {
        let Reverse((_, i, j)) = queue.pop().unwrap();
        let bytes = shards[i][j].1;
        totals[i] -= bytes;
        targets[i] = totals[i];
        stats.after_bytes -= bytes;
        stats.retired_runs += 1;
        if let Some(&(time, _)) = shards[i].get(j + 1) {
            queue.push(Reverse((time, i, j + 1)));
        }
    }
    (stats, targets)
}

impl ShardedDB {
    /// Permanently discard whole runs to meet a single global byte budget.
    /// Flushes and pauses all owners. In cache mode, prefer the least recently
    /// hit among the oldest runs of each shard. Otherwise use file age.
    /// Publication is atomic per shard. Errors may leave some shards trimmed.
    /// See [TrimStats] for what counts. Later writes can exceed the budget.
    pub async fn trim_to_size(&self, max_bytes: u64) -> GravelResult<TrimStats> {
        let mut shards = Vec::with_capacity(self.shards);
        let mut workers = Vec::with_capacity(self.workers.len());
        // Acquire in order, including waiting for readiness, so overlapping
        // trim calls cannot hold disjoint subsets and wait for one another.
        for worker in &self.workers {
            let (ready, rx) = oneshot::channel();
            let (tx, targets) = oneshot::channel();
            let (done, reply) = oneshot::channel();
            let barrier = Barrier {
                ready,
                targets,
                done,
            };
            worker
                .tx
                .send((0, Request::Trim(barrier)))
                .await
                .map_err(|_| anyhow::anyhow!("worker stopped"))?;
            let snapshot = rx.await.context("trim snapshot cancelled")??;
            workers.push((tx, reply, shards.len()..shards.len() + snapshot.len()));
            shards.extend(snapshot);
        }
        let (stats, targets) = plan(&shards, max_bytes);
        let mut replies = Vec::new();
        for (tx, reply, slots) in workers {
            tx.send(targets[slots].to_vec())
                .map_err(|_| anyhow::anyhow!("worker stopped"))?;
            replies.push(reply);
        }
        let mut result = Ok(stats);
        for reply in replies {
            let outcome = reply.await.context("trim cancelled")?;
            result = outcome.and(result);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconsider_next_eligible_run_after_each_retirement() {
        // A young run cannot be removed to free its older, shadowed keys.
        let shards = vec![vec![(2, 30), (8, 50)], vec![], vec![(3, 10), (1, 7)]];
        let (stats, targets) = plan(&shards, 50);
        assert_eq!(targets, [50, u64::MAX, 0]);
        assert_eq!(
            stats,
            TrimStats {
                before_bytes: 97,
                after_bytes: 50,
                retired_runs: 3
            }
        );
        let (_, targets) = plan(&shards, 60);
        assert_eq!(targets, [50, u64::MAX, 7]);
    }
}
