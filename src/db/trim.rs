use super::*;
use crate::{CacheLimits, TrimStats};

impl DB {
    /// Destructive cache maintenance. Flush pending writes, then retire the
    /// oldest whole runs until at most `max_bytes` of published files remain.
    /// A single large run may be evicted in full. Concurrent writes can grow
    /// the database again. See [TrimStats] for the accounting boundary.
    pub async fn trim_to_size(&self, max_bytes: u64) -> GravelResult<TrimStats> {
        self.flush().await?;
        self.trim_published(max_bytes).await
    }

    pub(crate) async fn trim_candidates(&self) -> Vec<(u64, u64)> {
        self.0
            .view
            .read()
            .await
            .runs
            .tables()
            .map(|t| {
                (
                    t.last_use.load(std::sync::atomic::Ordering::Relaxed),
                    t.file_bytes,
                )
            })
            .collect()
    }

    pub(crate) async fn trim_published(&self, max_bytes: u64) -> GravelResult<TrimStats> {
        let db = self.0.clone();
        // Cancellation must never interrupt a durable manifest swap.
        Ok(
            crate::sharded::background(async move { db.trim(max_bytes).await })
                .await
                .context("trim task stopped")??,
        )
    }
}

impl Inner {
    async fn trim(&self, max_bytes: u64) -> Result<TrimStats> {
        let _builder = self.builder.lock().await;
        let options = {
            let writer = self.writer.lock().await;
            writer.check()?;
            writer.manifest.options.clone()
        };
        let mut runs = (*self.view.read().await.runs).clone();
        let before_bytes = runs.tables().map(|t| t.file_bytes).sum();
        let retired_runs = runs.trim(Some(CacheLimits {
            max_bytes,
            max_runs: usize::MAX,
        }));
        let after_bytes = runs.tables().map(|t| t.file_bytes).sum();
        let stats = TrimStats {
            before_bytes,
            after_bytes,
            retired_runs,
        };
        if retired_runs == 0 {
            return Ok(stats);
        }
        runs.reconcile(&options).await?;
        let retired = {
            let mut writer = self.writer.lock().await;
            writer.check()?;
            let mut next = writer.manifest.clone();
            let retired: Vec<_> = next.table_ids.drain(..retired_runs).collect();
            writer.record(next.publish().await)?;
            self.view.write().await.runs = Arc::new(runs);
            writer.manifest = next;
            retired
        };
        for id in retired {
            for kind in ["index", "data"] {
                fs::remove_file(options.data_dir.join(format!("{id}.{kind}.grvl"))).await?;
            }
        }
        Ok(stats)
    }
}
