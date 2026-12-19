//! Logical shard endpoints share their owner's bounded channel. Borrow the
//! sender so a client cannot keep an owner alive after ShardedDB::close.
use super::*;

#[derive(Clone, Copy)]
pub struct ShardClient<'a> {
    tx: &'a mpsc::Sender<(usize, Request)>,
    shard: usize,
    count: usize,
}

/// A read-only view available only for the duration of an owner callback.
/// Calls resolve independently and may observe different database versions.
pub struct ShardReader<'a> {
    db: Option<&'a DB>,
    shard: usize,
    count: usize,
}

fn checked_hash(key: &Bytes, shard: usize, count: usize) -> GravelResult<u64> {
    let hash = utils::hash(key);
    if shard_for_hash(hash, count) != shard {
        return Err(GravelError::WrongShard);
    }
    Ok(hash)
}

impl ShardedDB {
    /// Address a logical shard without creating it. Use shard_for to route a key.
    pub fn shard(&self, shard: usize) -> GravelResult<ShardClient<'_>> {
        if shard >= self.shards {
            return Err(anyhow::anyhow!("invalid shard").into());
        }
        Ok(ShardClient {
            tx: &self.workers[shard % self.workers.len()].tx,
            shard,
            count: self.shards,
        })
    }
}

impl ShardClient<'_> {
    /// Enqueue directly with a caller-provided reply channel. Waits only for
    /// queue capacity. A wrong-shard request fails before it is accepted.
    pub async fn send_get(
        &self,
        key: Bytes,
        ordinal: u64,
        reply: oneshot::Sender<GravelResult<Option<Bytes>>>,
    ) -> GravelResult<()> {
        let hash = checked_hash(&key, self.shard, self.count)?;
        self.tx
            .send((self.shard, Request::Get(key, hash, ordinal, reply)))
            .await
            .map_err(|_| anyhow::anyhow!("shard worker stopped"))?;
        Ok(())
    }

    /// Perform dependent reads with one trip to the owner. Only the callback
    /// and final response cross threads. Keep the callback short, avoid
    /// blocking, and never submit nested requests to the same worker.
    pub async fn read_on_owner<T, F>(&self, f: F) -> GravelResult<T>
    where
        T: Send + 'static,
        F: for<'a> AsyncFnOnce(ShardReader<'a>) -> GravelResult<T> + Send + 'static,
    {
        let (reply, rx) = oneshot::channel();
        let (shard, count) = (self.shard, self.count);
        let run: LocalRead = Box::new(move |db| {
            Box::pin(async move {
                let reader = ShardReader {
                    db: db.as_deref(),
                    shard,
                    count,
                };
                // A user callback can unwind. Drop its borrowed read view and
                // report the failure without terminating unrelated shards.
                use futures::FutureExt;
                let result = std::panic::AssertUnwindSafe(async move { f(reader).await })
                    .catch_unwind()
                    .await
                    .unwrap_or_else(
                        |_| Err(anyhow::anyhow!("owner read callback panicked").into()),
                    );
                let _ = reply.send(result);
            })
        });
        self.tx
            .send((shard, Request::Local(run)))
            .await
            .map_err(|_| anyhow::anyhow!("shard worker stopped"))?;
        rx.await.context("shard worker dropped response")?
    }
}

impl ShardReader<'_> {
    pub async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Bytes>> {
        #[cfg(feature = "phase-profile")]
        crate::phases::mark(0);
        let hash = checked_hash(key, self.shard, self.count)?;
        match self.db {
            Some(db) => db.get_hashed(key, hash, ordinal).await,
            None => Ok(None),
        }
    }

    pub async fn scan(
        &self,
        key: &Bytes,
        min: u64,
        max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Bytes)>> {
        checked_hash(key, self.shard, self.count)?;
        match self.db {
            Some(db) => db.scan(key, min, max, limit).await,
            None => Ok(Vec::new()),
        }
    }
}
