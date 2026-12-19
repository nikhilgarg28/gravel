//! A bounded window of independent point lookups shares data-block I/O.
//! Each lookup continues its normal newest-first search after a false
//! positive. Scopes are local to the polling task, never to the worker.
use super::*;
use std::cell::RefCell;
use std::task::Poll;
use tokio::sync::oneshot;

pub(crate) const WIDTH: usize = 32;

tokio::task_local! {
    static PENDING: (RefCell<Vec<Job>>,bool);
}

struct Probe {
    key: Bytes,
    ordinal: u64,
    reply: oneshot::Sender<Option<Value>>,
}

struct Job {
    id: crate::block_cache::Key,
    frame: Frame,
    count: usize,
    capacity: usize,
    probes: Vec<Probe>,
}

pub(super) fn enqueue(
    table: &DiskTable,
    group: &Group,
    key: &Bytes,
    ordinal: u64,
    capacity: usize,
) -> Option<oneshot::Receiver<Option<Value>>> {
    PENDING
        .try_with(|pending| {
            let mut jobs = pending.0.borrow_mut();
            let id = (table.incarnation, group.l2_offset);
            let (reply, rx) = oneshot::channel();
            let probe = Probe {
                key: key.clone(),
                ordinal,
                reply,
            };
            if let Some(job) = jobs.iter_mut().find(|job| job.id == id) {
                job.probes.push(probe);
            } else {
                // Issue the data hint while later points still have
                // their Elias–Fano and fingerprint probes ahead.
                if pending.1 {
                    if let Some(start) = table
                        .mapped
                        .as_ref()
                        .and_then(|map| map.get(group.l2_offset as usize))
                    {
                        crate::utils::prefetch(start);
                    }
                }
                jobs.push(Job {
                    id,
                    frame: Frame::new(table, group),
                    count: group.num_entries as usize,
                    capacity,
                    probes: vec![probe],
                });
            }
            rx
        })
        .ok()
}

type Rows = (Vec<(u32, Value)>, Option<Block>);

impl Job {
    fn decode(&self, bytes: &[u8]) -> anyhow::Result<Rows> {
        // Each bit identifies one waiter, including duplicate keys.
        self.frame.decode(bytes, self.count, self.capacity, |k, o| {
            let mut mask = 0u32;
            for (i, probe) in self.probes.iter().enumerate() {
                if probe.ordinal == o && probe.key.as_ref() == k {
                    mask |= 1 << i;
                }
            }
            (mask != 0).then_some(mask)
        })
    }

    fn complete(self, (rows, block): Rows) {
        if let Some(block) = block {
            crate::block_cache::insert(self.id, block);
        }
        for (i, probe) in self.probes.into_iter().enumerate() {
            let value = rows
                .iter()
                .find(|(mask, _)| mask & (1 << i) != 0)
                .map(|(_, value)| value.clone());
            let _ = probe.reply.send(value);
        }
    }
}

async fn dispatch(mut jobs: Vec<Job>) -> anyhow::Result<()> {
    #[cfg(feature = "bench-metrics")]
    crate::metrics::record(|m| m.reads += jobs.len() as u64);

    if jobs.iter().all(|job| job.frame.mapped.is_some())
        || crate::IoBackend::current() == crate::IoBackend::Inline
    {
        for job in jobs {
            let rows = job.frame.read(|bytes| job.decode(bytes))?;
            job.complete(rows);
        }
        return Ok(());
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    if crate::IoBackend::current() == crate::IoBackend::IoUring {
        use futures::{StreamExt, TryStreamExt};
        return futures::stream::iter(jobs)
            .map(|job| async move {
                if job.frame.size == 0 {
                    return positional(vec![job]).await;
                }
                let bytes = job.frame.ring().await?;
                let rows = job.decode(&bytes)?;
                job.complete(rows);
                Ok(())
            })
            .buffer_unordered(8)
            .try_collect::<()>()
            .await;
    }

    // Amortize the helper handoff across nearby requests. Two chunks
    // can progress independently on the owner's bounded blocking pool.
    if jobs.len() >= 8 {
        let right = jobs.split_off(jobs.len() / 2);
        tokio::try_join!(positional(jobs), positional(right))?;
        Ok(())
    } else {
        positional(jobs).await
    }
}

async fn positional(jobs: Vec<Job>) -> anyhow::Result<()> {
    let completed = tokio::task::spawn_blocking(move || {
        jobs.into_iter()
            .map(|job| {
                let rows = job.frame.read(|bytes| job.decode(bytes))?;
                Ok((job, rows))
            })
            .collect::<anyhow::Result<Vec<_>>>()
    })
    .await??;
    // The decoded cache is local to the owner, not the blocking pool.
    for (job, rows) in completed {
        job.complete(rows);
    }
    Ok(())
}

enum Step<T> {
    Finished(GravelResult<T>),
    Read(Vec<Job>),
}

pub(crate) async fn drive<T>(
    reads: impl Future<Output = GravelResult<T>>,
    hints: bool,
) -> GravelResult<T> {
    PENDING
        .scope((RefCell::new(Vec::new()), hints), async move {
            let mut reads = std::pin::pin!(reads);
            loop {
                // Poll the window up to its next data reads. If it is waiting
                // exclusively on locks or paged indexes, keep its normal waker.
                let jobs = std::future::poll_fn(|cx| {
                    if let Poll::Ready(done) = reads.as_mut().poll(cx) {
                        return Poll::Ready(Step::Finished(done));
                    }
                    PENDING.with(|pending| {
                        if pending.0.borrow().is_empty() {
                            Poll::Pending
                        } else {
                            Poll::Ready(Step::Read(pending.0.take()))
                        }
                    })
                })
                .await;
                match jobs {
                    Step::Read(jobs) => dispatch(jobs).await?,
                    Step::Finished(done) => return done,
                }
            }
        })
        .await
}

#[cfg(all(test, feature = "bench-metrics"))]
mod tests {
    use super::*;
    use crate::{DB, DBOptions, Table, WriteBatch, metrics};

    #[tokio::test]
    async fn shared_block_is_read_once_even_with_distinct_ordinals_and_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(DBOptions::new(dir.path().into(), 4, 1 << 20, 1))
            .await
            .unwrap();
        let key = Bytes::from("postings");
        let mut batch = WriteBatch::new();
        for i in 0..28u64 {
            batch.set(
                key.clone(),
                i,
                Bytes::copy_from_slice(&i.to_le_bytes()),
                None,
            );
        }
        db.update(batch).await.unwrap();
        db.flush().await.unwrap();
        metrics::take();
        let reads = (0..WIDTH).map(|i| db.get(&key, (i % 28) as u64));
        let got = drive(futures::future::try_join_all(reads), true)
            .await
            .unwrap();
        assert_eq!(metrics::take().reads, 1);
        for (i, value) in got.into_iter().enumerate() {
            assert_eq!(value.unwrap(), ((i % 28) as u64).to_le_bytes().as_slice());
        }
    }
}
