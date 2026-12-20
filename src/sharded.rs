//! Stable key placement over a configurable set of single-owner threads.
use crate::IoBackend;
use crate::db::Condition;
use crate::{DB, DBOptions, GravelError, GravelResult, Table, TableId, WriteBatch, utils};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use clockworker::{Executor, ExecutorBuilder};
use std::cell::{Cell, OnceCell, RefCell};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use tokio::fs;
use tokio::sync::{Semaphore, mpsc, oneshot};

mod batches;
pub use batches::PutManyError;
mod client;
mod trim;
mod wake;
pub use client::{ShardClient, ShardReader};
type LocalRead = Box<
    dyn FnOnce(GravelResult<Option<Rc<DB>>>) -> futures::future::LocalBoxFuture<'static, ()> + Send,
>;

const FOREGROUND: u8 = 0;
const BACKGROUND: u8 = 1;
thread_local! {
    static OWNER: RefCell<Option<(Weak<Executor<u8>>,wake::Sender)>> = const {RefCell::new(None)};
}

// DB also works standalone on a normal Tokio runtime. Within a worker, put
// flush and threshold-triggered builds on the lower-share Clockworker queue.
pub(crate) fn background<T: Send + 'static>(
    job: impl Future<Output = T> + Send + 'static,
) -> oneshot::Receiver<T> {
    let (tx, rx) = oneshot::channel();
    let task = async move {
        let _ = tx.send(job.await);
    };
    if let Some((executor, remote)) = OWNER.with(|e| {
        let borrowed = e.borrow();
        let (weak, remote) = borrowed.as_ref()?;
        Some((weak.upgrade()?, remote.clone()))
    }) {
        drop(
            executor
                .queue(BACKGROUND)
                .unwrap()
                .spawn(wake::local(task, remote)),
        );
    } else {
        tokio::spawn(task);
    }
    rx
}

#[derive(Clone)]
pub struct ShardOptions {
    /// Root directory and per-shard settings, including any cache limits.
    pub db: DBOptions,
    /// Defer per-shard validation and recovery to first use. Root locking
    /// and layout checks always run during open. Defaults to eager recovery.
    pub lazy_open: bool,
    pub io: IoBackend,
    /// Decoded block payload budget per worker, zero by default. Returned
    /// values share their blocks and may outlive eviction from this cache.
    pub decoded_cache_bytes: usize,
    /// Persisted at creation. A key and all its ordinals share a single shard.
    pub shards: usize,
    /// May change across restarts.
    pub workers: usize,
    /// Maximum queued requests and maximum concurrent requests per worker.
    pub queue_depth: usize,
}

impl ShardOptions {
    pub fn new(db: DBOptions, workers: usize) -> Self {
        Self {
            db,
            lazy_open: false,
            io: IoBackend::Auto,
            decoded_cache_bytes: 0,
            shards: 256,
            workers,
            queue_depth: 128,
        }
    }
}

type Reply<T> = oneshot::Sender<GravelResult<T>>;
struct Point {
    slot: usize,
    index: usize,
    hash: u64,
    key: Bytes,
    ordinal: u64,
}
type Matches = Vec<(usize, Option<Bytes>)>;
enum Request {
    Local(LocalRead),
    Trim(trim::Barrier),
    Stats(Reply<Vec<crate::RunStats>>),
    Many(Vec<Point>, Reply<Matches>),
    Get(Bytes, u64, u64, Reply<Option<Bytes>>),
    Scan(Bytes, u64, u64, Option<usize>, Reply<Vec<(u64, Bytes)>>),
    Update(WriteBatch, Condition, Reply<bool>),
    Maintain { compact: bool, reply: Reply<()> },
}

struct Worker {
    tx: mpsc::Sender<(usize, Request)>,
    thread: thread::JoinHandle<Result<()>>,
}

/// Share with Arc. Each directory belongs to exactly one worker. Use close()
/// for a synchronous handoff of all directory locks after outstanding jobs.
pub struct ShardedDB {
    point_only: bool,
    shards: usize,
    workers: Vec<Worker>,
    backends: Vec<IoBackend>,
    wal_only: Arc<AtomicBool>,
}

fn shard_for_hash(hash: u64, count: usize) -> usize {
    // Mix again so choosing a shard doesn't fix the bits used for the
    // partition or the Bloom word within that shard.
    let mixed = hash.wrapping_mul(0x9e3779b97f4a7c15);
    ((mixed as u128 * count as u128) >> 64) as usize
}

fn lock_root(dir: &std::path::Path, layout: &str) -> Result<crate::db::DirectoryLock> {
    use std::fs;
    let lock = DB::lock_directory_sync(dir)?;
    let path = dir.join("SHARDS");
    match fs::read_to_string(&path) {
        Ok(found) => ensure!(found == layout, "shard layout mismatch"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            for entry in fs::read_dir(dir)? {
                ensure!(
                    matches!(entry?.file_name().to_str(), Some("LOCK" | "SHARDS.tmp")),
                    "sharded store needs an empty directory or an existing layout"
                );
            }
            let tmp = dir.join("SHARDS.tmp");
            fs::write(&tmp, layout)?;
            fs::File::open(&tmp)?.sync_all()?;
            fs::rename(tmp, path)?;
            #[cfg(unix)]
            fs::File::open(dir)?.sync_all()?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(lock)
}

impl ShardedDB {
    /// Map immutable run data for direct reads. A page fault can block the
    /// calling thread. Returned slices can retain entire retired files.
    ///
    /// # Safety
    /// No other code or process may modify or truncate a published data or index file
    /// while it can be mapped, including after close until all reads finish
    /// and every returned slice is dropped. Removing a file by unlink is safe.
    pub async unsafe fn open_mmap(mut options: ShardOptions) -> Result<Self> {
        options.db.mmap = true;
        Self::open(options).await
    }

    pub async fn open(options: ShardOptions) -> Result<Self> {
        DB::validate(&options.db)?;
        ensure!((1..=65536).contains(&options.shards), "invalid shard count");
        ensure!(
            (1..=options.shards).contains(&options.workers),
            "invalid worker count"
        );
        ensure!(
            (1..=65536).contains(&options.queue_depth),
            "invalid queue depth"
        );
        let dir = options.db.data_dir.clone();
        let layout = format!(
            "{} {} {}\n",
            if options.db.point_only {
                "gravel-buckets-v1"
            } else {
                "gravel-shards-v1"
            },
            options.shards,
            options.db.num_partitions
        );
        // One trip to the blocking pool. Cancellation during initialization
        // cannot release the lock before the layout rename is complete.
        let lock = Arc::new(tokio::task::spawn_blocking(move || lock_root(&dir, &layout)).await??);

        let mut db = Self {
            point_only: options.db.point_only,
            shards: options.shards,
            workers: Vec::new(),
            backends: Vec::new(),
            wal_only: Arc::new(AtomicBool::new(false)),
        };
        let mut startup = Vec::new();
        for id in 0..options.workers {
            let (tx, rx) = mpsc::channel(options.queue_depth);
            let (ready, started) = oneshot::channel();
            let guard = lock.clone();
            let wal_only = db.wal_only.clone();
            let config = options.clone();
            let thread = thread::Builder::new()
                .name(format!("gravel-{id}"))
                .spawn(move || {
                    let _lock = guard;
                    config.io.run(serve(id, config, rx, ready, wal_only))
                });
            match thread {
                Ok(thread) => db.workers.push(Worker { tx, thread }),
                Err(e) => {
                    let _ = db.close().await;
                    return Err(e.into());
                }
            }
            startup.push(started);
        }
        for started in startup {
            if let Ok(backend) = started.await {
                db.backends.push(backend);
            } else {
                db.close().await?;
                anyhow::bail!("worker exited during startup");
            }
        }
        Ok(db)
    }

    /// Actual backend in worker ID order. Never reports Auto.
    pub fn io_backends(&self) -> &[IoBackend] {
        &self.backends
    }

    pub fn shard_for(&self, key: &[u8]) -> usize {
        shard_for_hash(utils::hash(key), self.shards)
    }

    async fn call<T>(
        &self,
        shard: usize,
        request: impl FnOnce(Reply<T>) -> Request,
    ) -> GravelResult<T> {
        let (tx, rx) = oneshot::channel();
        self.workers[shard % self.workers.len()]
            .tx
            .send((shard, request(tx)))
            .await
            .map_err(|_| anyhow::anyhow!("shard worker stopped"))?;
        rx.await.context("shard worker dropped response")?
    }

    pub async fn get_key(&self, key: &Bytes) -> GravelResult<Option<Bytes>> {
        self.get(key, 0).await
    }

    pub async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Bytes>> {
        let hash = utils::hash(key);
        if self.point_only && ordinal != 0 {
            return Err(GravelError::PointOnly);
        }
        self.call(shard_for_hash(hash, self.shards), |tx| {
            Request::Get(key.clone(), hash, ordinal, tx)
        })
        .await
    }

    /// Scatter independent point reads in one message per participating worker.
    /// Preserves input order and duplicates. Does not promise a shared snapshot.
    pub async fn get_many(&self, points: &[(Bytes, u64)]) -> GravelResult<Vec<Option<Bytes>>> {
        let n = self.workers.len();
        let mut groups: Vec<Vec<Point>> = (0..n)
            .map(|_| Vec::with_capacity(points.len() / n))
            .collect();
        for (index, (key, ordinal)) in points.iter().enumerate() {
            if self.point_only && *ordinal != 0 {
                return Err(GravelError::PointOnly);
            }
            let hash = utils::hash(key);
            let shard = shard_for_hash(hash, self.shards);
            groups[shard % n].push(Point {
                slot: shard / n,
                index,
                hash,
                key: key.clone(),
                ordinal: *ordinal,
            });
        }
        let mut replies = Vec::new();
        for (worker, group) in self.workers.iter().zip(groups) {
            if group.is_empty() {
                continue;
            }
            let (tx, rx) = oneshot::channel();
            worker
                .tx
                .send((0, Request::Many(group, tx)))
                .await
                .map_err(|_| anyhow::anyhow!("shard worker stopped"))?;
            replies.push(rx);
        }
        let mut values = vec![None; points.len()];
        for rx in replies {
            for (index, v) in rx.await.context("batch read cancelled")?? {
                values[index] = v;
            }
        }
        Ok(values)
    }

    pub async fn scan(
        &self,
        key: &Bytes,
        min: u64,
        max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Bytes)>> {
        if self.point_only {
            return Err(GravelError::PointOnly);
        }
        self.call(self.shard_for(key), |tx| {
            Request::Scan(key.clone(), min, max, limit, tx)
        })
        .await
    }

    /// Immutable runs in one shard, in visibility order from oldest to newest.
    /// An uninitialized shard returns an empty list without creating a DB.
    pub async fn run_stats(&self, shard: usize) -> GravelResult<Vec<crate::RunStats>> {
        if shard >= self.shards {
            return Err(anyhow::anyhow!("invalid shard").into());
        }
        self.call(shard, Request::Stats).await
    }

    /// Wait for all prior requests on every worker and publish their tables.
    pub async fn flush(&self) -> GravelResult<()> {
        self.maintain(false).await
    }

    /// Rewrite each shard independently, one shard at a time per worker.
    pub async fn compact(&self) -> GravelResult<()> {
        self.maintain(true).await
    }

    async fn maintain(&self, compact: bool) -> GravelResult<()> {
        let mut replies = Vec::new();
        for worker in &self.workers {
            let (tx, rx) = oneshot::channel();
            worker
                .tx
                .send((0, Request::Maintain { compact, reply: tx }))
                .await
                .map_err(|_| anyhow::anyhow!("worker stopped"))?;
            replies.push(rx);
        }
        for reply in replies {
            reply.await.context("flush cancelled")??;
        }
        Ok(())
    }

    /// Drain accepted calls, finish pending builds, sync active WALs and
    /// join all owners. Leaves small writes for replay on the next open.
    /// Like [Self::close], never opens untouched shards.
    pub async fn shutdown(self) -> Result<()> {
        self.wal_only.store(true, Ordering::Release);
        self.close().await
    }

    /// Drain accepted calls, flush each open shard and join the owner threads.
    pub async fn close(self) -> Result<()> {
        let joins: Vec<_> = self.workers.into_iter().map(|w| w.thread).collect();
        tokio::task::spawn_blocking(move || {
            let mut outcome = Ok(());
            for join in joins {
                let result = join
                    .join()
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("worker panicked")));
                outcome = outcome.and(result);
            }
            outcome
        })
        .await?
    }
}

#[async_trait::async_trait]
impl Table for ShardedDB {
    fn id(&self) -> TableId {
        TableId::from_u64(0)
    }

    async fn update(&self, batch: WriteBatch) -> GravelResult<()> {
        let Some((first, _, _)) = batch.entries().first() else {
            return Ok(());
        };
        let shard = self.shard_for(first);
        if batch.entries()[1..]
            .iter()
            .any(|(key, _, _)| self.shard_for(key) != shard)
        {
            return Err(GravelError::CrossShardBatch);
        }
        self.call(shard, |tx| Request::Update(batch, Condition::Always, tx))
            .await
            .map(|_| ())
    }
}

// The marker lives outside the shard. Losing an entire populated directory
// must not turn every read from it into an ordinary cache miss.
async fn open_shard(opts: DBOptions, create: bool) -> Result<Option<Rc<DB>>> {
    let marker = opts.data_dir.with_extension("present");
    let known = crate::IoBackend::exists(&marker).await?;
    if known {
        ensure!(
            crate::IoBackend::exists(&opts.data_dir.join("manifest")).await?,
            "missing initialized shard {}",
            opts.data_dir.display()
        );
    } else if !create && !crate::IoBackend::exists(&opts.data_dir).await? {
        return Ok(None);
    }
    let db = Rc::new(DB::open(opts).await?);
    if !known {
        // Commit the shard directory and marker before its first WAL append.
        fs::File::create_new(&marker).await?.sync_all().await?;
        #[cfg(unix)]
        fs::File::open(marker.parent().unwrap())
            .await?
            .sync_all()
            .await?;
    }
    Ok(Some(db))
}

// Single owner. Once published, a DB stays in its slot until exit. Only
// first access and creation after a cached miss need the async lock.
struct Slot {
    db: OnceCell<Rc<DB>>,
    absent: Cell<bool>,
    opening: tokio::sync::Mutex<()>,
    recovery: Rc<Semaphore>,
    config: Rc<DBOptions>,
    shard: usize,
}

impl Slot {
    fn needs_open(&self, create: bool) -> bool {
        self.db.get().is_none() && (create || !self.absent.get())
    }

    async fn resolve(&self, create: bool) -> GravelResult<Option<&Rc<DB>>> {
        if self.needs_open(create) {
            // Keep recovery state out of hot read futures.
            Box::pin(self.load(create)).await?;
        }
        Ok(self.db.get())
    }

    async fn load(&self, create: bool) -> GravelResult<()> {
        let _guard = self.opening.lock().await;
        if !self.needs_open(create) {
            return Ok(());
        }
        let _permit = self
            .recovery
            .acquire()
            .await
            .expect("owner semaphore is never closed");
        let mut opts = (*self.config).clone();
        opts.data_dir.push(format!("shard-{:05}", self.shard));
        match open_shard(opts, create)
            .await
            .with_context(|| format!("opening shard {}", self.shard))?
        {
            Some(db) => assert!(self.db.set(db).is_ok()),
            None => self.absent.set(true),
        }
        Ok(())
    }

    async fn run(&self, op: Request) {
        let create = matches!(
            op,
            Request::Update(_, Condition::Always | Condition::Matches(None), _)
        );
        let db = self.resolve(create).await;
        match op {
            Request::Local(run) => run(db.map(|d| d.cloned())).await,
            Request::Get(key, hash, ordinal, tx) => {
                let _ = tx.send(match db {
                    Ok(Some(db)) => db.get_hashed(&key, hash, ordinal).await,
                    Ok(None) => Ok(None),
                    Err(e) => Err(e),
                });
            }
            Request::Stats(tx) => {
                let _ = tx.send(match db {
                    Ok(Some(db)) => Ok(db.run_stats().await),
                    Ok(None) => Ok(vec![]),
                    Err(e) => Err(e),
                });
            }
            Request::Scan(k, min, max, limit, tx) => {
                let _ = tx.send(match db {
                    Ok(Some(db)) => db.scan(&k, min, max, limit).await,
                    Ok(None) => Ok(vec![]),
                    Err(e) => Err(e),
                });
            }
            Request::Update(b, condition, tx) => {
                let _ = tx.send(match db {
                    Ok(Some(db)) => db.commit(b, condition).await,
                    Ok(None) => Ok(false), // expected a present value
                    Err(e) => Err(e),
                });
            }
            Request::Many(..) | Request::Trim(_) | Request::Maintain { .. } => unreachable!(),
        }
    }
}

async fn serve(
    id: usize,
    options: ShardOptions,
    mut rx: mpsc::Receiver<(usize, Request)>,
    ready: oneshot::Sender<IoBackend>,
    wal_only: Arc<AtomicBool>,
) -> Result<()> {
    crate::block_cache::configure(options.decoded_cache_bytes);
    let executor = ExecutorBuilder::new()
        .with_queue(FOREGROUND, 8)
        .with_queue(BACKGROUND, 1)
        .with_enable_lifo(false)
        .build()
        .map_err(anyhow::Error::msg)?;
    let remote = wake::relay();
    OWNER.with(|slot| *slot.borrow_mut() = Some((Rc::downgrade(&executor), remote.clone())));
    let foreground = executor.queue(FOREGROUND).unwrap();
    let permits = Arc::new(Semaphore::new(options.queue_depth));
    // Bound simultaneous WAL replays even with many wide batches in flight.
    let recovery = Rc::new(Semaphore::new(4));
    let mapped = options.db.mmap && !options.db.point_only;
    let config = Rc::new(options.db);
    let mut shards = Vec::new();
    for shard in (id..options.shards).step_by(options.workers) {
        let slot = Slot {
            db: OnceCell::new(),
            absent: Cell::new(false),
            opening: tokio::sync::Mutex::new(()),
            recovery: recovery.clone(),
            config: config.clone(),
            shard,
        };
        if !options.lazy_open {
            slot.resolve(false).await?;
        }
        shards.push(slot);
    }
    let shards = Rc::new(shards);
    if ready.send(IoBackend::current()).is_err() {
        return Ok(());
    }
    executor
        .run_until(async {
            loop {
                let next = rx.recv().await;
                let (shard, op) = match next {
                    Some((_, Request::Trim(barrier))) => {
                        let _permits = permits.acquire_many(options.queue_depth as u32).await?;
                        barrier.run(&shards).await;
                        continue;
                    }
                    Some((_, Request::Maintain { .. })) | None => {
                        // This dispatcher is the only permit issuer. Holding every
                        // permit is a barrier for all previously submitted tasks.
                        let _barrier = permits.acquire_many(options.queue_depth as u32).await?;
                        let compact =
                            matches!(next, Some((_, Request::Maintain { compact: true, .. })));
                        let mut outcome = Ok(());
                        let shutdown = next.is_none() && wal_only.load(Ordering::Acquire);
                        for slot in shards.iter() {
                            let db = if next.is_none() {
                                Ok(slot.db.get())
                            } else {
                                slot.resolve(false).await
                            };
                            outcome = outcome.and(match db {
                                Ok(Some(db)) if shutdown => db.shutdown().await,
                                Ok(Some(db)) if compact => db.compact().await,
                                Ok(Some(db)) => db.flush().await,
                                Ok(None) => Ok(()),
                                Err(e) => Err(e),
                            });
                        }
                        if let Some((_, Request::Maintain { reply, .. })) = next {
                            let _ = reply.send(outcome);
                            continue;
                        }
                        return outcome.map_err(Into::into);
                    }
                    Some(other) => other,
                };
                let slot = shard / options.workers;
                if let Request::Get(key, hash, ordinal, _) = &op {
                    let entry = &shards[slot];
                    let result = match entry.db.get() {
                        Some(db) => db.try_resident(key, *hash, *ordinal),
                        None if entry.absent.get() => Some(Ok(None)),
                        None => None,
                    };
                    if let Some(value) = result
                        && let Request::Get(.., tx) = op
                    {
                        let _ = tx.send(value);
                        continue;
                    }
                }
                let permit = permits.clone().acquire_owned().await?;
                let shards = shards.clone();
                drop(foreground.spawn(wake::local(
                    async move {
                        let _permit = permit;
                        if let Request::Many(points, tx) = op {
                            let _ = tx.send(read_many(&shards, points, mapped).await);
                        } else {
                            shards[slot].run(op).await;
                        }
                    },
                    remote.clone(),
                )));
            }
        })
        .await
}

async fn read_many(shards: &[Slot], work: Vec<Point>, mapped: bool) -> GravelResult<Matches> {
    let mut out = Vec::with_capacity(work.len());
    // Keep the fast path allocation-free for resident lookups. Bound
    // outstanding disk probes independently of the caller's batch width.
    for window in work.chunks(crate::disk::batch::WIDTH) {
        if mapped && window.len() > 1 {
            let start = out.len();
            let points = window.iter().map(|p| {
                (
                    shards[p.slot].db.get().map(Rc::as_ref),
                    &p.key,
                    p.hash,
                    p.ordinal,
                    p.index,
                )
            });
            if DB::try_scatter(points, &mut out)? {
                if out.len() % 64 == 0 {
                    clockworker::yield_maybe().await;
                }
                continue;
            }
            // An unopened shard, unsupported layout or tag collision
            // needs the ordinary path. Discard any partial window first.
            out.truncate(start);
        }
        let mut misses = Vec::new();
        for p in window {
            let slot = &shards[p.slot];
            if slot.needs_open(false) {
                // Finish all started recoveries even if a peer fails. Dropping
                // an open midway could interrupt manifest publication.
                let cold = window
                    .iter()
                    .map(|p| &shards[p.slot])
                    .filter(|s| s.needs_open(false))
                    .map(|s| s.resolve(false));
                for result in futures::future::join_all(cold).await {
                    result?;
                }
            }
            let Some(db) = slot.db.get() else {
                out.push((p.index, None));
                continue;
            };
            if let Some(value) = db.try_resident(&p.key, p.hash, p.ordinal) {
                out.push((p.index, value?));
            } else {
                misses.push(async move {
                    let value = db.get_hashed(&p.key, p.hash, p.ordinal).await?;
                    Ok::<_, GravelError>((p.index, value))
                });
            }
        }
        if misses.len() == 1 {
            out.push(misses.pop().unwrap().await?);
        } else if !misses.is_empty() {
            let reads = futures::future::try_join_all(misses);
            out.extend(crate::disk::batch::drive(reads).await?);
        }
        if out.len() % 64 == 0 {
            clockworker::yield_maybe().await;
        }
    }
    Ok(out)
}
