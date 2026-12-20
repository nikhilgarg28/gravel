use crate::disk::DiskTable;
use crate::error::{GravelError, GravelResult};
use crate::links::Runs;
use crate::manifest::ManifestData;
use crate::memtable::{Memtable, Wal};
use crate::options::DBOptions;
use crate::table::{Table, TableId, Value, WriteBatch};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::fs;
use tokio::sync::{Mutex, RwLock};

/// A single owner per directory. Share a DB with Arc across callers.
pub struct DB(Arc<Inner>);

pub(crate) struct DirectoryLock(std::fs::File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // On Unix a concurrent fork can briefly hold another copy of the
        // open file description until exec. Closing just our descriptor
        // would then leave the lock held after the last owner returned.
        // Closing the file still provides a fallback if unlock fails.
        let _ = self.0.unlock();
    }
}

#[cfg(test)]
mod immutable;
mod trim;

struct Inner {
    track_hits: bool,
    point_only: bool,
    writer: Mutex<Writer>,
    // Serialize builds in seal order without holding the writer lock during compression.
    builder: Mutex<()>,
    view: RwLock<View>,
    _lock: DirectoryLock,
}

pub(crate) enum Condition {
    Always,
    Matches(Option<Bytes>),
}

struct Writer {
    manifest: ManifestData,
    wal: Wal,
    wal_bytes: u64,
    pending: VecDeque<(Arc<Memtable>, u32)>,
    failure: Option<String>,
}

struct View {
    active: Memtable,
    sealed: Arc<VecDeque<Arc<Memtable>>>,
    runs: Arc<Runs>,
}

impl View {
    // A tombstone or expired value is still a definitive answer.
    fn memory(&self, key: &Bytes, hash: u64, ordinal: u64) -> Option<crate::Value> {
        self.active.lookup(key, hash, ordinal).or_else(|| {
            self.sealed
                .iter()
                .rev()
                .find_map(|m| m.lookup(key, hash, ordinal))
        })
    }
}

impl DB {
    pub(crate) fn validate(options: &DBOptions) -> Result<()> {
        ensure!(
            (1..=u16::MAX as u64).contains(&options.num_partitions),
            "invalid partition count"
        );
        ensure!(
            options.max_memtables >= 2 && u32::try_from(options.max_memtables).is_ok(),
            "need space for an active and sealed memtable"
        );
        ensure!(
            options.wal_fsync_interval_ms != Some(0),
            "zero WAL sync interval"
        );
        ensure!(
            !options.blocks.point_index || options.blocks.compression == crate::Compression::Raw,
            "point indexes require raw blocks"
        );
        if options.point_only {
            ensure!(options.mmap, "point-only databases require open_mmap");
            ensure!(
                !options.link_runs
                    && !options.blocks.point_index
                    && options.blocks.compression == crate::Compression::Raw,
                "point-only databases require unlinked raw buckets"
            );
        }
        ensure!(options.blocks.target_bytes > 0, "zero block target");
        ensure!(
            zstd::compression_level_range().contains(&options.blocks.zstd_level),
            "invalid zstd level"
        );
        if let crate::Compaction::Tiered {
            fan_in,
            max_input_bytes,
        } = options.compaction
        {
            ensure!((2..=64).contains(&fan_in), "fan_in must be in 2..=64");
            ensure!(
                (1..=2u64 << 30).contains(&max_input_bytes),
                "merge ceiling must be in 1..=2 GiB"
            );
        }
        if let Some(limits) = options.cache_limits {
            ensure!(
                limits.max_runs > 0 && limits.max_bytes > 0,
                "zero cache limit"
            );
        }
        Ok(())
    }

    pub(crate) async fn lock_directory(dir: &std::path::Path) -> Result<DirectoryLock> {
        let dir = dir.to_owned();
        crate::IoBackend::opening(move || Self::lock_directory_sync(&dir)).await?
    }

    pub(crate) fn lock_directory_sync(dir: &std::path::Path) -> Result<DirectoryLock> {
        std::fs::create_dir_all(dir)?;
        let lock = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        lock.try_lock()
            .context("database directory already in use")?;
        Ok(DirectoryLock(lock))
    }

    /// Map immutable run data for direct reads. A page fault can block the
    /// calling thread. Returned slices can retain entire retired files.
    ///
    /// # Safety
    /// No other code or process may modify or truncate a published data or index file
    /// while it can be mapped, including after close until all reads finish
    /// and every returned slice is dropped. Removing a file by unlink is safe.
    pub async unsafe fn open_mmap(mut options: DBOptions) -> Result<Self> {
        options.mmap = true;
        Self::open(options).await
    }

    /// Open a new or existing database. Partition count is fixed at creation.
    pub async fn open(options: DBOptions) -> Result<Self> {
        Self::validate(&options)?;
        let dir = &options.data_dir;
        let lock = Self::lock_directory(dir).await?;
        ensure!(
            !crate::IoBackend::exists(&dir.join("SHARDS")).await?,
            "use ShardedDB for this directory"
        );
        let mut runs = Runs::default();
        let mut pending = VecDeque::new();
        let recovered = ManifestData::load(&options).await?;
        let (mut manifest, wal, wal_bytes, active) = if let Some(manifest) = recovered {
            // Read oldest first. A record-high level can be the bottom
            // even after skipped files. Decode those candidates directly
            // as offsets, then restore displaced ones after FIFO trimming.
            let mut deepest = None;
            for &id in &manifest.table_ids {
                let table = DiskTable::recover(id, &options, deepest)
                    .await
                    .with_context(|| format!("opening table {id}"))?;
                ensure!(
                    table.partitions() == options.num_partitions,
                    "table partition count mismatch"
                );
                deepest = Some(table.level.max(deepest.unwrap_or(0)));
                runs.push(table);
            }
            let mut crc = manifest.cumulative_crc32;
            for &id in &manifest.sealed_memtable_ids {
                let (entries, end_crc) = Wal::open(dir.join(format!("{id}.wal")), crc).await?;
                let mut sealed = Memtable::new(id, options.num_partitions);
                ensure!(
                    !options.point_only || entries.iter().all(|e| e.1 == 0),
                    "unexpected WAL ordinal"
                );
                sealed.apply(entries);
                let sealed = Arc::new(sealed);
                pending.push_back((sealed, end_crc));
                crc = end_crc;
            }
            let id = manifest.active_memtable_id.context("missing active WAL")?;
            let (wal, entries, bytes) = Wal::resume(
                dir.join(format!("{id}.wal")),
                crc,
                options.wal_fsync_interval_ms,
            )
            .await?;
            let mut active = Memtable::new(id, options.num_partitions);
            ensure!(
                !options.point_only || entries.iter().all(|e| e.1 == 0),
                "unexpected WAL ordinal"
            );
            active.apply(entries);
            (manifest, wal, bytes, active)
        } else {
            let mut files = fs::read_dir(dir).await?;
            while let Some(file) = files.next_entry().await? {
                let name = file.file_name();
                let name = name.to_string_lossy();
                ensure!(
                    !name.ends_with(".grvl") && (!name.ends_with(".wal") || name == "1.wal"),
                    "missing manifest for existing database"
                );
            }
            let id = TableId::from_u64(1);
            let manifest = ManifestData {
                version: if options.point_only { 4 } else { 2 },
                options: options.clone(),
                table_ids: Vec::new(),
                active_memtable_id: Some(id),
                sealed_memtable_ids: Vec::new(),
                cumulative_crc32: 0,
                next_table_id: 2,
            };
            // An interrupted initial creation may leave an empty WAL. Never
            // overwrite existing records when the manifest is missing.
            let path = dir.join("1.wal");
            let wal = if fs::try_exists(&path).await? {
                ensure!(
                    fs::metadata(&path).await?.len() == 8,
                    "missing manifest for existing WAL"
                );
                Wal::resume(path, 0, options.wal_fsync_interval_ms).await?.0
            } else {
                Wal::create(path, 0, options.wal_fsync_interval_ms).await?
            };
            manifest.publish().await?;
            (manifest, wal, 0, Memtable::new(id, options.num_partitions))
        };
        let retired = runs.trim(options.cache_limits);
        runs.reconcile(&options).await?;
        if retired != 0 {
            manifest.table_ids.drain(..retired);
            manifest.publish().await?;
        }
        {
            // After a crash there can be holes anywhere in the table ID
            // sequence. An unpublished output may have the next free ID.
            let live: std::collections::HashSet<_> = manifest.table_ids.iter().copied().collect();
            let mut files = fs::read_dir(dir).await?;
            while let Some(file) = files.next_entry().await? {
                let name = file.file_name();
                let Some((prefix, suffix)) = name.to_str().and_then(|n| n.split_once('.')) else {
                    continue;
                };
                let Ok(n) = prefix.parse::<u64>() else {
                    continue;
                };
                if n == 0 || n > manifest.next_table_id || prefix != n.to_string() {
                    continue;
                }
                let stale = match suffix {
                    "index.grvl" | "data.grvl" => !live.contains(&TableId::from_u64(n)),
                    "wal" => {
                        n < manifest
                            .sealed_memtable_ids
                            .first()
                            .or(manifest.active_memtable_id.as_ref())
                            .unwrap()
                            .as_u64()
                    }
                    _ => false,
                };
                if stale {
                    fs::remove_file(file.path()).await?;
                }
            }
        }
        // No builders can be active while opening under the directory lock.
        // An interrupted rewrite may have stopped before either final rename.
        let staging = dir.join("tmp");
        if fs::symlink_metadata(&staging)
            .await
            .is_ok_and(|m| m.is_dir())
        {
            let mut files = fs::read_dir(staging).await?;
            while let Some(file) = files.next_entry().await? {
                let name = file.file_name();
                let Some((prefix, suffix)) = name.to_str().and_then(|n| n.split_once('.')) else {
                    continue;
                };
                if matches!(suffix, "index.grvl" | "data.grvl")
                    && uuid::Uuid::parse_str(prefix).is_ok_and(|id| id.to_string() == prefix)
                    && file.file_type().await?.is_file()
                {
                    fs::remove_file(file.path()).await?;
                }
            }
        }
        let sealed = Arc::new(pending.iter().map(|(m, _)| m.clone()).collect());
        let db = Self(Arc::new(Inner {
            point_only: options.point_only,
            track_hits: options.cache_limits.is_some(),
            writer: Mutex::new(Writer {
                manifest,
                wal,
                wal_bytes,
                pending,
                failure: None,
            }),
            builder: Mutex::new(()),
            view: RwLock::new(View {
                active,
                sealed,
                runs: Arc::new(runs),
            }),
            _lock: lock,
        }));
        // Complete interrupted builds before accepting more writes.
        db.0.drain().await?;
        Ok(db)
    }

    /// Published immutable runs, oldest first. Reading these counters never
    /// forces publication or reads index pages from disk.
    pub async fn run_stats(&self) -> Vec<crate::RunStats> {
        self.0.view.read().await.runs.stats()
    }

    // Called only after the owner has drained foreground requests. Wait for
    // sealed tables, but leave the active memtable recoverable in its WAL.
    pub(crate) async fn shutdown(&self) -> GravelResult<()> {
        self.0.drain().await?;
        let mut writer = self.0.writer.lock().await;
        writer.check()?;
        if writer.wal_bytes != 0 {
            let result = writer.wal.flush().await;
            writer.record(result)?;
        }
        Ok(())
    }

    /// Sync all prior writes and wait for their publication as immutable tables.
    pub async fn flush(&self) -> GravelResult<()> {
        let db = self.0.clone();
        crate::sharded::background(async move {
            {
                let mut writer = db.writer.lock().await;
                writer.check()?;
                if writer.wal_bytes > 0 {
                    let result = writer.seal(&db.view).await;
                    writer.record(result)?;
                }
            }
            db.drain().await
        })
        .await
        .map_err(anyhow::Error::from)??;
        Ok(())
    }

    /// Flush and rewrite all runs into one table. Working memory includes
    /// the largest partition. For disposable FIFO caches use flush instead.
    pub async fn compact(&self) -> GravelResult<()> {
        let db = self.0.clone();
        crate::sharded::background(async move { db.publish(true).await })
            .await
            .context("compaction task stopped")??;
        Ok(())
    }

    /// Look up the value for a plain key.
    pub async fn get_key(&self, key: &Bytes) -> GravelResult<Option<Bytes>> {
        self.get(key, 0).await
    }

    pub async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Bytes>> {
        self.get_hashed(key, crate::utils::hash(key), ordinal).await
    }

    #[inline]
    fn materialize(&self, run: &DiskTable, value: crate::Value) -> Option<Bytes> {
        let data = value.into_data();
        if data.is_some() {
            self.track_hit(run);
        }
        data
    }

    #[inline]
    fn track_hit(&self, run: &DiskTable) {
        if self.0.track_hits {
            run.last_use.store(
                crate::disk::timestamp(std::time::SystemTime::now()),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
    }

    // Resolve memory, mapped row indexes and definitive misses without a
    // task per point. Other candidates continue through the async path.
    pub(crate) fn try_resident(
        &self,
        key: &Bytes,
        hash: u64,
        ordinal: u64,
    ) -> Option<GravelResult<Option<Bytes>>> {
        if self.0.point_only && ordinal != 0 {
            return Some(Err(GravelError::PointOnly));
        }
        let view = self.0.view.try_read().ok()?;
        if let Some(v) = view.memory(key, hash, ordinal) {
            return Some(Ok(v.into_data()));
        }
        if let Some(t) = view.runs.single()
            && let Some(result) = t.point(key, hash, ordinal)
        {
            return Some(result.map(|v| v.and_then(|v| self.materialize(t, v))));
        }
        for run in view.runs.candidates(hash) {
            match run.filtered_point(key, hash, ordinal)? {
                Ok(Some(v)) => return Some(Ok(self.materialize(run, v))),
                Ok(None) => continue,
                Err(e) => return Some(Err(e)),
            }
        }
        Some(Ok(None))
    }

    // Like try_ordered_window, but scatter reads can touch a different
    // view per point. Pin just the run sets across the two passes. There
    // are no locks held during mapped row verification.
    pub(crate) fn try_scatter<'a>(
        points: impl ExactSizeIterator<Item = (Option<&'a DB>, &'a Bytes, u64, u64, usize)>,
        out: &mut Vec<(usize, Option<Bytes>)>,
    ) -> GravelResult<bool> {
        const WIDTH: usize = crate::disk::batch::WIDTH;
        assert!(points.len() <= WIDTH);
        let mut pins = [const { None }; WIDTH];
        let mut pending = [None; WIDTH];
        for ((db, key, hash, ordinal, index), (pin, slot)) in
            points.zip(pins.iter_mut().zip(pending.iter_mut()))
        {
            let Some(db) = db else { return Ok(false) };
            let Ok(view) = db.0.view.try_read() else {
                return Ok(false);
            };
            if let Some(value) = view.memory(key, hash, ordinal) {
                out.push((index, value.into_data()));
                continue;
            }
            let runs = pin.insert(view.runs.clone());
            drop(view);
            for run in runs.candidates(hash) {
                match run.row_probe(hash, ordinal) {
                    None => return Ok(false),
                    Some(None) => continue,
                    Some(Some(hit)) => {
                        hit.prefetch();
                        *slot = Some((db, key, ordinal, index, run, hit));
                        break;
                    }
                }
            }
            if slot.is_none() {
                out.push((index, None));
            }
        }
        for (db, key, ordinal, index, run, hit) in pending.into_iter().flatten() {
            let Some(value) = hit.read(key, ordinal)? else {
                return Ok(false);
            };
            out.push((index, db.materialize(run, value)));
        }
        Ok(true)
    }

    // Resolve a bounded window in two passes. Stage only the newest
    // matching candidate. No read guard survives a data access or await.
    // Re-run the ordinary path if a candidate layout is unsupported or
    // the complete key rejects a tag collision.
    pub(crate) fn try_ordered_window(
        &self,
        points: &[(Bytes, u64)],
        hashes: &[u64],
        out: &mut [Option<Bytes>],
    ) -> GravelResult<bool> {
        let Ok(view) = self.0.view.try_read() else {
            return Ok(false);
        };
        let runs = view.runs.clone();
        let mut pending = [None; crate::disk::batch::WIDTH];
        for (i, ((key, ordinal), &hash)) in points.iter().zip(hashes).enumerate() {
            if let Some(value) = view.memory(key, hash, *ordinal) {
                out[i] = value.into_data();
                continue;
            }
            for run in runs.candidates(hash) {
                match run.row_probe(hash, *ordinal) {
                    None => return Ok(false),
                    Some(None) => continue,
                    Some(Some(hit)) => {
                        hit.prefetch();
                        pending[i] = Some((run, hit));
                        break;
                    }
                }
            }
        }
        drop(view);
        for (i, (key, ordinal)) in points.iter().enumerate() {
            if let Some((run, hit)) = pending[i] {
                let Some(value) = hit.read(key, *ordinal)? else {
                    return Ok(false);
                };
                out[i] = self.materialize(run, value);
            }
        }
        Ok(true)
    }

    pub(crate) async fn get_hashed(
        &self,
        key: &Bytes,
        hash: u64,
        ordinal: u64,
    ) -> GravelResult<Option<Bytes>> {
        if self.0.point_only && ordinal != 0 {
            return Err(GravelError::PointOnly);
        }
        let runs = {
            let view = self.0.view.read().await;
            if let Some(v) = view.memory(key, hash, ordinal) {
                return Ok(v.into_data());
            }
            view.runs.clone()
        };
        if let Some(t) = runs.single()
            && let Some(result) = t.point(key, hash, ordinal)
        {
            return result.map(|v| v.and_then(|v| self.materialize(t, v)));
        }
        for run in runs.candidates(hash) {
            if let Some(value) = run.lookup(key, hash, ordinal).await? {
                return Ok(self.materialize(run, value));
            }
        }
        Ok(None)
    }

    // Resolve against exactly the runs captured with the memtables.
    // Return markers too: a hidden row still stops the search.
    async fn lookup_pinned<'a>(
        runs: &'a Runs,
        key: &Bytes,
        hash: u64,
        ordinal: u64,
    ) -> GravelResult<Option<(&'a DiskTable, Value)>> {
        for run in runs.candidates(hash) {
            if let Some(value) = run.lookup(key, hash, ordinal).await? {
                return Ok(Some((run, value)));
            }
        }
        Ok(None)
    }

    /// Read one shard at one instant, including TTLs. Preserves input
    /// order, duplicates and misses. No read lock is held over disk I/O.
    pub async fn read_batch(&self, points: &[(Bytes, u64)]) -> GravelResult<Vec<Option<Bytes>>> {
        if self.0.point_only && points.iter().any(|p| p.1 != 0) {
            return Err(GravelError::PointOnly);
        }
        let mut out = Vec::with_capacity(points.len());
        let mut missing = Vec::new();
        let (runs, now) = {
            let view = self.0.view.read().await;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            for (index, (key, ord)) in points.iter().enumerate() {
                let hash = crate::utils::hash(key);
                match view.memory(key, hash, *ord) {
                    Some(v) => out.push(v.into_data_at(now)),
                    None => {
                        out.push(None);
                        missing.push((index, hash));
                    }
                }
            }
            (view.runs.clone(), now)
        };
        // Keep one snapshot across every I/O window. Share block reads
        // without holding up writers while the disk is busy.
        for window in missing.chunks(crate::disk::batch::WIDTH) {
            let reads = window.iter().map(|&(index, hash)| {
                let (key, ord) = &points[index];
                Self::lookup_pinned(&runs, key, hash, *ord)
            });
            let rows = crate::disk::batch::drive(futures::future::try_join_all(reads)).await?;
            for (&(index, _), row) in window.iter().zip(rows) {
                if let Some((run, v)) = row {
                    out[index] = v.into_data_at(now);
                    if out[index].is_some() {
                        self.track_hit(run);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Both endpoints are inclusive. Resolve shadowing before applying the limit.
    pub async fn scan(
        &self,
        key: &Bytes,
        min: u64,
        max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Bytes)>> {
        if self.0.point_only {
            return Err(GravelError::PointOnly);
        }
        if min > max || limit == Some(0) {
            return Ok(Vec::new());
        }
        let hash = crate::utils::hash(key);
        let (mut rows, sealed, runs) = {
            let view = self.0.view.read().await;
            let active = view.active.range(key, hash, min, max, None);
            (
                BTreeMap::from_iter(active),
                view.sealed.clone(),
                view.runs.clone(),
            )
        };
        for run in sealed.iter().rev() {
            for (ord, value) in run.range(key, hash, min, max, None) {
                rows.entry(ord).or_insert(value);
            }
        }
        for run in runs.candidates(hash) {
            for (ord, value) in run.range(key, hash, min, max, None).await? {
                rows.entry(ord).or_insert(value);
            }
        }
        Ok(rows
            .into_iter()
            .filter_map(|(k, v)| v.data().map(|b| (k, b)))
            .take(limit.unwrap_or(usize::MAX))
            .collect())
    }
}

impl Writer {
    fn check(&self) -> Result<()> {
        if let Some(err) = &self.failure {
            anyhow::bail!("reopen database after persistence failure: {err}");
        }
        Ok(())
    }

    // An I/O failure can have an ambiguous outcome (e.g. directory fsync
    // after rename). Never append another batch based on uncertain state.
    fn record<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(err) = &result {
            self.failure = Some(format!("{err:#}"));
        }
        result
    }

    async fn seal(&mut self, view: &RwLock<View>) -> Result<()> {
        let crc = self.wal.flush().await?;
        let mut next = self.manifest.clone();
        let old = next.active_memtable_id.context("missing active WAL")?;
        let options = &next.options;
        let id = TableId::from_u64(next.next_table_id);
        let path = options.data_dir.join(format!("{id}.wal"));
        // If the last process died between creating this WAL and publishing
        // the new manifest, no writes could have reached it.
        if fs::try_exists(&path).await? {
            ensure!(
                fs::metadata(&path).await?.len() <= 8,
                "unexpected nonempty future WAL"
            );
            fs::remove_file(&path).await?;
        }
        let wal = Wal::create(path, crc, options.wal_fsync_interval_ms).await?;
        next.next_table_id = next
            .next_table_id
            .checked_add(1)
            .context("table IDs exhausted")?;
        next.active_memtable_id = Some(id);
        next.sealed_memtable_ids.push(old);
        next.publish().await?;
        let mut view = view.write().await;
        let sealed = Arc::new(std::mem::replace(
            &mut view.active,
            Memtable::new(id, options.num_partitions),
        ));
        Arc::make_mut(&mut view.sealed).push_back(sealed.clone());
        self.pending.push_back((sealed, crc));
        self.wal = wal;
        self.wal_bytes = 0;
        self.manifest = next;
        Ok(())
    }
}

impl Inner {
    async fn drain(&self) -> Result<()> {
        self.publish(false).await
    }

    // The builder serializes publication, while WAL rotation can continue.
    // Reserve a fresh ID. The manifest still names every input until the
    // entire replacement pair and the new manifest are durable.
    async fn merge_tier(
        &self,
        current: Arc<Runs>,
        span: std::ops::Range<usize>,
        options: DBOptions,
    ) -> Result<()> {
        let id = {
            let mut writer = self.writer.lock().await;
            writer.check()?;
            let id = writer.manifest.next_table_id;
            writer.manifest.next_table_id = id.checked_add(1).context("table ID exhausted")?;
            TableId::from_u64(id)
        };
        let inputs: Vec<_> = current
            .tables()
            .skip(span.start)
            .take(span.len())
            .cloned()
            .collect();
        let bottom_index =
            current.promotion_is_bottom(span.start, inputs[0].level.saturating_add(1));
        let empty = Memtable::new(id, options.num_partitions);
        let dir = &options.data_dir;
        DiskTable::build_from(
            dir.clone(),
            id,
            &empty,
            crate::disk::Build::Tier {
                inputs,
                bottom: span.start == 0,
            },
            options.blocks,
            options.point_only,
        )
        .await?;
        let table = DiskTable::open_for_db(id, &options, bottom_index).await?;
        let mut replacement = current.replace(span.clone(), table);
        replacement.reconcile(&options).await?;
        let retired = {
            let mut writer = self.writer.lock().await;
            writer.check()?;
            let mut next = writer.manifest.clone();
            next.version = next.version.max(3);
            let retired: Vec<_> = next.table_ids.splice(span, [id]).collect();
            writer.record(next.publish().await)?;
            self.view.write().await.runs = Arc::new(replacement);
            writer.manifest = next;
            retired
        };
        drop(current);
        for old in retired {
            for suffix in ["index.grvl", "data.grvl"] {
                fs::remove_file(dir.join(format!("{old}.{suffix}"))).await?;
            }
        }
        Ok(())
    }

    async fn publish(&self, mut compact: bool) -> Result<()> {
        let _builder = self.builder.lock().await;
        let mut after_flush = false;
        loop {
            let mut rewrite = false;
            let (sealed, crc, options) = {
                let mut writer = self.writer.lock().await;
                writer.check()?;
                if !compact && (after_flush || writer.pending.is_empty()) {
                    let current = self.view.read().await.runs.clone();
                    if let Some(span) = current.plan(&writer.manifest.options) {
                        let options = writer.manifest.options.clone();
                        drop(writer);
                        let result = self.merge_tier(current, span, options).await;
                        self.writer.lock().await.record(result)?;
                        after_flush = false;
                        tokio::task::yield_now().await;
                        continue;
                    }
                }
                if compact {
                    ensure!(
                        writer.manifest.options.cache_limits.is_none(),
                        "compaction changes FIFO cache ordering"
                    );
                    if writer.pending.is_empty() {
                        if writer.manifest.table_ids.is_empty() && writer.wal_bytes == 0 {
                            return Ok(());
                        }
                        // Reserve a fresh output ID by sealing even an empty log.
                        // Until the replacement is durable, recovery can simply
                        // replay this seal as a normal flush over the old runs.
                        let result = writer.seal(&self.view).await;
                        writer.record(result)?;
                        rewrite = true;
                        compact = false;
                    }
                }
                let Some((sealed, crc)) = writer.pending.front() else {
                    return Ok(());
                };
                (sealed.clone(), *crc, writer.manifest.options.clone())
            };
            let dir = options.data_dir.clone();
            after_flush = true;
            let id = sealed.id;
            let current = self.view.read().await.runs.clone();
            let result = async {
                if rewrite {
                    DiskTable::build_from(
                        dir.clone(),
                        id,
                        &sealed,
                        crate::disk::Build::Full(&current),
                        options.blocks,
                        options.point_only,
                    )
                    .await?;
                } else {
                    DiskTable::build_from(
                        dir.clone(),
                        id,
                        &sealed,
                        crate::disk::Build::Flush,
                        options.blocks,
                        options.point_only,
                    )
                    .await?;
                }
                DiskTable::open_for_db(id, &options, rewrite || current.tables().next().is_none())
                    .await
            }
            .await;
            // Only the builder mutates immutable runs. Assemble the next
            // snapshot without holding either lock during filter interleaving.
            let mut runs = if rewrite {
                Runs::default()
            } else {
                current.as_ref().clone()
            };
            drop(current);

            let disk = match result {
                Ok(table) => table,
                Err(err) => return self.writer.lock().await.record(Err(err)),
            };
            runs.push(disk);
            let evicted = runs.trim(options.cache_limits);
            // Appending level zero cannot displace a surviving bottom.
            if evicted != 0 {
                if let Err(err) = runs.reconcile(&options).await {
                    return self.writer.lock().await.record(Err(err));
                }
            }
            let mut writer = self.writer.lock().await;
            writer.check()?;
            // Writes may have rotated more WALs during the build. Start from
            // the current manifest, never the one at build start.
            let mut next = writer.manifest.clone();
            let retired = if rewrite {
                next.table_ids.len()
            } else {
                evicted
            };
            next.table_ids.push(id);
            let obsolete: Vec<_> = next.table_ids.drain(..retired).collect();
            next.sealed_memtable_ids.remove(0);
            next.cumulative_crc32 = crc;
            writer.record(next.publish().await)?;
            {
                let mut view = self.view.write().await;
                view.runs = Arc::new(runs);
                Arc::make_mut(&mut view.sealed).pop_front();
            }
            writer.manifest = next;
            writer.pending.pop_front();
            drop(writer);
            // Publication is durable. Readers that pinned the old snapshot
            // still own open file descriptors, even after unlink.
            for table in obsolete {
                for kind in ["index", "data"] {
                    let path = dir.join(format!("{table}.{kind}.grvl"));
                    if let Err(err) = fs::remove_file(&path).await {
                        return self.writer.lock().await.record(Err(err.into()));
                    }
                }
            }
            // No reachable manifest needs this log anymore.
            if let Err(err) = fs::remove_file(dir.join(format!("{id}.wal"))).await {
                eprintln!("failed to remove obsolete WAL {id}: {err}");
            }
        }
    }
}

#[async_trait::async_trait]
impl Table for DB {
    fn id(&self) -> TableId {
        TableId::from_u64(0)
    }

    async fn update(&self, batch: WriteBatch) -> GravelResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.commit(batch, Condition::Always).await.map(|_| ())
    }
}

impl DB {
    /// Replace a plain key if its value equals expected. None means
    /// absence for expected and deletion for replacement.
    pub async fn cas(
        &self,
        key: Bytes,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> GravelResult<bool> {
        self.cas_at(key, 0, expected, replacement).await
    }

    /// Compare a single (key, ordinal) under the same writer lock as
    /// update. A mismatch returns false without appending a WAL frame.
    pub async fn cas_at(
        &self,
        key: Bytes,
        ordinal: u64,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> GravelResult<bool> {
        self.commit(
            WriteBatch::replacement(key, ordinal, replacement),
            Condition::Matches(expected),
        )
        .await
    }

    pub(crate) async fn commit(&self, batch: WriteBatch, guard: Condition) -> GravelResult<bool> {
        batch.validate(self.0.point_only)?;
        let db = self.0.clone();
        // Once submitted, a caller dropping its future cannot strand a partial
        // WAL append or a half-applied rotation in a still-live database.
        tokio::spawn(async move {
            let mut writer = db.writer.lock().await;
            writer.check()?;
            // The writer serializes all view changes. Only expiring
            // records can change visibility while the WAL is in flight.
            let mut fenced = None;
            if let Condition::Matches(expected) = guard {
                let (key, ordinal, _) = &batch.entries()[0];
                let hash = crate::utils::hash(key);
                let (memory, runs) = {
                    let view = db.view.read().await;
                    (view.memory(key, hash, *ordinal), view.runs.clone())
                };
                let current = match memory {
                    Some(v) => Some(v),
                    None => Self::lookup_pinned(&runs, key, hash, *ordinal)
                        .await?
                        .map(|(_, v)| v),
                };
                if matches!(
                    current,
                    Some(Value::Data {
                        expiry: Some(_),
                        ..
                    })
                ) {
                    fenced = Some(db.view.write().await);
                }
                if current.and_then(Value::into_data) != expected {
                    return Ok(false);
                }
            }
            let opts = &writer.manifest.options;
            if writer.pending.len() + 1 >= opts.max_memtables {
                return Err(GravelError::WritesThrottled {
                    max_memtables: opts.max_memtables,
                });
            }
            let threshold = opts.max_memtable_size;
            let result = writer.wal.write_batch(&batch).await;
            let bytes = writer.record(result)?;
            writer.wal_bytes += bytes;
            // The WAL has consumed the batch. Transfer ownership without
            // promoting unique Bytes buffers to shared allocations.
            {
                let mut view = match fenced {
                    Some(view) => view,
                    None => db.view.write().await,
                };
                view.active.apply(batch.into_entries());
            }
            if writer.wal_bytes >= threshold {
                let result = writer.seal(&db.view).await;
                writer.record(result)?;
                if writer.pending.len() == 1 {
                    let worker = db.clone();
                    drop(crate::sharded::background(async move {
                        if let Err(err) = worker.drain().await {
                            eprintln!("Gravel flush failed: {err:#}");
                        }
                    }));
                }
            }
            Ok(true)
        })
        .await
        .map_err(anyhow::Error::from)?
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn directory_handoff_with_a_duplicated_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let owner = DB::lock_directory(dir.path()).await.unwrap();
        // Model a descriptor copied during a concurrent process launch.
        let duplicate = owner.0.try_clone().unwrap();
        assert!(DB::lock_directory(dir.path()).await.is_err());
        drop(owner);
        let next = DB::lock_directory(dir.path()).await.unwrap();
        drop(duplicate);
        assert!(DB::lock_directory(dir.path()).await.is_err());
        drop(next);
        DB::lock_directory(dir.path()).await.unwrap();
    }
}
