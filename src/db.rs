use crate::error::{GravelError, GravelResult};
use crate::manifest::Manifest;
use crate::memtable::Memtable;
use crate::options::DBOptions;
use crate::table::{GravelTable, ROTable, Table, TableId, Value};
use anyhow::Result;
use bytes::Bytes;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};

pub struct DB {
    id: TableId,
    // No overall lock - each structure has its own lock
    // Lock ordering for multi-structure operations: active -> sealed -> tables
    active: Arc<RwLock<Memtable>>,
    sealed: Arc<RwLock<VecDeque<Memtable>>>, // newest is at index 0
    tables: Arc<RwLock<VecDeque<Arc<dyn ROTable>>>>, // newest is at index 0
    options: DBOptions,
    manifest_path: PathBuf,
    manifest: Arc<RwLock<Manifest>>,
    pending_table_builds: Arc<RwLock<VecDeque<(TableId, TableId)>>>, // (memtable_id, gravel_table_id) in order
    persistence_tx: mpsc::Sender<(TableId, TableId)>, // (memtable_id, gravel_table_id)
    persistence_rx: mpsc::Receiver<(TableId, TableId)>, // (memtable_id, gravel_table_id)
}

impl DB {
    /// Create a new DB instance
    pub async fn open(options: DBOptions) -> Result<Self> {
        let (persistence_tx, persistence_rx) = mpsc::channel(100);
        let dir = options.data_dir.clone();
        let manifest_path = dir.join("manifest");

        // Load or create manifest
        let manifest = if manifest_path.exists() {
            Manifest::read(&manifest_path).await?
        } else {
            // Create new manifest
            let new_manifest = Manifest::new(options.clone());
            Manifest::write(&manifest_path, &new_manifest).await?;
            new_manifest
        };

        // Load table IDs from manifest and open GravelTables
        let mut tables = VecDeque::new();
        for table_id in manifest.table_ids.iter() {
            if let Ok(gravel_table) = GravelTable::open(*table_id, dir.clone()).await {
                tables.push_front(Arc::new(gravel_table) as Arc<dyn ROTable>);
            }
        }

        // Get manifest's cumulative_crc32 (committed state)
        let manifest_crc32 = manifest.cumulative_crc32;

        // Replay WAL files for sealed memtables (in order)
        let mut sealed_memtables = VecDeque::new();
        let mut last_wal_crc32 = manifest_crc32;

        for sealed_id in manifest.sealed_memtable_ids.iter() {
            let wal_path = dir.join(format!("{}.wal", sealed_id.as_u64()));
            if wal_path.exists() {
                // Open WAL and parse all entries
                let (entries, final_crc32) =
                    crate::memtable::WAL::open(wal_path, last_wal_crc32).await?;

                // Build memtable from replayed entries
                let memtable = Memtable::open_with_crc32(
                    *sealed_id,
                    dir.clone(),
                    options.num_partitions,
                    last_wal_crc32,
                )
                .await?;
                // Apply entries to memtable
                memtable.apply_replayed_entries(entries).await?;
                last_wal_crc32 = final_crc32;
                sealed_memtables.push_front(memtable);
            }
        }

        // Create active memtable
        let active_id = manifest
            .active_memtable_id
            .unwrap_or_else(|| TableId::new());
        let active_memtable = Memtable::open_with_crc32(
            active_id,
            dir.clone(),
            options.num_partitions,
            last_wal_crc32,
        )
        .await?;
        // TODO: Initialize WAL with initial_crc32 (last_wal_crc32 or manifest_crc32)

        let db = DB {
            id: TableId::new(),
            active: Arc::new(RwLock::new(active_memtable)),
            sealed: Arc::new(RwLock::new(sealed_memtables)),
            tables: Arc::new(RwLock::new(tables)),
            options: options.clone(),
            manifest_path,
            manifest: Arc::new(RwLock::new(manifest)),
            pending_table_builds: Arc::new(RwLock::new(VecDeque::new())),
            persistence_tx,
            persistence_rx,
        };

        // Start background tasks - move receiver into listener
        let mut db_mut = db;
        let persistence_rx = std::mem::replace(&mut db_mut.persistence_rx, {
            let (_, rx) = mpsc::channel(100);
            rx
        });
        db_mut.start_persistence_listener(persistence_rx);
        let db = db_mut;
        if let Some(interval_ms) = options.wal_fsync_interval_ms {
            db.start_wal_flusher(interval_ms);
        }

        Ok(db)
    }

    /// Start background task for periodic WAL flushing (only for active memtable)
    pub fn start_wal_flusher(&self, interval_ms: u64) -> tokio::task::JoinHandle<()> {
        let active = self.active.clone();
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(tokio::time::Duration::from_millis(interval_ms));
            loop {
                interval.tick().await;
                let active_guard = active.read().await;
                if let Err(e) = active_guard.wal().flush().await {
                    eprintln!("Failed to flush WAL: {}", e);
                }
            }
        })
    }

    /// Start the background task that listens for completed persistence tasks
    pub fn start_persistence_listener(
        &self,
        mut persistence_rx: mpsc::Receiver<(TableId, TableId)>,
    ) -> tokio::task::JoinHandle<()> {
        let sealed = self.sealed.clone();
        let tables = self.tables.clone();
        let data_dir = self.options.data_dir.clone();
        let manifest = self.manifest.clone();
        let manifest_path = self.manifest_path.clone();
        let pending_table_builds = self.pending_table_builds.clone();

        tokio::spawn(async move {
            while let Some((memtable_id, gravel_table_id)) = persistence_rx.recv().await {
                // Update pending builds queue with the actual gravel_table_id
                {
                    let mut pending_guard = pending_table_builds.write().await;
                    if let Some(entry) = pending_guard
                        .iter_mut()
                        .find(|(mid, _)| *mid == memtable_id)
                    {
                        entry.1 = gravel_table_id;
                    }
                }

                // Check if this is the next-in-line build (FIFO order)
                let is_next_in_line = {
                    let pending_guard = pending_table_builds.read().await;
                    pending_guard
                        .front()
                        .map(|(mid, _)| *mid == memtable_id)
                        .unwrap_or(false)
                };

                if !is_next_in_line {
                    // Not next in line, wait for previous builds to complete
                    continue;
                }

                // Get WAL from the sealed memtable before removing it
                let wal_info = {
                    let sealed_guard = sealed.read().await;
                    sealed_guard
                        .iter()
                        .find(|m| m.id().as_u64() == memtable_id.as_u64())
                        .map(|m| {
                            // Get WAL and path
                            let wal = m.wal();
                            let path = m.wal().path().clone();
                            (wal, path)
                        })
                };

                // Load the GravelTable
                match GravelTable::open(gravel_table_id, data_dir.clone()).await {
                    Ok(gravel_table) => {
                        // Get WAL CRC32
                        let wal_crc32: u32 = if let Some((wal, _)) = &wal_info {
                            wal.crc32_async().await
                        } else {
                            0
                        };

                        // Update manifest: add WAL CRC32 to cumulative CRC32, add table ID, remove sealed memtable ID
                        {
                            let mut manifest_guard = manifest.write().await;
                            // Add WAL CRC32 to manifest CRC32
                            let mut hasher = crc32fast::Hasher::new_with_initial(
                                manifest_guard.cumulative_crc32,
                            );
                            hasher.update(&wal_crc32.to_le_bytes());
                            manifest_guard.update_crc32(hasher.finalize());
                            // Add table ID
                            manifest_guard.add_table_id(gravel_table_id);
                            // Remove sealed memtable ID
                            manifest_guard.remove_sealed_memtable_id(memtable_id);
                            // Persist manifest
                            if let Err(e) = Manifest::write(&manifest_path, &manifest_guard).await {
                                eprintln!("Failed to write manifest: {}", e);
                                continue; // Don't proceed if manifest write fails
                            }
                        }

                        // Add to tables
                        let mut tables_guard = tables.write().await;
                        tables_guard.push_front(Arc::new(gravel_table) as Arc<dyn ROTable>);
                        drop(tables_guard);

                        // Remove the Memtable from sealed
                        let mut sealed_guard = sealed.write().await;
                        sealed_guard.retain(|m| m.id().as_u64() != memtable_id.as_u64());
                        drop(sealed_guard);

                        // Remove from pending builds queue
                        {
                            let mut pending_guard = pending_table_builds.write().await;
                            pending_guard.pop_front();
                        }

                        // Delete WAL file (only after manifest is safely written)
                        if let Some((_, wal_path)) = wal_info {
                            if let Err(e) = tokio::fs::remove_file(&*wal_path).await {
                                eprintln!("Failed to delete WAL file {:?}: {}", wal_path, e);
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "Failed to open GravelTable {}: {}",
                            gravel_table_id.as_u64(),
                            e
                        );
                    }
                }
            }
        })
    }
}

impl DB {
    /// Get value for (key, ordinal), returning None if not found, tombstone, or expired
    pub async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Bytes>> {
        // Check active memtable (newest first)
        {
            let active_guard = self.active.read().await;
            if let Some(value) = active_guard.get(key, ordinal).await? {
                // If entry exists (even if tombstone/expired), return its data
                // This respects tombstones/expiry from newer levels
                return Ok(value.data());
            }
        }

        // Check sealed memtables (newest first)
        let sealed_memtables = {
            let sealed_guard = self.sealed.read().await;
            sealed_guard.clone()
        };

        for memtable in sealed_memtables.iter() {
            if let Some(value) = memtable.get(key, ordinal).await? {
                // Entry exists in this level, return its data (even if None due to tombstone/expiry)
                return Ok(value.data());
            }
        }

        // Check gravel tables (newest first)
        let tables = {
            let tables_guard = self.tables.read().await;
            tables_guard.clone()
        };

        for table in tables.iter() {
            if let Some(value) = table.get(key, ordinal).await? {
                // Entry exists in this level, return its data (even if None due to tombstone/expiry)
                return Ok(value.data());
            }
        }

        Ok(None)
    }

    /// Scan entries of a key within ordinal range [o_min, o_max] (both inclusive)
    /// Returns vector of (ordinal, value) pairs sorted by ordinal
    /// Tombstones and expired entries are filtered out
    /// limit: optional maximum number of results to return
    pub async fn scan(
        &self,
        key: &Bytes,
        o_min: u64,
        o_max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Bytes)>> {
        let mut all_results: std::collections::BTreeMap<u64, Value> =
            std::collections::BTreeMap::new();

        // Check active memtable (newest first)
        {
            let active_guard = self.active.read().await;
            let active_results = active_guard.scan(key, o_min, o_max, None).await?;
            // Newer entries shadow older ones
            for (ord, value) in active_results {
                all_results.insert(ord, value);
            }
        }

        // Check sealed memtables (newest first)
        let sealed_memtables = {
            let sealed_guard = self.sealed.read().await;
            sealed_guard.clone()
        };

        for memtable in sealed_memtables.iter() {
            let memtable_results = memtable.scan(key, o_min, o_max, None).await?;
            // Merge: newer entries shadow older ones (only insert if not already present)
            for (ord, value) in memtable_results {
                all_results.entry(ord).or_insert(value);
            }
        }

        // Check gravel tables (newest first)
        let tables = {
            let tables_guard = self.tables.read().await;
            tables_guard.clone()
        };

        for table in tables.iter() {
            let table_results = table.scan(key, o_min, o_max, None).await?;
            // Merge: newer entries shadow older ones (only insert if not already present)
            for (ord, value) in table_results {
                all_results.entry(ord).or_insert(value);
            }
        }

        // Filter out tombstones and expired entries, convert to Bytes
        let mut filtered_results: Vec<(u64, Bytes)> = Vec::new();
        for (ord, value) in all_results.into_iter() {
            if let Some(data) = value.data() {
                filtered_results.push((ord, data));
                // Apply limit if specified
                if let Some(limit) = limit {
                    if filtered_results.len() >= limit {
                        break;
                    }
                }
            }
        }

        Ok(filtered_results)
    }
}

#[async_trait::async_trait]
impl Table for DB {
    fn id(&self) -> TableId {
        self.id
    }

    async fn update(&self, batch: crate::table::WriteBatch) -> GravelResult<()> {
        if batch.is_empty() {
            return Ok(());
        }

        // Check throttling (read sealed count)
        let should_throttle = {
            let sealed_guard = self.sealed.read().await;
            let open_memtables = 1 + sealed_guard.len(); // 1 for active
            open_memtables >= self.options.max_memtables
        };

        if should_throttle {
            return Err(GravelError::WritesThrottled {
                max_memtables: self.options.max_memtables,
            });
        }

        // Calculate total size of batch
        let current_size = {
            let active_guard = self.active.read().await;
            active_guard.size().await
        };
        let max_size = self.options.max_memtable_size;
        let batch_size: u64 = batch
            .operations
            .iter()
            .map(|(key, _, value)| key.len() as u64 + 8 + value.size())
            .sum();
        let new_size = current_size + batch_size;

        // Apply batch to active memtable
        {
            let active_guard = self.active.write().await;
            active_guard.update(batch).await?;
        }

        if new_size > max_size {
            // Atomically modify DB structure: acquire locks in consistent order (active -> sealed)
            let (old_memtable, old_memtable_id, sealed_wal_crc32, data_dir, persistence_tx) = {
                // Lock active first (consistent ordering prevents deadlock)
                let mut active_guard = self.active.write().await;
                let old_memtable = active_guard.clone();

                // Flush WAL and get CRC32 before sealing
                let sealed_wal_crc32 = old_memtable.wal().flush().await?;
                let old_memtable_id = old_memtable.id();

                // Create new active memtable with WAL initialized from sealed WAL's CRC32
                let new_memtable = Memtable::open_with_crc32(
                    TableId::new(),
                    self.options.data_dir.clone(),
                    self.options.num_partitions,
                    sealed_wal_crc32,
                )
                .await?;
                let new_memtable_id = new_memtable.id();
                *active_guard = new_memtable;
                drop(active_guard);

                // Seal the old memtable
                let sealed_memtable = old_memtable.seal().await?;

                // Now lock sealed to add the old memtable
                {
                    let mut sealed_guard = self.sealed.write().await;
                    sealed_guard.push_front(sealed_memtable);
                }

                // Update manifest: add sealed memtable ID, update active memtable ID
                {
                    let mut manifest_guard = self.manifest.write().await;
                    manifest_guard.add_sealed_memtable_id(old_memtable_id);
                    manifest_guard.update_active_memtable_id(Some(new_memtable_id));
                    // Do NOT update manifest CRC32 yet (only when table is built and committed)
                }

                // Add to pending builds queue
                {
                    let mut pending_guard = self.pending_table_builds.write().await;
                    pending_guard.push_back((old_memtable_id, TableId::new())); // gravel_table_id will be set later
                }

                // Prepare for background task
                let data_dir = self.options.data_dir.clone();
                let persistence_tx = self.persistence_tx.clone();

                (
                    old_memtable,
                    old_memtable_id,
                    sealed_wal_crc32,
                    data_dir,
                    persistence_tx,
                )
            };

            // Spawn background task to persist (outside the locks)
            let memtable_id = old_memtable_id;
            tokio::spawn(async move {
                match old_memtable.persist(data_dir).await {
                    Ok(gravel_table_id) => {
                        if let Err(e) = persistence_tx.send((memtable_id, gravel_table_id)).await {
                            eprintln!("Failed to send persistence result: {}", e);
                        }
                    }
                    Err(e) => {
                        eprintln!("Failed to persist Memtable {}: {}", memtable_id.as_u64(), e);
                    }
                }
            });
        }

        Ok(())
    }

    async fn seal(&self) -> GravelResult<Arc<dyn ROTable>> {
        todo!()
    }
}
