use crate::error::{GravelError, GravelResult};
use crate::manifest::Manifest;
use crate::memtable::{Memtable, ROMemtable};
use crate::options::DBOptions;
use crate::table::{GravelTable, ROTable, Table, TableId, Value};
use anyhow::Result;
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};

/// Internal state for memtables (active + sealed)
struct MemtableState {
    active: Memtable,
    sealed: VecDeque<Arc<ROMemtable>>, // newest is at index 0
}

// TODO: should guard management move inside MemtableState?
impl MemtableState {
    /// Remove a sealed memtable by ID. Returns error if not found.
    fn remove_sealed(&mut self, id: TableId) -> Result<Arc<ROMemtable>> {
        let index = self
            .sealed
            .iter()
            .position(|romemtable| romemtable.id() == id);
        match index {
            Some(index) => {
                let sealed = self
                    .sealed
                    .remove(index)
                    .expect("Sealed memtable not found");
                Ok(sealed)
            }
            None => Err(anyhow::anyhow!("Sealed memtable {} not found", id)),
        }
    }
}

impl Drop for DB {
    fn drop(&mut self) {
        // Abort all background table build tasks
        // We need to use blocking operations since Drop is synchronous
        let handles_arc =
            std::mem::replace(&mut self.build_handles, Arc::new(RwLock::new(Vec::new())));

        // Try to unwrap the Arc - if it fails, we can't clean up (best-effort)
        if let Ok(handles_lock) = Arc::try_unwrap(handles_arc) {
            // We have exclusive access, but we need to get the Vec out of the RwLock
            // Since we're in Drop (synchronous), we can't await, so we use blocking
            // This is a best-effort cleanup - if we can't get the lock, we skip it
            if let Ok(runtime_handle) = tokio::runtime::Handle::try_current() {
                runtime_handle.block_on(async {
                    let handles_guard = handles_lock.read().await;
                    for task_handle in handles_guard.iter() {
                        task_handle.abort();
                    }
                });
            }
        }
        // If Arc::try_unwrap fails, there are other references and we can't clean up
        // This is acceptable - the tasks will complete or be cleaned up by the runtime
    }
}

pub struct DB {
    // Single lock for all memtables (active + sealed) - reduces lock acquisitions for reads
    memtables: Arc<RwLock<MemtableState>>,
    // Separate lock for disk tables
    tables: Arc<RwLock<VecDeque<Arc<dyn ROTable>>>>, // newest is at index 0
    build_handles: Arc<RwLock<Vec<tokio::task::JoinHandle<()>>>>, // Background table build tasks
    options: DBOptions,
    manifest: Arc<Manifest>,
    pending_table_builds: Arc<RwLock<VecDeque<TableId>>>, // memtable_ids in order (memtable_id == table_id)
    sealed_crc32s: Arc<RwLock<HashMap<TableId, u32>>>,    // Map from memtable_id to WAL CRC32
    persistence_tx: mpsc::Sender<TableId>, // memtable_id (which is also the table_id)
}

impl DB {
    /// Create a new DB instance
    pub async fn open(options: DBOptions) -> Result<Self> {
        let dir = options.data_dir.clone();
        let manifest_path = dir.join("manifest");

        // Load or create manifest
        // TODO: pass dbdir to manifest open - it should manage
        // its own path internally
        let manifest = Arc::new(Manifest::open(manifest_path, options.clone()).await?);

        // Load table IDs from manifest and open GravelTables
        let mut tables = VecDeque::new();
        for table_id in manifest.table_ids().await.iter() {
            if let Ok(gravel_table) = GravelTable::open(*table_id, dir.clone()).await {
                tables.push_front(Arc::new(gravel_table) as Arc<dyn ROTable>);
            }
        }

        // Get manifest's cumulative_crc32 (committed state)
        let manifest_crc32 = manifest.cumulative_crc32().await;

        // Replay WAL files for sealed memtables (in order)
        let mut sealed_memtables = VecDeque::new();
        let mut last_wal_crc32 = manifest_crc32;

        for sealed_id in manifest.sealed_memtable_ids().await.iter() {
            // WAL file is guaranteed to exist for sealed memtables in manifest
            // Open memtable from WAL (this internally calls WAL::open and populates the memtable)
            let (memtable, final_crc32) = Memtable::open(
                *sealed_id,
                dir.clone(),
                options.num_partitions,
                last_wal_crc32,
                options.wal_fsync_interval_ms,
            )
            .await?;
            last_wal_crc32 = final_crc32;
            // Seal the memtable to get ROMemtable, wrap in Arc
            // TODO: what if their tables were built but just never loaded?
            // TODO: who does 'persist' for these - maybe memtable.seal should?
            let sealed_romemtable = memtable.seal().await?;
            sealed_memtables.push_front(Arc::new(sealed_romemtable));
        }

        // Handle active memtable - if one exists in manifest, it means recovery
        // In that case, open it and add it to sealed memtables, then create a new active one
        if let Some(active_id) = manifest.active_memtable_id().await {
            // Recovery case: the active memtable from previous session has a WAL
            // Open it and add it to sealed memtables
            let (memtable, final_crc32) = Memtable::open(
                active_id,
                dir.clone(),
                options.num_partitions,
                last_wal_crc32,
                options.wal_fsync_interval_ms,
            )
            .await?;
            last_wal_crc32 = final_crc32;
            let sealed_romemtable = memtable.seal().await?;
            sealed_memtables.push_front(Arc::new(sealed_romemtable));
        }
        // create a new active memtable
        let active_id = manifest.incr_table_id().await;
        let active_memtable = Memtable::new(
            active_id,
            dir.clone(),
            options.num_partitions,
            last_wal_crc32,
            options.wal_fsync_interval_ms,
        )
        .await?;

        let (persistence_tx, persistence_rx) = mpsc::channel::<TableId>(100);
        let db = DB {
            memtables: Arc::new(RwLock::new(MemtableState {
                active: active_memtable,
                sealed: sealed_memtables,
            })),
            tables: Arc::new(RwLock::new(tables)),
            build_handles: Arc::new(RwLock::new(Vec::new())),
            options,
            manifest,
            pending_table_builds: Arc::new(RwLock::new(VecDeque::<TableId>::new())),
            sealed_crc32s: Arc::new(RwLock::new(HashMap::new())),
            persistence_tx,
        };

        // Start background persistence listener task
        db.start_persistence_listener(persistence_rx);

        Ok(db)
    }

    /// Start the background task that listens for completed persistence tasks
    pub fn start_persistence_listener(
        &self,
        mut persistence_rx: mpsc::Receiver<TableId>,
    ) -> tokio::task::JoinHandle<()> {
        let memtables = self.memtables.clone();
        let tables = self.tables.clone();
        let data_dir = self.options.data_dir.clone();
        let manifest = self.manifest.clone();
        let pending_table_builds = self.pending_table_builds.clone();
        let sealed_crc32s = self.sealed_crc32s.clone();

        tokio::spawn(async move {
            while let Some(id) = persistence_rx.recv().await {
                // Check if this is the next-in-line build (FIFO order)
                let is_next_in_line = {
                    let pending_guard = pending_table_builds.read().await;
                    let front = pending_guard.front();
                    *front.unwrap() == id
                };

                // Not next in line, wait for previous builds to complete
                if !is_next_in_line {
                    continue;
                }
                // Step 1: Get WAL CRC32 from stored map and update manifest
                // (with manifest lock, internal to manifest)
                let wal_crc32 = {
                    let crc32s_guard = sealed_crc32s.read().await;
                    *crc32s_guard
                        .get(&id)
                        .expect(&format!("WAL CRC32 not found for memtable {}", id))
                };

                // Step 2: Open table (without lock)
                let gravel_table = match GravelTable::open(id, data_dir.clone()).await {
                    Ok(table) => table,
                    Err(e) => panic!("failed to open GravelTable {}: {}", id, e),
                };

                // TODO: why update manifest twice - let's do a single update
                if let Err(e) = manifest.commit_table_build(id, wal_crc32).await {
                    panic!("failed to commit table build to manifest: {}", e);
                }

                // Step 3: Add table to tables collection (under tables lock)
                {
                    let mut tables_guard = tables.write().await;
                    tables_guard.push_front(Arc::new(gravel_table) as Arc<dyn ROTable>);
                }

                // Step 4: Remove from pending builds queue (right after adding to tables)
                {
                    let mut pending_guard = pending_table_builds.write().await;
                    pending_guard.pop_front();
                }

                // Step 5: Remove memtable from sealed memtables collection (under memtables lock)
                let sealed = {
                    let mut memtables_guard = memtables.write().await;
                    match memtables_guard.remove_sealed(id) {
                        Ok(sealed) => sealed,
                        Err(e) => panic!("failed to remove sealed memtable {}: {}", id, e),
                    }
                };

                // Step 6: Remove CRC32 from map (no longer needed)
                {
                    let mut crc32s_guard = sealed_crc32s.write().await;
                    crc32s_guard.remove(&id);
                }

                // Step 7: Delete WAL file (without lock, only after manifest is safely written)
                if let Err(e) = sealed.purge().await {
                    eprintln!("failed to purge sealed memtable {}: {}", id, e);
                }
            }
        })
    }
}

impl DB {
    /// Get value for (key, ordinal), returning None if not found, tombstone, or expired
    pub async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Bytes>> {
        // Single lock acquisition for all memtables (active + sealed)
        let memtables_guard = self.memtables.read().await;

        // Check active memtable and then sealed memtables
        if let Some(value) = memtables_guard.active.get(key, ordinal).await? {
            return Ok(value.data());
        }
        for memtable in memtables_guard.sealed.iter() {
            if let Some(value) = memtable.get(key, ordinal).await? {
                return Ok(value.data());
            }
        }
        drop(memtables_guard);

        // Check gravel tables (newest first)
        // Tables are Arc<dyn ROTable> so we can clone the VecDeque
        for table in self.tables.read().await.iter() {
            if let Some(value) = table.get(key, ordinal).await? {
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
        // TODO: we should open an iterator on all memtables/tables and then
        // do a merge operation - only keeping the latest entry for each ordinal
        // and return as soon as we have limit `present` results
        let mut all_results: std::collections::BTreeMap<u64, Value> =
            std::collections::BTreeMap::new();

        // Single lock acquisition for all memtables (active + sealed)
        let memtables_guard = self.memtables.read().await;

        // Check active memtable (newest first)
        let active_results = memtables_guard.active.scan(key, o_min, o_max, None).await?;
        // Newer entries shadow older ones
        for (ord, value) in active_results {
            all_results.insert(ord, value);
        }

        // Check sealed memtables (newest first)
        for romemtable in memtables_guard.sealed.iter() {
            let memtable_results = romemtable.scan(key, o_min, o_max, None).await?;
            // Merge: newer entries shadow older ones (only insert if not already present)
            for (ord, value) in memtable_results {
                all_results.entry(ord).or_insert(value);
            }
        }

        drop(memtables_guard);

        // Check gravel tables (newest first)
        // Tables are Arc<dyn ROTable> so we can clone them
        let tables: Vec<Arc<dyn ROTable>> = {
            let tables_guard = self.tables.read().await;
            tables_guard.iter().map(|t| t.clone()).collect()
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

    /// Seal the active memtable and add it to sealed collection.
    /// Spawns a background task to build the disk table and returns the task handle.
    /// IMPORTANT: This holds the memtables lock throughout to prevent reads from missing data
    /// between removal from active and addition to sealed.
    async fn seal_active_memtable(&self) -> GravelResult<tokio::task::JoinHandle<()>> {
        // Lock memtables (single lock for active + sealed)
        let mut memtables_guard = self.memtables.write().await;

        // Flush WAL and get CRC32 before sealing
        let sealed_wal_crc32 = memtables_guard.active.flush().await?;
        // Create new active memtable with WAL initialized from sealed WAL's CRC32
        // Use manifest to generate the next table ID
        let new_id = self.manifest.incr_table_id().await;
        let new = Memtable::new(
            new_id,
            self.options.data_dir.clone(),
            self.options.num_partitions,
            sealed_wal_crc32,
            self.options.wal_fsync_interval_ms,
        )
        .await?;
        // Replace active memtable and get the old one (moves it out)
        let old = std::mem::replace(&mut memtables_guard.active, new);

        // Get old memtable ID before sealing (which consumes it)
        let old_id = old.id();

        // Seal the old memtable (consumes it, returns ROMemtable)
        // NOTE: memtables_guard is still held here, so no reads are seeing the
        // old memtable anymore
        let sealed = old.seal().await?;
        let sealed = Arc::new(sealed);

        // Add sealed memtable to sealed collection
        memtables_guard.sealed.push_front(sealed.clone());

        // Now we can drop memtables_guard - any new reads, while won't see
        // memtable in active, they will see it in sealed.
        drop(memtables_guard);

        // Update manifest: add sealed memtable ID, update active memtable ID
        self.manifest.seal_active(old_id, new_id).await;

        // Store CRC32 for this sealed memtable
        {
            let mut crc32s_guard = self.sealed_crc32s.write().await;
            crc32s_guard.insert(old_id, sealed_wal_crc32);
        }

        // Spawn background task to build disk table (outside the locks)
        // Memtable ID and table ID are identical
        let memtable_id = sealed.id();
        let data_dir = self.options.data_dir.clone();
        let persistence_tx = self.persistence_tx.clone();

        let build_handle = tokio::spawn(async move {
            match crate::disk::DiskTable::build(data_dir, memtable_id, sealed.as_ref()).await {
                Ok(()) => {
                    if let Err(e) = persistence_tx.send(memtable_id).await {
                        eprintln!("Failed to send persistence result: {}", e);
                    }
                }
                Err(e) => {
                    eprintln!(
                        "Failed to build DiskTable for ROMemtable {}: {}",
                        memtable_id.as_u64(),
                        e
                    );
                }
            }
        });

        Ok(build_handle)
    }
}

#[async_trait::async_trait]
impl Table for DB {
    fn id(&self) -> TableId {
        // DB doesn't have an ID - return a dummy value
        // This is only needed because Table trait requires it
        // TODO: db shoudln't have an ID
        TableId::from_u64(0)
    }

    async fn update(&self, batch: crate::table::WriteBatch) -> GravelResult<()> {
        if batch.is_empty() {
            return Ok(());
        }

        // Check throttling and calculate size - single lock acquisition
        let (should_throttle, current_size) = {
            let memtables_guard = self.memtables.read().await;
            let open_memtables = 1 + memtables_guard.sealed.len(); // 1 for active
            let should_throttle = open_memtables >= self.options.max_memtables;
            let current_size = memtables_guard.active.size().await;
            (should_throttle, current_size)
        };

        if should_throttle {
            return Err(GravelError::WritesThrottled {
                max_memtables: self.options.max_memtables,
            });
        }

        let max_size = self.options.max_memtable_size;
        let batch_size: u64 = batch
            .entries()
            .iter()
            .map(|(key, _, value)| key.len() as u64 + 8 + value.size())
            .sum();
        let new_size = current_size + batch_size;

        // Apply batch to active memtable
        {
            let mut memtables_guard = self.memtables.write().await;
            memtables_guard.active.update(batch).await?;
        }

        if new_size > max_size {
            // Seal the memtable and spawn background build task
            let build_handle = self.seal_active_memtable().await?;

            // Track the build handle for cancellation
            {
                let mut handles_guard = self.build_handles.write().await;
                handles_guard.push(build_handle);
            }
        }

        Ok(())
    }
}
