use crate::error::{GravelError, GravelResult};
use crate::memtable::Memtable;
use crate::options::DBOptions;
use crate::table::{GravelTable, ROTable, Table, TableId, Value};
use anyhow::Result;
use bytes::Bytes;
use std::collections::VecDeque;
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
    persistence_tx: mpsc::Sender<(TableId, TableId)>, // (memtable_id, gravel_table_id)
    persistence_rx: mpsc::Receiver<(TableId, TableId)>, // (memtable_id, gravel_table_id)
}

impl DB {
    /// Create a new DB instance
    pub async fn open(options: DBOptions) -> Result<Self> {
        let (persistence_tx, persistence_rx) = mpsc::channel(100);
        let dir = options.data_dir.clone();
        // TODO: read/open manifest files
        Ok(DB {
            id: TableId::new(),
            active: Arc::new(RwLock::new(
                Memtable::open(TableId::new(), dir, options.num_partitions).await?,
            )),
            sealed: Arc::new(RwLock::new(VecDeque::new())),
            tables: Arc::new(RwLock::new(VecDeque::new())),
            options,
            persistence_tx,
            persistence_rx,
        })
    }

    /// Start the background task that listens for completed persistence tasks
    pub fn start_persistence_listener(mut self) -> tokio::task::JoinHandle<()> {
        let sealed = self.sealed.clone();
        let tables = self.tables.clone();
        let data_dir = self.options.data_dir.clone();

        tokio::spawn(async move {
            while let Some((memtable_id, gravel_table_id)) = self.persistence_rx.recv().await {
                // Get WAL path before removing the memtable
                let wal_path = {
                    let sealed_guard = sealed.read().await;
                    sealed_guard
                        .iter()
                        .find(|m| m.id().as_u64() == memtable_id.as_u64())
                        .map(|m| m.wal().path().clone())
                };

                // Load the GravelTable
                match GravelTable::open(gravel_table_id, data_dir.clone()).await {
                    Ok(gravel_table) => {
                        // Add to tables
                        let mut tables_guard = tables.write().await;
                        tables_guard.push_front(Arc::new(gravel_table) as Arc<dyn ROTable>);
                        drop(tables_guard);

                        // Remove the Memtable from sealed
                        let mut sealed_guard = sealed.write().await;
                        sealed_guard.retain(|m| m.id().as_u64() != memtable_id.as_u64());
                        drop(sealed_guard);

                        // Delete WAL file if found
                        if let Some(wal_path) = wal_path {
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
            let (old_memtable, data_dir, persistence_tx) = {
                // Lock active first (consistent ordering prevents deadlock)
                let mut active_guard = self.active.write().await;
                let old_memtable = active_guard.clone();

                // Create new active memtable
                let new_memtable = Memtable::open(
                    TableId::new(),
                    self.options.data_dir.clone(),
                    self.options.num_partitions,
                )
                .await?;
                *active_guard = new_memtable;
                drop(active_guard);

                // Now lock sealed to add the old memtable
                let sealed_memtable = old_memtable.seal().await?;
                {
                    let mut sealed_guard = self.sealed.write().await;
                    sealed_guard.push_front(sealed_memtable);
                }

                // Prepare for background task
                let data_dir = self.options.data_dir.clone();
                let persistence_tx = self.persistence_tx.clone();

                (old_memtable, data_dir, persistence_tx)
            };

            // Spawn background task to persist (outside the locks)
            let memtable_id = old_memtable.id();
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
