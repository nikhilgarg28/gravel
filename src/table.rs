use crate::error::{GravelError, GravelResult, InternalError};
use crate::memtable::Memtable;
use crate::options::DBOptions;
use anyhow::{Context, Result};
use bytes::Bytes;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::fs;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncSeekExt;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tokio::sync::{RwLock, mpsc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableId(u64);

static TABLE_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

impl TableId {
    pub fn new() -> Self {
        Self(TABLE_ID_COUNTER.fetch_add(1, Ordering::Relaxed))
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

#[async_trait::async_trait]
pub trait Table: Send + Sync {
    async fn get(&self, key: &Bytes) -> GravelResult<Option<Bytes>>;
    async fn store(&self, key: Bytes, value: Value) -> GravelResult<()>;
    async fn set(&self, key: Bytes, value: Bytes) -> GravelResult<()> {
        self.store(key, Value::Data(value)).await
    }
    async fn delete(&self, key: Bytes) -> GravelResult<()> {
        self.store(key, Value::Tombstone).await
    }
    async fn seal(&self) -> GravelResult<Arc<dyn ROTable>>;
    fn id(&self) -> TableId;
}

#[async_trait::async_trait]
pub trait ROTable: Send + Sync {
    async fn get(&self, key: &Bytes) -> GravelResult<Option<Bytes>>;
}

pub struct DB {
    id: TableId,
    lock: Arc<RwLock<()>>,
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
            lock: Arc::new(RwLock::new(())),
            active: Arc::new(RwLock::new(Memtable::open(TableId::new(), dir).await?)),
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
                        .find(|m| m.id() == memtable_id)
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
                        sealed_guard.retain(|m| m.id() != memtable_id);
                        drop(sealed_guard);

                        // Delete WAL file if found
                        if let Some(wal_path) = wal_path {
                            if let Err(e) = fs::remove_file(&*wal_path).await {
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

#[async_trait::async_trait]
impl Table for DB {
    fn id(&self) -> TableId {
        self.id
    }
    async fn get(&self, key: &Bytes) -> GravelResult<Option<Bytes>> {
        let _lock = self.lock.read().await;

        // Check active memtable
        let active_guard = self.active.read().await;
        match active_guard.get(key).await {
            Err(e) => return Err(e),
            Ok(Some(value)) => return Ok(Some(value)),
            Ok(None) => (),
        }
        drop(active_guard);

        // Check sealed memtables
        let sealed_guard = self.sealed.read().await;
        for memtable in sealed_guard.iter() {
            match memtable.get(key).await {
                Err(e) => return Err(e),
                Ok(Some(value)) => return Ok(Some(value)),
                Ok(None) => (),
            }
        }
        drop(sealed_guard);

        // Check gravel tables
        let tables_guard = self.tables.read().await;
        for table in tables_guard.iter() {
            match table.get(key).await {
                Err(e) => return Err(e),
                Ok(Some(value)) => return Ok(Some(value)),
                Ok(None) => (),
            }
        }
        drop(tables_guard);

        Ok(None)
    }
    async fn store(&self, key: Bytes, value: Value) -> GravelResult<()> {
        let _lock = self.lock.write().await;

        // Check throttling: count active + sealed memtables
        let sealed_guard = self.sealed.read().await;
        let open_memtables = 1 + sealed_guard.len(); // 1 for active
        if open_memtables >= self.options.max_memtables {
            return Err(GravelError::WritesThrottled {
                max_memtables: self.options.max_memtables,
            });
        }
        drop(sealed_guard);

        let mut active_guard = self.active.write().await;
        let current_size = active_guard.size().await;
        let max_size = self.options.max_memtable_size;
        let new_size = current_size + key.len() as u64 + value.size();
        active_guard.store(key, value).await?;
        if new_size > max_size {
            // Seal the current active memtable
            let old_memtable = std::mem::replace(
                &mut *active_guard,
                Memtable::open(TableId::new(), self.options.data_dir.clone()).await?,
            );

            // Mark as sealed and add to sealed queue
            let sealed_memtable = old_memtable.seal().await?;
            let memtable_id = sealed_memtable.id();
            let mut sealed_guard = self.sealed.write().await;
            sealed_guard.push_front(sealed_memtable);
            drop(sealed_guard);

            // Spawn background task to persist
            let memtable_for_persist = self.sealed.read().await.front().unwrap().clone();
            let persistence_tx = self.persistence_tx.clone();
            let data_dir = self.options.data_dir.clone();

            tokio::spawn(async move {
                match memtable_for_persist.persist(data_dir).await {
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

#[derive(Debug, Clone)]
pub enum Value {
    Tombstone,
    Data(Bytes),
}

impl Value {
    pub fn size(&self) -> u64 {
        match self {
            Value::Data(data) => data.len() as u64 + 1,
            Value::Tombstone => 1,
        }
    }
}

pub struct GravelTable {
    id: TableId,
    path: PathBuf,
    // In a real implementation, this would have an index or mmap'd data
    data: Arc<RwLock<HashMap<Bytes, Value>>>,
}

#[async_trait::async_trait]
impl ROTable for GravelTable {
    async fn get(&self, key: &Bytes) -> GravelResult<Option<Bytes>> {
        let data_guard = self.data.read().await;
        match data_guard.get(key) {
            Some(Value::Data(data)) => Ok(Some(data.clone())),
            Some(Value::Tombstone) => Ok(None), // Tombstone means deleted
            None => Ok(None),
        }
    }
}

impl GravelTable {
    pub async fn open(id: TableId, data_dir: PathBuf) -> Result<Self> {
        let path = data_dir.join(format!("{}.grvl", id.as_u64()));
        let mut file = fs::File::open(&path).await?;

        // TODO: replace with proper file format based parsing
        let mut data = HashMap::new();

        // Read all entries from the file
        // first read the number of entries
        let num_entries = file.read_u64_le().await?;
        for _ in 0..num_entries {
            // Read key length
            let key_len = file.read_u64_le().await?;
            let mut key_buf = vec![0u8; key_len as usize];
            file.read_exact(&mut key_buf).await?;
            let key = Bytes::from(key_buf);
            // Read value type
            let value_type = file.read_u8().await?;
            let value = if value_type == 0 {
                Value::Tombstone
            } else {
                let value_len = file.read_u64_le().await?;
                let mut value_buf = vec![0u8; value_len as usize];
                file.read_exact(&mut value_buf).await?;
                Value::Data(Bytes::from(value_buf))
            };
            data.insert(key, value);
        }

        Ok(GravelTable {
            id,
            path,
            data: Arc::new(RwLock::new(data)),
        })
    }
}
