use crate::error::{GravelError, GravelResult, InternalError};
use crate::table::{ROTable, Table, TableId, Value};
use anyhow::{Context, Result};
use bytes::Bytes;
use std::collections::HashMap;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::fs;
use tokio::fs::File;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, RwLock};

#[derive(Clone)]
pub struct Memtable {
    id: TableId,
    data: Arc<RwLock<HashMap<Bytes, Value>>>,
    wal: Arc<WAL>,
    sealed: Arc<RwLock<bool>>,
    size: Arc<RwLock<u64>>,  // approx size of the space in bytes
    count: Arc<RwLock<u64>>, // number of entries
}

impl Memtable {
    pub async fn open(id: TableId, data_dir: PathBuf) -> Result<Self> {
        let wal_path = data_dir.join(format!("{}.wal", id.as_u64()));
        Ok(Self {
            id,
            data: Arc::new(RwLock::new(HashMap::new())),
            wal: Arc::new(WAL::open(wal_path).await?),
            sealed: Arc::new(RwLock::new(false)),
            size: Arc::new(RwLock::new(0)),
            count: Arc::new(RwLock::new(0)),
        })
    }

    pub async fn size(&self) -> u64 {
        *self.size.read().await
    }
    pub async fn count(&self) -> u64 {
        *self.count.read().await
    }

    pub async fn seal(&self) -> GravelResult<Memtable> {
        let mut sealed_guard = self.sealed.write().await;
        *sealed_guard = true;
        Ok(self.clone())
    }
    pub fn wal(&self) -> Arc<WAL> {
        self.wal.clone()
    }

    pub async fn persist(&self, data_dir: PathBuf) -> Result<TableId> {
        // Read all data from memtable
        let data = self.data.read().await.clone();

        // Create GravelTable file
        let gravel_table_id = TableId::new();
        let gravel_path = data_dir.join(format!("{}.grvl", gravel_table_id.as_u64()));

        // For now, we'll write a simple format - this should be replaced with actual gravel format
        // Write key-value pairs to the gravel file
        // TODO: introduce proper file format
        let mut file = fs::File::create(&gravel_path).await?;
        // first write the number of entries
        file.write_u64_le(data.len() as u64).await?;
        // then write each entry
        for (key, value) in data.iter() {
            file.write_u64_le(key.len() as u64).await?;
            file.write_all(key.as_ref()).await?;
            match value {
                Value::Tombstone => {
                    file.write_u8(0).await?;
                }
                Value::Data(data) => {
                    file.write_u8(1).await?;
                    file.write_u64_le(data.len() as u64).await?;
                    file.write_all(data.as_ref()).await?;
                }
            }
        }

        file.flush().await?;
        Ok(gravel_table_id)
    }
}

#[async_trait::async_trait]
impl Table for Memtable {
    fn id(&self) -> TableId {
        self.id
    }

    async fn get(&self, key: &Bytes) -> GravelResult<Option<Bytes>> {
        let data_guard = self.data.read().await;
        match data_guard.get(key) {
            Some(Value::Data(data)) => Ok(Some(data.clone())),
            Some(Value::Tombstone) => Ok(None), // Tombstone means deleted
            None => Ok(None),
        }
    }

    async fn store(&self, key: Bytes, value: Value) -> GravelResult<()> {
        // Check if sealed
        let sealed_guard = self.sealed.read().await;
        if *sealed_guard {
            return Err(GravelError::InternalError {
                err: InternalError::new(
                    anyhow::anyhow!("Cannot store to sealed Memtable"),
                    Vec::new(),
                ),
            });
        }
        drop(sealed_guard);

        // Update memtable data
        let mut data_guard = self.data.write().await;

        // Update size and count
        let old_value = data_guard.get(&key).cloned();
        let old_size = old_value.as_ref().map(|v| v.size()).unwrap_or(0);
        let new_size = value.size();
        let size_delta = new_size as i64 - old_size as i64;

        let value_for_wal = value.clone();
        data_guard.insert(key.clone(), value);
        drop(data_guard);

        // Update counters
        let mut size_guard = self.size.write().await;
        *size_guard = (*size_guard as i64 + size_delta) as u64;
        drop(size_guard);

        let mut count_guard = self.count.write().await;
        if old_value.is_none() {
            *count_guard += 1;
        }
        drop(count_guard);

        // Write to WAL
        self.wal
            .append(key, value_for_wal)
            .await
            .map_err(|e| GravelError::InternalError {
                err: InternalError::new(e, Vec::new()),
            })?;

        Ok(())
    }

    async fn seal(&self) -> GravelResult<Arc<dyn ROTable>> {
        let mut sealed_guard = self.sealed.write().await;
        *sealed_guard = true;
        drop(sealed_guard);
        // Return a read-only view of the Memtable
        Ok(Arc::new(ROMemtable {
            memtable: self.clone(),
        }) as Arc<dyn ROTable>)
    }
}

// A read-only view of a sealed Memtable
struct ROMemtable {
    memtable: Memtable,
}

#[async_trait::async_trait]
impl ROTable for ROMemtable {
    async fn get(&self, key: &Bytes) -> GravelResult<Option<Bytes>> {
        self.memtable.get(key).await
    }
}

pub struct WAL {
    path: Arc<PathBuf>,
    file: Arc<Mutex<File>>,
    pos: AtomicU64,
}

impl WAL {
    async fn open(path: PathBuf) -> Result<Self> {
        // presize the file to 1MB
        let mut file = fs::File::create(&path).await?;
        file.set_len(1024 * 1024).await?;
        // set cursor to the start of the file
        file.seek(SeekFrom::Start(0)).await?;
        Ok(Self {
            path: Arc::new(path),
            file: Arc::new(Mutex::new(file)),
            pos: AtomicU64::new(0),
        })
    }

    async fn append(&self, key: Bytes, value: Value) -> Result<()> {
        // Write key length and key
        let mut file = self.file.lock().await;
        file.write_u64_le(key.len() as u64).await?;
        file.write_all(&key).await?;

        // Write value
        match value {
            Value::Tombstone => {
                file.write_u8(0).await?;
            }
            Value::Data(data) => {
                file.write_u8(1).await?;
                file.write_u64_le(data.len() as u64).await?;
                file.write_all(&data).await?;
            }
        }
        // TODO: maybe don't flush on every append?
        file.flush().await?;

        Ok(())
    }
}

impl WAL {
    pub fn path(&self) -> Arc<PathBuf> {
        self.path.clone()
    }
}
