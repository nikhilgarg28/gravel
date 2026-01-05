use crate::error::{GravelError, GravelResult, InternalError};
use crate::table::{ROTable, Table, TableId, Value};
use crate::utils;
use anyhow::Result;
use bytes::Bytes;
use std::collections::BTreeMap;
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
    num_partitions: u64,
    // Key is (partition, hash(key), key, ordinal) tuple for BTreeMap ordering
    // Partition allows easy per-partition dumping to disk
    data: Arc<RwLock<BTreeMap<(u64, u64, Bytes, u64), Value>>>,
    wal: Arc<WAL>,
    sealed: Arc<RwLock<bool>>,
    size: Arc<RwLock<u64>>,  // approx size of the space in bytes
    count: Arc<RwLock<u64>>, // number of entries
}

impl Memtable {
    pub fn id(&self) -> TableId {
        self.id
    }

    pub async fn open(id: TableId, data_dir: PathBuf, num_partitions: u64) -> Result<Self> {
        let wal_path = data_dir.join(format!("{}.wal", id.as_u64()));
        Ok(Self {
            id,
            num_partitions,
            data: Arc::new(RwLock::new(BTreeMap::new())),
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
        // Format: num_entries, then for each entry:
        //   - partition (u64)
        //   - key_len (u64)
        //   - key_bytes
        //   - ordinal (u64)
        //   - value_type (u8)
        //   - value (if not tombstone)
        // TODO: introduce proper file format
        let mut file = fs::File::create(&gravel_path).await?;
        // first write the number of entries
        file.write_u64_le(data.len() as u64).await?;
        // then write each entry (BTreeMap is already sorted by partition)
        for ((partition, _, key, ordinal), value) in data.iter() {
            // Write partition
            file.write_u64_le(*partition).await?;
            // Write key
            file.write_u64_le(key.len() as u64).await?;
            file.write_all(key.as_ref()).await?;
            // Write ordinal
            file.write_u64_le(*ordinal).await?;
            // Write value
            match value {
                Value::Tombstone => {
                    file.write_u8(0).await?;
                }
                Value::Data { bytes, expiry } => {
                    file.write_u8(1).await?;
                    // Write expiry (u32, 0 means no expiry)
                    file.write_u32_le(expiry.map(|e| e.get()).unwrap_or(0))
                        .await?;
                    file.write_u64_le(bytes.len() as u64).await?;
                    file.write_all(bytes.as_ref()).await?;
                }
            }
        }

        file.flush().await?;
        Ok(gravel_table_id)
    }
}

#[async_trait::async_trait]
impl ROTable for Memtable {
    fn id(&self) -> TableId {
        self.id
    }

    async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Value>> {
        let partition = utils::partition(key, self.num_partitions);
        let key_hash = utils::hash(key);
        let map_key = (partition, key_hash, key.clone(), ordinal);
        let data_guard = self.data.read().await;
        Ok(data_guard.get(&map_key).cloned())
    }

    async fn scan(
        &self,
        key: &Bytes,
        o_min: u64,
        o_max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Value)>> {
        let partition = utils::partition(key, self.num_partitions);
        let key_hash = utils::hash(key);
        let data_guard = self.data.read().await;
        let mut results: Vec<(u64, Value)> = Vec::new();

        // Use range query on BTreeMap: (partition, key_hash, key, o_min) to (partition, key_hash, key, o_max)
        let start_key = (partition, key_hash, key.clone(), o_min);
        let end_key = (partition, key_hash, key.clone(), o_max);

        // BTreeMap range: start_key (inclusive) to end_key (inclusive)
        for ((_, _, _, ord), value) in data_guard.range(start_key..=end_key) {
            results.push((*ord, value.clone()));
            // Apply limit if specified
            if let Some(limit) = limit {
                if results.len() >= limit {
                    break;
                }
            }
        }

        Ok(results)
    }
}

#[async_trait::async_trait]
impl Table for Memtable {
    fn id(&self) -> TableId {
        self.id
    }

    async fn update(&self, batch: crate::table::WriteBatch) -> GravelResult<()> {
        // Check if sealed
        let sealed_guard = self.sealed.read().await;
        if *sealed_guard {
            return Err(GravelError::InternalError {
                err: InternalError::new(
                    anyhow::anyhow!("Cannot update sealed Memtable"),
                    Vec::new(),
                ),
            });
        }
        drop(sealed_guard);

        // Process all operations in the batch
        let mut data_guard = self.data.write().await;
        let mut total_size_delta: i64 = 0;
        let mut new_entries = 0;

        for (key, ordinal, value) in batch.operations.iter() {
            let partition = utils::partition(key, self.num_partitions);
            let key_hash = utils::hash(key);
            let map_key = (partition, key_hash.clone(), key.clone(), *ordinal);

            // Update size and count
            let old_value = data_guard.get(&map_key).cloned();
            let old_size = old_value.as_ref().map(|v| v.size()).unwrap_or(0);
            let new_size = value.size();
            total_size_delta += new_size as i64 - old_size as i64;

            if old_value.is_none() {
                new_entries += 1;
            }

            data_guard.insert(map_key, value.clone());
        }
        drop(data_guard);

        // Update counters
        let mut size_guard = self.size.write().await;
        *size_guard = (*size_guard as i64 + total_size_delta) as u64;
        drop(size_guard);

        let mut count_guard = self.count.write().await;
        *count_guard += new_entries;
        drop(count_guard);

        // Write to WAL (write all operations)
        for (key, ordinal, value) in batch.operations.iter() {
            self.wal
                .append(key.clone(), *ordinal, value.clone())
                .await
                .map_err(|e| GravelError::InternalError {
                    err: InternalError::new(e, Vec::new()),
                })?;
        }

        Ok(())
    }

    async fn seal(&self) -> GravelResult<Arc<dyn ROTable>> {
        let mut sealed_guard = self.sealed.write().await;
        *sealed_guard = true;
        drop(sealed_guard);
        // Return a read-only view of the Memtable
        // TODO: don't clone here
        let data = self.data.read().await.clone();
        Ok(Arc::new(ROMemtable {
            id: self.id,
            num_partitions: self.num_partitions,
            data,
        }) as Arc<dyn ROTable>)
    }
}

// A read-only view of a sealed Memtable
pub struct ROMemtable {
    pub id: TableId,
    pub num_partitions: u64,
    pub data: BTreeMap<(u64, u64, Bytes, u64), Value>,
}
impl ROMemtable {
    pub fn inner(&self) -> &BTreeMap<(u64, u64, Bytes, u64), Value> {
        &self.data
    }
}

#[async_trait::async_trait]
impl ROTable for ROMemtable {
    async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Value>> {
        let partition = utils::partition(key, self.num_partitions);
        let key_hash = utils::hash(key);
        let map_key = (partition, key_hash, key.clone(), ordinal);
        Ok(self.data.get(&map_key).cloned())
    }

    async fn scan(
        &self,
        key: &Bytes,
        o_min: u64,
        o_max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Value)>> {
        let partition = utils::partition(key, self.num_partitions);
        let key_hash = utils::hash(key);
        let mut results: Vec<(u64, Value)> = Vec::new();

        // Use range query on BTreeMap: (partition, key_hash, key, o_min) to (partition, key_hash, key, o_max)
        let start_key = (partition, key_hash, key.clone(), o_min);
        let end_key = (partition, key_hash, key.clone(), o_max);

        // BTreeMap range: start_key (inclusive) to end_key (inclusive)
        for ((_, _, _, ord), value) in self.data.range(start_key..=end_key) {
            results.push((*ord, value.clone()));
            // Apply limit if specified
            if let Some(limit) = limit {
                if results.len() >= limit {
                    break;
                }
            }
        }

        Ok(results)
    }

    fn id(&self) -> TableId {
        self.id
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

    async fn append(&self, key: Bytes, ordinal: u64, value: Value) -> Result<()> {
        // Write key length, key, and ordinal
        let mut file = self.file.lock().await;
        file.write_u64_le(key.len() as u64).await?;
        file.write_all(&key).await?;
        file.write_u64_le(ordinal).await?;

        // Write value
        match value {
            Value::Tombstone => {
                file.write_u8(0).await?;
            }
            Value::Data { bytes, expiry } => {
                file.write_u8(1).await?;
                // Write expiry (u32, 0 means no expiry)
                file.write_u32_le(expiry.map(|e| e.get()).unwrap_or(0))
                    .await?;
                file.write_u64_le(bytes.len() as u64).await?;
                file.write_all(&bytes).await?;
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
