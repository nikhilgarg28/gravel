use crate::error::{GravelError, GravelResult, InternalError};
use crate::table::{ROTable, Table, TableId, Value};
use crate::utils;
use anyhow::Result;
use bytes::Bytes;
use crc32fast::Hasher;
use std::collections::BTreeMap;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::fs;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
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
        Self::open_with_crc32(id, data_dir, num_partitions, 0).await
    }

    pub async fn open_with_crc32(
        id: TableId,
        data_dir: PathBuf,
        num_partitions: u64,
        initial_crc32: u32,
    ) -> Result<Self> {
        let wal_path = data_dir.join(format!("{}.wal", id.as_u64()));
        Ok(Self {
            id,
            num_partitions,
            data: Arc::new(RwLock::new(BTreeMap::new())),
            wal: Arc::new(WAL::create(wal_path, initial_crc32).await?),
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

    /// Apply replayed entries to memtable (for recovery)
    /// This bypasses the sealed check and WAL writing
    pub async fn apply_replayed_entries(
        &self,
        entries: Vec<(Bytes, u64, Value)>,
    ) -> GravelResult<()> {
        let mut data_guard = self.data.write().await;
        let mut total_size_delta: i64 = 0;
        let mut new_entries = 0;

        for (key, ordinal, value) in entries {
            let partition = utils::partition(&key, self.num_partitions);
            let key_hash = utils::hash(&key);
            let map_key = (partition, key_hash, key.clone(), ordinal);

            // Update size and count
            let old_value = data_guard.get(&map_key).cloned();
            let old_size = old_value.as_ref().map(|v| v.size()).unwrap_or(0);
            let new_size = value.size();
            total_size_delta += new_size as i64 - old_size as i64;

            if old_value.is_none() {
                new_entries += 1;
            }

            data_guard.insert(map_key, value);
        }
        drop(data_guard);

        // Update counters
        let mut size_guard = self.size.write().await;
        *size_guard = (*size_guard as i64 + total_size_delta) as u64;
        drop(size_guard);

        let mut count_guard = self.count.write().await;
        *count_guard += new_entries;
        drop(count_guard);

        Ok(())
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

        // Write to WAL as a single batch entry
        let mut file = self.wal.file.lock().await;

        // Write batch marker
        file.write_u8(1).await?; // 1 = batch

        // Write number of operations
        file.write_u32_le(batch.operations.len() as u32).await?;

        // Build batch bytes for CRC32 calculation
        let mut batch_bytes = Vec::new();
        batch_bytes.push(1); // batch marker
        batch_bytes.extend_from_slice(&(batch.operations.len() as u32).to_le_bytes());

        // Write all operations
        for (key, ordinal, value) in batch.operations.iter() {
            // Write key_len, key, ordinal
            file.write_u64_le(key.len() as u64).await?;
            file.write_all(key).await?;
            file.write_u64_le(*ordinal).await?;

            // Add to batch_bytes for CRC32
            batch_bytes.extend_from_slice(&(key.len() as u64).to_le_bytes());
            batch_bytes.extend_from_slice(key);
            batch_bytes.extend_from_slice(&ordinal.to_le_bytes());

            // Write value
            match value {
                Value::Tombstone => {
                    file.write_u8(0).await?;
                    batch_bytes.push(0);
                }
                Value::Data { bytes, expiry } => {
                    file.write_u8(1).await?;
                    let expiry_raw = expiry.map(|e| e.get()).unwrap_or(0);
                    file.write_u32_le(expiry_raw).await?;
                    file.write_u64_le(bytes.len() as u64).await?;
                    file.write_all(bytes).await?;

                    // Add to batch_bytes for CRC32
                    batch_bytes.push(1);
                    batch_bytes.extend_from_slice(&expiry_raw.to_le_bytes());
                    batch_bytes.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                    batch_bytes.extend_from_slice(bytes);
                }
            }
        }

        // Update CRC32
        let mut crc32_guard = self.wal.crc32.write().await;
        let mut hasher = Hasher::new_with_initial(*crc32_guard);
        hasher.update(&batch_bytes);
        *crc32_guard = hasher.finalize();
        let current_crc32 = *crc32_guard;
        drop(crc32_guard);

        // Write CRC32 after batch
        file.write_u32_le(current_crc32).await?;
        file.flush().await?;
        drop(file);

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

const WAL_VERSION: u32 = 1;

pub struct WAL {
    path: Arc<PathBuf>,
    file: Arc<Mutex<File>>,
    pos: AtomicU64,
    crc32: Arc<RwLock<u32>>,
}

impl WAL {
    /// Create a new WAL file. Fails if the file already exists.
    pub async fn create(path: PathBuf, initial_crc32: u32) -> Result<Self> {
        // Verify file doesn't exist
        if fs::metadata(&path).await.is_ok() {
            return Err(anyhow::anyhow!("WAL file already exists: {:?}", path));
        }

        let mut file = fs::File::create(&path).await?;

        // Write header
        file.seek(SeekFrom::Start(0)).await?;
        file.write_u32_le(WAL_VERSION).await?;
        file.write_u32_le(initial_crc32).await?;
        file.flush().await?;

        // Presize the file to 1MB
        file.set_len(1024 * 1024).await?;

        Ok(Self {
            path: Arc::new(path),
            file: Arc::new(Mutex::new(file)),
            pos: AtomicU64::new(8),
            crc32: Arc::new(RwLock::new(initial_crc32)),
        })
    }

    /// Open an existing WAL file, parse all entries, and return them along with the final CRC32.
    /// This is used during recovery to rebuild the memtable state.
    /// Verifies that the header's initial_crc32 matches the expected value.
    pub async fn open(
        path: PathBuf,
        expected_initial_crc32: u32,
    ) -> Result<(Vec<(Bytes, u64, Value)>, u32)> {
        // Verify file exists
        if !fs::metadata(&path).await.is_ok() {
            return Err(anyhow::anyhow!("WAL file does not exist: {:?}", path));
        }

        let mut file = fs::OpenOptions::new().read(true).open(&path).await?;

        // Read WAL header
        file.seek(SeekFrom::Start(0)).await?;
        let version = file.read_u32_le().await?;
        if version != WAL_VERSION {
            return Err(anyhow::anyhow!(
                "WAL version mismatch: expected {}, got {}",
                WAL_VERSION,
                version
            ));
        }
        let header_initial_crc32 = file.read_u32_le().await?;

        // Verify initial CRC32 matches expected
        if header_initial_crc32 != expected_initial_crc32 {
            return Err(anyhow::anyhow!(
                "WAL initial CRC32 mismatch: expected {}, got {}",
                expected_initial_crc32,
                header_initial_crc32
            ));
        }

        let initial_crc32 = header_initial_crc32;

        // Parse all entries
        file.seek(SeekFrom::Start(8)).await?;
        let mut replay_crc32 = initial_crc32;
        let mut entries = Vec::new();

        loop {
            // Try to read key_len
            let key_len_result = file.read_u64_le().await;
            if key_len_result.is_err() {
                // End of file or error
                break;
            }
            let key_len = key_len_result? as usize;

            // Read key
            let mut key_buf = vec![0u8; key_len];
            file.read_exact(&mut key_buf).await?;
            let key = Bytes::from(key_buf);

            // Read ordinal
            let ordinal = file.read_u64_le().await?;

            // Read value type
            let value_type = file.read_u8().await?;

            // Build entry bytes for CRC32 verification (up to value type)
            let mut entry_bytes = Vec::new();
            entry_bytes.extend_from_slice(&(key_len as u64).to_le_bytes());
            entry_bytes.extend_from_slice(&key);
            entry_bytes.extend_from_slice(&ordinal.to_le_bytes());
            entry_bytes.push(value_type);

            let value = if value_type == 0 {
                // Tombstone
                Value::Tombstone
            } else {
                // Data
                let expiry_raw = file.read_u32_le().await?;
                let expiry = if expiry_raw == 0 {
                    None
                } else {
                    std::num::NonZeroU32::new(expiry_raw)
                };
                let value_len = file.read_u64_le().await? as usize;
                let mut value_buf = vec![0u8; value_len];
                file.read_exact(&mut value_buf).await?;
                let bytes = Bytes::from(value_buf);

                // Add expiry and value_len to entry_bytes for CRC32
                entry_bytes.extend_from_slice(&expiry_raw.to_le_bytes());
                entry_bytes.extend_from_slice(&(value_len as u64).to_le_bytes());
                entry_bytes.extend_from_slice(&bytes);

                Value::Data { bytes, expiry }
            };

            // Read stored CRC32
            let stored_crc32 = file.read_u32_le().await?;

            // Calculate expected CRC32
            let mut hasher = Hasher::new_with_initial(replay_crc32);
            hasher.update(&entry_bytes);
            let expected_crc32 = hasher.finalize();

            // Verify CRC32
            if stored_crc32 != expected_crc32 {
                // CRC32 mismatch - stop here, don't include this entry
                break;
            }

            // Update replay CRC32
            replay_crc32 = expected_crc32;

            // Add entry
            entries.push((key, ordinal, value));
        }

        Ok((entries, replay_crc32))
    }

    pub(crate) async fn append(&self, key: Bytes, ordinal: u64, value: Value) -> Result<()> {
        // Build entry bytes for CRC32 calculation
        let mut entry_bytes = Vec::new();
        entry_bytes.extend_from_slice(&(key.len() as u64).to_le_bytes());
        entry_bytes.extend_from_slice(&key);
        entry_bytes.extend_from_slice(&ordinal.to_le_bytes());

        match &value {
            Value::Tombstone => {
                entry_bytes.push(0);
            }
            Value::Data { bytes, expiry } => {
                entry_bytes.push(1);
                entry_bytes.extend_from_slice(&expiry.map(|e| e.get()).unwrap_or(0).to_le_bytes());
                entry_bytes.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                entry_bytes.extend_from_slice(bytes);
            }
        }

        // Update CRC32
        let mut crc32_guard = self.crc32.write().await;
        let mut hasher = Hasher::new_with_initial(*crc32_guard);
        hasher.update(&entry_bytes);
        *crc32_guard = hasher.finalize();
        let current_crc32 = *crc32_guard;
        drop(crc32_guard);

        // Write entry data
        let mut file = self.file.lock().await;
        file.write_all(&entry_bytes).await?;
        // Write CRC32 after entry
        file.write_u32_le(current_crc32).await?;
        // TODO: maybe don't flush on every append?
        file.flush().await?;

        Ok(())
    }

    pub fn crc32(&self) -> u32 {
        // This is a synchronous getter, but we need async for RwLock
        // We'll need to make this async or use a different approach
        // For now, let's make it async
        unimplemented!("Use crc32_async instead")
    }

    pub async fn crc32_async(&self) -> u32 {
        *self.crc32.read().await
    }

    pub async fn flush(&self) -> Result<u32> {
        let mut file = self.file.lock().await;
        file.sync_all().await?;
        Ok(*self.crc32.read().await)
    }
}

impl WAL {
    pub fn path(&self) -> Arc<PathBuf> {
        self.path.clone()
    }

    pub async fn replay(&self) -> Result<(Vec<(Bytes, u64, Value)>, u32)> {
        // Header is already read during open, so we start at position 8
        let mut file = self.file.lock().await;
        file.seek(SeekFrom::Start(8)).await?;

        // Initialize replay CRC32 from current WAL CRC32 (which was set from header)
        let initial_crc32 = *self.crc32.read().await;
        let mut replay_crc32 = initial_crc32;
        let mut entries = Vec::new();

        loop {
            // Try to read key_len
            let key_len_result = file.read_u64_le().await;
            if key_len_result.is_err() {
                // End of file or error
                break;
            }
            let key_len = key_len_result? as usize;

            // Read key
            let mut key_buf = vec![0u8; key_len];
            file.read_exact(&mut key_buf).await?;
            let key = Bytes::from(key_buf);

            // Read ordinal
            let ordinal = file.read_u64_le().await?;

            // Read value type
            let value_type = file.read_u8().await?;

            // Build entry bytes for CRC32 verification (up to value type)
            let mut entry_bytes = Vec::new();
            entry_bytes.extend_from_slice(&(key_len as u64).to_le_bytes());
            entry_bytes.extend_from_slice(&key);
            entry_bytes.extend_from_slice(&ordinal.to_le_bytes());
            entry_bytes.push(value_type);

            let value = if value_type == 0 {
                // Tombstone
                Value::Tombstone
            } else {
                // Data
                let expiry_raw = file.read_u32_le().await?;
                let expiry = if expiry_raw == 0 {
                    None
                } else {
                    std::num::NonZeroU32::new(expiry_raw)
                };
                let value_len = file.read_u64_le().await? as usize;
                let mut value_buf = vec![0u8; value_len];
                file.read_exact(&mut value_buf).await?;
                let bytes = Bytes::from(value_buf);

                // Add expiry and value_len to entry_bytes for CRC32
                entry_bytes.extend_from_slice(&expiry_raw.to_le_bytes());
                entry_bytes.extend_from_slice(&(value_len as u64).to_le_bytes());
                entry_bytes.extend_from_slice(&bytes);

                Value::Data { bytes, expiry }
            };

            // Complete entry_bytes for CRC32
            if value_type != 0 {
                // Already added above
            }

            // Read stored CRC32
            let stored_crc32 = file.read_u32_le().await?;

            // Calculate expected CRC32
            let mut hasher = Hasher::new_with_initial(replay_crc32);
            hasher.update(&entry_bytes);
            let expected_crc32 = hasher.finalize();

            // Verify CRC32
            if stored_crc32 != expected_crc32 {
                // CRC32 mismatch - stop here, don't include this entry
                break;
            }

            // Update replay CRC32
            replay_crc32 = expected_crc32;

            // Add entry
            entries.push((key, ordinal, value));
        }

        Ok((entries, replay_crc32))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::Value;
    use bytes::Bytes;
    use std::num::NonZeroU32;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_wal_basic_operations() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        // Create WAL with initial CRC32
        let initial_crc32 = 12345;
        let wal = WAL::create(wal_path.clone(), initial_crc32).await.unwrap();
        assert_eq!(wal.crc32_async().await, initial_crc32);

        // Verify header was written correctly
        let mut file = tokio::fs::File::open(&wal_path).await.unwrap();
        file.seek(SeekFrom::Start(0)).await.unwrap();
        assert_eq!(file.read_u32_le().await.unwrap(), WAL_VERSION);
        assert_eq!(file.read_u32_le().await.unwrap(), initial_crc32);

        // Append entry and verify CRC32 updates
        wal.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        let crc32_after = wal.crc32_async().await;
        assert_ne!(crc32_after, initial_crc32);

        // Verify flush returns CRC32
        assert_eq!(wal.flush().await.unwrap(), crc32_after);
    }

    #[tokio::test]
    async fn test_wal_replay_with_entries() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        let initial_crc32 = 100;
        let wal = WAL::create(wal_path.clone(), initial_crc32).await.unwrap();

        // Write entries of different types
        let expected_entries = vec![
            (Bytes::from("key1"), 1, Value::Tombstone),
            (
                Bytes::from("key2"),
                2,
                Value::Data {
                    bytes: Bytes::from("value2"),
                    expiry: None,
                },
            ),
            (
                Bytes::from("key3"),
                3,
                Value::Data {
                    bytes: Bytes::from("value3"),
                    expiry: Some(NonZeroU32::new(99999).unwrap()),
                },
            ),
        ];

        for (key, ordinal, value) in &expected_entries {
            wal.append(key.clone(), *ordinal, value.clone())
                .await
                .unwrap();
        }

        let final_crc32 = wal.crc32_async().await;

        // Replay and verify all entries
        let (entries, replay_crc32) = WAL::open(wal_path, initial_crc32).await.unwrap();
        assert_eq!(entries.len(), expected_entries.len());
        assert_eq!(replay_crc32, final_crc32);

        // Verify each entry matches
        for (i, (key, ordinal, value)) in expected_entries.iter().enumerate() {
            assert_eq!(entries[i].0, *key);
            assert_eq!(entries[i].1, *ordinal);
            match (&entries[i].2, value) {
                (Value::Tombstone, Value::Tombstone) => {}
                (
                    Value::Data {
                        bytes: b1,
                        expiry: e1,
                    },
                    Value::Data {
                        bytes: b2,
                        expiry: e2,
                    },
                ) => {
                    assert_eq!(b1, b2);
                    assert_eq!(e1, e2);
                }
                _ => panic!("Value mismatch"),
            }
        }

        // Verify CRC32 chaining
        let mut current_crc = initial_crc32;
        for entry in &expected_entries {
            let mut hasher = Hasher::new_with_initial(current_crc);
            let mut entry_bytes = Vec::new();
            entry_bytes.extend_from_slice(&(entry.0.len() as u64).to_le_bytes());
            entry_bytes.extend_from_slice(&entry.0);
            entry_bytes.extend_from_slice(&entry.1.to_le_bytes());
            match &entry.2 {
                Value::Tombstone => entry_bytes.push(0),
                Value::Data { bytes, expiry } => {
                    entry_bytes.push(1);
                    entry_bytes
                        .extend_from_slice(&expiry.map(|e| e.get()).unwrap_or(0).to_le_bytes());
                    entry_bytes.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                    entry_bytes.extend_from_slice(bytes);
                }
            }
            hasher.update(&entry_bytes);
            current_crc = hasher.finalize();
        }
        assert_eq!(current_crc, final_crc32);
    }

    #[tokio::test]
    async fn test_wal_replay_empty() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        let initial_crc32 = 0;
        let _wal = WAL::create(wal_path.clone(), initial_crc32).await.unwrap();

        // Replay empty WAL
        let (entries, replay_crc32) = WAL::open(wal_path, initial_crc32).await.unwrap();
        assert_eq!(entries.len(), 0);
        assert_eq!(replay_crc32, initial_crc32);
    }

    #[tokio::test]
    async fn test_wal_initial_crc32_verification() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        // Create WAL with initial CRC32
        let initial_crc32 = 1000;
        let wal = WAL::create(wal_path.clone(), initial_crc32).await.unwrap();
        wal.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        drop(wal);

        // Try to open with wrong initial CRC32 - should fail
        let result = WAL::open(wal_path.clone(), 9999).await;
        assert!(result.is_err());
        let err_msg = result.err().unwrap().to_string();
        assert!(err_msg.contains("initial CRC32 mismatch"));

        // Open with correct initial CRC32 - should succeed
        let (entries, _) = WAL::open(wal_path, initial_crc32).await.unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn test_wal_version_mismatch() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        // Create a WAL file with wrong version
        let mut file = tokio::fs::File::create(&wal_path).await.unwrap();
        file.write_u32_le(999).await.unwrap(); // Wrong version
        file.write_u32_le(0).await.unwrap(); // initial_crc32
        file.flush().await.unwrap();

        // Opening should fail
        let result = WAL::open(wal_path, 0).await;
        assert!(result.is_err());
        let err_msg = result.err().unwrap().to_string();
        assert!(err_msg.contains("version mismatch"));
    }

    #[tokio::test]
    async fn test_wal_crc32_chaining() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path1 = temp_dir.path().join("test1.wal");
        let wal_path2 = temp_dir.path().join("test2.wal");

        // Create first WAL
        let initial_crc32_1 = 1000;
        let wal1 = WAL::create(wal_path1.clone(), initial_crc32_1)
            .await
            .unwrap();
        wal1.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        let final_crc32_1 = wal1.flush().await.unwrap();

        // Create second WAL chaining from first WAL's final CRC32
        let wal2 = WAL::create(wal_path2.clone(), final_crc32_1).await.unwrap();
        wal2.append(Bytes::from("key2"), 2, Value::Tombstone)
            .await
            .unwrap();
        let final_crc32_2 = wal2.flush().await.unwrap();

        // Verify second WAL can be opened with correct initial CRC32
        let (entries2, replay_crc32_2) = WAL::open(wal_path2, final_crc32_1).await.unwrap();
        assert_eq!(entries2.len(), 1);
        assert_eq!(replay_crc32_2, final_crc32_2);

        // Verify first WAL can still be opened
        let (entries1, replay_crc32_1) = WAL::open(wal_path1, initial_crc32_1).await.unwrap();
        assert_eq!(entries1.len(), 1);
        assert_eq!(replay_crc32_1, final_crc32_1);
    }
}
