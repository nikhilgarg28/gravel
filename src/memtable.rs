use crate::error::{GravelError, GravelResult, InternalError};
use crate::table::{ROTable, Table, TableId, Value, WriteBatch};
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

// "GRVL"
// Every wal entry starts with this magic bytes
const MAGIC_BYTES: [u8; 8] = [0x47, 0x52, 0x56, 0x4C, 0x00, 0x00, 0x00, 0x00];

pub struct Memtable {
    id: TableId,
    num_partitions: u64,
    // Key is (partition, hash(key), key, ordinal) tuple for BTreeMap ordering
    // Partition allows easy per-partition dumping to disk
    data: RwLock<BTreeMap<(u64, u64, Bytes, u64), Value>>,
    wal: WAL,
    sealed: RwLock<bool>,
    size: RwLock<u64>,  // approx size of the space in bytes
    count: RwLock<u64>, // number of entries
}

impl Memtable {
    pub fn id(&self) -> TableId {
        self.id
    }

    pub async fn new(
        id: TableId,
        data_dir: PathBuf,
        num_partitions: u64,
        initial_crc32: u32,
        flush_interval_ms: Option<u64>,
    ) -> Result<Self> {
        let wal_path = data_dir.join(format!("{}.wal", id.as_u64()));
        let wal = WAL::create(wal_path, initial_crc32, flush_interval_ms).await?;
        Ok(Self {
            id,
            num_partitions,
            data: RwLock::new(BTreeMap::new()),
            wal,
            sealed: RwLock::new(false),
            size: RwLock::new(0),
            count: RwLock::new(0),
        })
    }

    /// Open a memtable from an existing WAL file, populating it with entries from the WAL.
    /// Returns the memtable and the final CRC32 from the WAL.
    pub async fn open(
        id: TableId,
        data_dir: PathBuf,
        num_partitions: u64,
        expected_initial_crc32: u32,
        flush_interval_ms: Option<u64>,
    ) -> Result<(Self, u32)> {
        let wal_path = data_dir.join(format!("{}.wal", id.as_u64()));
        let (entries, final_crc32) = WAL::open(wal_path, expected_initial_crc32).await?;

        let memtable = Self {
            id,
            num_partitions,
            data: RwLock::new(BTreeMap::new()),
            wal: WAL::create(
                data_dir.join(format!("{}.wal", id.as_u64())),
                final_crc32,
                flush_interval_ms,
            )
            .await?,
            sealed: RwLock::new(false),
            size: RwLock::new(0),
            count: RwLock::new(0),
        };

        // Apply entries to memtable
        memtable.apply(entries).await?;

        Ok((memtable, final_crc32))
    }

    pub async fn size(&self) -> u64 {
        *self.size.read().await
    }
    pub async fn count(&self) -> u64 {
        *self.count.read().await
    }

    /// Apply replayed entries to memtable (for recovery)
    /// This bypasses the sealed check and WAL writing
    async fn apply(&self, entries: Vec<(Bytes, u64, Value)>) -> GravelResult<()> {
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

    /// Seal the memtable, consuming it and returning a read-only view.
    /// This moves the data out of the memtable without cloning.
    pub async fn seal(self) -> GravelResult<ROMemtable> {
        let mut sealed_guard = self.sealed.write().await;
        *sealed_guard = true;
        drop(sealed_guard);

        // Move data out of the memtable
        let data = std::mem::take(&mut *self.data.write().await);

        Ok(ROMemtable {
            id: self.id,
            num_partitions: self.num_partitions,
            data,
            path: self.wal.path().clone(),
        })
    }

    pub async fn flush(&self) -> Result<u32> {
        self.wal.flush().await
    }

    /// Get the final CRC32 from the WAL (used when sealing)
    pub async fn wal_crc32(&self) -> Result<u32> {
        self.wal.crc().await;
        self.wal.flush().await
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

        for (key, ordinal, value) in batch.entries().iter() {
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
        self.wal.write_batch(batch).await?;

        Ok(())
    }
}

// A read-only view of a sealed Memtable
pub struct ROMemtable {
    pub id: TableId,
    pub path: PathBuf,
    pub num_partitions: u64,
    pub data: BTreeMap<(u64, u64, Bytes, u64), Value>,
}
impl ROMemtable {
    pub fn inner(&self) -> &BTreeMap<(u64, u64, Bytes, u64), Value> {
        &self.data
    }

    pub async fn purge(&self) -> Result<()> {
        WAL::purge(self.path.clone()).await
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
    path: PathBuf,
    file: Arc<Mutex<File>>, // File cannot be cloned, so we keep Arc here
    pos: AtomicU64,
    crc32: RwLock<u32>,
    flush_interval_ms: Option<u64>, // None = flush on every write, Some(N) = background flush every N ms
    flush_task_handle: Option<tokio::task::JoinHandle<()>>, // Handle to the background flush task
}

impl Drop for WAL {
    fn drop(&mut self) {
        // Abort the background flush task if it exists
        if let Some(handle) = self.flush_task_handle.take() {
            handle.abort();
        }
    }
}

impl WAL {
    /// Create a new WAL file. Fails if the file already exists.
    /// If flush_interval_ms is Some(N), starts a background task to flush every N ms.
    /// If flush_interval_ms is None, flushes on every write.
    async fn create(
        path: PathBuf,
        initial_crc32: u32,
        flush_interval_ms: Option<u64>,
    ) -> Result<Self> {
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
        file.seek(SeekFrom::Start(8)).await?;

        let mut wal = Self {
            path,
            file: Arc::new(Mutex::new(file)), // File cannot be cloned, so we keep Arc
            pos: AtomicU64::new(8),
            crc32: RwLock::new(initial_crc32),
            flush_interval_ms,
            flush_task_handle: None,
        };

        // Start background flush task if interval is specified
        if let Some(interval_ms) = flush_interval_ms {
            wal.flush_task_handle = Some(wal.start_flush_task(interval_ms));
        }

        Ok(wal)
    }

    /// Open an existing WAL file, parse all entries, and return them along with the final CRC32.
    /// This is used during recovery to rebuild the memtable state.
    /// Verifies that the header's initial_crc32 matches the expected value.
    async fn open(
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
        println!("Reading WAL header");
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

        let crc = header_initial_crc32;

        // Parse all entries
        // read entire WAL file into a buffer
        let mut buffer = Vec::new();
        println!("Reading WAL file into buffer");
        file.read_to_end(&mut buffer).await?;
        let mut replay_crc32 = crc;
        let mut entries = Vec::new();

        fn read_u32(buffer: &[u8], cursor: &mut usize) -> u32 {
            let value = u32::from_le_bytes([
                buffer[*cursor],
                buffer[*cursor + 1],
                buffer[*cursor + 2],
                buffer[*cursor + 3],
            ]);
            *cursor += 4;
            value
        }
        fn read_u64(buffer: &[u8], cursor: &mut usize) -> u64 {
            let value = u64::from_le_bytes([
                buffer[*cursor],
                buffer[*cursor + 1],
                buffer[*cursor + 2],
                buffer[*cursor + 3],
                buffer[*cursor + 4],
                buffer[*cursor + 5],
                buffer[*cursor + 6],
                buffer[*cursor + 7],
            ]);
            *cursor += 8;
            value
        }

        let mut iter = 0;
        let mut cursor = 0;

        loop {
            // check if we can read the magic bytes
            println!("Iteration: {}", iter);
            if cursor + MAGIC_BYTES.len() > buffer.len() {
                break;
            }
            let len = MAGIC_BYTES.len();
            let magic = (0..len).all(|i| buffer[cursor + i] == MAGIC_BYTES[i]);
            println!("Magic: {:?}", magic);
            if !magic {
                break;
            }
            cursor += len;
            iter += 1;
            let mut hasher = Hasher::new_with_initial(replay_crc32);
            let hasher_mut = &mut hasher;
            // read batch marker
            let start = cursor;
            let batch_marker = buffer[cursor];
            cursor += 1;
            if batch_marker != 1 {
                return Err(anyhow::anyhow!("Invalid batch marker: {}", batch_marker));
            }
            // read number of operations
            let num_operations = read_u32(&buffer, &mut cursor);
            assert!(num_operations > 0);
            println!("Number of operations: {}", num_operations);

            for _ in 0..num_operations {
                // Try to read key_len
                let key_len = read_u64(&buffer, &mut cursor) as usize;

                // Read key, ordinal and value
                let key = Bytes::copy_from_slice(&buffer[cursor..cursor + key_len]);
                cursor += key_len;

                let ordinal = read_u64(&buffer, &mut cursor);
                let value_type = buffer[cursor];
                cursor += 1;
                let value = match value_type {
                    0 => Value::Tombstone,
                    1 => {
                        let expiry_raw = read_u32(&buffer, &mut cursor);
                        let expiry = if expiry_raw == 0 {
                            None
                        } else {
                            std::num::NonZeroU32::new(expiry_raw)
                        };
                        let value_len = read_u64(&buffer, &mut cursor) as usize;
                        let bytes = Bytes::copy_from_slice(&buffer[cursor..cursor + value_len]);
                        cursor += value_len;
                        Value::Data { bytes, expiry }
                    }
                    _ => return Err(anyhow::anyhow!("Invalid value type: {}", value_type)),
                };
                entries.push((key, ordinal, value));
                hasher_mut.update(&buffer[start..cursor]);
            }
            let stored_crc32 = read_u32(&buffer, &mut cursor);

            // Calculate expected CRC32
            let expected_crc32 = hasher.finalize();

            // CRC32 mismatch - stop here, don't include this entry
            if stored_crc32 != expected_crc32 {
                // TODO: return error
                break;
            }
            replay_crc32 = stored_crc32;
        }

        Ok((entries, replay_crc32))
    }

    async fn append(&self, key: Bytes, ordinal: u64, value: Value) -> Result<()> {
        // Build entry bytes for CRC32 calculation
        let mut batch = WriteBatch::new();
        batch.append(key, ordinal, value);
        self.write_batch(batch).await?;
        Ok(())
    }
    /// Write a batch of operations to the WAL as a single atomic entry
    async fn write_batch(&self, batch: crate::table::WriteBatch) -> Result<()> {
        // Build batch bytes for CRC32 calculation
        let mut buf = Vec::new();
        buf.push(1); // batch marker
        buf.extend_from_slice(&(batch.entries().len() as u32).to_le_bytes());

        // Write all operations
        for (key, ordinal, value) in batch.entries().iter() {
            // Write key_len, key, ordinal
            buf.extend_from_slice(&(key.len() as u64).to_le_bytes());
            buf.extend_from_slice(key);
            buf.extend_from_slice(&ordinal.to_le_bytes());

            // Write value
            match value {
                Value::Tombstone => {
                    buf.push(0);
                }
                Value::Data { bytes, expiry } => {
                    let expiry_raw = expiry.map(|e| e.get()).unwrap_or(0);
                    buf.push(1);
                    buf.extend_from_slice(&expiry_raw.to_le_bytes());
                    buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                    buf.extend_from_slice(&bytes);
                }
            }
        }

        // Update CRC32
        let mut crc32_guard = self.crc32.write().await;
        let mut hasher = Hasher::new_with_initial(*crc32_guard);
        hasher.update(&buf);
        *crc32_guard = hasher.finalize();
        let current_crc32 = *crc32_guard;
        buf.extend_from_slice(&current_crc32.to_le_bytes());
        let mut file = self.file.lock().await;
        file.write_all(&MAGIC_BYTES).await?;
        file.write_all(&buf).await?;
        drop(crc32_guard);

        // Flush if flush_interval_ms is None (sync mode)
        // Otherwise, let the background flush task handle it
        if self.flush_interval_ms.is_none() {
            file.flush().await?;
        }

        Ok(())
    }

    async fn crc(&self) -> u32 {
        *self.crc32.read().await
    }

    /// Internal flush method - only visible within memtable module
    async fn flush(&self) -> Result<u32> {
        let file = self.file.lock().await;
        file.sync_all().await?;
        Ok(*self.crc32.read().await)
    }

    /// Start a background task to periodically flush the WAL
    /// Returns the JoinHandle which can be used to abort the task
    fn start_flush_task(&self, interval_ms: u64) -> tokio::task::JoinHandle<()> {
        let file = self.file.clone();
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(tokio::time::Duration::from_millis(interval_ms));

            loop {
                interval.tick().await;
                let file_guard = file.lock().await;
                if let Err(e) = file_guard.sync_all().await {
                    eprintln!("Failed to flush WAL: {}", e);
                }
            }
        })
    }
    fn path(&self) -> &PathBuf {
        &self.path
    }

    async fn purge(path: PathBuf) -> Result<()> {
        tokio::fs::remove_file(&path).await?;
        Ok(())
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
        let wal = WAL::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();
        assert_eq!(wal.crc().await, initial_crc32);

        // Verify header was written correctly
        let mut file = tokio::fs::File::open(&wal_path).await.unwrap();
        file.seek(SeekFrom::Start(0)).await.unwrap();
        assert_eq!(file.read_u32_le().await.unwrap(), WAL_VERSION);
        assert_eq!(file.read_u32_le().await.unwrap(), initial_crc32);

        // Append entry and verify CRC32 updates
        wal.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        let crc32_after = wal.crc().await;
        assert_ne!(crc32_after, initial_crc32);

        // Verify flush returns CRC32
        assert_eq!(wal.flush().await.unwrap(), crc32_after);
    }

    #[tokio::test]
    async fn test_wal_replay_with_entries() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        let initial_crc32 = 100;
        let wal = WAL::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();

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

        let final_crc32 = wal.crc().await;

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
            entry_bytes.push(1); // batch marker
            entry_bytes.extend_from_slice(&(1u32).to_le_bytes()); // number of operations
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
        let _wal = WAL::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();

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
        let wal = WAL::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();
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
        let wal1 = WAL::create(wal_path1.clone(), initial_crc32_1, None)
            .await
            .unwrap();
        wal1.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        let final_crc32_1 = wal1.flush().await.unwrap();

        // Create second WAL chaining from first WAL's final CRC32
        let wal2 = WAL::create(wal_path2.clone(), final_crc32_1, None)
            .await
            .unwrap();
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
