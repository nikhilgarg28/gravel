use crate::error::GravelResult;
use crate::utils;
use anyhow::Result;
use bytes::Bytes;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::fs;
use tokio::io::AsyncReadExt;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableId(u64);

static TABLE_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

impl std::fmt::Display for TableId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl TableId {
    pub fn new() -> Self {
        Self(TABLE_ID_COUNTER.fetch_add(1, Ordering::Relaxed))
    }

    pub fn from_u64(id: u64) -> Self {
        Self(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }
}
#[async_trait::async_trait]
pub trait ROTable: Send + Sync {
    /// Get value for (key, ordinal), returning the raw Value (may be tombstone or expired)
    async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Value>>;

    /// Scan entries of a key within ordinal range [o_min, o_max] (both inclusive)
    /// Returns vector of (ordinal, value) pairs sorted by ordinal
    /// Values may be tombstones or expired - caller is responsible for filtering
    /// limit: optional maximum number of results to return
    async fn scan(
        &self,
        key: &Bytes,
        o_min: u64,
        o_max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Value)>>;

    /// Get the table id
    fn id(&self) -> TableId;
}

#[async_trait::async_trait]
pub trait Table: Send + Sync {
    /// Get the table id
    fn id(&self) -> TableId;

    /// Apply a batch of write operations atomically
    async fn update(&self, batch: WriteBatch) -> GravelResult<()>;
}

#[derive(Debug, Clone)]
pub enum Value {
    Tombstone,
    Data {
        bytes: Bytes,
        expiry: Option<std::num::NonZeroU32>, // expiry is UTC timestamp in seconds
    },
}

impl Value {
    pub fn size(&self) -> u64 {
        match self {
            Value::Data { bytes, .. } => bytes.len() as u64 + 1 + 4, // +4 for expiry timestamp
            Value::Tombstone => 1,
        }
    }

    /// Check if value is expired (returns true if expired or None if no expiry)
    pub fn is_expired(&self) -> bool {
        match self {
            Value::Tombstone => false,
            Value::Data { expiry, .. } => {
                if let Some(exp) = expiry {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs() as u32;
                    now >= exp.get()
                } else {
                    false
                }
            }
        }
    }

    /// Get the data bytes, returning None if tombstone or expired
    pub fn data(&self) -> Option<Bytes> {
        match self {
            Value::Tombstone => None,
            Value::Data { bytes, .. } if self.is_expired() => None,
            Value::Data { bytes, .. } => Some(bytes.clone()),
        }
    }

    /// Check if this value represents an existing entry (even if tombstone or expired)
    /// This is used to determine if an entry exists in a level, regardless of its state
    pub fn is_entry(&self) -> bool {
        match self {
            Value::Tombstone => true,   // Tombstone is still an entry
            Value::Data { .. } => true, // Data is an entry (even if expired)
        }
    }
}

/// Write batch for atomic multi-operation updates
pub struct WriteBatch {
    entries: Vec<(Bytes, u64, Value)>, // (key, ordinal, value)
}

impl WriteBatch {
    pub fn entries(&self) -> &[(Bytes, u64, Value)] {
        &self.entries
    }
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
    pub fn append(&mut self, key: Bytes, ordinal: u64, value: Value) {
        self.entries.push((key, ordinal, value));
    }

    /// Add a set operation with optional TTL (in seconds from now)
    pub fn set(&mut self, key: Bytes, ordinal: u64, value: Bytes, ttl_seconds: Option<u32>) {
        let expiry = ttl_seconds.and_then(|ttl| {
            let expiry_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as u32
                + ttl;
            std::num::NonZeroU32::new(expiry_secs)
        });
        self.entries.push((
            key,
            ordinal,
            Value::Data {
                bytes: value,
                expiry,
            },
        ));
    }

    /// Add a delete operation (tombstone)
    pub fn delete(&mut self, key: Bytes, ordinal: u64) {
        self.entries.push((key, ordinal, Value::Tombstone));
    }

    /// Get the number of operations in the batch
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if batch is empty
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

pub struct GravelTable {
    id: TableId,
    path: PathBuf,
    // In a real implementation, this would have an index or mmap'd data
    // Key is (partition, hash(key), key, ordinal) tuple for BTreeMap ordering
    data: Arc<RwLock<BTreeMap<(u64, u64, Bytes, u64), Value>>>,
}

#[async_trait::async_trait]
impl ROTable for GravelTable {
    async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Value>> {
        // Note: GravelTable needs num_partitions to compute partition
        // For now, we'll use a default or store it in the table
        // TODO: store num_partitions in GravelTable or pass it in
        let num_partitions = 64; // Default, should be stored in table metadata
        let partition = utils::partition(key, num_partitions);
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
        // Note: GravelTable needs num_partitions to compute partition
        // TODO: store num_partitions in GravelTable or pass it in
        let num_partitions = 64; // Default, should be stored in table metadata
        let partition = utils::partition(key, num_partitions);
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

    fn id(&self) -> TableId {
        self.id
    }
}

impl GravelTable {
    pub async fn open(id: TableId, data_dir: PathBuf) -> Result<Self> {
        let path = data_dir.join(format!("{}.grvl", id.as_u64()));
        let mut file = fs::File::open(&path).await?;

        // TODO: replace with proper file format based parsing
        let mut data = BTreeMap::new();

        // Read all entries from the file
        // Format: num_entries, then for each entry:
        //   - partition (u64)
        //   - key_len (u64)
        //   - key_bytes
        //   - ordinal (u64)
        //   - value_type (u8)
        //   - value (if not tombstone)
        let num_entries = file.read_u64_le().await?;
        for _ in 0..num_entries {
            // Read partition
            let partition = file.read_u64_le().await?;

            // Read key
            let key_len = file.read_u64_le().await?;
            let mut key_buf = vec![0u8; key_len as usize];
            file.read_exact(&mut key_buf).await?;
            let key = Bytes::from(key_buf);

            // Read ordinal
            let ordinal = file.read_u64_le().await?;

            // Read value type
            let value_type = file.read_u8().await?;
            let value = if value_type == 0 {
                Value::Tombstone
            } else {
                // Read expiry (0 means no expiry) - must match write order
                let expiry_raw = file.read_u32_le().await?;
                let expiry = std::num::NonZeroU32::new(expiry_raw);
                let value_len = file.read_u64_le().await?;
                let mut value_buf = vec![0u8; value_len as usize];
                file.read_exact(&mut value_buf).await?;
                Value::Data {
                    bytes: Bytes::from(value_buf),
                    expiry,
                }
            };

            let key_hash = utils::hash(&key);
            data.insert((partition, key_hash, key, ordinal), value);
        }

        Ok(GravelTable {
            id,
            path,
            data: Arc::new(RwLock::new(data)),
        })
    }
}
