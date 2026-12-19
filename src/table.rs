use crate::error::GravelResult;
use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering};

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
                        .as_secs();
                    now >= u64::from(exp.get())
                } else {
                    false
                }
            }
        }
    }

    pub(crate) fn into_data_at(self, now: u64) -> Option<Bytes> {
        match self {
            Self::Data { bytes, expiry } if expiry.is_none_or(|e| now < u64::from(e.get())) => {
                Some(bytes)
            }
            _ => None,
        }
    }

    /// Move the owned handle into the reply without a second refcount pair.
    pub(crate) fn into_data(self) -> Option<Bytes> {
        if self.is_expired() {
            return None;
        }
        match self {
            Self::Tombstone => None,
            Self::Data { bytes, .. } => Some(bytes),
        }
    }

    /// Get the data bytes, returning None if tombstone or expired
    pub fn data(&self) -> Option<Bytes> {
        match self {
            Value::Tombstone => None,
            Value::Data { .. } if self.is_expired() => None,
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
    pub(crate) fn validate(&self, point_only: bool) -> GravelResult<()> {
        for (key, ordinal, value) in self.entries() {
            if point_only && *ordinal != 0 {
                return Err(crate::GravelError::PointOnly);
            }
            if key.len() > u16::MAX as usize || value.size() > u32::MAX as u64 {
                return Err(anyhow::anyhow!("entry exceeds table format limits").into());
            }
        }
        Ok(())
    }

    pub(crate) fn replacement(key: Bytes, ordinal: u64, replacement: Option<Bytes>) -> Self {
        let mut batch = Self::new();
        match replacement {
            Some(v) => batch.set(key, ordinal, v, None),
            None => batch.delete(key, ordinal),
        }
        batch
    }

    pub(crate) fn into_entries(self) -> Vec<(Bytes, u64, Value)> {
        self.entries
    }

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

    /// Insert or replace the value for a plain key.
    pub fn put(&mut self, key: Bytes, value: Bytes) {
        self.set(key, 0, value, None);
    }

    pub fn remove(&mut self, key: Bytes) {
        self.delete(key, 0);
    }

    /// Add a set operation with optional TTL (in seconds from now)
    pub fn set(&mut self, key: Bytes, ordinal: u64, value: Bytes, ttl_seconds: Option<u32>) {
        let expiry = ttl_seconds.and_then(|ttl| {
            let expiry_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                .saturating_add(u64::from(ttl))
                .min(u64::from(u32::MAX)) as u32;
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
