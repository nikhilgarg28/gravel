use std::path::PathBuf;

/// Size-tiered merges apply to retained data only. FIFO caches always
/// evict in publication order, independent of this setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compaction {
    Manual,
    /// Promote consecutive files of one level. The byte ceiling bounds
    /// the sum of uncompressed row sizes for a single automatic merge.
    Tiered {
        fan_in: usize,
        max_input_bytes: u64,
    },
}
impl Default for Compaction {
    fn default() -> Self {
        Self::Tiered {
            fan_in: 8,
            max_input_bytes: 512 << 20,
        }
    }
}

/// Which fingerprint groups remain in the heap, selected per shard.
/// Explicit thresholds include all runs at or above the named level.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IndexResidency {
    /// Map the deepest, oldest run’s fingerprints for ordered mmap reads.
    /// Other backends use offsets for that run. Remaining runs
    /// retain fingerprints. Evaluated on open and at each publication.
    #[default]
    Bottommost,
    Full,
    Offsets {
        min_level: u8,
    },
    Paged {
        min_level: u8,
    },
}

/// Destructive FIFO eviction for disposable caches only. Limits apply to
/// published data and index files per logical shard, excluding WALs and builds.
#[derive(Clone, Copy, Debug)]
pub struct CacheLimits {
    pub max_runs: usize,
    pub max_bytes: u64,
}

/// Encoding for newly published blocks. Older runs keep their original layout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Compression {
    /// Zstandard-compressed v2 runs.
    Zstd,
    /// Keep Zstandard only when it saves at least one eighth of the row bytes.
    Adaptive,
    /// No compression. Each block still has a length and CRC.
    Raw,
    /// Ordered v7 groups. Automatically pack ordinary KV rows, share
    /// repeated keys when worthwhile, or retain full row metadata.
    /// With open_mmap, full or mapped fingerprints enable direct lane reads.
    #[default]
    RawRows,
    // Keep the old writer for controlled tests only. v5 is always readable.
    #[cfg(test)]
    LegacyRows,
    /// Encode metadata, keys and values as separate columns (v6).
    Columns,
    /// Encode metadata as columns and keep each key beside its value (v6).
    Hybrid,
}

impl Compression {
    pub(crate) fn version(self) -> u8 {
        match self {
            Self::Zstd => 2,
            Self::Raw | Self::Adaptive => 3,
            #[cfg(test)]
            Self::LegacyRows => 5,
            Self::Columns | Self::Hybrid => 6,
            Self::RawRows => 7,
        }
    }
}

/// Write policy for new immutable runs, including compaction outputs.
/// Changing this on reopen does not rewrite existing files.
#[derive(Clone, Copy, Debug)]
pub struct BlockOptions {
    /// Maximum encoded bytes before compression. A larger row gets its
    /// own block. Use usize::MAX for the original 28-row-only policy.
    pub target_bytes: usize,
    /// Zstandard compression level. Negative levels trade ratio for speed.
    pub zstd_level: i32,
    pub compression: Compression,
    /// Build a per-row hash table for raw mmap point reads. Scans and
    /// ordinary file reads retain the group index.
    pub point_index: bool,
}

impl BlockOptions {
    /// Favor random point hits over index size. Use with open_mmap.
    pub fn indexed_raw() -> Self {
        Self {
            compression: Compression::Raw,
            point_index: true,
            ..Self::default()
        }
    }
}

impl Default for BlockOptions {
    fn default() -> Self {
        Self {
            target_bytes: 16 << 10,
            zstd_level: 1,
            compression: Compression::default(),
            point_index: false,
        }
    }
}

#[derive(Clone)]
pub struct DBOptions {
    /// Keep a cross-run key filter in RAM. Can change on reopen.
    pub link_runs: bool,
    /// None retains all records. Some evicts whole runs, oldest first.
    pub cache_limits: Option<CacheLimits>,
    pub compaction: Compaction,
    pub blocks: BlockOptions,
    pub(crate) point_only: bool,
    pub(crate) mmap: bool,
    pub index_residency: IndexResidency,
    pub data_dir: PathBuf,
    /// Active and sealed memtables combined. Must be at least two.
    pub max_memtables: usize,
    /// Rotate the active WAL at this many encoded bytes, between batches.
    pub max_memtable_size: u64,
    /// Fixed when creating a database. Valid range is 1..=65535.
    pub num_partitions: u64,
    /// None syncs before acknowledgement. Some(ms) schedules periodic syncs (ms > 0).
    pub wal_fsync_interval_ms: Option<u64>,
}

impl DBOptions {
    /// Create or reopen a key-only database. Requires open_mmap and a
    /// dedicated directory. No ordinal index, Bloom filters or compression.
    pub fn point_only(mut self) -> Self {
        self.point_only = true;
        self.link_runs = false;
        self.blocks = BlockOptions {
            compression: Compression::Raw,
            ..Default::default()
        };
        self
    }

    pub fn new(
        data_dir: PathBuf,
        max_memtables: usize,
        max_memtable_size: u64,
        num_partitions: u64,
    ) -> Self {
        Self {
            link_runs: true,
            cache_limits: None,
            compaction: Compaction::default(),
            blocks: Default::default(),
            point_only: false,
            mmap: false,
            index_residency: IndexResidency::default(),
            data_dir,
            max_memtables,
            max_memtable_size,
            num_partitions,
            wal_fsync_interval_ms: Some(1000), // Default: 1 second
        }
    }
}
