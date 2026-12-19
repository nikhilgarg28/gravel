#![doc = include_str!("../README.md")]

mod block_cache;
mod db;
mod disk;
mod ef;
mod error;
#[rustfmt::skip]
#[allow(unused_imports, dead_code, unsafe_op_in_unsafe_fn, mismatched_lifetime_syntaxes)]
mod generated;
mod io_backend;
mod links;
mod manifest;
mod memtable;
#[cfg(feature = "bench-metrics")]
pub mod metrics;
mod options;
mod sharded;
mod table;
mod utils;

pub use db::DB;
pub use disk::DiskTable as GravelTable;
pub use error::{GravelError, GravelResult};
pub use io_backend::IoBackend;
pub use options::{BlockOptions, CacheLimits, Compaction, Compression, DBOptions, IndexResidency};
pub use sharded::{PutManyError, ShardClient, ShardOptions, ShardReader, ShardedDB};
pub use table::{ROTable, Table, TableId, Value, WriteBatch};

/// Actual fingerprint storage of a published run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResidentIndex {
    /// Direct hash buckets. No other resident lookup structure.
    Buckets,
    Full,
    /// Fingerprint groups are file-backed and reclaimable by the OS.
    Mapped,
    Offsets,
    Paged,
}

/// Snapshot of one immutable run. File IDs identify physical files only.
#[derive(Clone, Copy, Debug)]
pub struct RunStats {
    pub id: u64,
    pub level: u8,
    pub file_bytes: u64,
    /// Encoded, uncompressed row bytes charged against the automatic
    /// merge ceiling. Legacy files without this metadata report None.
    pub row_bytes: Option<u64>,
    /// Heap capacity for group locating and fingerprint data, excluding
    /// Elias–Fano structures, Bloom filters and page cache.
    pub group_bytes: usize,
    /// Payload bytes of the optional in-memory row hash table.
    pub point_bytes: usize,
    /// Resident index allocations including partition directories and a
    /// share of any interleaved filter. Excludes page cache and run handles.
    pub index_bytes: usize,
    pub index: ResidentIndex,
}

/// Sizes of live immutable data and index files at the trim barrier.
/// Excludes WALs, manifests, temporary files and unlinked files pinned by readers.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TrimStats {
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub retired_runs: usize,
}
