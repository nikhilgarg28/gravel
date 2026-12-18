use std::path::PathBuf;

#[derive(Clone)]
pub struct DBOptions {
    /// Keep a cross-run key filter in RAM. Can change on reopen.
    pub link_runs: bool,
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
    pub fn new(
        data_dir: PathBuf,
        max_memtables: usize,
        max_memtable_size: u64,
        num_partitions: u64,
    ) -> Self {
        Self {
            link_runs: true,
            data_dir,
            max_memtables,
            max_memtable_size,
            num_partitions,
            wal_fsync_interval_ms: Some(1000), // Default: 1 second
        }
    }
}
