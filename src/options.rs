use std::path::PathBuf;

#[derive(Clone)]
pub struct DBOptions {
    pub data_dir: PathBuf,
    pub max_memtables: usize,
    pub max_memtable_size: u64,
    pub num_partitions: u64, // Number of partitions for key distribution
    pub wal_fsync_interval_ms: Option<u64>, // None = fsync on every write, Some(N) = background fsync every N ms
}

impl DBOptions {
    pub fn new(
        data_dir: PathBuf,
        max_memtables: usize,
        max_memtable_size: u64,
        num_partitions: u64,
    ) -> Self {
        Self {
            data_dir,
            max_memtables,
            max_memtable_size,
            num_partitions,
            wal_fsync_interval_ms: Some(1000), // Default: 1 second
        }
    }
}
