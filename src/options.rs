use std::path::PathBuf;
pub struct DBOptions {
    pub data_dir: PathBuf,
    pub max_memtables: usize,
    pub max_memtable_size: u64,
    pub num_partitions: u64, // Number of partitions for key distribution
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
        }
    }
}
