use std::path::PathBuf;
pub struct DBOptions {
    pub data_dir: PathBuf,
    pub max_memtables: usize,
    pub max_memtable_size: u64,
}

impl DBOptions {
    pub fn new(data_dir: PathBuf, max_memtables: usize, max_memtable_size: u64) -> Self {
        Self {
            data_dir,
            max_memtables,
            max_memtable_size,
        }
    }
}
