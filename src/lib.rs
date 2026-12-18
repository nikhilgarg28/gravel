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
pub use options::{CacheLimits, Compaction, DBOptions, IndexResidency};
pub use sharded::{ShardOptions, ShardedDB};
pub use table::{ROTable, Table, TableId, Value, WriteBatch};
