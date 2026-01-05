use crate::error::{GravelError, GravelResult};
use crate::options::DBOptions;
use crate::table::TableId;
use bytes::Bytes;
use crc32fast::Hasher;
use flatbuffers::{self, FlatBufferBuilder};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs;
use tokio::io::AsyncReadExt;
use tokio::sync::RwLock;

/// Internal manifest data structure
pub struct ManifestData {
    pub version: u32,
    pub options: DBOptions,
    pub table_ids: Vec<TableId>,
    pub active_memtable_id: Option<TableId>,
    pub sealed_memtable_ids: Vec<TableId>,
    pub cumulative_crc32: u32,
    pub next_table_id: u64, // Ground truth for generating new table IDs
}

/// Manifest with embedded lock for thread-safe access
#[derive(Clone)]
pub struct Manifest {
    inner: Arc<RwLock<ManifestData>>,
    path: PathBuf,
}

impl Manifest {
    /// Create a new manifest from options
    pub fn new(options: DBOptions, path: PathBuf) -> Self {
        let data = ManifestData {
            version: 1,
            options,
            table_ids: Vec::new(),
            active_memtable_id: None,
            sealed_memtable_ids: Vec::new(),
            cumulative_crc32: 0,
            next_table_id: 1, // Start from 1, 0 is reserved/invalid
        };
        Self {
            inner: Arc::new(RwLock::new(data)),
            path,
        }
    }

    /// Read manifest from disk
    pub async fn read(path: &Path) -> GravelResult<Self> {
        let mut file = fs::File::open(path).await?;
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).await?;
        let bytes = Bytes::from(buffer);
        let data: ManifestData = bytes.try_into()?;
        Ok(Self {
            inner: Arc::new(RwLock::new(data)),
            path: path.to_path_buf(),
        })
    }

    /// Open manifest from path, creating a new one if it doesn't exist
    pub async fn open(path: PathBuf, options: DBOptions) -> GravelResult<Self> {
        if path.exists() {
            Self::read(&path).await
        } else {
            let manifest = Self::new(options, path.clone());
            manifest.write().await?;
            Ok(manifest)
        }
    }

    /// Write manifest to disk
    pub async fn write(&self) -> GravelResult<()> {
        let data = self.inner.read().await;
        let bytes: Bytes = (&*data).into();
        fs::write(&self.path, bytes.as_ref()).await?;
        // Fsync to ensure manifest is persisted
        let file = fs::File::open(&self.path).await?;
        file.sync_all().await?;
        Ok(())
    }

    /// Get table IDs (read-only access)
    pub async fn table_ids(&self) -> Vec<TableId> {
        let data = self.inner.read().await;
        data.table_ids.clone()
    }

    /// Get cumulative CRC32 (read-only access)
    pub async fn cumulative_crc32(&self) -> u32 {
        let data = self.inner.read().await;
        data.cumulative_crc32
    }

    /// Get sealed memtable IDs (read-only access)
    pub async fn sealed_memtable_ids(&self) -> Vec<TableId> {
        let data = self.inner.read().await;
        data.sealed_memtable_ids.clone()
    }

    /// Get active memtable ID (read-only access)
    pub async fn active_memtable_id(&self) -> Option<TableId> {
        let data = self.inner.read().await;
        data.active_memtable_id
    }

    /// Commit a table build: update CRC32, add table ID, remove sealed memtable ID, and persist
    pub async fn commit_table_build(&self, id: TableId, wal_crc32: u32) -> GravelResult<()> {
        let mut data = self.inner.write().await;
        data.cumulative_crc32 = wal_crc32;
        data.table_ids.push(id);
        data.sealed_memtable_ids.retain(|&x| x != id);

        // Persist manifest
        self.write().await?;

        Ok(())
    }

    /// Add sealed memtable ID and update active memtable ID
    pub async fn seal_active(&self, old_id: TableId, new_id: TableId) {
        let mut data = self.inner.write().await;
        data.sealed_memtable_ids.push(old_id);
        data.active_memtable_id = Some(new_id);
        // TODO: this should persist the manifest
        // Note: We don't persist here - that happens when the table is built
    }

    /// Increment next_table_id and return a new TableId.
    /// This is the ground truth for generating new table IDs.
    pub async fn incr_table_id(&self) -> TableId {
        let mut data = self.inner.write().await;
        let new_id = data.next_table_id;
        data.next_table_id += 1;
        TableId::from_u64(new_id)
    }
}

// FlatBuffers serialization support
pub mod fbs {
    use super::*;
    use crate::generated::flat::manifest::{
        DBOptions as FlatDBOptions, DBOptionsArgs as FlatDBOptionsArgs, Manifest as FlatManifest,
        ManifestArgs as FlatManifestArgs,
    };

    impl<'a> TryFrom<&'a [u8]> for FlatManifest<'a> {
        type Error = GravelError;

        fn try_from(data: &'a [u8]) -> Result<Self, Self::Error> {
            use crate::error::InternalError;
            flatbuffers::root::<FlatManifest>(data).map_err(|e| GravelError::InternalError {
                err: InternalError::new(e.into(), Vec::new()),
            })
        }
    }

    impl<'a> TryFrom<&'a FlatManifest<'a>> for ManifestData {
        type Error = GravelError;

        fn try_from(flat: &'a FlatManifest<'a>) -> Result<Self, Self::Error> {
            use crate::error::InternalError;
            let version = flat.version();
            let options_flat = flat.options().ok_or(GravelError::InternalError {
                err: InternalError::new(anyhow::anyhow!("missing options"), Vec::new()),
            })?;
            let options = DBOptions::try_from(&options_flat)?;
            let table_ids_vec = flat.table_ids().ok_or(GravelError::InternalError {
                err: InternalError::new(anyhow::anyhow!("missing table_ids"), Vec::new()),
            })?;
            let table_ids: Vec<TableId> = table_ids_vec
                .iter()
                .map(|id| TableId::from_u64(id))
                .collect();
            let active_id = flat.active_memtable_id();
            let active_memtable_id = if active_id == 0 {
                None
            } else {
                Some(TableId::from_u64(active_id))
            };
            let sealed_ids_vec = flat
                .sealed_memtable_ids()
                .ok_or(GravelError::InternalError {
                    err: InternalError::new(
                        anyhow::anyhow!("missing sealed_memtable_ids"),
                        Vec::new(),
                    ),
                })?;
            let sealed_memtable_ids: Vec<TableId> = sealed_ids_vec
                .iter()
                .map(|id| TableId::from_u64(id))
                .collect();
            let cumulative_crc32 = flat.cumulative_crc32();
            // For backward compatibility, if next_table_id is 0 (default/unset), derive it from existing IDs
            let next_table_id_raw = flat.next_table_id();
            let next_table_id = if next_table_id_raw == 0 {
                let max_table_id = table_ids
                    .iter()
                    .map(|id| id.as_u64())
                    .chain(active_memtable_id.map(|id| id.as_u64()))
                    .chain(sealed_memtable_ids.iter().map(|id| id.as_u64()))
                    .max()
                    .unwrap_or(0);
                max_table_id + 1
            } else {
                next_table_id_raw
            };

            Ok(ManifestData {
                version,
                options,
                table_ids,
                active_memtable_id,
                sealed_memtable_ids,
                cumulative_crc32,
                next_table_id,
            })
        }
    }

    impl From<&ManifestData> for Bytes {
        fn from(data: &ManifestData) -> Self {
            let mut builder = FlatBufferBuilder::with_capacity(4096);
            let manifest_offset = ManifestData::build(data, &mut builder);
            builder.finish(manifest_offset, None);
            Bytes::copy_from_slice(builder.finished_data())
        }
    }

    impl ManifestData {
        pub fn build<'a>(
            &self,
            builder: &mut FlatBufferBuilder<'a>,
        ) -> flatbuffers::WIPOffset<FlatManifest<'a>> {
            // Build DBOptions
            let data_dir_str =
                builder.create_string(self.options.data_dir.to_string_lossy().as_ref());
            let options_offset = FlatDBOptions::create(
                builder,
                &FlatDBOptionsArgs {
                    data_dir: Some(data_dir_str),
                    max_memtables: self.options.max_memtables as u32,
                    max_memtable_size: self.options.max_memtable_size,
                    num_partitions: self.options.num_partitions,
                    wal_fsync_interval_ms: self.options.wal_fsync_interval_ms.unwrap_or(0),
                },
            );

            // Build table_ids vector
            let table_ids_vec: Vec<u64> = self.table_ids.iter().map(|id| id.as_u64()).collect();
            let table_ids_offset = builder.create_vector(&table_ids_vec);

            // Build sealed_memtable_ids vector
            let sealed_ids_vec: Vec<u64> = self
                .sealed_memtable_ids
                .iter()
                .map(|id| id.as_u64())
                .collect();
            let sealed_ids_offset = builder.create_vector(&sealed_ids_vec);

            // Build Manifest
            let manifest_args = FlatManifestArgs {
                version: self.version,
                options: Some(options_offset),
                table_ids: Some(table_ids_offset),
                active_memtable_id: self.active_memtable_id.map(|id| id.as_u64()).unwrap_or(0),
                sealed_memtable_ids: Some(sealed_ids_offset),
                cumulative_crc32: self.cumulative_crc32,
                next_table_id: self.next_table_id,
            };

            FlatManifest::create(builder, &manifest_args)
        }
    }

    impl<'a> TryFrom<&'a FlatDBOptions<'a>> for DBOptions {
        type Error = GravelError;

        fn try_from(flat: &'a FlatDBOptions<'a>) -> Result<Self, Self::Error> {
            use crate::error::InternalError;
            use std::path::PathBuf;
            let data_dir_str = flat.data_dir().ok_or(GravelError::InternalError {
                err: InternalError::new(anyhow::anyhow!("missing data_dir"), Vec::new()),
            })?;
            let data_dir = PathBuf::from(data_dir_str.to_string());
            let max_memtables = flat.max_memtables() as usize;
            let max_memtable_size = flat.max_memtable_size();
            let num_partitions = flat.num_partitions();
            let wal_fsync_interval_ms = flat.wal_fsync_interval_ms();
            let wal_fsync_interval_ms = if wal_fsync_interval_ms == 0 {
                None
            } else {
                Some(wal_fsync_interval_ms)
            };

            Ok(DBOptions {
                data_dir,
                max_memtables,
                max_memtable_size,
                num_partitions,
                wal_fsync_interval_ms,
            })
        }
    }

    impl TryFrom<Bytes> for ManifestData {
        type Error = GravelError;

        fn try_from(value: Bytes) -> Result<Self, Self::Error> {
            let flat_manifest: FlatManifest = value.as_ref().try_into()?;
            Self::try_from(&flat_manifest)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn verify_manifest_round_trip(original: &ManifestData) {
        // Serialize
        let bytes: Bytes = original.into();

        // Deserialize
        let deserialized = ManifestData::try_from(bytes).unwrap();

        // Verify all fields match
        assert_eq!(deserialized.version, original.version);
        assert_eq!(deserialized.options.data_dir, original.options.data_dir);
        assert_eq!(
            deserialized.options.max_memtables,
            original.options.max_memtables
        );
        assert_eq!(
            deserialized.options.max_memtable_size,
            original.options.max_memtable_size
        );
        assert_eq!(
            deserialized.options.num_partitions,
            original.options.num_partitions
        );
        assert_eq!(
            deserialized.options.wal_fsync_interval_ms,
            original.options.wal_fsync_interval_ms
        );
        assert_eq!(deserialized.table_ids, original.table_ids);
        assert_eq!(deserialized.active_memtable_id, original.active_memtable_id);
        assert_eq!(
            deserialized.sealed_memtable_ids,
            original.sealed_memtable_ids
        );
        assert_eq!(deserialized.cumulative_crc32, original.cumulative_crc32);
        assert_eq!(deserialized.next_table_id, original.next_table_id);
    }

    #[test]
    fn test_manifest_empty() {
        let options = DBOptions::new(PathBuf::from("/test/db"), 10, 1024 * 1024, 64);
        let data = ManifestData {
            version: 1,
            options,
            table_ids: Vec::new(),
            active_memtable_id: None,
            sealed_memtable_ids: Vec::new(),
            cumulative_crc32: 0,
            next_table_id: 1,
        };
        verify_manifest_round_trip(&data);
    }

    #[test]
    fn test_manifest_basic() {
        let options = DBOptions::new(PathBuf::from("/test/db"), 10, 1024 * 1024, 64);
        let data = ManifestData {
            version: 1,
            options,
            table_ids: vec![TableId::from_u64(1), TableId::from_u64(2)],
            active_memtable_id: Some(TableId::from_u64(3)),
            sealed_memtable_ids: vec![TableId::from_u64(4)],
            cumulative_crc32: 12345,
            next_table_id: 5,
        };
        verify_manifest_round_trip(&data);
    }

    #[test]
    fn test_manifest_complex() {
        let options = DBOptions::new(PathBuf::from("/test/db"), 10, 1024 * 1024, 64);
        let data = ManifestData {
            version: 2,
            options,
            table_ids: vec![
                TableId::from_u64(1),
                TableId::from_u64(2),
                TableId::from_u64(3),
            ],
            active_memtable_id: Some(TableId::from_u64(100)),
            sealed_memtable_ids: vec![
                TableId::from_u64(4),
                TableId::from_u64(5),
                TableId::from_u64(6),
            ],
            cumulative_crc32: 98765,
            next_table_id: 101,
        };
        verify_manifest_round_trip(&data);
    }
}
