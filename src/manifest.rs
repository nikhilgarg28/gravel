use crate::error::{GravelError, GravelResult};
use crate::options::DBOptions;
use crate::table::TableId;
use bytes::Bytes;
use flatbuffers::{self, FlatBufferBuilder};
use std::path::Path;
use tokio::fs;
use tokio::io::AsyncReadExt;

pub struct Manifest {
    pub version: u32,
    pub options: DBOptions,
    pub table_ids: Vec<TableId>,
    pub active_memtable_id: Option<TableId>,
    pub sealed_memtable_ids: Vec<TableId>,
    pub cumulative_crc32: u32,
}

impl Manifest {
    pub fn new(options: DBOptions) -> Self {
        Self {
            version: 1,
            options,
            table_ids: Vec::new(),
            active_memtable_id: None,
            sealed_memtable_ids: Vec::new(),
            cumulative_crc32: 0,
        }
    }

    pub fn update_table_ids(&mut self, table_ids: Vec<TableId>) {
        self.table_ids = table_ids;
    }

    pub fn add_table_id(&mut self, table_id: TableId) {
        self.table_ids.push(table_id);
    }

    pub fn update_active_memtable_id(&mut self, id: Option<TableId>) {
        self.active_memtable_id = id;
    }

    pub fn add_sealed_memtable_id(&mut self, id: TableId) {
        self.sealed_memtable_ids.push(id);
    }

    pub fn remove_sealed_memtable_id(&mut self, id: TableId) {
        self.sealed_memtable_ids.retain(|&x| x != id);
    }

    pub fn update_crc32(&mut self, crc32: u32) {
        self.cumulative_crc32 = crc32;
    }

    pub async fn write(path: &Path, manifest: &Manifest) -> GravelResult<()> {
        let bytes: Bytes = manifest.into();
        fs::write(path, bytes.as_ref()).await?;
        // Fsync to ensure manifest is persisted
        let file = fs::File::open(path).await?;
        file.sync_all().await?;
        Ok(())
    }

    pub async fn read(path: &Path) -> GravelResult<Self> {
        let mut file = fs::File::open(path).await?;
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).await?;
        let bytes = Bytes::from(buffer);
        Self::try_from(bytes)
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

    impl<'a> TryFrom<&'a FlatManifest<'a>> for Manifest {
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

            Ok(Manifest {
                version,
                options,
                table_ids,
                active_memtable_id,
                sealed_memtable_ids,
                cumulative_crc32,
            })
        }
    }

    impl From<&Manifest> for Bytes {
        fn from(manifest: &Manifest) -> Self {
            let mut builder = FlatBufferBuilder::with_capacity(4096);
            let manifest_offset = Manifest::build(manifest, &mut builder);
            builder.finish(manifest_offset, None);
            Bytes::copy_from_slice(builder.finished_data())
        }
    }

    impl Manifest {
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

    impl TryFrom<Bytes> for Manifest {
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

    fn verify_manifest_round_trip(original: &Manifest) {
        // Serialize
        let bytes: Bytes = original.into();

        // Deserialize
        let deserialized = Manifest::try_from(bytes).unwrap();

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
    }

    #[test]
    fn test_manifest_empty() {
        let options = DBOptions::new(PathBuf::from("/test/db"), 10, 1024 * 1024, 64);
        let manifest = Manifest::new(options);
        verify_manifest_round_trip(&manifest);
    }

    #[test]
    fn test_manifest_basic() {
        let options = DBOptions::new(PathBuf::from("/test/db"), 10, 1024 * 1024, 64);
        let mut manifest = Manifest::new(options);

        manifest.add_table_id(TableId::from_u64(1));
        manifest.add_table_id(TableId::from_u64(2));
        manifest.update_active_memtable_id(Some(TableId::from_u64(10)));
        manifest.add_sealed_memtable_id(TableId::from_u64(4));
        manifest.update_crc32(12345);

        verify_manifest_round_trip(&manifest);
    }

    #[test]
    fn test_manifest_complex() {
        let mut options = DBOptions::new(
            PathBuf::from("/complex/path/with/slashes"),
            100,
            1024 * 1024 * 1024,
            256,
        );
        options.wal_fsync_interval_ms = None;

        let mut manifest = Manifest::new(options);
        manifest.version = 2;

        // Add many table IDs
        for i in 1..=20 {
            manifest.add_table_id(TableId::from_u64(i * 10));
        }

        // Set active memtable
        manifest.update_active_memtable_id(Some(TableId::from_u64(999)));

        // Add many sealed memtables
        for i in 1..=15 {
            manifest.add_sealed_memtable_id(TableId::from_u64(i * 7));
        }

        manifest.update_crc32(0xDEADBEEF);

        verify_manifest_round_trip(&manifest);
    }
}
