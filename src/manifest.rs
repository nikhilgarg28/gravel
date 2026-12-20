use crate::error::GravelError;
use crate::options::DBOptions;
use crate::table::TableId;
use anyhow::{Result, ensure};
use bytes::Bytes;
use flatbuffers::{self, FlatBufferBuilder};
use std::path::Path;
use tokio::fs;
use tokio::io::AsyncWriteExt;

/// Internal manifest data structure
#[derive(Clone)]
pub struct ManifestData {
    pub version: u32,
    pub options: DBOptions,
    pub table_ids: Vec<TableId>,
    pub active_memtable_id: Option<TableId>,
    pub sealed_memtable_ids: Vec<TableId>,
    pub cumulative_crc32: u32,
    pub next_table_id: u64, // Ground truth for generating new table IDs
}

// The writer owns the manifest. Publish a replacement only after syncing the
// files it references. A crash can leave extra files, never a half-written root.
impl ManifestData {
    pub async fn load(options: &DBOptions) -> Result<Option<Self>> {
        let dir = &options.data_dir;
        let bytes = match crate::IoBackend::read(&dir.join("manifest")).await {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        ensure!(bytes.len() >= 4, "truncated manifest");
        let (payload, crc) = bytes.split_at(bytes.len() - 4);
        ensure!(
            crc == crc32fast::hash(payload).to_le_bytes(),
            "invalid manifest checksum or legacy database"
        );
        let mut data = Self::try_from(Bytes::copy_from_slice(payload))?;
        ensure!(
            matches!(data.version, 2..=4),
            "unsupported manifest version"
        );
        ensure!(
            (data.version == 4) == options.point_only,
            "point-only layout mismatch"
        );
        ensure!(
            data.options.num_partitions == options.num_partitions,
            "partition count mismatch"
        );
        // Version 3 orders immutable runs by visibility, independent of
        // their file IDs. A replacement can be older than the active WAL
        // even though its ID was allocated later. WAL order stays strict.
        let mut seen = std::collections::HashSet::new();
        let mut last = 0;
        for id in &data.table_ids {
            ensure!(
                id.as_u64() > 0 && id.as_u64() < data.next_table_id && seen.insert(*id),
                "invalid table ID"
            );
            if data.version == 2 {
                ensure!(id.as_u64() > last, "invalid manifest table order");
                last = id.as_u64();
            }
        }
        for id in data
            .sealed_memtable_ids
            .iter()
            .chain(&data.active_memtable_id)
        {
            ensure!(id.as_u64() > last && seen.insert(*id), "invalid WAL order");
            last = id.as_u64();
        }
        ensure!(
            data.active_memtable_id.is_some() && data.next_table_id > last,
            "invalid active WAL"
        );
        data.options = options.clone();
        Ok(Some(data))
    }

    pub async fn publish(&self) -> Result<()> {
        let dir = &self.options.data_dir;
        // Persist WAL creation or table renames before the manifest references them.
        sync_dir(dir).await?;
        let temp = dir.join("manifest.tmp");
        let bytes = Bytes::from(self);
        let mut file = fs::File::create(&temp).await?;
        file.write_all(&bytes).await?;
        file.write_u32_le(crc32fast::hash(&bytes)).await?;
        file.flush().await?;
        file.sync_all().await?;
        drop(file);
        fs::rename(temp, dir.join("manifest")).await?;
        sync_dir(dir).await
    }
}

async fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    fs::File::open(dir).await?.sync_all().await?;
    Ok(())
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
            let table_ids: Vec<TableId> = table_ids_vec.iter().map(TableId::from_u64).collect();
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
            let sealed_memtable_ids: Vec<TableId> =
                sealed_ids_vec.iter().map(TableId::from_u64).collect();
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
                link_runs: true,
                cache_limits: None,
                compaction: Default::default(),
                blocks: Default::default(),
                point_only: false,
                mmap: false,
                index_residency: Default::default(),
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
