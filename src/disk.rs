use crate::ef::EliasFanoU128 as EF;
use crate::memtable::ROMemtable;
use crate::table::{TableId, Value};
use crate::utils;
use bytes::Bytes;
use std::path::PathBuf;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use uuid::Uuid;

const L2_ALIGNMENT: u64 = 1024; // 1KB
const NUM_PARTITIONS: u64 = 64;
pub struct DiskTable {
    l0_efs: Vec<EF>,
    l1_groups: Vec<Vec<Group>>,
    l2_file: File,
}

impl DiskTable {
    pub async fn open(dir: PathBuf, id: TableId) -> anyhow::Result<Self> {
        let path = dir.join(format!("{}.grvl", id.as_u64()));
        let file = tokio::fs::File::open(&path).await?;
        let mut reader = BufReader::new(file);
        let footer = Footer::read(&mut reader).await?;
        // TODO: read the whole file
        let file = reader.into_inner();
        let mut l0_efs = Vec::with_capacity(NUM_PARTITIONS as usize);
        let mut l1_groups = Vec::with_capacity(NUM_PARTITIONS as usize);
        for _ in 0..NUM_PARTITIONS as usize {
            l0_efs.push(EF::build(&[]));
            l1_groups.push(Vec::new());
        }
        Ok(Self {
            l0_efs,
            l1_groups,
            l2_file: file,
        })
    }
    pub async fn build(dir: PathBuf, id: TableId, memtable: ROMemtable) -> anyhow::Result<()> {
        // create the directory if it doesn't exist
        tokio::fs::create_dir_all(&dir).await?;
        let uuid = Uuid::new_v4();
        // we will first write to temp file and then rename it to the final path
        let temp_path = dir.join(format!("tmp/{}.grvl", uuid.to_string()));
        let final_path = dir.join(format!("{}.grvl", id.as_u64()));
        let file = tokio::fs::File::create(&temp_path).await?;
        let mut writer = BufWriter::new(file);
        let mut cur_partition = 0;
        let mut iter = memtable.inner().iter();
        let mut entries = Vec::with_capacity(28);
        let mut partition_positions = [0u32; NUM_PARTITIONS as usize];
        partition_positions[0] = 0;
        let mut offset = 0 as u32;
        let mut next = iter.next();
        let mut sigs = Vec::with_capacity(28);
        let mut fps = [0u16; 28];
        let mut groups = Vec::new();
        while next.is_some() {
            let ((partition, hash, key, ordinal), value) = next.unwrap();
            let mut new_partition = false;
            if *partition != cur_partition {
                for p in cur_partition..*partition {
                    partition_positions[p as usize] = offset;
                }
                new_partition = true;
                cur_partition = *partition;
                groups.clear();
            }
            let mut idx = 0;
            sigs.push(combine(*hash, *ordinal));
            entries.clear();
            entries.push((key.clone(), *hash, *ordinal, value.clone()));
            let (fp1, fp2) = utils::fingerprint(*hash, *ordinal);
            let fp = (fp1 << 8) | fp2;
            fps[idx] = fp;
            idx += 1;
            let mut done = false;
            while entries.len() < 28 {
                next = iter.next();
                if next.is_none() {
                    done = true;
                    break;
                }
                if next.unwrap().0.0 != cur_partition {
                    break;
                }
                let ((_partition, hash, key, ordinal), value) = next.unwrap();
                next = iter.next();
                entries.push((key.clone(), *hash, *ordinal, value.clone()));
                let (fp1, fp2) = utils::fingerprint(*hash, *ordinal);
                let fp = (fp1 << 8) | fp2;
                fps[idx] = fp;
                idx += 1;
            }
            groups.push(Group {
                l2_offset: offset,
                num_entries: entries.len() as u8,
                fps: fps,
                _padding: [0; 3],
            });
            // write each of the entries to the file
            let size = write_data(&mut writer, &entries).await?;
            offset += align(size);
            if new_partition || done {
                // write the group to the file
                let size = write_groups(&mut writer, &groups).await?;
                offset += align(size);
                groups.clear();
                // also build the EF
                let ef = EF::build(sigs.as_slice());
                write_ef(&mut writer, ef).await?;
                offset += align(size);
            }
        }
        // write out any remaining partitions
        if cur_partition < NUM_PARTITIONS {
            let size = write_groups(&mut writer, &groups).await?;
            offset += align(size);
            let ef = EF::build(sigs.as_slice());
            write_ef(&mut writer, ef).await?;
            offset += align(size);
            for p in cur_partition..NUM_PARTITIONS {
                partition_positions[p as usize] = offset;
            }
        }
        // write the partition positions to the file
        let size = write_partition_positions(&mut writer, &partition_positions).await?;
        offset += align(size);
        // write the footer to the file
        let _ = write_footer(&mut writer, offset).await?;

        // close the temp file
        writer.flush().await?;

        // rename the temp file to the final path
        tokio::fs::rename(&temp_path, &final_path).await?;

        Ok(())
    }
}

async fn write_data(
    file: &mut BufWriter<File>,
    entries: &[(Bytes, u64, u64, Value)],
) -> anyhow::Result<u64> {
    todo!()
}

// compile time assert that the struct is exactly 64 bytes
const _: () = assert!(std::mem::size_of::<Group>() == 64, "Group must be 64 bytes",);
#[repr(packed)]
struct Group {
    _padding: [u8; 3], // 3 bytes to make it 64 bytes
    l2_offset: u32,
    num_entries: u8,
    fps: [u16; 28],
}
impl Group {
    /// Write takes a writer
    async fn write(&self, writer: &mut BufWriter<File>) -> anyhow::Result<u64> {
        writer.write_all(&self._padding.as_slice()).await?;
        writer
            .write_all(self.l2_offset.to_le_bytes().as_slice())
            .await?;
        writer.write_all(&self.num_entries.to_le_bytes()).await?;
        for i in 0..28 {
            writer
                .write_all(self.fps[i].to_le_bytes().as_slice())
                .await?;
        }
        Ok(std::mem::size_of::<Self>() as u64)
    }
    /// take a reader and read the group from it
    fn read(reader: &mut dyn std::io::Read) -> anyhow::Result<Self> {
        let mut buf = [0u8; std::mem::size_of::<Self>()];
        reader.read_exact(&mut buf)?;
        let mut fps = [0u16; 28];
        for i in 0..28 {
            let mut data = [0u8; 2];
            data[0] = buf[8 + i * 2];
            data[1] = buf[9 + i * 2];
            fps[i] = u16::from_le_bytes(data);
        }
        Ok(Self {
            _padding: buf[0..3].try_into().unwrap(),
            l2_offset: u32::from_le_bytes(buf[3..7].try_into().unwrap()),
            num_entries: buf[7],
            fps,
        })
    }
}

async fn write_groups(writer: &mut BufWriter<File>, groups: &[Group]) -> anyhow::Result<u64> {
    for group in groups {
        group.write(writer).await?;
    }
    Ok(groups.len() as u64 * std::mem::size_of::<Group>() as u64)
}

async fn write_ef(writer: &mut BufWriter<File>, ef: EF) -> anyhow::Result<u64> {
    let bytes_written = ef.write(writer).await?;
    Ok(bytes_written as u64)
}

fn align(value: u64) -> u32 {
    ((value + L2_ALIGNMENT - 1) / L2_ALIGNMENT) as u32
}

async fn write_partition_positions(
    writer: &mut BufWriter<File>,
    positions: &[u32],
) -> anyhow::Result<u64> {
    todo!()
}

async fn write_footer(writer: &mut BufWriter<File>, offset: u32) -> anyhow::Result<u64> {
    let footer = Footer {
        version: 1,
        num_partitions: NUM_PARTITIONS as u16,
        partition_pos_offset: offset,
        _padding: [0; 57],
    };
    footer.write(writer).await
}

// EF is now defined in ef.rs module

// compile time assert that the struct is exactly 64 bytes
const _: () = assert!(
    std::mem::size_of::<Footer>() == 64,
    "Footer must be 64 bytes",
);
#[repr(packed)]
struct Footer {
    version: u8,               // 1 byte
    num_partitions: u16,       // 2 bytes
    partition_pos_offset: u32, // 4 bytes
    _padding: [u8; 57],        // 57 bytes to make it 64 bytes
}

impl Footer {
    async fn write(&self, writer: &mut BufWriter<File>) -> anyhow::Result<u64> {
        writer
            .write_all(&self.version.to_le_bytes().as_slice())
            .await?;
        writer
            .write_all(&self.num_partitions.to_le_bytes().as_slice())
            .await?;
        writer
            .write_all(&self.partition_pos_offset.to_le_bytes().as_slice())
            .await?;
        writer.write_all(&self._padding.as_slice()).await?;
        Ok(std::mem::size_of::<Self>() as u64)
    }
    async fn read(reader: &mut BufReader<File>) -> anyhow::Result<Self> {
        let mut buf = [0u8; std::mem::size_of::<Self>()];
        reader.read_exact(&mut buf).await?;
        Ok(Self {
            version: buf[0],
            num_partitions: u16::from_le_bytes(buf[1..3].try_into().unwrap()),
            partition_pos_offset: u32::from_le_bytes(buf[3..7].try_into().unwrap()),
            _padding: buf[7..64].try_into().unwrap(),
        })
    }
}

#[inline]
fn combine(a: u64, b: u64) -> u128 {
    (a as u128) << 64 | (b as u128)
}
