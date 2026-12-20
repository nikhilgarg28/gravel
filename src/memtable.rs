use crate::error::GravelResult;
use crate::links::{bits, bucket};
use crate::table::{ROTable, TableId, Value, WriteBatch};
use crate::utils;
use anyhow::{Result, ensure};
use bytes::Bytes;
use crc32fast::Hasher;
use hashbrown::{HashTable, hash_table::Entry as Slot};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::File;
#[cfg(test)]
use tokio::io::AsyncSeekExt;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

type Entry = (Bytes, u64, Value);

const USE_FILTER: bool = true;
const MAX_SHIFT: usize = 128;
type Row = (u64, Value);

// A plain put needs no per-key allocation beyond the key and value bytes.
// Keep short lists and append-only ordinal sequences contiguous. Bound
// shifting for random insertion into a long list with a tree for that key.
enum Values {
    One(Row),
    List(Vec<Row>),
    Tree(BTreeMap<u64, Value>),
}
impl Values {
    fn put(&mut self, ordinal: u64, value: Value) {
        match self {
            Self::One((o, v)) if *o == ordinal => *v = value,
            Self::One(row) => {
                let first = std::mem::replace(row, (0, Value::Tombstone));
                let other = (ordinal, value);
                *self = Self::List(if first.0 < ordinal {
                    vec![first, other]
                } else {
                    vec![other, first]
                });
            }
            Self::List(rows) => {
                if ordinal > rows.last().unwrap().0 {
                    rows.push((ordinal, value));
                    return;
                }
                match rows.binary_search_by_key(&ordinal, |r| r.0) {
                    Ok(i) => rows[i].1 = value,
                    Err(i) if rows.len() - i <= MAX_SHIFT => rows.insert(i, (ordinal, value)),
                    Err(_) => {
                        let mut tree: BTreeMap<_, _> = std::mem::take(rows).into_iter().collect();
                        tree.insert(ordinal, value);
                        *self = Self::Tree(tree);
                    }
                }
            }
            Self::Tree(tree) => {
                tree.insert(ordinal, value);
            }
        }
    }

    fn get(&self, ordinal: u64) -> Option<&Value> {
        match self {
            Self::One((o, v)) => (*o == ordinal).then_some(v),
            Self::List(rows) => rows
                .binary_search_by_key(&ordinal, |r| r.0)
                .ok()
                .map(|i| &rows[i].1),
            Self::Tree(tree) => tree.get(&ordinal),
        }
    }
    fn range(&self, min: u64, max: u64) -> RowIter<'_> {
        let rows = match self {
            Self::One(row) => std::slice::from_ref(row),
            Self::List(rows) => rows.as_slice(),
            Self::Tree(tree) => return RowIter::Tree(tree.range(min..=max)),
        };
        let a = if min == 0 {
            0
        } else {
            rows.partition_point(|r| r.0 < min)
        };
        let b = if max == u64::MAX {
            rows.len()
        } else {
            rows.partition_point(|r| r.0 <= max)
        };
        RowIter::Slice(rows[a..b].iter())
    }
}

enum RowIter<'a> {
    Slice(std::slice::Iter<'a, Row>),
    Tree(std::collections::btree_map::Range<'a, u64, Value>),
}
impl<'a> Iterator for RowIter<'a> {
    type Item = (u64, &'a Value);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Slice(rows) => rows.next().map(|(o, v)| (*o, v)),
            Self::Tree(rows) => rows.next().map(|(o, v)| (*o, v)),
        }
    }
}

struct Record {
    hash: u64,
    key: Bytes,
    values: Values,
}
pub struct Memtable {
    pub id: TableId,
    pub num_partitions: u64,
    parts: Vec<HashTable<Record>>,
    keys: usize,
    filter: Vec<u64>,
}

impl Memtable {
    pub fn new(id: TableId, num_partitions: u64) -> Self {
        Self {
            id,
            num_partitions,
            parts: Vec::new(),
            keys: 0,
            filter: Vec::new(),
        }
    }
    pub fn apply(&mut self, entries: impl IntoIterator<Item = Entry>) {
        let mut entries = entries.into_iter().peekable();
        if self.parts.is_empty() && entries.peek().is_some() {
            self.parts
                .resize_with(self.num_partitions as usize, HashTable::new);
        }
        for (key, o, value) in entries {
            let hash = utils::hash(&key);
            self.insert(key, hash, o, value);
        }
        // Size by distinct keys. A replacement or another ordinal cannot
        // change filter membership. Include tombstones and expired values.
        if USE_FILTER && self.keys >= 256 && self.keys > self.filter.len() * 6 {
            let words = self.keys.div_ceil(6).next_power_of_two();
            self.filter = vec![0; words];
            for rec in self.parts.iter().flatten() {
                self.filter[bucket(rec.hash, words)] |= bits(rec.hash);
            }
        }
    }
    fn insert(&mut self, key: Bytes, hash: u64, o: u64, value: Value) {
        let part = utils::partition_from_hash(hash, self.num_partitions) as usize;
        match self.parts[part].entry(hash, |r| r.key == key, |r| r.hash) {
            Slot::Occupied(mut entry) => entry.get_mut().values.put(o, value),
            Slot::Vacant(entry) => {
                entry.insert(Record {
                    hash,
                    key,
                    values: Values::One((o, value)),
                });
                self.keys += 1;
                if USE_FILTER && !self.filter.is_empty() {
                    let i = bucket(hash, self.filter.len());
                    self.filter[i] |= bits(hash);
                }
            }
        }
    }
    #[inline]
    fn find(&self, key: &Bytes, hash: u64, filter: bool) -> Option<&Values> {
        if self.keys == 0 {
            return None;
        }
        if USE_FILTER && filter && !self.filter.is_empty() {
            let mask = bits(hash);
            if self.filter[bucket(hash, self.filter.len())] & mask != mask {
                return None;
            }
        }
        let part = utils::partition_from_hash(hash, self.num_partitions) as usize;
        self.parts[part]
            .find(hash, |r| r.key == *key)
            .map(|r| &r.values)
    }
    #[inline]
    pub(crate) fn lookup(&self, key: &Bytes, hash: u64, ordinal: u64) -> Option<Value> {
        self.find(key, hash, true)?.get(ordinal).cloned()
    }
    #[cfg(test)]
    pub(crate) fn unfiltered(&self, key: &Bytes, hash: u64, ordinal: u64) -> Option<Value> {
        self.find(key, hash, false)?.get(ordinal).cloned()
    }
    pub(crate) fn range(
        &self,
        key: &Bytes,
        hash: u64,
        min: u64,
        max: u64,
        limit: Option<usize>,
    ) -> Vec<Row> {
        if min > max || limit == Some(0) {
            return Vec::new();
        }
        let Some(values) = self.find(key, hash, true) else {
            return Vec::new();
        };
        values
            .range(min, max)
            .take(limit.unwrap_or(usize::MAX))
            .map(|(o, v)| (o, v.clone()))
            .collect()
    }
    pub(crate) fn key_count(&self) -> u64 {
        self.keys as u64
    }

    // Sort a sealed partition's key references once, never its payloads.
    // Hash collisions are ordered by the full key before ordinal.
    pub(crate) fn sorted(&self, part: u64) -> Partition<'_> {
        let mut keys = Vec::new();
        if let Some(table) = self.parts.get(part as usize) {
            keys.reserve_exact(table.len());
            keys.extend(table.iter().map(|r| (r.hash, r)));
            keys.sort_unstable_by(|(h, a), (g, b)| h.cmp(g).then_with(|| a.key.cmp(&b.key)));
        }
        Partition {
            keys: keys.into_iter(),
            current: None,
        }
    }
}

pub(crate) struct Partition<'a> {
    keys: std::vec::IntoIter<(u64, &'a Record)>,
    current: Option<(u64, &'a Bytes, RowIter<'a>)>,
}
impl<'a> Iterator for Partition<'a> {
    type Item = (u64, &'a Bytes, u64, &'a Value);
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some((h, k, rows)) = &mut self.current
                && let Some((o, v)) = rows.next()
            {
                return Some((*h, *k, o, v));
            }
            let (h, r) = self.keys.next()?;
            self.current = Some((h, &r.key, r.values.range(0, u64::MAX)));
        }
    }
}

#[async_trait::async_trait]
impl ROTable for Memtable {
    async fn get(&self, key: &Bytes, ordinal: u64) -> GravelResult<Option<Value>> {
        Ok(self.lookup(key, utils::hash(key), ordinal))
    }

    async fn scan(
        &self,
        key: &Bytes,
        min: u64,
        max: u64,
        limit: Option<usize>,
    ) -> GravelResult<Vec<(u64, Value)>> {
        Ok(self.range(key, utils::hash(key), min, max, limit))
    }

    fn id(&self) -> TableId {
        self.id
    }
}

const WAL_VERSION: u32 = 2;
const MAGIC_BYTES: &[u8; 8] = b"GRVL\0\0\0\0";

struct LogFile {
    file: File,
    crc: u32,
    sync_error: Option<std::io::Error>,
}

pub struct Wal {
    log: Arc<Mutex<LogFile>>,
    sync_task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Wal {
    fn drop(&mut self) {
        if let Some(task) = self.sync_task.take() {
            task.abort();
        }
    }
}

impl Wal {
    fn start(file: File, crc: u32, interval_ms: Option<u64>) -> Self {
        let log = Arc::new(Mutex::new(LogFile {
            file,
            crc,
            sync_error: None,
        }));
        let sync_task = interval_ms.map(|ms| {
            let log = log.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                    let mut guard = log.lock().await;
                    if let Err(err) = guard.file.sync_all().await {
                        guard.sync_error = Some(err);
                        return;
                    }
                }
            })
        });
        Self { log, sync_task }
    }

    pub async fn create(
        path: PathBuf,
        initial_crc32: u32,
        interval_ms: Option<u64>,
    ) -> Result<Self> {
        let mut file = File::create_new(path).await?;
        file.write_u32_le(WAL_VERSION).await?;
        file.write_u32_le(initial_crc32).await?;
        file.flush().await?;
        file.sync_all().await?;
        Ok(Self::start(file, initial_crc32, interval_ms))
    }

    // Only a short final frame in the active log may be discarded. Sealed
    // logs were synced before publication and must replay completely.
    pub async fn resume(
        path: PathBuf,
        seed: u32,
        interval_ms: Option<u64>,
    ) -> Result<(Self, Vec<Entry>, u64)> {
        let bytes = crate::IoBackend::read(&path).await?;
        let (entries, crc, end) = replay(&bytes, seed)?;
        // Seek to the last complete frame before handing the descriptor
        // to Tokio. Truncation preserves the cursor and still requires sync.
        let raw = crate::IoBackend::opening(move || -> std::io::Result<_> {
            let mut file = std::fs::File::options().write(true).open(path)?;
            std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(end as u64))?;
            Ok(file)
        })
        .await??;
        let file = File::from_std(raw);
        if end != bytes.len() {
            file.set_len(end as u64).await?;
            file.sync_all().await?;
        }
        Ok((Self::start(file, crc, interval_ms), entries, end as u64 - 8))
    }

    pub async fn open(path: PathBuf, seed: u32) -> Result<(Vec<Entry>, u32)> {
        let bytes = crate::IoBackend::read(&path).await?;
        let (entries, crc, end) = replay(&bytes, seed)?;
        ensure!(end == bytes.len(), "short sealed WAL");
        Ok((entries, crc))
    }

    #[cfg(test)]
    async fn append(&self, key: Bytes, ordinal: u64, value: Value) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.append(key, ordinal, value);
        self.write_batch(&batch).await?;
        Ok(())
    }

    #[cfg(test)]
    async fn crc(&self) -> u32 {
        self.log.lock().await.crc
    }

    pub async fn flush(&self) -> Result<u32> {
        let mut log = self.log.lock().await;
        if let Some(err) = log.sync_error.take() {
            return Err(err.into());
        }
        log.file.sync_all().await?;
        Ok(log.crc)
    }

    pub async fn write_batch(&self, batch: &WriteBatch) -> Result<u64> {
        // Magic, payload length and its complement, payload, cumulative CRC.
        let mut buf = Vec::from(*MAGIC_BYTES);
        buf.extend_from_slice(&[0; 8]);
        buf.push(1); // batch marker
        buf.extend_from_slice(&(batch.entries().len() as u32).to_le_bytes());

        // Write all operations
        for (key, ordinal, value) in batch.entries().iter() {
            // Write key_len, key, ordinal
            buf.extend_from_slice(&(key.len() as u64).to_le_bytes());
            buf.extend_from_slice(key);
            buf.extend_from_slice(&ordinal.to_le_bytes());

            // Write value
            match value {
                Value::Tombstone => {
                    buf.push(0);
                }
                Value::Data { bytes, expiry } => {
                    let expiry_raw = expiry.map(|e| e.get()).unwrap_or(0);
                    buf.push(1);
                    buf.extend_from_slice(&expiry_raw.to_le_bytes());
                    buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                    buf.extend_from_slice(bytes);
                }
            }
        }

        let len = u32::try_from(buf.len() - 16)?;
        buf[8..12].copy_from_slice(&len.to_le_bytes());
        buf[12..16].copy_from_slice(&(!len).to_le_bytes());
        let mut log = self.log.lock().await;
        if let Some(err) = log.sync_error.take() {
            return Err(err.into());
        }
        let mut hasher = Hasher::new_with_initial(log.crc);
        hasher.update(&buf[16..]);
        let crc = hasher.finalize();
        buf.extend_from_slice(&crc.to_le_bytes());
        log.file.write_all(&buf).await?;
        log.file.flush().await?;
        if self.sync_task.is_none() {
            log.file.sync_all().await?;
        }
        log.crc = crc;
        Ok(buf.len() as u64)
    }
}

fn replay(bytes: &[u8], mut crc: u32) -> Result<(Vec<Entry>, u32, usize)> {
    use std::io::Read;
    let mut rest = bytes;
    let mut word = [0; 4];
    rest.read_exact(&mut word)?;
    ensure!(
        u32::from_le_bytes(word) == WAL_VERSION,
        "WAL version mismatch"
    );
    rest.read_exact(&mut word)?;
    ensure!(
        u32::from_le_bytes(word) == crc,
        "WAL initial CRC32 mismatch"
    );
    let mut entries = Vec::new();
    while rest.len() >= 16 {
        ensure!(&rest[..8] == MAGIC_BYTES, "invalid WAL magic");
        let len = u32::from_le_bytes(rest[8..12].try_into()?);
        ensure!(
            len == !u32::from_le_bytes(rest[12..16].try_into()?),
            "invalid WAL frame length"
        );
        let Some((payload, tail)) = rest[16..].split_at_checked(len as usize) else {
            break;
        };
        let Some((checksum, next)) = tail.split_at_checked(4) else {
            break;
        };
        let mut hasher = Hasher::new_with_initial(crc);
        hasher.update(payload);
        crc = hasher.finalize();
        ensure!(crc.to_le_bytes() == checksum, "WAL checksum mismatch");
        decode_batch(payload, &mut entries)?;
        rest = next;
    }
    Ok((entries, crc, bytes.len() - rest.len()))
}

fn decode_batch(mut payload: &[u8], entries: &mut Vec<Entry>) -> Result<()> {
    fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
        let (field, rest) = input
            .split_at_checked(n)
            .ok_or_else(|| anyhow::anyhow!("short WAL batch"))?;
        *input = rest;
        Ok(field)
    }
    fn read64(input: &mut &[u8]) -> Result<u64> {
        Ok(u64::from_le_bytes(take(input, 8)?.try_into()?))
    }
    ensure!(take(&mut payload, 1)? == [1], "invalid batch marker");
    let count = u32::from_le_bytes(take(&mut payload, 4)?.try_into()?);
    ensure!(count > 0, "empty log batch");
    for _ in 0..count {
        let n = usize::try_from(read64(&mut payload)?)?;
        let key = Bytes::copy_from_slice(take(&mut payload, n)?);
        let ordinal = read64(&mut payload)?;
        let value = match take(&mut payload, 1)?[0] {
            0 => Value::Tombstone,
            1 => {
                let expiry = std::num::NonZeroU32::new(u32::from_le_bytes(
                    take(&mut payload, 4)?.try_into()?,
                ));
                let n = usize::try_from(read64(&mut payload)?)?;
                Value::Data {
                    expiry,
                    bytes: Bytes::copy_from_slice(take(&mut payload, n)?),
                }
            }
            _ => anyhow::bail!("invalid WAL value kind"),
        };
        entries.push((key, ordinal, value));
    }
    ensure!(payload.is_empty(), "trailing bytes in WAL batch");
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::Value;
    use bytes::Bytes;
    use std::io::SeekFrom;
    use std::num::NonZeroU32;
    use tempfile::TempDir;
    use tokio::io::AsyncReadExt;

    #[test]
    fn equal_hashes_keep_distinct_keys_and_flush_order() {
        let mut table = Memtable::new(TableId::new(), 3);
        let hash = 7;
        // Empty apply and an empty partition must be valid during compaction.
        table.apply([]);
        assert_eq!(table.sorted(0).count(), 0);
        table.apply([(Bytes::from("init"), 0, Value::Tombstone)]);
        for (key, ord) in [("z", 2), ("a", u64::MAX), ("a", 0), ("z", 2), ("z", 1)] {
            table.insert(
                Bytes::from(key),
                hash,
                ord,
                Value::Data {
                    bytes: key.into(),
                    expiry: None,
                },
            );
        }
        assert_eq!(table.key_count(), 3);
        assert_eq!(
            table
                .lookup(&"a".into(), hash, u64::MAX)
                .unwrap()
                .data()
                .unwrap(),
            "a"
        );
        assert_eq!(
            table.lookup(&"z".into(), hash, 2).unwrap().data().unwrap(),
            "z"
        );
        assert!(table.lookup(&"absent".into(), hash, 2).is_none());
        let rows: Vec<_> = table
            .sorted(utils::partition_from_hash(hash, 3))
            .filter(|r| r.0 == hash)
            .map(|(_, k, o, _)| (k.as_ref(), o))
            .collect();
        assert_eq!(
            rows,
            [(b"a".as_slice(), 0), (b"a", u64::MAX), (b"z", 1), (b"z", 2)]
        );
    }

    #[test]
    fn ordinal_lists_match_ordered_reference_through_promotion() {
        let mut table = Memtable::new(TableId::new(), 11);
        let key = Bytes::from("one key");
        let h = utils::hash(&key);
        let mut reference = BTreeMap::new();
        for o in (1..=512u64).chain([u64::MAX, 0, 200, 32, u64::MAX, 1]) {
            let bytes = Bytes::copy_from_slice(&(reference.len() as u64).to_le_bytes());
            reference.insert(o, bytes.clone());
            table.apply([(
                key.clone(),
                o,
                Value::Data {
                    bytes,
                    expiry: None,
                },
            )]);
            let expected = reference.get(&o).unwrap();
            assert_eq!(
                table.lookup(&key, h, o).unwrap().data().as_ref(),
                Some(expected)
            );
            if o == 512 {
                assert!(matches!(table.find(&key, h, true), Some(Values::List(_))));
            }
        }
        assert!(matches!(table.find(&key, h, true), Some(Values::Tree(_))));
        assert_eq!(table.key_count(), 1);
        for (lo, hi, limit) in [
            (0, u64::MAX, 1000),
            (127, 300, 20),
            (u64::MAX, u64::MAX, 1),
            (7, 10, 0),
        ] {
            let rows = table.range(&key, h, lo, hi, Some(limit));
            let got: Vec<_> = rows
                .into_iter()
                .map(|(o, v)| (o, v.into_data().unwrap()))
                .collect();
            let expected: Vec<_> = reference
                .range(lo..=hi)
                .take(limit)
                .map(|(&o, v)| (o, v.clone()))
                .collect();
            assert_eq!(got, expected);
        }
        assert!(table.range(&key, h, 20, 19, None).is_empty());
    }

    #[test]
    fn growing_memtable_filter_preserves_all_versions_and_ordinals() {
        let mut table = Memtable::new(TableId::new(), 7);
        let key = |n: u64| Bytes::copy_from_slice(&n.to_le_bytes());
        for i in 0..5000u64 {
            let k = key(i);
            table.apply([(
                k.clone(),
                i,
                Value::Data {
                    bytes: k,
                    expiry: None,
                },
            )]);
        }
        let words = table.filter.len();
        assert_eq!(words > 0, USE_FILTER);
        for i in 0..5000u64 {
            let k = key(i);
            let h = utils::hash(&k);
            assert_eq!(table.lookup(&k, h, i).unwrap().data(), Some(k.clone()));
            assert_eq!(table.range(&k, h, i, u64::MAX, None).len(), 1);
            table.apply([(k.clone(), i, Value::Tombstone)]);
            assert!(matches!(table.lookup(&k, h, i), Some(Value::Tombstone)));
            table.apply([(
                k.clone(),
                i,
                Value::Data {
                    bytes: k.clone(),
                    expiry: NonZeroU32::new(1),
                },
            )]);
            assert!(table.lookup(&k, h, i).unwrap().is_expired());
        }
        assert_eq!(table.filter.len(), words);
    }

    #[tokio::test]
    async fn test_wal_basic_operations() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        // Create WAL with initial CRC32
        let initial_crc32 = 12345;
        let wal = Wal::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();
        assert_eq!(wal.crc().await, initial_crc32);

        // Verify header was written correctly
        let mut file = tokio::fs::File::open(&wal_path).await.unwrap();
        file.seek(SeekFrom::Start(0)).await.unwrap();
        assert_eq!(file.read_u32_le().await.unwrap(), WAL_VERSION);
        assert_eq!(file.read_u32_le().await.unwrap(), initial_crc32);

        // Append entry and verify CRC32 updates
        wal.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        let crc32_after = wal.crc().await;
        assert_ne!(crc32_after, initial_crc32);

        // Verify flush returns CRC32
        assert_eq!(wal.flush().await.unwrap(), crc32_after);
    }

    #[tokio::test]
    async fn test_wal_replay_with_entries() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        let initial_crc32 = 100;
        let wal = Wal::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();

        // Write entries of different types
        let expected_entries = vec![
            (Bytes::from("key1"), 1, Value::Tombstone),
            (
                Bytes::from("key2"),
                2,
                Value::Data {
                    bytes: Bytes::from("value2"),
                    expiry: None,
                },
            ),
            (
                Bytes::from("key3"),
                3,
                Value::Data {
                    bytes: Bytes::from("value3"),
                    expiry: Some(NonZeroU32::new(99999).unwrap()),
                },
            ),
        ];

        for (key, ordinal, value) in &expected_entries {
            wal.append(key.clone(), *ordinal, value.clone())
                .await
                .unwrap();
        }

        let final_crc32 = wal.crc().await;

        // Replay and verify all entries
        let (entries, replay_crc32) = Wal::open(wal_path, initial_crc32).await.unwrap();
        assert_eq!(entries.len(), expected_entries.len());
        assert_eq!(replay_crc32, final_crc32);

        // Verify each entry matches
        for (i, (key, ordinal, value)) in expected_entries.iter().enumerate() {
            assert_eq!(entries[i].0, *key);
            assert_eq!(entries[i].1, *ordinal);
            match (&entries[i].2, value) {
                (Value::Tombstone, Value::Tombstone) => {}
                (
                    Value::Data {
                        bytes: b1,
                        expiry: e1,
                    },
                    Value::Data {
                        bytes: b2,
                        expiry: e2,
                    },
                ) => {
                    assert_eq!(b1, b2);
                    assert_eq!(e1, e2);
                }
                _ => panic!("Value mismatch"),
            }
        }

        // Verify CRC32 chaining
        let mut current_crc = initial_crc32;
        for entry in &expected_entries {
            let mut hasher = Hasher::new_with_initial(current_crc);
            let mut entry_bytes = Vec::new();
            entry_bytes.push(1); // batch marker
            entry_bytes.extend_from_slice(&(1u32).to_le_bytes()); // number of operations
            entry_bytes.extend_from_slice(&(entry.0.len() as u64).to_le_bytes());
            entry_bytes.extend_from_slice(&entry.0);
            entry_bytes.extend_from_slice(&entry.1.to_le_bytes());
            match &entry.2 {
                Value::Tombstone => entry_bytes.push(0),
                Value::Data { bytes, expiry } => {
                    entry_bytes.push(1);
                    entry_bytes
                        .extend_from_slice(&expiry.map(|e| e.get()).unwrap_or(0).to_le_bytes());
                    entry_bytes.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                    entry_bytes.extend_from_slice(bytes);
                }
            }
            hasher.update(&entry_bytes);
            current_crc = hasher.finalize();
        }
        assert_eq!(current_crc, final_crc32);
    }

    #[tokio::test]
    async fn test_wal_replay_empty() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        let initial_crc32 = 0;
        let _wal = Wal::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();

        // Replay empty WAL
        let (entries, replay_crc32) = Wal::open(wal_path, initial_crc32).await.unwrap();
        assert_eq!(entries.len(), 0);
        assert_eq!(replay_crc32, initial_crc32);
    }

    #[tokio::test]
    async fn test_wal_initial_crc32_verification() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        // Create WAL with initial CRC32
        let initial_crc32 = 1000;
        let wal = Wal::create(wal_path.clone(), initial_crc32, None)
            .await
            .unwrap();
        wal.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        drop(wal);

        // Try to open with wrong initial CRC32 - should fail
        let result = Wal::open(wal_path.clone(), 9999).await;
        assert!(result.is_err());
        let err_msg = result.err().unwrap().to_string();
        assert!(err_msg.contains("initial CRC32 mismatch"));

        // Open with correct initial CRC32 - should succeed
        let (entries, _) = Wal::open(wal_path, initial_crc32).await.unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn test_wal_version_mismatch() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path = temp_dir.path().join("test.wal");

        // Create a WAL file with wrong version
        let mut file = tokio::fs::File::create(&wal_path).await.unwrap();
        file.write_u32_le(999).await.unwrap(); // Wrong version
        file.write_u32_le(0).await.unwrap(); // initial_crc32
        file.flush().await.unwrap();

        // Opening should fail
        let result = Wal::open(wal_path, 0).await;
        assert!(result.is_err());
        let err_msg = result.err().unwrap().to_string();
        assert!(err_msg.contains("version mismatch"));
    }

    #[tokio::test]
    async fn test_wal_crc32_chaining() {
        let temp_dir = TempDir::new().unwrap();
        let wal_path1 = temp_dir.path().join("test1.wal");
        let wal_path2 = temp_dir.path().join("test2.wal");

        // Create first WAL
        let initial_crc32_1 = 1000;
        let wal1 = Wal::create(wal_path1.clone(), initial_crc32_1, None)
            .await
            .unwrap();
        wal1.append(Bytes::from("key1"), 1, Value::Tombstone)
            .await
            .unwrap();
        let final_crc32_1 = wal1.flush().await.unwrap();

        // Create second WAL chaining from first WAL's final CRC32
        let wal2 = Wal::create(wal_path2.clone(), final_crc32_1, None)
            .await
            .unwrap();
        wal2.append(Bytes::from("key2"), 2, Value::Tombstone)
            .await
            .unwrap();
        let final_crc32_2 = wal2.flush().await.unwrap();

        // Verify second WAL can be opened with correct initial CRC32
        let (entries2, replay_crc32_2) = Wal::open(wal_path2, final_crc32_1).await.unwrap();
        assert_eq!(entries2.len(), 1);
        assert_eq!(replay_crc32_2, final_crc32_2);

        // Verify first WAL can still be opened
        let (entries1, replay_crc32_1) = Wal::open(wal_path1, initial_crc32_1).await.unwrap();
        assert_eq!(entries1.len(), 1);
        assert_eq!(replay_crc32_1, final_crc32_1);
    }
}
