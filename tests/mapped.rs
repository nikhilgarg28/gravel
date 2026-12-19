use bytes::Bytes;
use gravel::{
    Compression, DB, DBOptions, IndexResidency, ShardOptions, ShardedDB, Table, WriteBatch,
};
use tempfile::TempDir;

fn random() -> Bytes {
    let bytes: Vec<_> = (0..1024u64)
        .flat_map(|i| xxhash_rust::xxh3::xxh3_64(&i.to_le_bytes()).to_le_bytes())
        .collect();
    bytes.into()
}

#[tokio::test]
async fn mixed_codecs_share_mapped_rows_across_compaction_and_close() {
    let dir = TempDir::new().unwrap();
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 1 << 20, 1), 1);
    opts.shards = 1;
    opts.db.blocks.compression = Compression::Adaptive;
    opts.db.blocks.target_bytes = 4096;
    let key = Bytes::from("data");
    let noisy = random();
    let repeated = Bytes::from(vec![9; 8192]);
    let mut b = WriteBatch::new();
    b.set(key.clone(), 0, noisy.clone(), None);
    b.set(key.clone(), 1, repeated.clone(), None);
    // SAFETY: private temporary directory. All modifications use Gravel.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await.unwrap() };
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    let data = std::fs::read(dir.path().join("shard-00000/1.data.grvl")).unwrap();
    assert_eq!(data[8], 0);
    let next = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize + 8;
    assert_eq!(data[next + 8], 1);
    assert!(data.len() < 9000);
    let pinned = db.get(&key, 0).await.unwrap().unwrap();
    assert_eq!(pinned, noisy);
    let rows = db.scan(&key, 0, 1, None).await.unwrap();
    assert_eq!(rows[0].1.as_ptr(), pinned.as_ptr());
    assert_eq!(rows[1].1, repeated);
    let points: Vec<_> = (0..96).map(|i| (key.clone(), i % 3)).collect();
    let values = db.get_many(&points).await.unwrap();
    for vs in values.chunks_exact(3) {
        assert_eq!(vs[0].as_ref().unwrap().as_ptr(), pinned.as_ptr());
        assert_eq!(vs[1].as_ref(), Some(&repeated));
        assert_eq!(vs[2], None);
    }
    let mut edit = WriteBatch::new();
    edit.delete(key.clone(), 0);
    db.update(edit).await.unwrap();
    db.compact().await.unwrap();
    assert_eq!(db.get(&key, 0).await.unwrap(), None);
    db.close().await.unwrap();
    opts.db.blocks.compression = Compression::Zstd;
    let reopened = ShardedDB::open(opts).await.unwrap();
    assert_eq!(reopened.get(&key, 1).await.unwrap(), Some(repeated.clone()));
    reopened.close().await.unwrap();
    assert_eq!(pinned, noisy);
    assert_eq!(values[1], Some(repeated));
}

#[tokio::test]
async fn old_and_new_runs_interoperate_and_empty_files_open() {
    let dir = TempDir::new().unwrap();
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 1);
    let k = Bytes::from("many");
    for (i, policy) in [Compression::Zstd, Compression::Raw, Compression::Adaptive]
        .into_iter()
        .enumerate()
    {
        opts.blocks.compression = policy;
        let db = DB::open(opts.clone()).await.unwrap();
        let mut b = WriteBatch::new();
        b.set(k.clone(), i as u64, Bytes::from(vec![i as u8; 500]), None);
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
    }
    for policy in [
        IndexResidency::Full,
        IndexResidency::Bottommost,
        IndexResidency::Paged { min_level: 0 },
    ] {
        opts.index_residency = policy;
        // SAFETY: no external writes in this private directory.
        let db = unsafe { DB::open_mmap(opts.clone()).await.unwrap() };
        for i in 0..3 {
            assert_eq!(db.get(&k, i).await.unwrap().unwrap(), vec![i as u8; 500]);
        }
        assert_eq!(db.scan(&k, 0, 10, None).await.unwrap().len(), 3);
    }
    let db = DB::open(opts.clone()).await.unwrap();
    let mut b = WriteBatch::new();
    for i in 0..3 {
        b.delete(k.clone(), i);
    }
    db.update(b).await.unwrap();
    db.compact().await.unwrap();
    drop(db);
    // SAFETY: no external writes in this private directory.
    let db = unsafe { DB::open_mmap(opts).await.unwrap() };
    assert!(db.scan(&k, 0, 10, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn corrupt_raw_data_and_unknown_tags_return_errors() {
    let dir = TempDir::new().unwrap();
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 1);
    opts.blocks.compression = Compression::Raw;
    let k = Bytes::from("k");
    let db = DB::open(opts.clone()).await.unwrap();
    let mut b = WriteBatch::new();
    b.set(k.clone(), 7, Bytes::from("value"), None);
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let file = dir.path().join("1.data.grvl");
    let mut data = std::fs::read(&file).unwrap();
    for bad_tag in [false, true] {
        if bad_tag {
            data[8] = 55;
            let crc = crc32fast::hash(&data[8..]);
            data[4..8].copy_from_slice(&crc.to_le_bytes());
        } else {
            *data.last_mut().unwrap() ^= 1;
        }
        std::fs::write(&file, &data).unwrap();
        // SAFETY: all writes happen before opening. Drop before the next edit.
        let db = unsafe { DB::open_mmap(opts.clone()).await.unwrap() };
        assert!(db.get(&k, 7).await.is_err());
        drop(db);
        let db = DB::open(opts.clone()).await.unwrap();
        assert!(db.get(&k, 7).await.is_err());
    }
}

#[tokio::test]
async fn mapped_fifo_slices_outlive_retirement_and_role_changes() {
    let dir = TempDir::new().unwrap();
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 1 << 20, 1), 1);
    opts.shards = 1;
    opts.db.blocks.compression = Compression::Raw;
    opts.db.blocks.target_bytes = 256;
    opts.db.cache_limits = Some(gravel::CacheLimits {
        max_runs: 2,
        max_bytes: 1 << 20,
    });
    // SAFETY: the temporary directory is private and writes use Gravel.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await.unwrap() };
    let key = Bytes::from("fifo");
    let mut handles = Vec::new();
    for i in 0..3 {
        let mut batch = WriteBatch::new();
        for j in 0..10 {
            batch.set(
                key.clone(),
                i * 10 + j,
                Bytes::from(vec![i as u8; 100]),
                None,
            );
        }
        db.update(batch).await.unwrap();
        db.flush().await.unwrap();
        handles.push(db.get(&key, i * 10).await.unwrap().unwrap());
    }
    assert!(db.get(&key, 0).await.unwrap().is_none());
    let older = db.get(&key, 10).await.unwrap().unwrap();
    assert_eq!(handles[1].as_ptr(), older.as_ptr());
    let stats = db.run_stats(0).await.unwrap();
    assert_eq!(stats.len(), 2);
    assert_eq!(stats[0].index, gravel::ResidentIndex::Offsets);
    db.close().await.unwrap();
    // Read raw v3 files through the ordinary backend, including decoded caching.
    opts.io = gravel::IoBackend::Positional;
    opts.decoded_cache_bytes = 4096;
    let db = ShardedDB::open(opts).await.unwrap();
    let points: Vec<_> = (0..30).map(|i| (key.clone(), i)).collect();
    for _ in 0..2 {
        let values = db.get_many(&points).await.unwrap();
        for (i, v) in values.into_iter().enumerate() {
            assert_eq!(v, (i >= 10).then(|| handles[i / 10].clone()));
        }
    }
    db.close().await.unwrap();
    assert_eq!(handles[0], vec![0; 100]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn point_mappings_use_random_advice_and_scans_survive_merge() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let opts = DBOptions::new(dir.path().into(), 4, 64 << 20, 4);
    // SAFETY: this test exclusively owns the immutable files.
    let db = unsafe { DB::open_mmap(opts).await? };
    let list = Bytes::from("list");
    for run in 0..2 {
        let mut b = WriteBatch::new();
        for i in 0..4096u64 {
            let o = i * 2 + run;
            b.set(
                list.clone(),
                o,
                Bytes::copy_from_slice(&o.to_le_bytes()),
                None,
            );
        }
        db.update(b).await?;
        db.flush().await?;
    }
    let before = db.scan(&list, 0, u64::MAX, None).await?;
    assert_eq!(before.len(), 8192);
    db.compact().await?;
    assert_eq!(before, db.scan(&list, 0, u64::MAX, None).await?);
    // Some containers restrict procfs, in which case the scan above still runs.
    if let Ok(smaps) = std::fs::read_to_string("/proc/self/smaps") {
        let run = db.run_stats().await[0];
        for kind in ["data", "index"] {
            let file = dir
                .path()
                .join(format!("{}.{kind}.grvl", run.id))
                .canonicalize()?;
            let mut lines = smaps.lines();
            assert!(lines.any(|l| l.ends_with(file.to_str().unwrap())));
            let flags = lines.find(|l| l.starts_with("VmFlags:")).unwrap();
            assert!(
                flags.split_whitespace().any(|flag| flag == "rr"),
                "{file:?} {flags}"
            );
        }
    }
    Ok(())
}
