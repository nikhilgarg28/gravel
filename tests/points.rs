use bytes::Bytes;
use gravel::{
    BlockOptions, Compaction, DB, DBOptions, IndexResidency, ShardOptions, ShardedDB, Table,
    WriteBatch,
};

#[tokio::test]
async fn indexed_rows_coexist_with_legacy_runs_and_survive_tiered_merges() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 1 << 20, 17), 1);
    opts.shards = 1;
    opts.db.compaction = Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 1 << 20,
    };
    let key = Bytes::from("shared");
    let plain = ShardedDB::open(opts.clone()).await.unwrap();
    let mut old = WriteBatch::new();
    for i in 0..1024 {
        old.set(key.clone(), i, "old".into(), None);
    }
    plain.update(old).await.unwrap();
    plain.close().await.unwrap();
    opts.db.blocks = BlockOptions::indexed_raw();
    opts.db.blocks.target_bytes = 140;
    // SAFETY: private test directory. All writes use immutable publication.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await.unwrap() };
    let mut edit = WriteBatch::new();
    for i in 0..1024 {
        match i % 4 {
            0 => edit.set(key.clone(), i, Bytes::new(), None),
            1 => edit.delete(key.clone(), i),
            2 => edit.set(key.clone(), i, "expired".into(), Some(0)),
            _ => {}
        }
    }
    db.update(edit).await.unwrap();
    db.flush().await.unwrap();
    let runs = db.run_stats(0).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].level, 1);
    assert!(runs[0].point_bytes > 0);
    let pinned = db.get(&key, 3).await.unwrap().unwrap();
    let mut newer = WriteBatch::new();
    newer.delete(key.clone(), 3);
    newer.set(key.clone(), u64::MAX, "end".into(), None);
    newer.set(key.clone(), 7, "gone".into(), Some(0));
    db.update(newer).await.unwrap();
    db.flush().await.unwrap();
    let mut points: Vec<_> = (0..2200).map(|j| (key.clone(), j * 113 % 1031)).collect();
    points.push((key.clone(), u64::MAX));
    let expected: Vec<_> = points
        .iter()
        .map(|(_, i)| match *i {
            u64::MAX => Some(Bytes::from("end")),
            3 | 7 => None,
            i if i < 1024 && i % 4 == 0 => Some(Bytes::new()),
            i if i < 1024 && i % 4 == 3 => Some(Bytes::from("old")),
            _ => None,
        })
        .collect();
    assert_eq!(db.get_many(&points).await.unwrap(), expected);
    let scan = db.scan(&key, 0, u64::MAX, None).await.unwrap();
    assert_eq!(scan.len(), 511);
    db.compact().await.unwrap();
    assert_eq!(db.get_many(&points).await.unwrap(), expected);
    db.close().await.unwrap();
    assert_eq!(pinned, "old");
    for policy in [
        IndexResidency::Full,
        IndexResidency::Paged { min_level: 0 },
        IndexResidency::Bottommost,
    ] {
        opts.db.index_residency = policy;
        opts.db.blocks = BlockOptions::default();
        // SAFETY: no other writer has access.
        let db = unsafe { ShardedDB::open_mmap(opts.clone()).await.unwrap() };
        assert_eq!(db.get_many(&points).await.unwrap(), expected);
        assert_eq!(db.scan(&key, 0, u64::MAX, None).await.unwrap(), scan);
        db.close().await.unwrap();
    }
    let db = ShardedDB::open(opts).await.unwrap();
    assert_eq!(db.run_stats(0).await.unwrap()[0].point_bytes, 0);
    assert_eq!(db.get_many(&points).await.unwrap(), expected);
    db.close().await.unwrap();
}

#[tokio::test]
async fn indexed_points_verify_the_addressed_row_and_scans_check_the_frame() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 4);
    opts.blocks = BlockOptions::indexed_raw();
    let key = Bytes::from("shared");
    let db = DB::open(opts.clone()).await.unwrap();
    let mut batch = WriteBatch::new();
    for i in 0..2 {
        batch.set(key.clone(), i, Bytes::from("value"), None);
    }
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let path = dir.path().join("1.data.grvl");
    let mut data = std::fs::read(&path).unwrap();
    *data.last_mut().unwrap() ^= 1;
    std::fs::write(path, data).unwrap();
    // SAFETY: corruption was introduced before mapping the file.
    let db = unsafe { DB::open_mmap(opts).await.unwrap() };
    assert_eq!(db.get(&key, 0).await.unwrap().unwrap(), "value");
    assert!(
        db.get(&key, 1)
            .await
            .unwrap_err()
            .to_string()
            .contains("row checksum")
    );
    assert!(db.scan(&key, 0, 1, None).await.is_err());
}

#[tokio::test]
async fn reject_indexing_compressed_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = DBOptions::new(dir.path().join("db"), 4, 1 << 20, 1);
    opts.blocks.point_index = true;
    assert!(DB::open(opts.clone()).await.is_err());
    assert!(!opts.data_dir.exists());
}
