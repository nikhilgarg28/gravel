use bytes::Bytes;
use gravel::{
    BlockOptions, Compaction, DB, DBOptions, IndexResidency, ResidentIndex, Table, WriteBatch,
};

#[tokio::test]
async fn variable_groups_round_trip_and_repack_across_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = DBOptions::new(dir.path().into(), 4, 8 << 20, 1);
    opts.blocks = BlockOptions {
        target_bytes: 200,
        zstd_level: -2,
        compression: gravel::Compression::Zstd,
        ..Default::default()
    };
    opts.compaction = Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 8 << 20,
    };
    let db = DB::open(opts.clone()).await.unwrap();
    let key = Bytes::from("k");
    let mut b = WriteBatch::new();
    let mut expected = Vec::new();
    let mut counts = vec![];
    let mut bytes = 0;
    for i in 0..360u64 {
        let size = match i % 5 {
            0 => 0,
            1 => 40,
            2 => 100,
            3 => 1024,
            _ => 160,
        };
        let data = Bytes::from(vec![i as u8; size]);
        if bytes == 0 || bytes + 20 + size > 200 {
            counts.push(0u8);
            bytes = 0;
        }
        bytes += 20 + size;
        *counts.last_mut().unwrap() += 1;
        b.set(key.clone(), i, data.clone(), None);
        expected.push((i, data));
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    let raw = std::fs::read(dir.path().join("1.index.grvl")).unwrap();
    let actual: Vec<_> = raw
        .chunks_exact(64)
        .take(counts.len())
        .map(|g| g[7])
        .collect();
    assert_eq!(actual, counts);
    drop(db);
    for (policy, mode) in [
        (IndexResidency::Bottommost, ResidentIndex::Offsets),
        (IndexResidency::Full, ResidentIndex::Full),
        (IndexResidency::Paged { min_level: 0 }, ResidentIndex::Paged),
    ] {
        opts.index_residency = policy;
        let db = DB::open(opts.clone()).await.unwrap();
        assert_eq!(db.run_stats().await[0].index, mode);
        assert_eq!(db.scan(&key, 0, u64::MAX, None).await.unwrap(), expected);
        for &(i, ref val) in &expected {
            assert_eq!(db.get(&key, i).await.unwrap().as_ref(), Some(val));
        }
    }
    opts.index_residency = IndexResidency::Bottommost;
    opts.blocks = BlockOptions {
        target_bytes: usize::MAX,
        zstd_level: 3,
        ..Default::default()
    };
    let db = DB::open(opts.clone()).await.unwrap();
    let mut changes = WriteBatch::new();
    changes.delete(key.clone(), 2);
    changes.set(key.clone(), 1, "changed".into(), None);
    expected[1].1 = "changed".into();
    expected.remove(2);
    db.update(changes).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.run_stats().await[0].level, 1);
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_eq!(db.scan(&key, 0, u64::MAX, None).await.unwrap(), expected);
}

#[tokio::test]
async fn reject_invalid_write_policy_before_creating_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = DBOptions::new(dir.path().join("db"), 4, 1 << 20, 1);
    opts.blocks.target_bytes = 0;
    assert!(DB::open(opts.clone()).await.is_err());
    opts.blocks = Default::default();
    opts.blocks.zstd_level = i32::MAX;
    assert!(DB::open(opts.clone()).await.is_err());
    assert!(!opts.data_dir.exists());
}
