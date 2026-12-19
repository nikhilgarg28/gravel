use bytes::Bytes;
use gravel::{DB, DBOptions, GravelError, ShardOptions, ShardedDB, Table, WriteBatch};
use std::sync::Arc;
use tempfile::TempDir;

fn options(dir: &TempDir) -> ShardOptions {
    let mut db = DBOptions::new(dir.path().to_owned(), 4, 4096, 4);
    db.wal_fsync_interval_ms = None;
    let mut opts = ShardOptions::new(db, 3);
    opts.shards = 7;
    opts.queue_depth = 2;
    opts
}

fn put(key: Bytes, ordinal: u64) -> WriteBatch {
    let mut b = WriteBatch::new();
    b.set(
        key,
        ordinal,
        Bytes::copy_from_slice(&ordinal.to_le_bytes()),
        None,
    );
    b
}

#[tokio::test]
async fn ownership_rebalances_and_preserves_layout() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    let db = ShardedDB::open(opts.clone()).await.unwrap();
    assert!(DB::open(opts.db.clone()).await.is_err());
    assert!(ShardedDB::open(opts.clone()).await.is_err());
    let key = Bytes::from("unwritten");
    assert_eq!(db.get(&key, 0).await.unwrap(), None);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    let mut placement = Vec::new();
    for i in 0..70 {
        let key = Bytes::from(format!("item{i}"));
        placement.push((key.clone(), db.shard_for(&key)));
        db.update(put(key, i)).await.unwrap();
    }
    db.close().await.unwrap();
    assert!(DB::open(opts.db.clone()).await.is_err());
    opts.shards += 1;
    assert!(ShardedDB::open(opts.clone()).await.is_err());
    opts.shards -= 1;
    opts.workers = 2;
    let db = ShardedDB::open(opts).await.unwrap();
    for (i, (key, shard)) in placement.into_iter().enumerate() {
        assert_eq!(db.shard_for(&key), shard);
        let i = i as u64;
        assert_eq!(
            db.get(&key, i).await.unwrap().unwrap(),
            i.to_le_bytes().as_slice()
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn batch_scope_and_shutdown() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = ShardedDB::open(opts.clone()).await.unwrap();
    let a = Bytes::from("a");
    let b = (0..100)
        .map(|i| Bytes::from(i.to_string()))
        .find(|k| db.shard_for(k) != db.shard_for(&a))
        .unwrap();
    let mut invalid = put(a.clone(), 0);
    invalid.delete(b, 0);
    assert!(matches!(
        db.update(invalid).await,
        Err(GravelError::CrossShardBatch)
    ));
    assert!(db.get(&a, 0).await.unwrap().is_none());
    let mut valid = put(a.clone(), u64::MAX);
    valid.set(a.clone(), 1, "x".into(), None);
    db.update(valid).await.unwrap();
    db.flush().await.unwrap();
    let mut changes = WriteBatch::new();
    changes.delete(a.clone(), 1);
    changes.set(a.clone(), 5, "expired".into(), Some(0));
    db.update(changes).await.unwrap();
    db.close().await.unwrap();
    let db = ShardedDB::open(opts).await.unwrap();
    let got = db.scan(&a, 0, u64::MAX, Some(1)).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0, u64::MAX);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_queues_under_reads_writes_and_builds() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.db.max_memtable_size = 400;
    let db = Arc::new(ShardedDB::open(opts.clone()).await.unwrap());
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..32 {
        let db = db.clone();
        tasks.spawn(async move {
            let k = Bytes::from(format!("k{n}"));
            for i in 0..8 {
                loop {
                    match db.update(put(k.clone(), i)).await {
                        Err(GravelError::WritesThrottled { .. }) => db.flush().await.unwrap(),
                        r => {
                            r.unwrap();
                            break;
                        }
                    }
                }
                assert_eq!(
                    db.get(&k, i).await.unwrap().unwrap(),
                    i.to_le_bytes().as_slice()
                );
            }
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    Arc::into_inner(db).unwrap().close().await.unwrap();
    opts.workers = 1;
    let db = ShardedDB::open(opts).await.unwrap();
    for n in 0..32 {
        assert_eq!(
            db.scan(&format!("k{n}").into(), 0, 7, None)
                .await
                .unwrap()
                .len(),
            8
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn explicit_io_backend_never_silently_falls_back() {
    use gravel::IoBackend;
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.workers = 1;
    opts.io = IoBackend::Positional;
    let db = ShardedDB::open(opts.clone()).await.unwrap();
    assert_eq!(db.io_backends(), &[IoBackend::Positional]);
    let key = Bytes::from("backend");
    let mut values = WriteBatch::new();
    for i in 0..560u64 {
        values.set(
            key.clone(),
            i,
            Bytes::copy_from_slice(&i.to_le_bytes()),
            None,
        );
    }
    db.update(values).await.unwrap();
    db.close().await.unwrap();
    opts.io = IoBackend::IoUring;
    let result = ShardedDB::open(opts).await;
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    if tokio_uring::uring_builder().build(8).is_ok() {
        let db = result.unwrap();
        assert_eq!(db.io_backends(), &[IoBackend::IoUring]);
        assert_eq!(db.get(&key, 0).await.unwrap().unwrap(), &[0u8; 8][..]);
        let points: Vec<_> = (0..64).map(|i| (key.clone(), (i % 20) * 28)).collect();
        let got = db.get_many(&points).await.unwrap();
        for ((_, i), v) in points.iter().zip(got) {
            assert_eq!(v.unwrap(), i.to_le_bytes().as_slice());
        }
        db.close().await.unwrap();
        eprintln!("verified io_uring block read and batched reads");
        return;
    }
    let err = result.err().expect("strict ring mode should fail");
    assert!(err.to_string().contains("io_uring"), "{err:#}");
    eprintln!("verified strict rejection on this host: {err}");
}

#[tokio::test]
async fn scatter_gather_preserves_misses_duplicates_and_order() {
    let dir = TempDir::new().unwrap();
    let db = ShardedDB::open(options(&dir)).await.unwrap();
    assert!(db.get_many(&[]).await.unwrap().is_empty());
    let mut points = vec![];
    db.compact().await.unwrap();
    for n in 0..36 {
        let key = Bytes::from(format!("row-{n}"));
        db.update(put(key.clone(), n)).await.unwrap();
        points.push((key.clone(), n + 1));
        points.push((key, n));
    }
    db.flush().await.unwrap();
    let mut b = WriteBatch::new();
    b.delete(points[1].0.clone(), 0);
    db.update(b).await.unwrap();
    points.reverse();
    db.compact().await.unwrap();
    points.extend_from_within(..);
    points.extend_from_within(..);
    let got = db.get_many(&points).await.unwrap();
    assert_eq!(got.len(), points.len());
    for ((k, o), actual) in points.iter().zip(got) {
        assert_eq!(actual, db.get(k, *o).await.unwrap());
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn sharded_process_exit_replays_wals_with_different_worker_count() {
    const CHILD: &str = "GRAVEL_SHARD_RECOVERY";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut opts = ShardOptions::new(DBOptions::new(path.into(), 4, 4096, 4), 2);
        opts.shards = 7;
        opts.db.wal_fsync_interval_ms = None;
        let db = ShardedDB::open(opts).await.unwrap();
        for i in 0..32 {
            db.update(put(format!("wal-{i}").into(), i)).await.unwrap();
        }
        std::process::exit(0);
    }
    let dir = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "sharded_process_exit_replays_wals_with_different_worker_count",
        ])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert!(status.success());
    let db = ShardedDB::open(options(&dir)).await.unwrap();
    for i in 0..32 {
        assert_eq!(
            db.get(&format!("wal-{i}").into(), i)
                .await
                .unwrap()
                .unwrap(),
            i.to_le_bytes().as_slice()
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn missing_initialized_shard_cannot_be_recreated_as_empty() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = ShardedDB::open(opts.clone()).await.unwrap();
    let key = Bytes::from("important");
    let path = dir.path().join(format!("shard-{:05}", db.shard_for(&key)));
    db.update(put(key.clone(), 3)).await.unwrap();
    db.close().await.unwrap();
    let moved = dir.path().join("moved");
    std::fs::rename(&path, &moved).unwrap();
    assert!(ShardedDB::open(opts.clone()).await.is_err());
    assert!(!path.exists());
    std::fs::rename(moved, path).unwrap();
    let db = ShardedDB::open(opts).await.unwrap();
    assert!(db.get(&key, 3).await.unwrap().is_some());
    db.close().await.unwrap();
}

#[tokio::test]
async fn cached_slices_survive_rewrites_without_shadowing_newer_values() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.workers = 1;
    opts.db.num_partitions = 1;
    opts.decoded_cache_bytes = 1 << 20;
    let db = ShardedDB::open(opts.clone()).await.unwrap();
    let a = Bytes::from("first");
    let b = (0..100)
        .map(|i| Bytes::from(format!("key{i}")))
        .find(|k| db.shard_for(k) != db.shard_for(&a))
        .unwrap();
    for key in [&a, &b] {
        let mut batch = WriteBatch::new();
        batch.set(key.clone(), 0, key.clone(), None);
        batch.set(key.clone(), 1, Bytes::new(), None);
        batch.set(key.clone(), 2, "expired".into(), Some(0));
        db.update(batch).await.unwrap();
    }
    db.flush().await.unwrap();
    let pinned = db.get(&a, 0).await.unwrap().unwrap();
    let items = db.scan(&a, 0, 2, None).await.unwrap();
    assert_eq!(items, vec![(0, a.clone()), (1, Bytes::new())]);
    assert_eq!(pinned.as_ptr(), items[0].1.as_ptr());
    assert_eq!(db.get(&b, 0).await.unwrap().unwrap(), b);
    let mut batch = WriteBatch::new();
    batch.delete(a.clone(), 0);
    batch.set(a.clone(), 1, "new".into(), None);
    db.update(batch).await.unwrap();
    db.compact().await.unwrap();
    assert_eq!(
        db.get_many(&[(a.clone(), 0), (a.clone(), 1), (b.clone(), 0)])
            .await
            .unwrap(),
        vec![None, Some("new".into()), Some(b)]
    );
    db.close().await.unwrap();
    assert_eq!(pinned, a);
}

#[tokio::test]
async fn tiered_shard_stats_and_decoded_cache_follow_rewrites() {
    use gravel::{Compaction, IndexResidency, ResidentIndex};
    for policy in [
        IndexResidency::Bottommost,
        IndexResidency::Paged { min_level: 1 },
        IndexResidency::Offsets { min_level: 1 },
    ] {
        let dir = TempDir::new().unwrap();
        let mut opts = options(&dir);
        opts.db.index_residency = policy;
        opts.db.compaction = Compaction::Tiered {
            fan_in: 2,
            max_input_bytes: 1 << 20,
        };
        opts.db.max_memtable_size = 1 << 20;
        opts.decoded_cache_bytes = 1 << 20;
        let db = ShardedDB::open(opts.clone()).await.unwrap();
        let key = Bytes::from("chain");
        let shard = db.shard_for(&key);
        assert!(db.run_stats(opts.shards).await.is_err());
        assert!(db.run_stats(shard).await.unwrap().is_empty());
        for n in 0..5 {
            let mut b = WriteBatch::new();
            for j in 0..85 {
                b.set(key.clone(), j, Bytes::from(format!("{n}-{j}")), None);
            }
            db.update(b).await.unwrap();
            db.flush().await.unwrap();
            let expected: Vec<_> = (0..85)
                .map(|j| Some(Bytes::from(format!("{n}-{j}"))))
                .collect();
            let points: Vec<_> = (0..85).map(|j| (key.clone(), j)).collect();
            for _ in 0..2 {
                assert_eq!(db.get_many(&points).await.unwrap(), expected);
            }
        }
        let stats = db.run_stats(shard).await.unwrap();
        assert_eq!(stats.len(), 2);
        assert_eq!(stats[0].level, 2);
        assert_ne!(stats[0].index, ResidentIndex::Full);
        assert_eq!(stats[1].index, ResidentIndex::Full);
        db.close().await.unwrap();
        opts.workers = 1;
        let db = ShardedDB::open(opts).await.unwrap();
        assert_eq!(db.get(&key, 83).await.unwrap(), Some("4-83".into()));
        assert_eq!(db.run_stats(shard).await.unwrap().len(), 2);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn default_layout_keeps_runs_local_to_active_shards() {
    use gravel::{IndexResidency, ResidentIndex};
    let dir = TempDir::new().unwrap();
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 4096, 4), 2);
    assert_eq!(opts.shards, 256);
    assert_eq!(opts.db.index_residency, IndexResidency::Bottommost);
    let db = ShardedDB::open(opts.clone()).await.unwrap();
    // Two shards owned by the same worker still publish independently.
    let mut keys = vec![];
    for shard in [0, 254] {
        let key = (0..100_000)
            .map(|i| Bytes::from(i.to_string()))
            .find(|key| db.shard_for(key) == shard)
            .unwrap();
        db.update(put(key.clone(), 1)).await.unwrap();
        keys.push((shard, key));
    }
    db.flush().await.unwrap();
    assert!(!dir.path().join("shard-00001").exists());
    for (shard, _) in &keys {
        let path = dir.path().join(format!("shard-{shard:05}"));
        assert!(path.join("manifest").is_file());
        assert!(
            path.read_dir().unwrap().any(|f| f
                .unwrap()
                .path()
                .extension()
                .is_some_and(|s| s == "wal"))
        );
        let runs = db.run_stats(*shard).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].index, ResidentIndex::Offsets);
        for suffix in ["data", "index"] {
            assert!(path.join(format!("{}.{suffix}.grvl", runs[0].id)).is_file());
        }
    }
    // A second run in shard zero must not affect its sibling.
    db.update(put(keys[0].1.clone(), 2)).await.unwrap();
    db.flush().await.unwrap();
    let runs = db.run_stats(0).await.unwrap();
    assert_eq!(runs[0].index, ResidentIndex::Offsets);
    assert_eq!(runs[1].index, ResidentIndex::Full);
    assert_eq!(
        db.run_stats(254).await.unwrap()[0].index,
        ResidentIndex::Offsets
    );
    db.close().await.unwrap();
    opts.workers = 3;
    let db = ShardedDB::open(opts).await.unwrap();
    assert_eq!(db.run_stats(0).await.unwrap()[1].index, ResidentIndex::Full);
    for (shard, key) in keys {
        assert_eq!(
            db.run_stats(shard).await.unwrap()[0].index,
            ResidentIndex::Offsets
        );
        assert_eq!(
            db.get(&key, 1).await.unwrap().unwrap(),
            1u64.to_le_bytes().as_slice()
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn batches_resolve_newer_markers_and_older_blocks_across_windows() {
    use gravel::{IndexResidency, IoBackend};
    for (policy, backend) in [
        (IndexResidency::Bottommost, IoBackend::Positional),
        (
            IndexResidency::Offsets { min_level: 0 },
            IoBackend::Positional,
        ),
        (
            IndexResidency::Paged { min_level: 0 },
            IoBackend::Positional,
        ),
        (IndexResidency::Bottommost, IoBackend::Inline),
        (IndexResidency::Paged { min_level: 0 }, IoBackend::Inline),
    ] {
        let dir = TempDir::new().unwrap();
        let mut opts = options(&dir);
        opts.workers = 1;
        opts.shards = 1;
        opts.db.index_residency = policy;
        opts.db.blocks.target_bytes = 256;
        opts.db.max_memtable_size = 1 << 20;
        opts.io = backend;
        opts.decoded_cache_bytes = 16 << 10;
        let db = ShardedDB::open(opts).await.unwrap();
        assert_eq!(db.io_backends(), &[backend]);
        let key = Bytes::from("ordinals");
        let mut old = WriteBatch::new();
        let mut newer = WriteBatch::new();
        for i in 0..256u64 {
            old.set(key.clone(), i, Bytes::from(vec![i as u8; 100]), None);
            match i % 4 {
                0 => newer.delete(key.clone(), i),
                1 => newer.set(key.clone(), i, "new".into(), None),
                2 => newer.set(key.clone(), i, "expired".into(), Some(0)),
                _ => {}
            }
        }
        for batch in [old, newer] {
            db.update(batch).await.unwrap();
            db.flush().await.unwrap();
        }
        let points: Vec<_> = (0..512).map(|j| (key.clone(), j * 67 % 263)).collect();
        for _ in 0..2 {
            let values = db.get_many(&points).await.unwrap();
            assert_eq!(values.len(), points.len());
            for ((_, i), actual) in points.iter().zip(values) {
                let expected = match i % 4 {
                    1 if *i < 256 => Some(Bytes::from("new")),
                    3 if *i < 256 => Some(Bytes::from(vec![*i as u8; 100])),
                    _ => None,
                };
                assert_eq!(actual, expected);
            }
        }
        db.close().await.unwrap();
    }
}
