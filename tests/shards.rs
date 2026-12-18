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
    db.update(put(key.clone(), 0)).await.unwrap();
    db.close().await.unwrap();
    opts.io = IoBackend::IoUring;
    let result = ShardedDB::open(opts).await;
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    if tokio_uring::uring_builder().build(8).is_ok() {
        let db = result.unwrap();
        assert_eq!(db.io_backends(), &[IoBackend::IoUring]);
        assert_eq!(db.get(&key, 0).await.unwrap().unwrap(), &[0u8; 8][..]);
        db.close().await.unwrap();
        eprintln!("verified io_uring block read");
        return;
    }
    let err = result.err().expect("strict ring mode should fail");
    assert!(err.to_string().contains("io_uring"), "{err:#}");
    eprintln!("verified strict rejection on this host: {err}");
}
