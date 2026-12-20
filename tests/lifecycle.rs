use bytes::Bytes;
use gravel::{DBOptions, ShardOptions, ShardedDB};
use tempfile::TempDir;

fn options(dir: &TempDir) -> ShardOptions {
    let mut db = DBOptions::new(dir.path().into(), 4, 1 << 20, 4);
    db.wal_fsync_interval_ms = None;
    let mut opts = ShardOptions::new(db, 2);
    opts.lazy_open = true;
    opts.shards = 7;
    opts
}
fn key(db: &ShardedDB, shard: usize) -> Bytes {
    (0u32..)
        .map(|i| Bytes::copy_from_slice(&i.to_le_bytes()))
        .find(|k| db.shard_for(k) == shard)
        .unwrap()
}

#[tokio::test]
async fn repeated_cli_writes_share_one_log_until_flush() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mut opts = options(&dir);
    let k = Bytes::from("revision");
    let mut previous = None;
    for i in 1..=12u8 {
        opts.workers = 1 + (i % 3) as usize;
        let db = ShardedDB::open(opts.clone()).await?;
        let value = Some(Bytes::from(vec![i]));
        assert!(db.cas(k.clone(), previous, value.clone()).await?);
        assert!(db.run_stats(db.shard_for(&k)).await?.is_empty());
        previous = value;
        db.shutdown().await?;
    }
    let db = ShardedDB::open(opts.clone()).await?;
    db.flush().await?;
    assert_eq!(db.run_stats(db.shard_for(&k)).await?.len(), 1);
    db.shutdown().await?;
    opts.lazy_open = false;
    let db = ShardedDB::open(opts).await?;
    assert_eq!(db.get_key(&k).await?, previous);
    db.close().await
}

#[tokio::test]
async fn deferred_errors_are_never_misses_and_do_not_poison_other_shards() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let opts = options(&dir);
    let db = ShardedDB::open(opts.clone()).await?;
    let (a, b) = (key(&db, 0), key(&db, 2));
    db.put_many([(a.clone(), a.clone()), (b.clone(), b.clone())])
        .await?;
    db.close().await?;
    let path = dir.path().join("shard-00000");
    let moved = dir.path().join("missing");
    std::fs::rename(&path, &moved)?;
    let db = ShardedDB::open(opts.clone()).await?;
    assert!(ShardedDB::open(opts.clone()).await.is_err());
    let points = [(a.clone(), 0)];
    assert!(db.get_key(&a).await.is_err());
    assert!(db.get_many(&points).await.is_err());
    assert!(db.read_batch(&points).await.is_err());
    assert!(db.scan(&a, 0, 1, None).await.is_err());
    assert!(db.run_stats(0).await.is_err());
    assert!(db.cas(a.clone(), None, Some(a.clone())).await.is_err());
    assert!(db.trim_to_size(0).await.is_err());
    assert!(db.compact().await.is_err());
    assert!(!path.exists());
    assert_eq!(db.get_key(&b).await?, Some(b));
    db.shutdown().await?;
    std::fs::rename(moved, path)?;
    let mut changed = opts;
    changed.shards += 1;
    assert!(ShardedDB::open(changed).await.is_err());
    Ok(())
}

#[tokio::test]
async fn concurrent_first_use_and_dormant_trim() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mut opts = options(&dir);
    opts.queue_depth = 4;
    opts.db.max_memtable_size = 1;
    let db = ShardedDB::open(opts.clone()).await?;
    let k = key(&db, 6);
    assert!(db.get_key(&k).await?.is_none());
    assert!(!dir.path().join("shard-00006").exists());
    let wins =
        futures::future::try_join_all((0..32).map(|_| db.cas(k.clone(), None, Some(k.clone()))))
            .await?;
    assert_eq!(wins.iter().filter(|&&x| x).count(), 1);
    db.shutdown().await?;
    // SAFETY: private directory, immutable published files.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await? };
    let values = futures::future::try_join_all((0..32).map(|_| db.get_key(&k))).await?;
    assert!(values.iter().all(|v| v.as_ref() == Some(&k)));
    assert_eq!(db.run_stats(6).await?.len(), 1);
    db.shutdown().await?;
    let db = ShardedDB::open(opts).await?;
    assert_eq!(db.trim_to_size(0).await?.retired_runs, 1);
    assert!(db.get_key(&k).await?.is_none());
    db.shutdown().await
}

#[tokio::test]
async fn cold_batch_recovers_logs_and_runs_in_input_order() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mut opts = options(&dir);
    opts.db.wal_fsync_interval_ms = Some(60_000);
    opts.shards = 43;
    let db = ShardedDB::open(opts.clone()).await?;
    let keys: Vec<_> = (0..opts.shards).map(|s| key(&db, s)).collect();
    db.put_many(keys.iter().map(|k| (k.clone(), Bytes::from("old"))))
        .await?;
    db.flush().await?;
    db.put_many(keys.iter().step_by(2).map(|k| (k.clone(), k.clone())))
        .await?;
    db.shutdown().await?;
    opts.workers = 1;
    // SAFETY: private directory, immutable published files.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await? };
    let points: Vec<_> = keys
        .iter()
        .rev()
        .cycle()
        .take(100)
        .map(|k| (k.clone(), 0))
        .collect();
    let values = db.get_many(&points).await?;
    // The first call recovers cold slots. The second stages rows across
    // shards, interleaved with WAL hits, duplicates and definitive misses.
    let mut warm = points.clone();
    warm.insert(7, (keys[1].clone(), 1));
    let mut expected = values.clone();
    expected.insert(7, None);
    assert_eq!(db.get_many(&warm).await?, expected);
    for ((k, _), value) in points.iter().zip(values) {
        assert_eq!(
            value,
            Some(if db.shard_for(k) % 2 == 0 {
                k.clone()
            } else {
                "old".into()
            })
        );
    }
    db.shutdown().await?;
    let db = ShardedDB::open(opts).await?;
    assert_eq!(
        db.read_batch(&[(keys[0].clone(), 0)]).await?,
        [Some(keys[0].clone())]
    );
    assert_eq!(db.scan(&keys[2], 0, 1, None).await?, [(0, keys[2].clone())]);
    assert_eq!(db.run_stats(4).await?.len(), 1);
    db.shutdown().await
}

#[tokio::test]
async fn inline_recovery_repairs_only_the_short_tail_and_resumes_at_frame_end() -> anyhow::Result<()>
{
    use gravel::IoBackend;
    use std::io::Write;

    let dir = TempDir::new()?;
    let mut opts = options(&dir);
    opts.io = IoBackend::Positional;
    let db = ShardedDB::open(opts.clone()).await?;
    let k = key(&db, 0);
    let first = Bytes::from_static(b"first");
    let next = Bytes::from_static(b"second");
    db.put_many([(k.clone(), first.clone())]).await?;
    db.shutdown().await?;

    let wal = dir.path().join("shard-00000/1.wal");
    let original = std::fs::read(&wal)?;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&wal)?
        .write_all(&[1, 2])?;
    opts.io = IoBackend::Inline;
    let db = ShardedDB::open(opts.clone()).await?;
    assert_eq!(db.get_key(&k).await?, Some(first.clone()));
    assert_eq!(std::fs::read(&wal)?, original);
    db.put_many([(k.clone(), next.clone())]).await?;
    db.shutdown().await?;

    // Also append after reopening a complete log, then read with a different backend.
    let db = ShardedDB::open(opts.clone()).await?;
    assert_eq!(db.get_key(&k).await?, Some(next));
    db.put_many([(k.clone(), first.clone())]).await?;
    db.shutdown().await?;
    opts.io = IoBackend::Positional;
    let db = ShardedDB::open(opts.clone()).await?;
    assert_eq!(db.get_key(&k).await?, Some(first));
    db.shutdown().await?;

    let mut broken = std::fs::read(&wal)?;
    *broken.last_mut().unwrap() ^= 1;
    std::fs::write(&wal, &broken)?;
    opts.io = IoBackend::Inline;
    let db = ShardedDB::open(opts).await?;
    assert!(db.get_key(&k).await.is_err());
    assert_eq!(std::fs::read(&wal)?, broken);
    db.shutdown().await
}
