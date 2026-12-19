use bytes::Bytes;
use gravel::{
    CacheLimits, DB, DBOptions, ResidentIndex, ShardOptions, ShardedDB, Table, TrimStats,
    WriteBatch,
};

fn put(k: &Bytes, v: &'static str) -> WriteBatch {
    let mut b = WriteBatch::new();
    b.put(k.clone(), v.into());
    b
}

#[tokio::test]
async fn trim_retires_prefix_reassigns_bottom_and_preserves_pinned_data() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 4);
    // SAFETY: the test exclusively owns all run files.
    let db = unsafe { DB::open_mmap(opts.clone()).await? };
    assert_eq!(db.trim_to_size(0).await?, TrimStats::default());
    let k = Bytes::from("deleted");
    let other = Bytes::from("live");
    let mut b = put(&k, "old");
    b.put(other.clone(), "before".into());
    db.update(b).await?;
    db.flush().await?;
    let pinned = db.get_key(&k).await?.unwrap();
    let mut b = put(&other, "after");
    b.delete(k.clone(), 0);
    db.update(b).await?;
    let untouched = db.trim_to_size(u64::MAX).await?;
    let runs = db.run_stats().await;
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[1].index, ResidentIndex::Full);
    let target = runs[1].file_bytes;
    assert_eq!(untouched.before_bytes, target + runs[0].file_bytes);
    assert_eq!(untouched.after_bytes, untouched.before_bytes);
    let stats = db.trim_to_size(target).await?;
    assert_eq!(
        stats,
        TrimStats {
            before_bytes: untouched.before_bytes,
            after_bytes: target,
            retired_runs: 1
        }
    );
    assert_eq!(db.run_stats().await[0].index, ResidentIndex::Mapped);
    for kind in ["data", "index"] {
        assert!(
            !dir.path()
                .join(format!("{}.{kind}.grvl", runs[0].id))
                .exists()
        );
    }
    assert_eq!(db.get_key(&k).await?, None);
    assert_eq!(db.get_key(&other).await?.unwrap(), "after");
    drop(db);
    let db = DB::open(opts.clone()).await?;
    assert_eq!(db.get_key(&k).await?, None);
    assert_eq!(db.get_key(&other).await?.unwrap(), "after");
    assert_eq!(db.trim_to_size(target - 1).await?.after_bytes, 0);
    assert_eq!(db.get_key(&other).await?, None);
    db.update(put(&k, "again")).await?;
    db.flush().await?;
    drop(db);
    assert_eq!(DB::open(opts).await?.get_key(&k).await?.unwrap(), "again");
    assert_eq!(pinned, "old");
    Ok(())
}

#[tokio::test]
async fn global_budget_preserves_a_hotter_old_run_across_owners() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 1 << 20, 4), 2);
    opts.shards = 5;
    opts.queue_depth = 1;
    opts.db.cache_limits = Some(CacheLimits {
        max_runs: 8,
        max_bytes: 1 << 30,
    });
    // SAFETY: the test exclusively owns all run files.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await? };
    let key = |shard| {
        (0u64..)
            .map(|i| Bytes::copy_from_slice(&i.to_le_bytes()))
            .find(|k| db.shard_for(k) == shard)
            .unwrap()
    };
    let hot = key(4);
    let cold = key(1);
    db.update(put(&hot, "hot")).await?;
    db.flush().await?;
    db.update(put(&cold, "cold")).await?;
    db.flush().await?;
    let target = db.run_stats(4).await?[0].file_bytes;
    let total = target + db.run_stats(1).await?[0].file_bytes;
    let read = hot.clone();
    db.shard(4)?
        .read_on_owner(async move |r| {
            assert_eq!(r.get_many(&[(read, 0)]).await?, [Some(Bytes::from("hot"))]);
            Ok(())
        })
        .await?;
    let (a, b) = tokio::try_join!(db.trim_to_size(target), db.trim_to_size(target))?;
    assert_eq!(a.retired_runs + b.retired_runs, 1);
    assert_eq!(a.before_bytes.max(b.before_bytes), total);
    assert_eq!((a.after_bytes, b.after_bytes), (target, target));
    assert!(db.run_stats(1).await?.is_empty());
    assert!(!dir.path().join("shard-00000").exists());
    db.close().await?;
    opts.workers = 1;
    let db = ShardedDB::open(opts).await?;
    assert_eq!(db.get(&hot, 0).await?.unwrap(), "hot");
    assert_eq!(db.get(&cold, 0).await?, None);
    db.update(put(&cold, "new")).await?;
    assert_eq!(db.trim_to_size(0).await?.retired_runs, 2);
    assert_eq!(db.get(&hot, 0).await?, None);
    assert_eq!(db.get(&cold, 0).await?, None);
    db.close().await
}

#[tokio::test]
async fn promotion_id_does_not_decide_eviction_order() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 4);
    opts.compaction = gravel::Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 8 << 20,
    };
    let db = DB::open(opts.clone()).await?;
    let k = Bytes::from("overwritten");
    for v in ["first", "second", "third"] {
        db.update(put(&k, v)).await?;
        db.flush().await?;
    }
    let runs = db.run_stats().await;
    assert_eq!(runs.len(), 2);
    assert!(runs[0].id > runs[1].id);
    let target = runs[1].file_bytes;
    assert_eq!(db.trim_to_size(target).await?.retired_runs, 1);
    drop(db);
    let db = DB::open(opts).await?;
    assert_eq!(db.run_stats().await[0].id, runs[1].id);
    assert_eq!(db.get_key(&k).await?.unwrap(), "third");
    Ok(())
}
