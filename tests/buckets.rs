use bytes::Bytes;
use gravel::{
    Compaction, DB, DBOptions, GravelError, ResidentIndex, ShardOptions, ShardedDB, Table,
    WriteBatch,
};
use xxhash_rust::xxh3::xxh3_64;

async fn open(opts: DBOptions) -> DB {
    // SAFETY: all tests use private directories, and never mutate live mappings.
    unsafe { DB::open_mmap(opts).await.unwrap() }
}

fn key(i: u64) -> Bytes {
    Bytes::copy_from_slice(&i.to_le_bytes())
}

#[tokio::test]
async fn bucket_spills_collisions_and_missing_keys() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DBOptions::new(dir.path().into(), 4, 8 << 20, 1).point_only();
    let db = open(opts.clone()).await;
    // Force a long chain starting at the last home, beyond the primary
    // directory. Include two keys that share a full 16-bit fingerprint.
    let mut keys = Vec::new();
    let mut tags = std::collections::HashMap::new();
    let mut collision = false;
    for i in 0..100_000 {
        let k = key(i);
        let h = xxh3_64(&k);
        if h >> 60 != 15 {
            continue;
        }
        if let Some(prev) = tags.insert((h >> 16) as u16, k.clone()) {
            if !collision {
                keys.insert(0, k);
                keys.retain(|x| x != &prev);
                keys.insert(0, prev);
                collision = true;
            }
        } else if keys.len() < 256 {
            keys.push(k);
        }
        if collision && keys.len() >= 256 {
            break;
        }
    }
    assert!(collision);
    // Keep the entire cluster in the last bucket.
    assert!(keys.len() <= 23 * 16);
    let mut batch = WriteBatch::new();
    for k in &keys {
        batch.put(k.clone(), k.clone());
    }
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    db.compact().await.unwrap();
    drop(db);
    let db = open(opts).await;
    for k in &keys {
        assert_eq!(db.get_key(k).await.unwrap().as_ref(), Some(k));
    }
    for i in 200_000..202_000 {
        assert_eq!(db.get_key(&key(i)).await.unwrap(), None);
    }
}

#[tokio::test]
async fn tiered_and_full_merge_recover_deletes_expiry_and_wal() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = DBOptions::new(dir.path().into(), 4, 32 << 20, 11).point_only();
    opts.compaction = Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 32 << 20,
    };
    opts.wal_fsync_interval_ms = None;
    let db = open(opts.clone()).await;
    let mut batch = WriteBatch::new();
    let n = 16_384;
    for i in 0..n {
        batch.put(key(i), Bytes::from("first"));
    }
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    let stats = db.run_stats().await;
    assert_eq!(stats[0].index, ResidentIndex::Buckets);
    assert_eq!(stats[0].point_bytes, 0);
    assert!(stats[0].index_bytes < n as usize * 3);
    let pinned = db.get_key(&key(0)).await.unwrap().unwrap();
    let mut batch = WriteBatch::new();
    for i in 0..n {
        match i % 5 {
            0 => batch.remove(key(i)),
            1 => batch.set(key(i), 0, Bytes::from("expired"), Some(0)),
            2 => batch.put(key(i), Bytes::new()),
            3 => batch.put(key(i), Bytes::from(vec![5; (i % 256) as usize])),
            _ => {}
        }
    }
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    let stats = db.run_stats().await;
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].level, 1);
    let mut batch = WriteBatch::new();
    batch.put(Bytes::new(), Bytes::from("replay"));
    db.update(batch).await.unwrap();
    drop(db);
    let db = open(opts.clone()).await;
    assert_eq!(db.get_key(&Bytes::new()).await.unwrap().unwrap(), "replay");
    db.compact().await.unwrap();
    drop(db);
    let db = open(opts).await;
    for i in 0..n {
        let want = match i % 5 {
            0 | 1 => None,
            2 => Some(Bytes::new()),
            3 => Some(Bytes::from(vec![5; (i % 256) as usize])),
            _ => Some(Bytes::from("first")),
        };
        assert_eq!(db.get_key(&key(i)).await.unwrap(), want);
    }
    assert_eq!(pinned, "first");
}

#[tokio::test]
async fn wrong_layout_and_nonzero_ordinals_fail_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let plain = DBOptions::new(dir.path().into(), 4, 1 << 20, 32);
    let opts = plain.clone().point_only();
    assert!(DB::open(opts.clone()).await.is_err());
    let db = open(opts.clone()).await;
    let mut batch = WriteBatch::new();
    batch.put(key(0), "first".into());
    batch.set(key(1), 1, "second".into(), None);
    assert!(matches!(
        db.update(batch).await,
        Err(GravelError::PointOnly)
    ));
    assert!(db.get_key(&key(0)).await.unwrap().is_none());
    assert!(db.get(&key(1), 1).await.is_err());
    assert!(db.scan(&key(0), 0, 1, None).await.is_err());
    let mut batch = WriteBatch::new();
    batch.remove(key(0));
    db.update(batch).await.unwrap();
    db.compact().await.unwrap();
    drop(db);
    assert!(DB::open(plain).await.is_err());
    assert!(open(opts).await.get_key(&key(0)).await.unwrap().is_none());
}

#[tokio::test]
async fn owner_and_gather_survive_reshuffling_workers() {
    let dir = tempfile::tempdir().unwrap();
    let plain = DBOptions::new(dir.path().into(), 4, 1 << 20, 2);
    let mut opts = ShardOptions::new(plain.clone().point_only(), 2);
    opts.shards = 4;
    // SAFETY: private directory, only Gravel publishes data.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await.unwrap() };
    assert!(db.scan(&key(0), 0, 0, None).await.is_err());
    let mut batches: Vec<_> = (0..4).map(|_| WriteBatch::new()).collect();
    for i in 0..8192 {
        batches[db.shard_for(&key(i))].put(key(i), key(i + 1));
    }
    for b in batches {
        db.update(b).await.unwrap();
    }
    db.close().await.unwrap();
    opts.workers = 1;
    // SAFETY: same private directory.
    let db = unsafe { ShardedDB::open_mmap(opts.clone()).await.unwrap() };
    let points: Vec<_> = (0..8200).map(|i| (key(i), 0)).collect();
    let values = db.get_many(&points).await.unwrap();
    for (i, v) in values.into_iter().enumerate() {
        assert_eq!(v, (i < 8192).then(|| key(i as u64 + 1)));
    }
    let client = db.shard(db.shard_for(&key(111))).unwrap();
    let v = client
        .read_on_owner(async |r| r.get_key(&key(111)).await)
        .await
        .unwrap();
    assert_eq!(v, Some(key(112)));
    db.close().await.unwrap();
    opts.db = plain;
    assert!(ShardedDB::open(opts).await.is_err());
}

#[tokio::test]
async fn rejects_damaged_index_and_damaged_row() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 1).point_only();
    let db = open(opts.clone()).await;
    let mut batch = WriteBatch::new();
    batch.put(key(4), Bytes::from("payload"));
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    let id = db.run_stats().await[0].id;
    drop(db);
    let damage = |kind: &str| {
        let path = dir.path().join(format!("{id}.{kind}.grvl"));
        let mut bytes = std::fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(path, bytes).unwrap();
    };
    damage("data");
    let db = open(opts.clone()).await;
    assert!(db.get_key(&key(4)).await.is_err());
    drop(db);
    damage("index");
    // SAFETY: no writes while any table is open.
    assert!(unsafe { DB::open_mmap(opts).await }.is_err());
}

#[tokio::test]
async fn large_partition_replays_across_staging_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let opts = DBOptions::new(dir.path().into(), 4, 16 << 20, 1).point_only();
    let db = open(opts.clone()).await;
    let n = 131_101;
    let mut b = WriteBatch::new();
    for i in 0..n {
        b.put(key(i), key(i + 1));
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    let mut b = WriteBatch::new();
    for i in (0..n).step_by(3) {
        b.remove(key(i));
    }
    db.update(b).await.unwrap();
    db.compact().await.unwrap();
    drop(db);
    let db = open(opts).await;
    for i in 0..n {
        assert_eq!(
            db.get_key(&key(i)).await.unwrap(),
            (i % 3 != 0).then(|| key(i + 1))
        );
    }
}
