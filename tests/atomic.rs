use bytes::Bytes;
use gravel::{DB, DBOptions, GravelError, ShardOptions, ShardedDB, Table, WriteBatch};

use tempfile::TempDir;

fn options(dir: &TempDir) -> ShardOptions {
    let mut db = DBOptions::new(dir.path().into(), 8, 1 << 20, 4);
    db.wal_fsync_interval_ms = None;
    let mut opts = ShardOptions::new(db, 2);
    opts.shards = 8;
    opts.queue_depth = 2;
    opts
}

fn key(db: &ShardedDB, shard: usize) -> Bytes {
    (0u32..)
        .map(|i| Bytes::copy_from_slice(&i.to_le_bytes()))
        .find(|k| db.shard_for(k) == shard)
        .unwrap()
}

#[tokio::test]
async fn independent_puts_report_every_failed_shard() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mut opts = options(&dir);
    let db = ShardedDB::open(opts.clone()).await?;
    db.put_many([]).await?;
    let keys: Vec<_> = (0..8).map(|s| key(&db, s)).collect();
    let mut entries: Vec<_> = keys.iter().map(|k| (k.clone(), k.clone())).collect();
    entries.push((keys[0].clone(), "last".into()));
    for s in [1, 4] {
        let mut invalid = vec![0; 65536];
        for i in 0u32.. {
            invalid[..4].copy_from_slice(&i.to_le_bytes());
            if db.shard_for(&invalid) == s {
                break;
            }
        }
        entries.push((invalid.into(), Bytes::new()));
    }
    let err = db.put_many(entries).await.unwrap_err();
    assert_eq!(err.failures.keys().copied().collect::<Vec<_>>(), [1, 4]);
    db.close().await?;
    opts.workers = 1;
    let db = ShardedDB::open(opts).await?;
    for (s, k) in keys.iter().enumerate() {
        let expected = match s {
            1 | 4 => None,
            0 => Some("last".into()),
            _ => Some(k.clone()),
        };
        assert_eq!(db.get_key(k).await?, expected);
    }
    assert!(db.get_many_consistent(&[]).await?.is_empty());
    assert!(matches!(
        db.get_many_consistent(&[(keys[0].clone(), 0), (keys[1].clone(), 0)])
            .await,
        Err(GravelError::CrossShardBatch)
    ));
    let wrong = keys[1].clone();
    assert!(matches!(
        db.shard(0)?
            .read_on_owner(async move |r| r.get_many_consistent(&[(wrong, 0)]).await)
            .await,
        Err(GravelError::WrongShard)
    ));
    db.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cas_has_one_winner_and_survives_reopen() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let opts = options(&dir);
    let db = ShardedDB::open(opts.clone()).await?;
    let k = Bytes::from("head");
    assert!(
        !db.compare_and_swap(k.clone(), Some(Bytes::new()), None)
            .await?
    );
    for expected in [None, Some(Bytes::from("base"))] {
        let results = futures::future::join_all(
            (0u8..32)
                .map(|id| db.compare_and_swap(k.clone(), expected.clone(), Some(vec![id].into()))),
        )
        .await;
        let successes: Vec<_> = results
            .into_iter()
            .enumerate()
            .filter_map(|(id, r)| r.unwrap().then_some(id))
            .collect();
        assert_eq!(successes.len(), 1);
        let winner = Bytes::from(vec![successes[0] as u8]);
        assert_eq!(db.get_key(&k).await?, Some(winner.clone()));
        assert!(
            db.compare_and_swap(k.clone(), Some(winner), Some("base".into()))
                .await?
        );
        db.flush().await?;
    }
    assert!(
        db.compare_and_swap(k.clone(), Some("base".into()), None)
            .await?
    );
    assert!(
        !db.compare_and_swap(k.clone(), Some("base".into()), Some("stale".into()))
            .await?
    );
    db.close().await?;
    let db = ShardedDB::open(opts).await?;
    assert_eq!(db.get_key(&k).await?, None);
    assert!(
        db.compare_and_swap(k.clone(), None, Some(Bytes::new()))
            .await?
    );
    assert!(!db.compare_and_swap(k, None, None).await?);
    db.close().await
}

#[tokio::test]
async fn ordinal_visibility_expiry_and_wal() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let opts = options(&dir).db;
    let db = DB::open(opts.clone()).await?;
    let k = Bytes::from("doc");
    let mut b = WriteBatch::new();
    b.put(k.clone(), "plain".into());
    b.set(k.clone(), u64::MAX, "old".into(), None);
    db.update(b).await?;
    db.flush().await?;
    let mut b = WriteBatch::new();
    b.set(k.clone(), u64::MAX, "gone".into(), Some(0));
    db.update(b).await?;
    let pts = [
        (k.clone(), u64::MAX),
        (k.clone(), 0),
        (k.clone(), 5),
        (k.clone(), 0),
    ];
    assert_eq!(
        db.get_many_consistent(&pts).await?,
        [None, Some("plain".into()), None, Some("plain".into())]
    );
    assert!(
        db.compare_and_swap_at(k.clone(), u64::MAX, None, Some("new".into()))
            .await?
    );
    drop(db);
    let db = DB::open(opts).await?;
    assert_eq!(
        db.get_many_consistent(&pts).await?,
        [
            Some("new".into()),
            Some("plain".into()),
            None,
            Some("plain".into())
        ]
    );
    Ok(())
}

#[tokio::test]
async fn consistent_across_windows_and_maintenance() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let db = ShardedDB::open(options(&dir)).await?;
    let k = Bytes::from("key");
    let pts: Vec<_> = (0..96).map(|o| (k.clone(), o)).collect();
    let generation = |n| {
        let mut b = WriteBatch::new();
        for (k, o) in &pts {
            b.set(k.clone(), *o, Bytes::from(vec![n]), None);
        }
        b
    };
    db.update(generation(0)).await?;
    db.flush().await?;
    let (writes, reads) = tokio::join!(
        async {
            for n in 1..=24 {
                db.update(generation(n)).await?;
                if n % 6 == 0 {
                    db.compact().await?;
                } else if n % 3 == 0 {
                    db.flush().await?;
                }
            }
            anyhow::Ok(())
        },
        async {
            for _ in 0..64 {
                let rows = db.get_many_consistent(&pts).await?;
                assert_eq!(rows.len(), pts.len());
                assert!(rows[0].is_some() && rows.iter().all(|v| v == &rows[0]));
            }
            anyhow::Ok(())
        }
    );
    writes?;
    reads?;
    assert_eq!(
        db.get_many_consistent(&pts).await?,
        vec![Some(Bytes::from(vec![24])); 96]
    );
    db.close().await
}

#[tokio::test]
async fn point_only_rejects_nonzero_ordinals() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mut opts = options(&dir);
    opts.db = opts.db.point_only();
    // SAFETY: only the test owns and maintains files in this directory.
    let db = unsafe { ShardedDB::open_mmap(opts).await? };
    let k = Bytes::from("point");
    assert!(matches!(
        db.compare_and_swap_at(k.clone(), 1, None, None).await,
        Err(GravelError::PointOnly)
    ));
    assert!(matches!(
        db.get_many_consistent(&[(k.clone(), 1)]).await,
        Err(GravelError::PointOnly)
    ));
    db.put_many([(k.clone(), "first".into())]).await?;
    db.flush().await?;
    assert_eq!(
        db.get_many_consistent(&[(k.clone(), 0)]).await?,
        [Some("first".into())]
    );
    assert!(db.compare_and_swap(k, Some("first".into()), None).await?);
    db.close().await
}

#[tokio::test]
async fn damaged_data_is_neither_a_miss_nor_a_conflict() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let mut opts = options(&dir).db;
    opts.blocks.compression = gravel::Compression::Raw;
    let k = Bytes::from("record");
    let db = DB::open(opts.clone()).await?;
    assert!(
        db.compare_and_swap(k.clone(), None, Some("old".into()))
            .await?
    );
    db.flush().await?;
    drop(db);
    let path = dir.path().join("1.data.grvl");
    let mut bytes = std::fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes)?;
    let db = DB::open(opts).await?;
    assert!(db.get_many_consistent(&[(k.clone(), 0)]).await.is_err());
    assert!(
        db.compare_and_swap(k.clone(), None, Some("new".into()))
            .await
            .is_err()
    );
    assert!(db.get_key(&k).await.is_err());
    Ok(())
}

#[tokio::test]
async fn cas_and_plain_updates_share_one_writer() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let db = DB::open(options(&dir).db).await?;
    let key = Bytes::from("head");
    for i in 0..24 {
        let mut initial = WriteBatch::new();
        initial.put(key.clone(), "old".into());
        db.update(initial).await?;
        if i % 6 == 0 {
            db.flush().await?;
        }
        let mut plain = WriteBatch::new();
        plain.put(key.clone(), "unconditional".into());
        let (cas, update) = tokio::join!(
            db.compare_and_swap(key.clone(), Some("old".into()), Some("conditional".into())),
            db.update(plain)
        );
        update?;
        let _matched = cas?;
        // Either CAS wins first and gets overwritten, or it must fail.
        assert_eq!(db.get_key(&key).await?, Some("unconditional".into()));
    }
    Ok(())
}
