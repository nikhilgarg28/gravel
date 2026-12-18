use bytes::Bytes;
use gravel::{Compaction, DB, DBOptions, Table, WriteBatch};
use tempfile::TempDir;

fn config(dir: &TempDir, fan_in: usize) -> DBOptions {
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 20, 3);
    opts.compaction = Compaction::Tiered {
        fan_in,
        max_input_bytes: 1 << 20,
    };
    opts.wal_fsync_interval_ms = None;
    opts
}

fn files(dir: &TempDir) -> Vec<u64> {
    let mut ids: Vec<u64> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|f| {
            f.unwrap()
                .file_name()
                .to_str()?
                .strip_suffix(".index.grvl")?
                .parse()
                .ok()
        })
        .collect();
    ids.sort_unstable();
    ids
}

async fn append(db: &DB, n: u64) {
    let mut b = WriteBatch::new();
    b.set("list".into(), n, Bytes::from(n.to_string()), None);
    b.set("latest".into(), 0, Bytes::from(n.to_string()), None);
    if n == 0 {
        b.set("deleted".into(), 1, "old".into(), None);
        b.set("expired".into(), 1, "old".into(), None);
    }
    if n == 3 {
        b.delete("deleted".into(), 1);
        b.set("expired".into(), 1, "short".into(), Some(0));
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
}

async fn check(db: &DB, n: u64) {
    assert_eq!(
        db.get(&"latest".into(), 0).await.unwrap(),
        Some(n.to_string().into())
    );
    let expected: Vec<_> = (0..=n).map(|i| (i, Bytes::from(i.to_string()))).collect();
    assert_eq!(
        db.scan(&"list".into(), 0, u64::MAX, None).await.unwrap(),
        expected
    );
    for key in ["deleted", "expired"] {
        assert_eq!(
            db.get(&key.into(), 1).await.unwrap(),
            (n < 3).then(|| "old".into())
        );
    }
}

#[tokio::test]
async fn cascade_survives_reopen_and_preserves_partial_merge_markers() {
    let dir = TempDir::new().unwrap();
    let opts = config(&dir, 3);
    for n in 0..28 {
        let db = DB::open(opts.clone()).await.unwrap();
        if n != 0 {
            check(&db, n - 1).await;
        }
        append(&db, n).await;
        check(&db, n).await;
        // One run per base-three digit unit after each cascade.
        let k = n + 1;
        assert_eq!(
            files(&dir).len() as u64,
            k % 3 + k / 3 % 3 + k / 9 % 3 + k / 27
        );
    }
    let db = DB::open(opts).await.unwrap();
    db.compact().await.unwrap();
    assert_eq!(files(&dir).len(), 1);
    check(&db, 27).await;
}

#[tokio::test]
async fn retroactive_tiering_preserves_newer_files_and_cleans_orphans() {
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 3);
    opts.compaction = Compaction::Manual;
    let db = DB::open(opts).await.unwrap();
    for n in 0..7 {
        append(&db, n).await;
    }
    drop(db);
    assert_eq!(files(&dir).len(), 7);
    let opts = config(&dir, 3);
    let db = DB::open(opts.clone()).await.unwrap();
    assert_eq!(files(&dir), vec![7, 9, 10]);
    check(&db, 6).await;
    drop(db);
    // Simulate interrupted cleanup and a renamed but unpublished output.
    for n in [4, 11] {
        for ext in ["data", "index"] {
            std::fs::write(dir.path().join(format!("{n}.{ext}.grvl")), b"orphan").unwrap();
        }
    }
    let db = DB::open(opts).await.unwrap();
    assert_eq!(files(&dir), vec![7, 9, 10]);
    check(&db, 6).await;
    append(&db, 7).await;
    append(&db, 8).await;
    assert_eq!(files(&dir).len(), 1);
    check(&db, 8).await;
}

#[tokio::test]
async fn failed_tier_build_leaves_the_original_manifest_recoverable() {
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    opts.compaction = Compaction::Manual;
    let db = DB::open(opts.clone()).await.unwrap();
    append(&db, 0).await;
    append(&db, 1).await;
    drop(db);
    let blocked = dir.path().join("4.index.grvl");
    // Simulate failure to build into tmp.
    let tmp = dir.path().join("tmp");
    std::fs::remove_dir(&tmp).unwrap();
    std::fs::write(&tmp, b"unavailable").unwrap();
    assert!(DB::open(config(&dir, 2)).await.is_err());
    assert!(!blocked.exists());
    assert_eq!(files(&dir), vec![1, 2]);
    std::fs::remove_file(tmp).unwrap();
    let db = DB::open(config(&dir, 2)).await.unwrap();
    assert_eq!(files(&dir), vec![4]);
    check(&db, 1).await;
}

#[tokio::test]
async fn invalid_or_oversized_jobs_do_not_merge() {
    let dir = TempDir::new().unwrap();
    for n in [0, 1, 65] {
        assert!(DB::open(config(&dir, n)).await.is_err());
    }
    let mut opts = config(&dir, 2);
    opts.compaction = Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 1,
    };
    let db = DB::open(opts).await.unwrap();
    for n in 0..4 {
        append(&db, n).await;
    }
    assert_eq!(files(&dir).len(), 4);
    check(&db, 3).await;
}

#[tokio::test]
async fn cold_indexes_span_pages_partitions_and_reopen() {
    use gravel::{IndexResidency, ResidentIndex};
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    let db = DB::open(opts.clone()).await.unwrap();
    let key = Bytes::from("large");
    let mut b = WriteBatch::new();
    for i in 0..4001u64 {
        b.set(
            key.clone(),
            i * 2,
            Bytes::from(i.to_le_bytes().to_vec()),
            None,
        );
    }
    b.set(key.clone(), u64::MAX, "last".into(), None);
    for i in 0..300 {
        b.set(
            format!("other{i}").into(),
            0,
            Bytes::from(i.to_string()),
            None,
        );
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    let full = db.run_stats().await[0].group_bytes;
    drop(db);
    for (policy, actual) in [
        (
            IndexResidency::Offsets { min_level: 0 },
            ResidentIndex::Offsets,
        ),
        (IndexResidency::Paged { min_level: 0 }, ResidentIndex::Paged),
        (IndexResidency::Full, ResidentIndex::Full),
    ] {
        opts.index_residency = policy;
        let db = DB::open(opts.clone()).await.unwrap();
        let stats = db.run_stats().await;
        assert_eq!(stats[0].index, actual);
        if actual != ResidentIndex::Full {
            assert!(stats[0].group_bytes < full / 4);
        }
        for i in [0u64, 27, 28, 1791, 1792, 3584, 4000] {
            assert_eq!(
                db.get(&key, i * 2).await.unwrap().unwrap().as_ref(),
                i.to_le_bytes()
            );
            assert_eq!(db.get(&key, i * 2 + 1).await.unwrap(), None);
        }
        assert_eq!(db.get(&key, u64::MAX).await.unwrap(), Some("last".into()));
        for i in 0..300 {
            assert_eq!(
                db.get(&format!("other{i}").into(), 0).await.unwrap(),
                Some(i.to_string().into())
            );
        }
        let scan = db.scan(&key, 1, 8001, None).await.unwrap();
        assert_eq!(scan.len(), 4000);
        assert!(
            scan.iter()
                .enumerate()
                .all(|(i, (o, v))| *o == 2 * (i + 1) as u64
                    && v.as_ref() == ((i + 1) as u64).to_le_bytes())
        );
        assert_eq!(db.scan(&key, 1, 8001, Some(50)).await.unwrap(), scan[..50]);
    }
}

#[tokio::test]
async fn cold_tiers_promote_and_keep_recent_run_resident() {
    use gravel::{IndexResidency, ResidentIndex};
    for (policy, actual) in [
        (
            IndexResidency::Offsets { min_level: 1 },
            ResidentIndex::Offsets,
        ),
        (IndexResidency::Paged { min_level: 1 }, ResidentIndex::Paged),
    ] {
        let dir = TempDir::new().unwrap();
        let mut opts = config(&dir, 2);
        opts.index_residency = policy;
        let db = DB::open(opts.clone()).await.unwrap();
        for n in 0..9 {
            append(&db, n).await;
            check(&db, n).await;
        }
        drop(db);
        let db = DB::open(opts).await.unwrap();
        let stats = db.run_stats().await;
        assert_eq!(
            stats.iter().map(|s| (s.level, s.index)).collect::<Vec<_>>(),
            vec![(3, actual), (0, ResidentIndex::Full)]
        );
        db.compact().await.unwrap();
        check(&db, 8).await;
        assert_eq!(db.run_stats().await[0].index, actual);
    }
}

#[tokio::test]
async fn paged_checksum_failure_is_an_error_even_after_open() {
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    opts.index_residency = gravel::IndexResidency::Paged { min_level: 0 };
    opts.num_partitions = 1;
    let db = DB::open(opts).await.unwrap();
    append(&db, 0).await;
    let path = dir.path().join("1.index.grvl");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[9] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let err = db.get(&"list".into(), 0).await.unwrap_err();
    assert!(err.to_string().contains("index page checksum"), "{err}");
}

#[tokio::test]
async fn threshold_rotation_alone_promotes_and_reopens() {
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    opts.max_memtable_size = 1;
    let db = DB::open(opts.clone()).await.unwrap();
    for i in 0..2 {
        let mut b = WriteBatch::new();
        b.set("auto".into(), i, "value".into(), None);
        db.update(b).await.unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if db.run_stats().await.iter().any(|s| s.level == 1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    db.flush().await.unwrap();
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_eq!(db.run_stats().await.len(), 1);
    assert_eq!(db.scan(&"auto".into(), 0, 1, None).await.unwrap().len(), 2);
}
