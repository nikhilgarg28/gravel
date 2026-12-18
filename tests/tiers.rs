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
