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

async fn assert_bottom(db: &DB, position: usize) {
    use gravel::ResidentIndex::{Full, Offsets};
    let stats = db.run_stats().await;
    assert!(stats.len() > position);
    for (i, run) in stats.iter().enumerate() {
        assert_eq!(
            run.index,
            if position == i { Offsets } else { Full },
            "{stats:?}"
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
            assert_bottom(&db, 0).await;
        }
        append(&db, n).await;
        check(&db, n).await;
        assert_bottom(&db, 0).await;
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
    assert_bottom(&db, 0).await;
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
    let unfinished = dir
        .path()
        .join("tmp")
        .join(format!("{}.data.grvl", uuid::Uuid::new_v4()));
    let unrelated = dir.path().join("tmp/other.data.grvl");
    std::fs::write(&unfinished, b"partial").unwrap();
    std::fs::write(&unrelated, b"keep").unwrap();
    let db = DB::open(opts).await.unwrap();
    assert!(!unfinished.exists());
    assert!(unrelated.exists());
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
    opts.index_residency = IndexResidency::Full;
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

// Exercise mixed ordinal writes over multiple generations. Use a repeatable
// integer generator so any failure can be replayed without a random seed.
#[tokio::test]
async fn mixed_history_matches_reference_across_policy_changes() {
    use gravel::IndexResidency;
    use std::collections::BTreeMap;
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 3);
    let mut state = 0x1460_93f0_4128_a4a1u64;
    let mut expected = vec![BTreeMap::<u64, Bytes>::new(); 8];
    for pass in 0..4 {
        opts.index_residency = match pass {
            0 => IndexResidency::Full,
            1 => IndexResidency::Paged { min_level: 1 },
            2 => IndexResidency::Offsets { min_level: 0 },
            _ => IndexResidency::Paged { min_level: 0 },
        };
        opts.link_runs = pass % 2 == 0;
        let db = DB::open(opts.clone()).await.unwrap();
        for _ in 0..9 {
            let mut batch = WriteBatch::new();
            for _ in 0..85 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let k = (state >> 36) as usize % 8;
                let key = Bytes::from(k.to_string());
                let ordinal = (state >> 16) % 43;
                let value = Bytes::copy_from_slice(&state.to_le_bytes());
                match state >> 62 {
                    0 => {
                        batch.delete(key, ordinal);
                        expected[k].remove(&ordinal);
                    }
                    1 => {
                        batch.set(key, ordinal, value, Some(0));
                        expected[k].remove(&ordinal);
                    }
                    _ => {
                        batch.set(key, ordinal, value.clone(), None);
                        expected[k].insert(ordinal, value);
                    }
                }
            }
            db.update(batch).await.unwrap();
            db.flush().await.unwrap();
            for (k, rows) in expected.iter().enumerate() {
                let key = Bytes::from(k.to_string());
                let ordinal = (state >> 32) % 43;
                assert_eq!(
                    db.get(&key, ordinal).await.unwrap(),
                    rows.get(&ordinal).cloned()
                );
                let want: Vec<_> = rows
                    .range(2..=40)
                    .take(13)
                    .map(|(o, v)| (*o, v.clone()))
                    .collect();
                assert_eq!(db.scan(&key, 2, 40, Some(13)).await.unwrap(), want);
            }
        }
    }
    let db = DB::open(opts).await.unwrap();
    db.compact().await.unwrap();
    for (k, rows) in expected.into_iter().enumerate() {
        assert_eq!(
            db.scan(&k.to_string().into(), 0, u64::MAX, None)
                .await
                .unwrap(),
            rows.into_iter().collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn exit_after_partial_merge_replays_newer_wal() {
    const CHILD: &str = "GRAVEL_TIER_CRASH";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut opts = DBOptions::new(path.into(), 4, 1 << 20, 2);
        opts.wal_fsync_interval_ms = None;
        opts.compaction = Compaction::Tiered {
            fan_in: 2,
            max_input_bytes: 1 << 20,
        };
        let db = DB::open(opts).await.unwrap();
        for i in 0..6 {
            append(&db, i).await;
        }
        let mut latest = WriteBatch::new();
        latest.set("latest".into(), 0, "unflushed".into(), None);
        db.update(latest).await.unwrap();
        std::process::exit(0);
    }
    let dir = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "exit_after_partial_merge_replays_newer_wal"])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert!(status.success());
    let mut opts = config(&dir, 2);
    opts.num_partitions = 2;
    let db = DB::open(opts).await.unwrap();
    assert_eq!(
        db.get(&"latest".into(), 0).await.unwrap(),
        Some("unflushed".into())
    );
    assert_eq!(db.get(&"deleted".into(), 1).await.unwrap(), None);
    assert_eq!(db.scan(&"list".into(), 0, 10, None).await.unwrap().len(), 6);
}

#[tokio::test]
async fn planner_uses_an_eligible_suffix_when_first_window_is_too_large() {
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 3);
    // Exercise the exact v2 row-byte budget, including the skipped prefix.
    opts.blocks.compression = gravel::Compression::Zstd;
    opts.compaction = Compaction::Tiered {
        fan_in: 3,
        max_input_bytes: 1000,
    };
    let db = DB::open(opts.clone()).await.unwrap();
    for n in 0..4 {
        let mut b = WriteBatch::new();
        // Each row has a one-byte key and 19 bytes of framing.
        b.set(
            "a".into(),
            n,
            Bytes::from(vec![1; if n == 0 { 680 } else { 180 }]),
            None,
        );
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
    }
    let stats = db.run_stats().await;
    assert_eq!(
        stats
            .iter()
            .map(|s| (s.level, s.row_bytes))
            .collect::<Vec<_>>(),
        vec![(0, Some(700)), (1, Some(600))]
    );
    // A skipped older level-zero run must regain its fingerprints.
    assert_bottom(&db, 1).await;
    assert_eq!(db.scan(&"a".into(), 0, 3, None).await.unwrap().len(), 4);
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_bottom(&db, 1).await;
    assert_eq!(db.get(&"a".into(), 0).await.unwrap().unwrap().len(), 680);
    assert_eq!(db.get(&"a".into(), 3).await.unwrap().unwrap().len(), 180);
}

#[tokio::test]
async fn old_filters_merge_with_new_counts_and_detect_corruption_beyond_first_chunk() {
    use gravel::ResidentIndex;
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    opts.num_partitions = 1;
    opts.max_memtable_size = 4 << 20;
    opts.compaction = Compaction::Manual;
    opts.blocks.compression = gravel::Compression::Zstd;
    let db = DB::open(opts.clone()).await.unwrap();
    // Enough groups to cross both the 4 KiB page and 64 KiB checksum boundaries.
    let mut batch = WriteBatch::new();
    for key in 0..32_000u64 {
        batch.set(Bytes::from(key.to_string()), 0, "original".into(), None);
    }
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    drop(db);

    let path = dir.path().join("1.index.grvl");
    let mut bytes = std::fs::read(&path).unwrap();
    let footer = bytes.len() - 76;
    assert!(footer > 65536);
    // Strip the optional distinct hash count as on earlier v2 runs.
    bytes[footer + 28..footer + 40].fill(0);
    let crc_at = bytes.len() - 4;
    let crc = crc32fast::hash(&bytes[..crc_at]);
    bytes[crc_at..].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&path, &bytes).unwrap();
    let db = DB::open(opts.clone()).await.unwrap();
    let mut changes = WriteBatch::new();
    changes.set("1".into(), 0, "replacement".into(), None);
    changes.delete("2".into(), 0);
    db.update(changes).await.unwrap();
    db.compact().await.unwrap();
    let runs = db.run_stats().await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].index, ResidentIndex::Offsets);
    drop(db);

    let db = DB::open(opts.clone()).await.unwrap();
    for (key, expected) in [
        ("1", Some("replacement")),
        ("2", None),
        ("31999", Some("original")),
    ] {
        assert_eq!(
            db.get(&key.into(), 0).await.unwrap(),
            expected.map(Bytes::from)
        );
    }
    drop(db);
    let path = dir.path().join(format!("{}.index.grvl", runs[0].id));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[65536 + 10] ^= 1;
    std::fs::write(path, bytes).unwrap();
    let error = DB::open(opts).await.err().unwrap();
    assert!(
        format!("{error:#}").contains("index checksum mismatch"),
        "{error:#}"
    );
}

#[tokio::test]
async fn fifo_and_reopen_move_offsets_without_rewriting_surviving_runs() {
    use gravel::{CacheLimits, IndexResidency, ResidentIndex};
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    opts.cache_limits = Some(CacheLimits {
        max_runs: 3,
        max_bytes: u64::MAX,
    });
    let db = DB::open(opts.clone()).await.unwrap();
    for run in 0..6u64 {
        let mut batch = WriteBatch::new();
        for i in 0..300u64 {
            batch.set(
                i.to_string().into(),
                run,
                Bytes::from(format!("{run}-{i}")),
                None,
            );
        }
        db.update(batch).await.unwrap();
        db.flush().await.unwrap();
        assert_bottom(&db, 0).await;
        for i in 0..300u64 {
            let oldest = run.saturating_sub(2);
            assert_eq!(
                db.get(&i.to_string().into(), oldest).await.unwrap(),
                Some(format!("{oldest}-{i}").into())
            );
        }
    }
    drop(db);
    opts.cache_limits.as_mut().unwrap().max_runs = 2;
    let db = DB::open(opts.clone()).await.unwrap();
    assert_bottom(&db, 0).await;
    let ids = files(&dir);
    assert_eq!(ids.len(), 2);
    drop(db);
    opts.index_residency = IndexResidency::Offsets { min_level: 0 };
    let db = DB::open(opts.clone()).await.unwrap();
    assert!(
        db.run_stats()
            .await
            .iter()
            .all(|s| s.index == ResidentIndex::Offsets)
    );
    drop(db);
    opts.index_residency = IndexResidency::default();
    let db = DB::open(opts).await.unwrap();
    assert_bottom(&db, 0).await;
    assert_eq!(files(&dir), ids);
    assert_eq!(db.get(&"77".into(), 3).await.unwrap(), None);
    assert_eq!(db.get(&"77".into(), 4).await.unwrap(), Some("4-77".into()));
}

#[tokio::test]
async fn failed_fingerprint_restore_preserves_the_pre_merge_snapshot() {
    let dir = TempDir::new().unwrap();
    let mut opts = config(&dir, 2);
    opts.compaction = Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 128,
    };
    let db = DB::open(opts.clone()).await.unwrap();
    // The first run is too large to merge. A later promotion will need to
    // restore its fingerprints before publishing the new run list.
    let mut large = WriteBatch::new();
    large.set("a".into(), 0, Bytes::from(vec![1; 200]), None);
    db.update(large).await.unwrap();
    db.flush().await.unwrap();
    let path = dir.path().join("1.index.grvl");
    let bytes = std::fs::read(&path).unwrap();
    for ordinal in 1..=2 {
        let mut b = WriteBatch::new();
        b.set("a".into(), ordinal, "v".into(), None);
        db.update(b).await.unwrap();
        if ordinal == 1 {
            db.flush().await.unwrap();
            std::fs::write(&path, b"short").unwrap();
        } else {
            assert!(db.flush().await.is_err());
        }
    }
    assert_eq!(db.run_stats().await.len(), 3);
    assert_bottom(&db, 0).await;
    drop(db);
    std::fs::write(path, bytes).unwrap();
    let db = DB::open(opts).await.unwrap();
    assert_bottom(&db, 1).await;
    assert_eq!(db.scan(&"a".into(), 0, 2, None).await.unwrap().len(), 3);
}
