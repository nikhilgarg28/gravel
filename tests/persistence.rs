use bytes::Bytes;
use gravel::{DB, DBOptions, Table, WriteBatch};
use tempfile::TempDir;

fn options(dir: &TempDir) -> DBOptions {
    let mut options = DBOptions::new(dir.path().to_owned(), 4, 1 << 20, 4);
    options.wal_fsync_interval_ms = None;
    options
}

fn batch(key: &'static str, value: &'static str) -> WriteBatch {
    let mut batch = WriteBatch::new();
    batch.set(key.into(), 1, value.into(), None);
    batch
}

#[tokio::test]
async fn active_wal_survives_reopen_and_more_writes() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    for (previous, current) in [
        (None, "first"),
        (Some("first"), "second"),
        (Some("second"), "third"),
    ] {
        let db = DB::open(opts.clone()).await.unwrap();
        assert_eq!(
            db.get(&Bytes::from("key"), 1).await.unwrap(),
            previous.map(Bytes::from)
        );
        db.update(batch("key", current)).await.unwrap();
    }
}

#[tokio::test]
async fn threshold_flush_reopens_the_real_disk_table() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.max_memtable_size = 1;
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("key", "value")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while dir.path().join("1.wal").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("flush never retired the sealed WAL");
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_eq!(
        db.get(&"key".into(), 1).await.unwrap(),
        Some("value".into())
    );
}

#[tokio::test]
async fn incomplete_final_batch_is_discarded_and_replaced() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let path = dir.path().join("1.wal");
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("key", "first")).await.unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    let mut next = batch("key", "second");
    next.set("other".into(), 1, "extra".into(), None);
    db.update(next).await.unwrap();
    drop(db);
    let full = std::fs::read(&path).unwrap();
    for end in [
        len as usize + 1,
        len as usize + 16,
        full.len() - 5,
        full.len() - 1,
    ] {
        std::fs::write(&path, &full[..end]).unwrap();
        let db = DB::open(opts.clone()).await.unwrap();
        assert_eq!(
            db.get(&"key".into(), 1).await.unwrap(),
            Some("first".into())
        );
        assert_eq!(db.get(&"other".into(), 1).await.unwrap(), None);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        db.update(batch("key", "third")).await.unwrap();
    }
    let db = DB::open(opts).await.unwrap();
    assert_eq!(
        db.get(&"key".into(), 1).await.unwrap(),
        Some("third".into())
    );
}

#[tokio::test]
async fn complete_corrupt_batch_fails_without_truncating() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    let mut writes = batch("a", "saved");
    writes.set("b".into(), 2, "also saved".into(), None);
    db.update(writes).await.unwrap();
    db.update(batch("c", "next")).await.unwrap();
    drop(db);
    let path = dir.path().join("1.wal");
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.windows(5).position(|w| w == b"saved").unwrap();
    bytes[at] ^= 1;
    std::fs::write(&path, &bytes).unwrap();
    let err = DB::open(opts).await.err().unwrap();
    assert!(err.to_string().contains("checksum"), "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}

#[tokio::test]
async fn newest_values_and_deletions_shadow_older_runs() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.wal_fsync_interval_ms = Some(50);
    let db = DB::open(opts.clone()).await.unwrap();
    let key = Bytes::from("k");
    let mut first = WriteBatch::new();
    for i in 0..100 {
        first.set(key.clone(), i, "older".into(), None);
    }
    db.update(first).await.unwrap();
    db.flush().await.unwrap();
    let mut next = WriteBatch::new();
    next.delete(key.clone(), 0);
    next.set(key.clone(), 1, "expired".into(), Some(0));
    next.set(key.clone(), 2, "duplicate".into(), None);
    next.set(key.clone(), 2, Bytes::new(), None);
    next.set(key.clone(), u64::MAX, "max".into(), None);
    db.update(next).await.unwrap();
    db.flush().await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_eq!(db.get(&key, 0).await.unwrap(), None);
    assert_eq!(db.get(&key, 1).await.unwrap(), None);
    assert_eq!(db.get(&key, u64::MAX).await.unwrap(), Some("max".into()));
    assert_eq!(
        db.scan(&key, 0, 100, Some(2)).await.unwrap(),
        vec![(2, Bytes::new()), (3, "older".into())]
    );
    assert!(db.scan(&key, 0, 4, Some(0)).await.unwrap().is_empty());
    assert!(db.scan(&key, 9, 3, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn directory_lock_and_partition_count_are_enforced() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    assert!(DB::open(opts.clone()).await.is_err());
    drop(db);
    let mut changed = opts.clone();
    changed.num_partitions *= 2;
    assert!(DB::open(changed).await.is_err());
    DB::open(opts).await.unwrap();
}

#[tokio::test]
async fn recovery_retries_a_failed_build_before_retiring_its_log() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("k", "kept")).await.unwrap();
    // A file in place of the staging directory forces a real I/O failure
    // after the rotation manifest has been published.
    let tmp = dir.path().join("tmp");
    std::fs::write(&tmp, b"obstruction").unwrap();
    assert!(db.flush().await.is_err());
    assert!(dir.path().join("1.wal").exists());
    assert!(db.update(batch("k", "rejected")).await.is_err());
    drop(db);
    std::fs::remove_file(tmp).unwrap();
    let db = DB::open(opts.clone()).await.unwrap();
    assert!(!dir.path().join("1.wal").exists());
    assert_eq!(db.get(&"k".into(), 1).await.unwrap(), Some("kept".into()));
    db.update(batch("k", "next")).await.unwrap();
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_eq!(db.get(&"k".into(), 1).await.unwrap(), Some("next".into()));
}

#[tokio::test]
async fn referenced_files_are_never_silently_skipped() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("k", "committed")).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    for name in ["1.index.grvl", "1.data.grvl", "2.wal", "manifest"] {
        let path = dir.path().join(name);
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        assert!(
            DB::open(opts.clone()).await.is_err(),
            "accepted truncated {name}"
        );
        std::fs::remove_file(&path).unwrap();
        assert!(
            DB::open(opts.clone()).await.is_err(),
            "accepted missing {name}"
        );
        std::fs::write(&path, &bytes).unwrap();
    }
    let path = dir.path().join("1.data.grvl");
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes).unwrap();
    let db = DB::open(opts).await.unwrap();
    assert!(db.get(&"k".into(), 1).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_reads_and_multiple_rotations() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.max_memtable_size = 1;
    opts.max_memtables = 16;
    let db = std::sync::Arc::new(DB::open(opts.clone()).await.unwrap());
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..8u64 {
        let db = db.clone();
        tasks.spawn(async move {
            let mut writes = WriteBatch::new();
            for j in 0..100 {
                writes.set("k".into(), i * 100 + j, format!("{i}:{j}").into(), None);
            }
            db.update(writes).await.unwrap();
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    db.flush().await.unwrap();
    drop(db);
    let db = std::sync::Arc::new(DB::open(opts).await.unwrap());
    for i in 0..8u64 {
        let db = db.clone();
        tasks.spawn(async move {
            for j in (0..100).step_by(13) {
                assert_eq!(
                    db.get(&"k".into(), i * 100 + j).await.unwrap(),
                    Some(format!("{i}:{j}").into())
                );
            }
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    assert_eq!(
        db.scan(&"k".into(), 0, u64::MAX, None).await.unwrap().len(),
        800
    );
}

#[tokio::test]
async fn process_exit_without_drop() {
    const CHILD: &str = "GRAVEL_RECOVERY_CHILD";
    if let Some(dir) = std::env::var_os(CHILD) {
        let mut opts = DBOptions::new(dir.into(), 4, 1 << 20, 4);
        opts.wal_fsync_interval_ms = None;
        let db = DB::open(opts).await.unwrap();
        db.update(batch("disk", "first")).await.unwrap();
        db.flush().await.unwrap();
        db.update(batch("wal", "second")).await.unwrap();
        std::process::exit(0);
    }
    let dir = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "process_exit_without_drop"])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert!(status.success());
    let db = DB::open(options(&dir)).await.unwrap();
    for (key, value) in [("disk", "first"), ("wal", "second")] {
        assert_eq!(db.get(&key.into(), 1).await.unwrap(), Some(value.into()));
    }
}

#[tokio::test]
async fn short_sealed_log_is_preserved_for_diagnosis() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("k", "record")).await.unwrap();
    std::fs::write(dir.path().join("tmp"), b"block table build").unwrap();
    assert!(db.flush().await.is_err());
    drop(db);
    std::fs::remove_file(dir.path().join("tmp")).unwrap();
    let wal = dir.path().join("1.wal");
    let bytes = std::fs::read(&wal).unwrap();
    let short = &bytes[..bytes.len() - 1];
    std::fs::write(&wal, short).unwrap();
    assert!(DB::open(opts.clone()).await.is_err());
    assert_eq!(std::fs::read(&wal).unwrap(), short);
    std::fs::write(&wal, bytes).unwrap();
    let db = DB::open(opts).await.unwrap();
    assert_eq!(db.get(&"k".into(), 1).await.unwrap(), Some("record".into()));
}

#[tokio::test]
async fn invalid_record_rejects_entire_batch_without_poisoning_writer() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    let mut writes = batch("key", "bad");
    writes.delete(vec![0u8; 65536].into(), 2);
    assert!(db.update(writes).await.is_err());
    assert!(db.get(&"key".into(), 1).await.unwrap().is_none());
    db.update(batch("other", "ok")).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert!(db.get(&"key".into(), 1).await.unwrap().is_none());
    assert_eq!(db.get(&"other".into(), 1).await.unwrap(), Some("ok".into()));
}

#[tokio::test]
async fn linked_and_unlinked_reads_match_across_band_boundaries() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.compaction = gravel::Compaction::Manual;
    let db = DB::open(opts.clone()).await.unwrap();
    let key = Bytes::from("list");
    for i in 0..19 {
        let mut b = WriteBatch::new();
        b.set(key.clone(), i, Bytes::from(vec![i as u8]), None);
        if i > 0 && i % 3 == 0 {
            b.delete(key.clone(), i - 1);
        }
        for j in 0..if i == 12 { 173 } else { 38 } {
            b.set(format!("item-{i}-{j}").into(), u64::MAX, "row".into(), None);
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
        for j in 0..=i {
            assert!(
                db.get(&format!("item-{j}-17").into(), u64::MAX)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }
    drop(db);
    for linked in [true, false] {
        opts.link_runs = linked;
        let db = DB::open(opts.clone()).await.unwrap();
        let expected: Vec<_> = (0..19)
            .filter(|i| i % 3 != 2)
            .map(|i| (i, Bytes::from(vec![i as u8])))
            .collect();
        assert_eq!(db.scan(&key, 0, u64::MAX, None).await.unwrap(), expected);
        for i in 0..19 {
            assert_eq!(
                db.get(&key, i).await.unwrap(),
                (i % 3 != 2).then(|| Bytes::from(vec![i as u8]))
            );
        }
    }
}

#[tokio::test]
async fn legacy_v2_without_a_filter_is_always_considered() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.blocks.compression = gravel::Compression::Zstd;
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("old", "value")).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let path = dir.path().join("1.index.grvl");
    let mut index = std::fs::read(&path).unwrap();
    let footer = index.len() - 12 - 64;
    let pos = u32::from_le_bytes(index[footer + 3..footer + 7].try_into().unwrap());
    let len = u32::from_le_bytes(index[footer + 11..footer + 15].try_into().unwrap());
    index[footer + 3..footer + 7].copy_from_slice(&(pos - len).to_le_bytes());
    index[footer + 7..footer + 15].fill(0);
    index.drain((pos - len) as usize..pos as usize);
    index.truncate(index.len() - 4);
    index.extend_from_slice(&crc32fast::hash(&index).to_le_bytes());
    std::fs::write(path, index).unwrap();
    let db = DB::open(opts).await.unwrap();
    assert_eq!(
        db.get(&"old".into(), 1).await.unwrap(),
        Some("value".into())
    );
}

#[tokio::test]
async fn cache_only_evicts_a_prefix_and_recovers_interrupted_cleanup() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(&dir);
    opts.cache_limits = Some(gravel::CacheLimits {
        max_runs: 5,
        max_bytes: u64::MAX,
    });
    let db = DB::open(opts.clone()).await.unwrap();
    for i in 0..13 {
        let mut b = WriteBatch::new();
        b.set("list".into(), i, "value".into(), None);
        if i == 2 {
            b.set("deleted".into(), 0, "stale".into(), None);
        }
        if i == 4 {
            b.delete("deleted".into(), 0);
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
        if i >= 4 {
            assert!(db.get(&"deleted".into(), 0).await.unwrap().is_none());
        }
        let rows = db.scan(&"list".into(), 0, 100, None).await.unwrap();
        assert_eq!(
            rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            (i.saturating_sub(4)..=i).collect::<Vec<_>>()
        );
    }
    drop(db);
    let stale = dir.path().join("2.data.grvl");
    std::fs::write(&stale, b"orphan").unwrap();
    let db = DB::open(opts.clone()).await.unwrap();
    assert!(!stale.exists());
    assert_eq!(
        db.scan(&"list".into(), 0, 100, None).await.unwrap().len(),
        5
    );
    drop(db);
    opts.cache_limits.as_mut().unwrap().max_bytes = 1;
    let db = DB::open(opts.clone()).await.unwrap();
    assert!(
        db.scan(&"list".into(), 0, 100, None)
            .await
            .unwrap()
            .is_empty()
    );
    db.update(batch("too", "big")).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    opts.cache_limits = None;
    let db = DB::open(opts).await.unwrap();
    assert!(db.get(&"too".into(), 1).await.unwrap().is_none());
    assert!(!dir.path().join("14.index.grvl").exists());
}

#[tokio::test]
async fn ttl_saturates_instead_of_wrapping_to_an_expired_value() {
    let dir = TempDir::new().unwrap();
    let db = DB::open(options(&dir)).await.unwrap();
    let mut b = WriteBatch::new();
    b.set("ttl".into(), 0, "live".into(), Some(u32::MAX));
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.get(&"ttl".into(), 0).await.unwrap(), Some("live".into()));
}

#[tokio::test]
async fn compact_rewrites_all_partitions_and_preserves_latest_state() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    db.compact().await.unwrap();
    for n in 0..5 {
        let mut b = WriteBatch::new();
        for j in 0..200 {
            b.set(format!("key{j}").into(), 0, format!("v{n}").into(), None);
            b.set("list".into(), j, format!("{n}-{j}").into(), None);
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
    }
    let mut last = WriteBatch::new();
    last.delete("list".into(), 0);
    last.set("list".into(), 1, "expired".into(), Some(0));
    last.set("list".into(), u64::MAX, "end".into(), None);
    last.delete("key3".into(), 0);
    db.update(last).await.unwrap();
    let expected = db.scan(&"list".into(), 0, u64::MAX, None).await.unwrap();
    assert_eq!(expected.len(), 199);
    db.compact().await.unwrap();
    assert_eq!(
        db.scan(&"list".into(), 0, u64::MAX, None).await.unwrap(),
        expected
    );
    db.compact().await.unwrap(); // seal an empty active WAL
    drop(db);
    assert_eq!(
        std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|f| f
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".grvl"))
            .count(),
        2
    );
    let db = DB::open(opts).await.unwrap();
    for j in 0..200 {
        let value = db.get(&format!("key{j}").into(), 0).await.unwrap();
        assert_eq!(value, (j != 3).then(|| Bytes::from("v4")));
    }
    assert_eq!(
        db.scan(&"list".into(), 0, u64::MAX, None).await.unwrap(),
        expected
    );
}

#[tokio::test]
async fn failed_compaction_replays_the_seal_without_losing_the_inputs() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = DB::open(opts.clone()).await.unwrap();
    db.update(batch("keep", "older")).await.unwrap();
    db.flush().await.unwrap();
    db.update(batch("active", "newer")).await.unwrap();
    let tmp = dir.path().join("tmp");
    std::fs::remove_dir(&tmp).unwrap();
    std::fs::write(&tmp, b"interrupt build").unwrap();
    assert!(db.compact().await.is_err());
    assert!(dir.path().join("1.index.grvl").exists());
    assert!(dir.path().join("2.wal").exists());
    drop(db);
    std::fs::remove_file(tmp).unwrap();
    let db = DB::open(opts).await.unwrap();
    assert_eq!(
        db.get(&"keep".into(), 1).await.unwrap(),
        Some("older".into())
    );
    assert_eq!(
        db.get(&"active".into(), 1).await.unwrap(),
        Some("newer".into())
    );
    let mut b = WriteBatch::new();
    for key in ["keep", "active"] {
        b.delete(key.into(), 1);
    }
    db.update(b).await.unwrap();
    db.compact().await.unwrap();
    assert!(db.get(&"keep".into(), 1).await.unwrap().is_none());
    assert!(
        db.scan(&"active".into(), 0, 10, None)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshots_and_new_writes_survive_rewrite() {
    let dir = TempDir::new().unwrap();
    let opts = options(&dir);
    let db = std::sync::Arc::new(DB::open(opts.clone()).await.unwrap());
    for n in 0..3 {
        let mut b = WriteBatch::new();
        for i in 0..150 {
            b.set("key".into(), i, format!("{n}").into(), None);
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
    }
    let worker = db.clone();
    let compaction = tokio::spawn(async move { worker.compact().await.unwrap() });
    for _ in 0..4 {
        let rows = db.scan(&"key".into(), 0, 149, None).await.unwrap();
        assert_eq!(rows.len(), 150);
        assert!(rows.iter().all(|(_, v)| v == "2"));
        db.update(batch("later", "visible")).await.unwrap();
    }
    compaction.await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let db = DB::open(opts).await.unwrap();
    assert_eq!(
        db.get(&"later".into(), 1).await.unwrap(),
        Some("visible".into())
    );
    assert_eq!(
        db.scan(&"key".into(), 0, 149, None).await.unwrap().len(),
        150
    );
}

#[tokio::test]
async fn large_memtable_shadows_disk_before_and_after_wal_replay() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let opts = options(&dir);
    let key = |i: u64| Bytes::copy_from_slice(&i.to_le_bytes());
    let db = DB::open(opts.clone()).await?;
    let mut base = WriteBatch::new();
    for i in 0..2048 {
        base.put(key(i), "base".into());
    }
    db.update(base).await?;
    db.flush().await?;
    for start in (0..2048).step_by(128) {
        let mut changes = WriteBatch::new();
        for i in start..start + 128 {
            match i % 4 {
                0 => changes.remove(key(i)),
                1 => changes.set(key(i), 0, "expired".into(), Some(0)),
                2 => changes.put(key(i), "new".into()),
                _ => (),
            }
        }
        db.update(changes).await?;
    }
    let mut current = db;
    for reopen in [false, true] {
        if reopen {
            drop(current);
            current = DB::open(opts.clone()).await?;
        }
        for i in 0..2048 {
            let want = match i % 4 {
                2 => Some(Bytes::from("new")),
                3 => Some(Bytes::from("base")),
                _ => None,
            };
            assert_eq!(current.get_key(&key(i)).await?, want);
            let rows = current.scan(&key(i), 0, 0, None).await?;
            assert_eq!(rows, want.into_iter().map(|v| (0, v)).collect::<Vec<_>>());
        }
    }
    Ok(())
}

#[tokio::test]
async fn ordinal_history_survives_wal_flush_and_merge() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let opts = options(&dir);
    let key = Bytes::from("list");
    let mut db = DB::open(opts.clone()).await?;
    let mut b = WriteBatch::new();
    for o in 0..600 {
        b.set(key.clone(), o, "base".into(), None);
    }
    db.update(b).await?;
    db.flush().await?;
    let mut changes = WriteBatch::new();
    for o in (0..600).rev() {
        match o % 4 {
            0 => changes.delete(key.clone(), o),
            1 => changes.set(key.clone(), o, "gone".into(), Some(0)),
            2 => changes.set(key.clone(), o, "new".into(), None),
            _ => {}
        }
    }
    changes.set(key.clone(), u64::MAX, "last".into(), None);
    changes.set(key.clone(), 0, "restored".into(), None);
    db.update(changes).await?;
    let mut expected = vec![(0, Bytes::from("restored"))];
    for o in 1..600 {
        if o % 4 >= 2 {
            expected.push((o, Bytes::from(if o % 4 == 2 { "new" } else { "base" })));
        }
    }
    expected.push((u64::MAX, Bytes::from("last")));
    for stage in 0..5 {
        match stage {
            1 | 4 => {
                drop(db);
                db = DB::open(opts.clone()).await?;
            }
            2 => db.flush().await?,
            3 => db.compact().await?,
            _ => {}
        }
        assert_eq!(db.scan(&key, 0, u64::MAX, None).await?, expected);
        assert_eq!(db.scan(&key, 2, 100, Some(11)).await?, expected[1..12]);
        assert_eq!(db.get(&key, 4).await?, None);
        assert_eq!(db.get(&key, u64::MAX).await?, Some("last".into()));
    }
    Ok(())
}
