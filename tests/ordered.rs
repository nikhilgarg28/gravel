use bytes::Bytes;
use gravel::{
    Compaction, Compression, DB, DBOptions, IndexResidency, ResidentIndex, ShardOptions, ShardedDB,
    Table, WriteBatch,
};
use tempfile::TempDir;

fn options(dir: &TempDir) -> DBOptions {
    let mut o = DBOptions::new(dir.path().into(), 4, 64 << 20, 4);
    o.blocks.compression = Compression::RawRows;
    o.index_residency = IndexResidency::Full;
    o
}

async fn mapped(o: DBOptions) -> DB {
    // SAFETY: the tests exclusively own the directory and never modify a live mapping.
    unsafe { DB::open_mmap(o).await.unwrap() }
}

#[tokio::test]
async fn fixed_and_variable_groups_support_all_residencies_and_normal_file_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    let db = mapped(opts.clone()).await;
    let mut b = WriteBatch::new();
    let mut expected = Vec::new();
    for i in 0..256u64 {
        let key = Bytes::copy_from_slice(&i.to_le_bytes());
        let mut rows = Vec::new();
        for o in 0..83u64 {
            let ord = if o == 82 { u64::MAX } else { o * 7 };
            let bytes = Bytes::from(vec![
                o as u8;
                if i % 2 == 0 { 64 } else { (o % 33) as usize }
            ]);
            b.set(key.clone(), ord, bytes.clone(), None);
            rows.push((ord, bytes));
        }
        expected.push((key, rows));
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.run_stats().await[0].point_bytes, 0);
    for (key, rows) in &expected {
        for (ord, v) in rows {
            assert_eq!(db.get(key, *ord).await.unwrap().as_ref(), Some(v));
        }
        for o in [1, 9, 15, 35_000, u64::MAX - 1] {
            assert!(db.get(key, o).await.unwrap().is_none());
        }
    }
    drop(db);
    for policy in [
        IndexResidency::Full,
        IndexResidency::Bottommost,
        IndexResidency::Offsets { min_level: 0 },
        IndexResidency::Paged { min_level: 0 },
    ] {
        opts.index_residency = policy;
        for mmap in [false, true] {
            let db = if mmap {
                mapped(opts.clone()).await
            } else {
                DB::open(opts.clone()).await.unwrap()
            };
            for (key, rows) in expected.iter().step_by(29) {
                assert_eq!(db.scan(key, 0, u64::MAX, None).await.unwrap(), *rows);
                assert_eq!(db.scan(key, 7, 301, Some(32)).await.unwrap(), rows[1..33]);
                for i in [0, 27, 28, 66, 82] {
                    assert_eq!(
                        db.get(key, rows[i].0).await.unwrap().as_ref(),
                        Some(&rows[i].1)
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn mixed_versions_and_residency_changes_survive_tiered_merge_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&dir);
    opts.compaction = Compaction::Tiered {
        fan_in: 2,
        max_input_bytes: 32 << 20,
    };
    opts.index_residency = IndexResidency::Bottommost;
    let key = Bytes::from("k");
    let mut old = opts.clone();
    old.blocks.compression = Compression::Raw;
    let db = DB::open(old).await.unwrap();
    let mut b = WriteBatch::new();
    for i in 0..512 {
        b.set(key.clone(), i, "base".into(), None);
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    drop(db);
    let db = mapped(opts.clone()).await;
    let mut b = WriteBatch::new();
    b.set(key.clone(), 511, "updated".into(), None);
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.run_stats().await[0].level, 1);
    let mut b = WriteBatch::new();
    for i in 0..511 {
        match i % 4 {
            0 => b.delete(key.clone(), i),
            1 => b.set(key.clone(), i, "gone".into(), Some(0)),
            2 => b.set(key.clone(), i, Bytes::new(), None),
            _ => {}
        }
    }
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    let stats = db.run_stats().await;
    assert_eq!(stats.len(), 2);
    assert_eq!(stats[0].index, ResidentIndex::Mapped);
    assert_eq!(stats[1].index, ResidentIndex::Full);
    let expected: Vec<_> = (0..512)
        .filter_map(|i| match i % 4 {
            2 => Some((i, Bytes::new())),
            3 => Some((i, Bytes::from(if i == 511 { "updated" } else { "base" }))),
            _ => None,
        })
        .collect();
    let pinned = db.get(&key, 511).await.unwrap().unwrap();
    for i in 0..512 {
        let want = expected.iter().find(|(o, _)| *o == i).map(|(_, v)| v);
        assert_eq!(db.get(&key, i).await.unwrap().as_ref(), want);
    }
    assert_eq!(db.scan(&key, 0, u64::MAX, None).await.unwrap(), expected);
    db.compact().await.unwrap();
    drop(db);
    opts.index_residency = IndexResidency::Full;
    let db = mapped(opts).await;
    assert_eq!(db.scan(&key, 0, u64::MAX, None).await.unwrap(), expected);
    assert_eq!(pinned, "updated");
}

#[tokio::test]
async fn sharded_point_and_scan_check_exact_ordinal_even_with_a_tag_collision() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = ShardOptions::new(options(&dir), 1);
    opts.shards = 1;
    let key = Bytes::from("same");
    let h = xxhash_rust::xxh3::xxh3_64(&key);
    let tag =
        |o: u64| xxhash_rust::xxh3::xxh3_64(&[h.to_le_bytes(), o.to_le_bytes()].concat()) as u8;
    let mut ties = (0..).filter(|&o| tag(o) == tag(0));
    let a = ties.next().unwrap();
    let b = ties.next().unwrap();
    let missing = ties.next().unwrap();
    // SAFETY: private temporary directory.
    let db = unsafe { ShardedDB::open_mmap(opts).await.unwrap() };
    let mut batch = WriteBatch::new();
    batch.set(key.clone(), a, "one".into(), None);
    batch.set(key.clone(), b, "two".into(), None);
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    let q = [b, a, missing, b].map(|o| (key.clone(), o));
    let want = vec![
        Some("two".into()),
        Some("one".into()),
        None,
        Some("two".into()),
    ];
    assert_eq!(db.get_many(&q).await.unwrap(), want);
    let local = db
        .shard(0)
        .unwrap()
        .read_on_owner(async move |reader| reader.get_many(&q).await)
        .await
        .unwrap();
    assert_eq!(local, want);
    assert_eq!(
        db.scan(&key, a, b, None).await.unwrap(),
        vec![(a, "one".into()), (b, "two".into())]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn selected_crc_and_full_scan_crc_detect_damage() {
    for variable in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options(&dir);
        opts.index_residency = IndexResidency::Bottommost;
        let key = Bytes::from("k");
        let db = mapped(opts.clone()).await;
        let mut batch = WriteBatch::new();
        batch.set(key.clone(), 0, "one".into(), None);
        batch.set(
            key.clone(),
            1,
            Bytes::from(if variable { "later" } else { "two" }),
            None,
        );
        db.update(batch).await.unwrap();
        db.flush().await.unwrap();
        let run = db.run_stats().await[0];
        drop(db);
        let file = dir.path().join(format!("{}.data.grvl", run.id));
        let mut data = std::fs::read(&file).unwrap();
        *data.last_mut().unwrap() ^= 1;
        std::fs::write(&file, &data).unwrap();
        let db = mapped(opts.clone()).await;
        assert_eq!(db.get(&key, 0).await.unwrap(), Some("one".into()));
        assert!(db.get(&key, 1).await.is_err());
        assert!(db.scan(&key, 0, 1, None).await.is_err());
        drop(db);
        if variable {
            data[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
            std::fs::write(&file, data).unwrap();
            let db = mapped(opts).await;
            assert!(db.get(&key, 0).await.is_err());
        }
    }
}

#[tokio::test]
async fn oversized_rows_fall_back_to_frame_length_and_row_directory() {
    let dir = tempfile::tempdir().unwrap();
    let opts = options(&dir);
    let k = Bytes::new();
    let v = Bytes::from(vec![0x3c; 8 << 20]);
    let db = mapped(opts.clone()).await;
    let mut batch = WriteBatch::new();
    batch.set(k.clone(), 0, v.clone(), None);
    batch.set(k.clone(), 1, Bytes::new(), None);
    db.update(batch).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.get(&k, 0).await.unwrap().as_ref(), Some(&v));
    assert_eq!(
        db.scan(&k, 0, u64::MAX, None).await.unwrap(),
        vec![(0, v.clone()), (1, Bytes::new())]
    );
    drop(db);
    assert_eq!(
        DB::open(opts).await.unwrap().get(&k, 0).await.unwrap(),
        Some(v)
    );
}

#[tokio::test]
async fn owner_windows_keep_order_across_versions_tombstones_and_memory() {
    for residency in [IndexResidency::Full, IndexResidency::Bottommost] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = ShardOptions::new(options(&dir), 1);
        opts.shards = 1;
        opts.db.index_residency = residency;
        // SAFETY: temporary directory owned exclusively by this test.
        let db = unsafe { ShardedDB::open_mmap(opts).await.unwrap() };
        let k = Bytes::from("versions");
        let mut points = Vec::new();
        let mut want = Vec::new();
        let mut old = WriteBatch::new();
        let mut new = WriteBatch::new();
        let mut active = WriteBatch::new();
        for i in 0..100u64 {
            let value = Bytes::from(vec![i as u8; (i % 43) as usize]);
            old.set(k.clone(), i, value.clone(), None);
            points.push((k.clone(), i));
            want.push(match i % 5 {
                0 => {
                    new.delete(k.clone(), i);
                    None
                }
                1 => {
                    new.set(k.clone(), i, "new".into(), None);
                    Some(Bytes::from("new"))
                }
                2 => {
                    active.delete(k.clone(), i);
                    None
                }
                3 => {
                    active.set(k.clone(), i, "active".into(), None);
                    Some(Bytes::from("active"))
                }
                _ => Some(value),
            });
        }
        for b in [old, new] {
            db.update(b).await.unwrap();
            db.flush().await.unwrap();
        }
        db.update(active).await.unwrap();
        points.reverse();
        want.reverse();
        points.extend([(k.clone(), u64::MAX), (k, 1), ("unknown".into(), 0)]);
        want.extend([None, Some(Bytes::from("new")), None]);
        let values = db
            .shard(0)
            .unwrap()
            .read_on_owner(async move |reader| {
                assert!(reader.get_many(&[]).await?.is_empty());
                reader.get_many(&points).await
            })
            .await
            .unwrap();
        db.close().await.unwrap();
        assert_eq!(values, want);
    }
}
