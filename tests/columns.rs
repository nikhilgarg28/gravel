use bytes::Bytes;
use gravel::{
    Compaction, Compression, DB, DBOptions, IndexResidency, ShardOptions, ShardedDB, Table,
    WriteBatch,
};
use tempfile::TempDir;

fn config(dir: &TempDir, mode: Compression) -> DBOptions {
    let mut o = DBOptions::new(dir.path().into(), 4, 32 << 20, 3);
    o.blocks.compression = mode;
    o.index_residency = IndexResidency::Full;
    o.compaction = Compaction::Manual;
    o
}

async fn mapped(opts: DBOptions) -> DB {
    // SAFETY: only this test owns the temporary directory.
    unsafe { DB::open_mmap(opts).await.unwrap() }
}

#[tokio::test]
async fn full_and_partial_groups_round_trip_with_all_residencies() {
    for mode in [Compression::Columns, Compression::Hybrid] {
        let dir = TempDir::new().unwrap();
        let mut opts = config(&dir, mode);
        opts.blocks.target_bytes = 1536;
        let db = mapped(opts.clone()).await;
        let mut b = WriteBatch::new();
        let mut expected = Vec::new();
        for id in 0..13u8 {
            let k = Bytes::from(vec![id; id as usize]);
            let mut rows = Vec::new();
            for j in 0..89u64 {
                let ordinal = if j == 88 {
                    u64::MAX
                } else {
                    u64::MAX - 300 + j * 3
                };
                let value = match j % 4 {
                    0 => Bytes::new(),
                    1 => Bytes::from(vec![2; 50]),
                    _ => Bytes::from(vec![j as u8; j as usize]),
                };
                b.set(k.clone(), ordinal, value.clone(), None);
                rows.push((ordinal, value));
            }
            expected.push((k, rows));
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
        drop(db);
        for policy in [
            IndexResidency::Full,
            IndexResidency::Bottommost,
            IndexResidency::Paged { min_level: 0 },
        ] {
            opts.index_residency = policy;
            for mmap in [true, false] {
                let db = if mmap {
                    mapped(opts.clone()).await
                } else {
                    DB::open(opts.clone()).await.unwrap()
                };
                for (key, rows) in &expected {
                    assert_eq!(db.scan(key, 0, u64::MAX, None).await.unwrap(), *rows);
                    for (o, v) in rows.iter().step_by(if mmap { 1 } else { 11 }) {
                        assert_eq!(db.get(key, *o).await.unwrap().as_ref(), Some(v));
                    }
                    assert!(db.get(key, u64::MAX - 1).await.unwrap().is_none());
                }
            }
        }
    }
}

#[tokio::test]
async fn mixed_runs_promote_and_rewrite_without_resurrecting_deletions() {
    for mode in [Compression::Columns, Compression::Hybrid] {
        let dir = TempDir::new().unwrap();
        let mut opts = config(&dir, mode);
        let k = Bytes::from("list");
        for codec in [
            Compression::RawRows,
            Compression::Columns,
            Compression::Hybrid,
        ] {
            opts.blocks.compression = codec;
            let db = mapped(opts.clone()).await;
            let mut b = WriteBatch::new();
            for i in 0..128 {
                if codec == Compression::RawRows {
                    b.set(k.clone(), i, "old".into(), None);
                } else if codec == Compression::Columns && i % 4 == 0 {
                    b.delete(k.clone(), i);
                } else if codec == Compression::Hybrid && i % 4 == 1 {
                    b.set(k.clone(), i, "expired".into(), Some(0));
                }
            }
            db.update(b).await.unwrap();
            db.flush().await.unwrap();
        }
        opts.blocks.compression = mode;
        opts.index_residency = IndexResidency::Bottommost;
        opts.compaction = Compaction::Tiered {
            fan_in: 4,
            max_input_bytes: 16 << 20,
        };
        let db = mapped(opts.clone()).await;
        let pinned = db.get(&k, 3).await.unwrap().unwrap();
        let mut b = WriteBatch::new();
        for i in (2..128).step_by(4) {
            b.set(k.clone(), i, "new".into(), Some(3600));
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
        let stats = db.run_stats().await;
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].level, 1);
        let expected: Vec<_> = (0..128)
            .filter(|i| i % 4 >= 2)
            .map(|i| (i, Bytes::from(if i % 4 == 2 { "new" } else { "old" })))
            .collect();
        assert_eq!(db.scan(&k, 0, 127, None).await.unwrap(), expected);
        drop(db);
        opts.blocks.compression = Compression::RawRows;
        let db = DB::open(opts.clone()).await.unwrap();
        db.compact().await.unwrap();
        drop(db);
        let db = mapped(opts).await;
        assert_eq!(db.scan(&k, 0, 127, None).await.unwrap(), expected);
        assert_eq!(pinned, "old");
    }
}

#[tokio::test]
async fn mapped_columns_reject_corrupt_metadata_and_selected_payload() {
    for mode in [Compression::Columns, Compression::Hybrid] {
        let dir = TempDir::new().unwrap();
        let opts = config(&dir, mode);
        let db = mapped(opts.clone()).await;
        let k = Bytes::from("key");
        let mut b = WriteBatch::new();
        b.set(k.clone(), 0, "a".into(), None);
        b.set(k.clone(), 1, "b".into(), None);
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
        let run = db.run_stats().await[0];
        drop(db);
        let path = dir.path().join(format!("{}.data.grvl", run.id));
        let clean = std::fs::read(&path).unwrap();
        for i in [0, 8, 14, clean.len() - 1] {
            let mut damaged = clean.clone();
            damaged[i] ^= 1;
            std::fs::write(&path, damaged).unwrap();
            let db = mapped(opts.clone()).await;
            assert!(db.get(&k, 1).await.is_err());
            assert!(db.scan(&k, 0, 1, None).await.is_err());
        }
    }
}

#[tokio::test]
async fn owner_batch_preserves_exact_ordinals_with_repeated_tags_and_values() {
    for mode in [Compression::Columns, Compression::Hybrid] {
        let dir = TempDir::new().unwrap();
        let mut opts = ShardOptions::new(config(&dir, mode), 1);
        opts.shards = 1;
        // SAFETY: private temporary directory.
        let db = unsafe { ShardedDB::open_mmap(opts).await.unwrap() };
        let k = Bytes::from("k");
        let h = xxhash_rust::xxh3::xxh3_64(&k);
        let tag =
            |o: u64| xxhash_rust::xxh3::xxh3_64(&[h.to_le_bytes(), o.to_le_bytes()].concat()) as u8;
        let mut b = WriteBatch::new();
        let mut points = Vec::new();
        let mut want = Vec::new();
        for (i, o) in (0..).filter(|&o| tag(o) == tag(0)).take(66).enumerate() {
            points.push((k.clone(), o));
            if i % 9 == 0 {
                want.push(None);
                continue;
            }
            let v = Bytes::from(vec![(i % 3) as u8; 64]);
            b.set(k.clone(), o, v.clone(), None);
            want.push(Some(v));
        }
        db.update(b).await.unwrap();
        db.flush().await.unwrap();
        assert_eq!(db.get_many(&points).await.unwrap(), want);
        let got = db
            .shard(0)
            .unwrap()
            .read_on_owner(async move |r| r.get_many(&points).await)
            .await
            .unwrap();
        db.close().await.unwrap();
        assert_eq!(got, want);
    }
}

#[tokio::test]
async fn oversized_frame_and_empty_fields_are_addressable() {
    let dir = TempDir::new().unwrap();
    let opts = config(&dir, Compression::Columns);
    let db = mapped(opts).await;
    let k = Bytes::new();
    let v = Bytes::from(vec![0xab; 1 << 24]);
    let mut b = WriteBatch::new();
    b.set(k.clone(), 0, v.clone(), None);
    b.set(k.clone(), 1, Bytes::new(), None);
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.get(&k, 0).await.unwrap(), Some(v));
    assert_eq!(db.get(&k, 1).await.unwrap(), Some(Bytes::new()));
    assert_eq!(
        db.scan(&k, 1, 1, None).await.unwrap(),
        vec![(1, Bytes::new())]
    );
}
