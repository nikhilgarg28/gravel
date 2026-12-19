//! Controlled experiment for one specialized write-once assumption.
//! Only for a fixed view of disjoint keys, plain puts and v7 mmap runs.
//! Probing disk first would be incorrect for a general database.
use super::*;
use crate::{Compaction, Value, utils};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

fn key(i: usize) -> Bytes {
    let mut k = vec![0u8; 32];
    for (j, p) in k.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&xxh3_64(&(4 * i as u64 + j as u64).to_le_bytes()).to_le_bytes());
    }
    k.into()
}

fn point<const DISK_FIRST: bool, const FILTER: bool>(
    db: &DB,
    k: &Bytes,
) -> GravelResult<Option<Bytes>> {
    let h = utils::hash(k);
    let view = db.0.view.try_read().unwrap();
    let memory = || {
        if FILTER {
            view.memory(k, h, 0)
        } else {
            let p = utils::partition_from_hash(h, view.active.num_partitions);
            view.active.inner().get(&(p, h, k.clone(), 0)).cloned()
        }
    };
    if !DISK_FIRST && let Some(v) = memory() {
        return Ok(v.into_data());
    }
    for run in view.runs.candidates(h) {
        if let Some(v) = run.filtered_point(k, h, 0).expect("v7 mmap")? {
            return Ok(v.into_data());
        }
    }
    Ok(if DISK_FIRST {
        memory().and_then(Value::into_data)
    } else {
        None
    })
}

#[tokio::test]
#[ignore = "release benchmark of immutable-only read order"]
async fn read_order() -> Result<()> {
    let quick = std::env::var_os("GRAVEL_QUICK").is_some();
    let n = if quick { 16384 } else { 3 << 20 };
    let active = if quick { 1024 } else { 65536 };
    let queries = if quick { 256 } else { 32768 };
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 30, 64);
    opts.compaction = Compaction::Manual;
    opts.wal_fsync_interval_ms = None;
    // SAFETY: the test exclusively owns all files in this directory.
    let db = unsafe { DB::open_mmap(opts).await? };
    for run in 0..=8 {
        let end = if run == 8 {
            n + active
        } else {
            (run + 1) * n / 8
        };
        for base in (run * n / 8..end).step_by(8192) {
            let mut batch = WriteBatch::new();
            for i in base..end.min(base + 8192) {
                let k = key(i);
                batch.put(k.clone(), Bytes::from(k.repeat(2)));
            }
            db.update(batch).await?;
        }
        if run != 8 {
            db.flush().await?;
        }
    }
    assert_eq!(db.run_stats().await.len(), 8);
    assert!(db.0.view.read().await.sealed.is_empty());
    println!("operation,order,trial,queries,elapsed_ns");
    let mut paths = ["btree", "filtered", "disk_first"];
    for trial in 0..=if quick { 1 } else { 15 } {
        for op in ["hit", "recent", "miss"] {
            let pts: Vec<_> = (0..queries)
                .map(|i| {
                    let x = xxh3_64(&((trial * queries + i) as u64).to_le_bytes()) as usize;
                    key(match op {
                        "recent" => n + x % active,
                        "miss" => n + active + x % n,
                        _ => x % n,
                    })
                })
                .collect();
            for path in paths {
                let t = Instant::now();
                let out = match path {
                    "btree" => pts
                        .iter()
                        .map(|k| point::<false, false>(&db, k))
                        .collect::<GravelResult<Vec<_>>>()?,
                    "filtered" => pts
                        .iter()
                        .map(|k| point::<false, true>(&db, k))
                        .collect::<GravelResult<Vec<_>>>()?,
                    _ => pts
                        .iter()
                        .map(|k| point::<true, true>(&db, k))
                        .collect::<GravelResult<Vec<_>>>()?,
                };
                let ns = t.elapsed().as_nanos();
                for (got, k) in out.iter().zip(&pts) {
                    if op == "miss" {
                        assert!(got.is_none());
                    } else {
                        assert_eq!(got.as_deref().unwrap(), k.repeat(2));
                    }
                }
                if trial != 0 {
                    println!("{op},{path},{trial},{queries},{ns}");
                }
            }
        }
        paths.rotate_left(1);
    }
    Ok(())
}
