//! Real writer, owner, compactor and reopen, with a test-only v5 control.
use crate::{
    Compaction, Compression, DBOptions, IndexResidency, IoBackend, ShardOptions, ShardedDB, Table,
    WriteBatch,
};
use anyhow::Result;
use bytes::Bytes;
use lmdb::{Environment, Transaction, WriteFlags};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

fn bytes(seed: u64, len: usize) -> Bytes {
    let mut v = vec![0; len];
    for (j, p) in v.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&xxh3_64(&(seed + j as u64).to_le_bytes()).to_le_bytes());
    }
    v.into()
}

async fn open(opts: ShardOptions) -> Result<ShardedDB> {
    // SAFETY: this benchmark exclusively owns the temporary directory.
    unsafe { ShardedDB::open_mmap(opts).await }
}

#[tokio::test]
#[ignore = "release benchmark, several GiB of temporary files"]
async fn compare() -> Result<()> {
    let quick = std::env::var_os("GRAVEL_QUICK").is_some();
    println!(
        "fixture,rows,policy,engine,path,trial,queries,elapsed_ns,file_bytes,index_bytes,update_ns,flush_ns,compact_ns"
    );
    for mixed in [false, true] {
        let fixture = if mixed { "mixed" } else { "fixed" };
        let n: usize = if quick { 16384 } else { 3 << 20 };
        let queries = if quick { 256 } else { 32768 };
        let key = |i: usize| bytes(4 * i as u64, 32);
        let value = |i: usize| bytes((i as u64) << 20, if mixed { 56 + 8 * (i % 3) } else { 64 });
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("lmdb");
        std::fs::create_dir(&path)?;
        let env = Environment::new().set_map_size(2usize << 30).open(&path)?;
        let handle = env.open_db(None)?;
        let mut lm_write = 0;
        let mut stores = Vec::new();
        for (name, mode) in [
            ("auto", Compression::default()),
            ("rows", Compression::LegacyRows),
            ("zstd", Compression::Zstd),
        ] {
            let mut opts =
                ShardOptions::new(DBOptions::new(dir.path().join(name), 4, 1 << 30, 64), 1);
            opts.shards = 1;
            opts.io = IoBackend::Positional;
            opts.db.compaction = Compaction::Manual;
            opts.db.blocks.compression = mode;
            opts.db.wal_fsync_interval_ms = None;
            stores.push((name, opts.clone(), open(opts).await?, 0u128, 0u128));
        }
        for run in 0..8 {
            let end = (run + 1) * n / 8;
            for start in (run * n / 8..end).step_by(8192) {
                let entries: Vec<_> = (start..end.min(start + 8192))
                    .map(|i| (key(i), value(i)))
                    .collect();
                {
                    let t = Instant::now();
                    let mut txn = env.begin_rw_txn()?;
                    for (k, v) in &entries {
                        txn.put(handle, k, v, WriteFlags::empty())?;
                    }
                    txn.commit()?;
                    lm_write += t.elapsed().as_nanos();
                }
                for (_, _, db, ns, _) in &mut stores {
                    let mut b = WriteBatch::new();
                    for (k, v) in &entries {
                        b.put(k.clone(), v.clone());
                    }
                    let t = Instant::now();
                    db.update(b).await?;
                    *ns += t.elapsed().as_nanos();
                }
            }
            for (_, _, db, _, ns) in &mut stores {
                let t = Instant::now();
                db.flush().await?;
                *ns += t.elapsed().as_nanos();
            }
            stores.rotate_left(1);
        }
        let lm_file = std::fs::metadata(path.join("data.mdb"))?.len();
        let mut built = Vec::new();
        for (name, opts, db, update, flush) in stores {
            assert_eq!(db.run_stats(0).await?.len(), 8);
            let t = Instant::now();
            db.compact().await?;
            let compact = t.elapsed().as_nanos();
            db.close().await?;
            built.push((name, opts, update, flush, compact));
        }
        for (policy, residency) in [
            ("full", IndexResidency::Full),
            ("bottom", IndexResidency::Offsets { min_level: 0 }),
        ] {
            let mut dbs = Vec::new();
            for (name, opts, update, flush, compact) in &mut built {
                opts.db.index_residency = residency;
                let db = open(opts.clone()).await?;
                let stats = db.run_stats(0).await?;
                assert_eq!(stats.len(), 1);
                dbs.push((*name, db, stats[0], *update, *flush, *compact));
            }
            let mut paths = Vec::new();
            for (j, (_, db, _, _, _, _)) in dbs.iter().enumerate() {
                assert_eq!(db.get(&key(n - 1), 0).await?, Some(value(n - 1)));
                paths.push((j, "point"));
                paths.push((j, "window"));
            }
            paths.extend([(dbs.len(), "borrow"), (dbs.len(), "copy")]);
            for trial in 0..=if quick { 1 } else { 16 } {
                let ids: Vec<_> = (0..queries)
                    .map(|i| xxh3_64(&((trial * queries + i) as u64).to_le_bytes()) as usize % n)
                    .collect();
                let keys: Vec<_> = ids.iter().map(|&i| (key(i), 0u64)).collect();
                let want: Vec<_> = ids.iter().map(|&i| Some(value(i))).collect();
                for &(j, path) in &paths {
                    let (name, ns, file, index, update, flush, compact) =
                        if let Some((name, db, stats, u, f, c)) = dbs.get(j) {
                            let pts = keys.clone();
                            let (ns, got) = db
                                .shard(0)?
                                .read_on_owner(async move |r| {
                                    let t = Instant::now();
                                    let got = if path == "window" {
                                        r.get_many(&pts).await?
                                    } else {
                                        let mut out = Vec::with_capacity(pts.len());
                                        for (k, o) in &pts {
                                            out.push(r.get(k, *o).await?);
                                        }
                                        out
                                    };
                                    Ok((t.elapsed().as_nanos(), got))
                                })
                                .await?;
                            assert_eq!(got, want);
                            (*name, ns, stats.file_bytes, stats.index_bytes, *u, *f, *c)
                        } else {
                            let t = Instant::now();
                            let txn = env.begin_ro_txn()?;
                            let ns = if path == "borrow" {
                                let mut out = Vec::with_capacity(keys.len());
                                for (k, _) in &keys {
                                    out.push(txn.get(handle, k)?);
                                }
                                let elapsed = t.elapsed().as_nanos();
                                assert!(
                                    out.iter().zip(&want).all(|(a, b)| Some(*a) == b.as_deref())
                                );
                                elapsed
                            } else {
                                let mut out = Vec::with_capacity(keys.len());
                                for (k, _) in &keys {
                                    out.push(Some(Bytes::copy_from_slice(txn.get(handle, k)?)));
                                }
                                let elapsed = t.elapsed().as_nanos();
                                assert_eq!(out, want);
                                elapsed
                            };
                            ("lmdb", ns, lm_file, 0, lm_write, 0, 0)
                        };
                    if trial > 0 {
                        println!(
                            "{fixture},{n},{policy},{name},{path},{trial},{queries},{ns},{file},{index},{update},{flush},{compact}"
                        );
                    }
                }
                paths.rotate_left(1);
            }
            for (_, db, ..) in dbs {
                db.close().await?;
            }
        }
    }
    Ok(())
}
