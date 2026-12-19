//! Identical owned-result traces inside one owner and across its queue.
#[cfg(target_os = "linux")]
#[path = "small/fingerprints.rs"]
mod fingerprints;
#[path = "small/immutable.rs"]
mod immutable;
use anyhow::Result;
use bytes::Bytes;
use gravel::{Compression, DBOptions, IoBackend, ShardOptions, ShardedDB, Table, WriteBatch};
use lmdb::{Environment, Transaction, WriteFlags};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

fn hash(i: u64) -> u64 {
    xxh3_64(&i.to_le_bytes())
}
fn key(i: usize) -> Bytes {
    let mut k = [0; 32];
    for (j, p) in k.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&hash(4 * i as u64 + j as u64).to_le_bytes());
    }
    Bytes::copy_from_slice(&k)
}
fn value(i: usize, size: usize) -> Bytes {
    let mut v = vec![0; size];
    for (j, p) in v.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&hash(((i as u64) << 20) + j as u64).to_le_bytes());
    }
    v.into()
}

async fn open(opts: ShardOptions) -> Result<ShardedDB> {
    // SAFETY: a private temporary directory owned exclusively by Gravel.
    unsafe { ShardedDB::open_mmap(opts).await }
}

// Rotate the order of the three raw layouts. Exclude input construction
// and measure durable updates
// separately from flushing the preloaded memtable.
async fn write_trials(size: usize, quick: bool) -> Result<()> {
    let n = if quick { 4096 } else { 128 << 10 };
    let rows: Vec<_> = (0..n).map(|i| (key(i), value(i, size))).collect();
    println!("value_bytes,rows,trial,layout,updates_ns,flush_ns,run_bytes,index_bytes");
    let mut modes = ["raw", "indexed", "buckets"];
    for trial in 1..=if quick { 1 } else { 6 } {
        for layout in modes {
            let dir = tempfile::tempdir()?;
            let mut opts =
                ShardOptions::new(DBOptions::new(dir.path().into(), 4, 128 << 20, 64), 1);
            opts.shards = 1;
            opts.io = IoBackend::Positional;
            opts.db.wal_fsync_interval_ms = None;
            opts.db.blocks.compression = Compression::Raw;
            opts.db.blocks.point_index = layout == "indexed";
            if layout == "buckets" {
                opts.db = opts.db.point_only();
            }
            let db = open(opts).await?;
            let mut updates = 0;
            for part in rows.chunks(8192) {
                let mut b = WriteBatch::new();
                for (k, v) in part {
                    b.set(k.clone(), 0, v.clone(), None);
                }
                let start = Instant::now();
                db.update(b).await?;
                updates += start.elapsed().as_nanos();
            }
            assert!(db.run_stats(0).await?.is_empty());
            let start = Instant::now();
            db.flush().await?;
            let flush = start.elapsed().as_nanos();
            let runs = db.run_stats(0).await?;
            assert_eq!(runs.len(), 1);
            for (k, v) in rows.iter().step_by(4093) {
                assert_eq!(db.get(k, 0).await?.as_ref(), Some(v));
            }
            println!(
                "{size},{n},{trial},{layout},{updates},{flush},{},{}",
                runs[0].file_bytes, runs[0].index_bytes
            );
            db.close().await?;
        }
        modes.rotate_left(1);
    }
    Ok(())
}

// Reopen the very same files with and without the interleaved Bloom
// filters. Time only the local loop. Alternate order for each trace.
async fn filters(size: usize, quick: bool, indexed: bool, buckets: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let per_run = if quick { 1024 } else { 1 << 17 };
    let count = if quick { 128 } else { 1 << 15 };
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 128 << 20, 32), 1);
    opts.shards = 1;
    opts.io = IoBackend::Positional;
    opts.db.compaction = gravel::Compaction::Manual;
    opts.db.blocks.compression = Compression::Raw;
    opts.db.blocks.point_index = indexed;
    if buckets {
        opts.db = opts.db.point_only();
    }
    let db = open(opts.clone()).await?;
    for run in 0..8 {
        let mut b = WriteBatch::new();
        for i in run * per_run..(run + 1) * per_run {
            b.set(key(i), 0, value(i, size), None);
        }
        db.update(b).await?;
        db.flush().await?;
    }
    db.close().await?;
    println!("value_bytes,rows_per_run,indexed,trial,linked,case,keys,elapsed_ns,keys_s");
    let mut order = [false, true];
    for trial in 1..=if quick { 1 } else { 6 } {
        for linked in order {
            if linked && buckets {
                continue;
            }
            opts.db.link_runs = linked;
            let db = open(opts.clone()).await?;
            let stats = db.run_stats(0).await?;
            assert_eq!(stats.len(), 8);
            for case in ["newest", "oldest", "uniform", "miss"] {
                let ids: Vec<_> = (0..count)
                    .map(|i| {
                        let j = hash((trial * count + i) as u64) as usize;
                        match case {
                            "newest" => 7 * per_run + j % per_run,
                            "oldest" => j % per_run,
                            "miss" => 8 * per_run + j % per_run,
                            _ => j % (8 * per_run),
                        }
                    })
                    .collect();
                let keys: Vec<_> = ids.iter().map(|&i| key(i)).collect();
                let (elapsed, values) = db
                    .shard(0)?
                    .read_on_owner(async move |r| {
                        for k in keys.iter().take(2048) {
                            std::hint::black_box(r.get(k, 0).await?);
                        }
                        let mut values = Vec::with_capacity(keys.len());
                        let start = Instant::now();
                        for k in &keys {
                            values.push(r.get(k, 0).await?);
                        }
                        Ok((start.elapsed().as_nanos(), values))
                    })
                    .await?;
                assert_eq!(values.len(), count);
                for (i, v) in ids.into_iter().zip(values) {
                    assert_eq!(v, (case != "miss").then(|| value(i, size)));
                }
                let rate = count as u128 * 1_000_000_000 / elapsed;
                println!(
                    "{size},{per_run},{indexed},{trial},{linked},{case},{count},{elapsed},{rate}"
                );
            }
            db.close().await?;
        }
        order.reverse();
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let flag = |f: &str| args.iter().any(|a| a == f);
    let quick = flag("--quick") || flag("--test");
    if flag("--immutable") {
        return immutable::compare(quick).await;
    }
    #[cfg(target_os = "linux")]
    if flag("--fingerprints") {
        return fingerprints::compare(quick, flag("--mixed"), flag("--cold")).await;
    }
    let size = if flag("--64") { 64 } else { 256 };
    let buckets = flag("--buckets");
    anyhow::ensure!(!buckets || !(flag("--indexed") || flag("--tiny") || flag("--writes")));
    if flag("--filters") {
        return filters(size, quick, flag("--indexed"), buckets).await;
    }
    if flag("--writes") {
        return write_trials(size, quick).await;
    }
    let ordered = flag("--rows");
    let four = flag("--four");
    anyhow::ensure!(!four || ordered);
    anyhow::ensure!(!ordered || !(buckets || flag("--indexed") || flag("--tiny")));
    let mixed = flag("--mixed");
    let payload = |i: usize| value(i, if mixed { size - 8 + 8 * (i % 3) } else { size });
    let n = if quick {
        4096
    } else if size == 64 {
        3 << 20
    } else {
        1280 << 10
    };
    let queries = if quick { 1024 } else { 65536 };
    let trials = if quick { 1 } else { 7 };
    let dir = tempfile::tempdir()?;
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().join("gravel"), 4, 1 << 30, 64), 1);
    opts.io = IoBackend::Positional;
    opts.shards = 1;
    opts.db.blocks.compression = Compression::Raw;
    if buckets {
        opts.db = opts.db.point_only();
    }
    if ordered {
        opts.db.compaction = gravel::Compaction::Manual;
        opts.db.blocks.compression = Compression::RawRows;
        opts.db.index_residency = gravel::IndexResidency::Full;
    }
    if flag("--indexed") {
        opts.db.blocks = gravel::BlockOptions::indexed_raw();
    }
    opts.db.wal_fsync_interval_ms = None;
    if flag("--tiny") {
        opts.db.blocks.target_bytes = 1;
    }
    let lm_path = dir.path().join("lmdb");
    std::fs::create_dir(&lm_path)?;
    let env = Environment::new()
        .set_map_size(2usize << 30)
        .open(&lm_path)?;
    let handle = env.open_db(None)?;
    let db = open(opts.clone()).await?;
    let mut writes = 0;
    let mut flush = 0;
    let run_count = if four { 4 } else { 1 };
    let per_run = n / run_count;
    for start in (0..n).step_by(8192.min(per_run)) {
        let mut b = WriteBatch::new();
        {
            let mut txn = env.begin_rw_txn()?;
            for i in start..n.min(start + 8192.min(per_run)) {
                let k = key(i);
                let v = payload(i);
                txn.put(handle, &k, &v, WriteFlags::empty())?;
                b.set(k, 0, v, None);
            }
            txn.commit()?;
        }
        let t = Instant::now();
        db.update(b).await?;
        writes += t.elapsed().as_nanos();
        if (start + 8192.min(per_run)) % per_run == 0 {
            let t = Instant::now();
            db.flush().await?;
            flush += t.elapsed().as_nanos();
        }
    }
    let runs = db.run_stats(0).await?;
    assert_eq!(runs.len(), run_count);
    let file: u64 = runs.iter().map(|r| r.file_bytes).sum();
    let point_bytes: usize = runs.iter().map(|r| r.point_bytes).sum();
    let index_bytes: usize = runs.iter().map(|r| r.index_bytes).sum();
    if buckets {
        assert_eq!(runs[0].index, gravel::ResidentIndex::Buckets);
        assert_eq!(index_bytes, runs[0].group_bytes);
        assert_eq!(point_bytes, 0);
    }
    db.close().await?;
    let t = Instant::now();
    let db = open(opts).await?;
    let reopen = t.elapsed().as_nanos();
    let client = db.shard(0)?;
    println!(
        "value_bytes,rows,run_bytes,updates_ns,flush_ns,reopen_ns,trial,path,width,keys,elapsed_ns,keys_s,point_bytes,owner_loop_ns,index_bytes"
    );
    let mut paths = vec![
        ("owner_inner", queries),
        ("lmdb_inner", queries),
        ("owner", 64),
        ("lmdb", 64),
        ("gather", 64),
        ("owner", 512),
        ("lmdb", 512),
    ];
    if flag("--local") {
        paths.truncate(2);
    }
    if ordered {
        paths.push(("lmdb_borrowed", queries));
        paths.push(("owner_window", queries));
    }
    if flag("--profile") {
        paths.truncate(1);
    }
    for trial in 0..=trials {
        let ids: Vec<_> = (0..queries)
            .map(|i| hash((i + trial * queries) as u64) as usize % n)
            .collect();
        let keys: Vec<_> = ids.iter().map(|&i| key(i)).collect();
        let expected: Vec<_> = ids.iter().map(|&i| xxh3_64(&payload(i))).collect();
        for &(path, width) in &paths {
            let mut elapsed = 0;
            let mut inner = 0;
            for (batch, want) in keys.chunks_exact(width).zip(expected.chunks_exact(width)) {
                let start = Instant::now();
                if path == "lmdb_borrowed" {
                    // The result slices cannot outlive this transaction.
                    let txn = env.begin_ro_txn()?;
                    let rows: Vec<_> = batch
                        .iter()
                        .map(|k| txn.get(handle, k))
                        .collect::<Result<_, _>>()?;
                    elapsed += start.elapsed().as_nanos();
                    assert_eq!(rows.len(), want.len());
                    for (v, w) in rows.iter().zip(want) {
                        assert_eq!(xxh3_64(v), *w);
                    }
                    continue;
                }
                let values: Vec<Option<Bytes>> = match path {
                    "owner_inner" | "owner" => {
                        let points = batch.to_vec();
                        let (ns, rows) = client
                            .read_on_owner(async move |reader| {
                                let t = Instant::now();
                                let mut rows = Vec::with_capacity(points.len());
                                for k in &points {
                                    rows.push(reader.get(k, 0).await?);
                                }
                                Ok((t.elapsed().as_nanos(), rows))
                            })
                            .await?;
                        inner += ns;
                        elapsed += if path == "owner_inner" {
                            ns
                        } else {
                            start.elapsed().as_nanos()
                        };
                        rows
                    }
                    "owner_window" => {
                        let points: Vec<_> = batch.iter().map(|k| (k.clone(), 0)).collect();
                        let (ns, rows) = client
                            .read_on_owner(async move |reader| {
                                let t = Instant::now();
                                let rows = reader.get_many(&points).await?;
                                Ok((t.elapsed().as_nanos(), rows))
                            })
                            .await?;
                        elapsed += ns;
                        inner += ns;
                        rows
                    }
                    "gather" => {
                        let points: Vec<_> = batch.iter().map(|k| (k.clone(), 0)).collect();
                        let t = Instant::now();
                        let rows = db.get_many(&points).await?;
                        elapsed += t.elapsed().as_nanos();
                        rows
                    }
                    _ => {
                        let txn = env.begin_ro_txn()?;
                        let mut rows = Vec::with_capacity(width);
                        for k in batch {
                            rows.push(Some(Bytes::copy_from_slice(txn.get(handle, k)?)));
                        }
                        drop(txn);
                        elapsed += start.elapsed().as_nanos();
                        rows
                    }
                };
                assert_eq!(values.len(), want.len());
                for (v, w) in values.iter().zip(want) {
                    assert_eq!(xxh3_64(v.as_ref().unwrap()), *w);
                }
            }
            if trial > 0 {
                let rate = queries as u128 * 1_000_000_000 / elapsed;
                println!(
                    "{size},{n},{file},{writes},{flush},{reopen},{trial},{path},{width},{queries},{elapsed},{rate},{point_bytes},{inner},{index_bytes}"
                );
            }
        }
        paths.rotate_left(1);
    }
    db.close().await?;
    Ok(())
}
