//! Same keys and shuffled probes across coexisting mmap layouts. Run
//! without bench-metrics for timing, then enable it for logical counts.
use anyhow::Result;
use bytes::Bytes;
use gravel::{
    Compaction, Compression, DBOptions, IndexResidency, IoBackend, ShardOptions, ShardedDB, Table,
    WriteBatch,
};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

#[path = "ordered/columns.rs"]
mod columns;

fn key(i: usize) -> Bytes {
    let mut k = [0; 32];
    for (j, p) in k.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&xxh3_64(&(4 * i as u64 + j as u64).to_le_bytes()).to_le_bytes());
    }
    Bytes::copy_from_slice(&k)
}
fn value(i: usize, size: usize, mixed: bool) -> Bytes {
    let len = if mixed { size - 8 + 8 * (i % 3) } else { size };
    let mut v = vec![0; len];
    for (j, p) in v.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&xxh3_64(&(((i as u64) << 20) + j as u64).to_le_bytes()).to_le_bytes());
    }
    v.into()
}

struct Store {
    db: ShardedDB,
    layout: &'static str,
    index: usize,
    disk: u64,
}
// Duplicate a closed fixture so different policies read byte-identical
// runs, with separate locks, manifests and files.
fn duplicate(src: &std::path::Path, dst: &std::path::Path) -> Result<()> {
    std::fs::create_dir(dst)?;
    for f in std::fs::read_dir(src)? {
        let f = f?;
        let path = dst.join(f.file_name());
        if f.file_type()?.is_dir() {
            duplicate(&f.path(), &path)?;
        } else {
            std::fs::copy(f.path(), path)?;
        }
    }
    Ok(())
}

async fn open(opts: ShardOptions) -> Result<ShardedDB> {
    // SAFETY: temporary directory owned by this benchmark alone.
    unsafe { ShardedDB::open_mmap(opts).await }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let flag = |name: &str| args.iter().any(|a| a == name);
    let quick = flag("--quick") || flag("--test");
    if flag("--columns") {
        return columns::compare(quick, flag("--lists"), flag("--mixed")).await;
    }
    if flag("--fan") {
        return columns::fan(quick).await;
    }
    let runs = if flag("--eight") { 8 } else { 1 };
    let size = if flag("--64") { 64 } else { 256 };
    let mixed = flag("--mixed");
    if flag("--scans") {
        return scans(quick, size).await;
    }
    let n = if quick {
        8192
    } else if runs == 8 {
        1 << 20
    } else if size == 64 {
        3 << 20
    } else {
        1280 << 10
    };
    let count = if quick { 512 } else { 32768 };
    let trials = if quick { 1 } else { 7 };
    let dir = tempfile::tempdir()?;
    let mut stores = Vec::new();
    for layout in ["buckets", "offsets", "full", "rows", "unlinked"] {
        let mut opts =
            ShardOptions::new(DBOptions::new(dir.path().join(layout), 4, 1 << 30, 64), 1);
        opts.shards = 1;
        opts.io = IoBackend::Positional;
        opts.db.compaction = Compaction::Manual;
        opts.db.blocks.compression = Compression::Raw;
        opts.db.index_residency = IndexResidency::Full;
        match layout {
            "buckets" => opts.db = opts.db.point_only(),
            "offsets" => opts.db.index_residency = IndexResidency::Offsets { min_level: 0 },
            "rows" | "unlinked" => {
                opts.db.blocks.compression = Compression::RawRows;
                opts.db.link_runs = layout != "unlinked";
            }
            _ => {}
        }
        if !opts.db.data_dir.exists() {
            let db = open(opts.clone()).await?;
            for run in 0..runs {
                let start = run * n / runs;
                let end = start + n / runs;
                for a in (start..end).step_by(8192) {
                    let mut batch = WriteBatch::new();
                    for i in a..end.min(a + 8192) {
                        batch.put(key(i), value(i, size, mixed));
                    }
                    db.update(batch).await?;
                }
                db.flush().await?;
            }
            db.close().await?;
            match layout {
                "offsets" => duplicate(&opts.db.data_dir, &dir.path().join("full"))?,
                "rows" => duplicate(&opts.db.data_dir, &dir.path().join("unlinked"))?,
                _ => {}
            }
        }
        let db = open(opts).await?;
        let stats = db.run_stats(0).await?;
        assert_eq!(stats.len(), runs);
        assert!(stats.iter().all(|r| r.point_bytes == 0));
        let index = stats.iter().map(|r| r.index_bytes).sum();
        let disk = stats.iter().map(|r| r.file_bytes).sum();
        eprintln!("loaded {layout} {n} keys, {index} resident bytes");
        stores.push(Store {
            db,
            layout,
            index,
            disk,
        });
    }
    println!(
        "value_bytes,mixed,runs,rows,layout,case,trial,index_bytes,file_bytes,queries,elapsed_ns,queries_s,run_probes,groups,data_groups"
    );
    let mut cases = vec!["hit", "absent", "ordinal"];
    if runs > 1 {
        cases.extend(["newest", "oldest"]);
    }
    for trial in 0..=trials {
        for &case in &cases {
            let ids: Vec<_> = (0..count)
                .map(|i| {
                    let r = xxh3_64(&((i + trial * count) as u64).to_le_bytes()) as usize;
                    match case {
                        "absent" => n + r % n,
                        "oldest" => r % (n / runs),
                        "newest" => n - n / runs + r % (n / runs),
                        _ => r % n,
                    }
                })
                .collect();
            let keys: Vec<_> = ids.iter().copied().map(key).collect();
            let ord = u64::from(case == "ordinal");
            let want: Vec<_> = ids
                .iter()
                .map(|&i| (i < n && ord == 0).then(|| value(i, size, mixed)))
                .collect();
            for s in &stores {
                if ord != 0 && s.layout == "buckets" {
                    continue;
                }
                let keys = keys.clone();
                let (elapsed, values, counters) =
                    s.db.shard(0)?
                        .read_on_owner(async move |r| {
                            let mut values = Vec::with_capacity(keys.len());
                            #[cfg(feature = "bench-metrics")]
                            gravel::metrics::take();
                            let t = Instant::now();
                            for k in &keys {
                                values.push(r.get(k, ord).await?);
                            }
                            let elapsed = t.elapsed().as_nanos();
                            #[cfg(feature = "bench-metrics")]
                            let counters = {
                                let m = gravel::metrics::take();
                                format!("{},{},{}", m.runs, m.groups, m.reads)
                            };
                            #[cfg(not(feature = "bench-metrics"))]
                            let counters = ",,";
                            Ok((elapsed, values, counters))
                        })
                        .await?;
                assert_eq!(values, want);
                if trial != 0 {
                    let rate = count as u128 * 1_000_000_000 / elapsed;
                    println!(
                        "{size},{mixed},{runs},{n},{},{case},{trial},{},{},{count},{elapsed},{rate},{counters}",
                        s.layout, s.index, s.disk
                    );
                }
            }
            stores.rotate_left(1);
        }
        cases.rotate_left(1);
        stores.rotate_left(1);
    }
    for s in stores {
        s.db.close().await?;
    }
    Ok(())
}
// Exercise nonzero ordinals and quantify the cost of validating whole
// groups during scans. Keep the logical data and caller identical.
async fn scans(quick: bool, size: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let keys = if quick { 32 } else { 8192 };
    let count = if quick { 64 } else { 4096 };
    const PER: usize = 128;
    let mut stores = Vec::new();
    for (name, compression) in [("full", Compression::Raw), ("rows", Compression::RawRows)] {
        let mut opts = ShardOptions::new(DBOptions::new(dir.path().join(name), 4, 1 << 30, 64), 1);
        opts.shards = 1;
        opts.io = IoBackend::Positional;
        opts.db.blocks.compression = compression;
        opts.db.index_residency = IndexResidency::Full;
        let db = open(opts).await?;
        for base in (0..keys).step_by(64) {
            let mut batch = WriteBatch::new();
            for i in base..keys.min(base + 64) {
                let k = key(i);
                for j in 0..PER {
                    batch.set(k.clone(), j as u64, value(i * PER + j, size, false), None);
                }
            }
            db.update(batch).await?;
        }
        db.flush().await?;
        let stats = db.run_stats(0).await?;
        assert_eq!(stats.len(), 1);
        stores.push((db, name, stats[0].index_bytes));
    }
    println!(
        "value_bytes,keys,ordinals,layout,trial,width,index_bytes,queries,elapsed_ns,queries_s"
    );
    for trial in 0..=if quick { 1 } else { 7 } {
        for width in [1usize, 16] {
            let ids: Vec<_> = (0..count)
                .map(|i| {
                    let h = xxh3_64(&((trial * count + i) as u64).to_le_bytes()) as usize;
                    (h % keys, (h / keys) % (PER - width + 1))
                })
                .collect();
            for (db, name, index) in &stores {
                let requests: Vec<_> = ids.iter().map(|&(i, j)| (key(i), j as u64)).collect();
                let (ns, values) = db
                    .shard(0)?
                    .read_on_owner(async move |r| {
                        let mut values = Vec::with_capacity(requests.len() * width);
                        let start = Instant::now();
                        for (key, ord) in &requests {
                            if width == 1 {
                                values.push((*ord, r.get(key, *ord).await?.unwrap()));
                            } else {
                                values.extend(
                                    r.scan(key, *ord, *ord + width as u64 - 1, None).await?,
                                );
                            }
                        }
                        Ok((start.elapsed().as_nanos(), values))
                    })
                    .await?;
                assert_eq!(values.len(), count * width);
                for ((i, j), rows) in ids.iter().copied().zip(values.chunks_exact(width)) {
                    for (d, (ord, v)) in rows.iter().enumerate() {
                        assert_eq!(*ord as usize, j + d);
                        assert_eq!(*v, value(i * PER + j + d, size, false));
                    }
                }
                if trial > 0 {
                    println!(
                        "{size},{keys},{PER},{name},{trial},{width},{index},{count},{ns},{}",
                        count as u128 * 1_000_000_000 / ns
                    );
                }
            }
        }
        stores.reverse();
    }
    for (db, _, _) in stores {
        db.close().await?;
    }
    Ok(())
}
