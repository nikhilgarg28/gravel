//! Plain put workloads with and without an active memtable. Keep construction,
//! owner hand-off and result verification out of the read timer.
use super::*;
use gravel::Compaction;

async fn fill(db: &ShardedDB, start: usize, n: usize) -> Result<u128> {
    let mut ns = 0;
    for base in (start..start + n).step_by(8192) {
        let mut batch = WriteBatch::new();
        for i in base..(start + n).min(base + 8192) {
            batch.put(key(i), value(i, 64));
        }
        let t = Instant::now();
        db.update(batch).await?;
        ns += t.elapsed().as_nanos();
    }
    Ok(ns)
}

pub(super) async fn compare(quick: bool) -> Result<()> {
    let n = if quick { 16384 } else { 3 << 20 };
    let active = if quick { 1024 } else { 65536 };
    let queries = if quick { 256 } else { 32768 };
    let dir = tempfile::tempdir()?;
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().to_owned(), 4, 1 << 30, 64), 1);
    opts.shards = 1;
    opts.io = IoBackend::Positional;
    opts.db.compaction = Compaction::Manual;
    opts.db.wal_fsync_interval_ms = None;
    let db = open(opts).await?;
    println!("stage,operation,trial,count,elapsed_ns,index_bytes,file_bytes");
    for run in 0..8 {
        let ns = fill(&db, run * n / 8, n / 8).await?;
        let t = Instant::now();
        db.flush().await?;
        let flush = t.elapsed().as_nanos();
        println!("load,put,{run},{},{ns},0,0", n / 8);
        println!("load,flush,{run},{},{flush},0,0", n / 8);
    }
    for stage in ["eight", "active", "merged"] {
        if stage == "active" {
            fill(&db, n, active).await?;
        }
        if stage == "merged" {
            let t = Instant::now();
            db.compact().await?;
            println!("load,merge,0,{},{},0,0", n + active, t.elapsed().as_nanos());
        }
        let runs = db.run_stats(0).await?;
        assert_eq!(runs.len(), if stage == "merged" { 1 } else { 8 });
        let heap = runs.iter().map(|r| r.index_bytes).sum::<usize>();
        let files = runs.iter().map(|r| r.file_bytes).sum::<u64>();
        let mut paths = vec!["hit", "window", "miss"];
        if stage == "active" {
            paths.push("recent");
        }
        for trial in 0..=if quick { 1 } else { 12 } {
            for &path in &paths {
                let ids: Vec<_> = (0..queries)
                    .map(|i| {
                        let x = hash((trial * queries + i) as u64) as usize;
                        match path {
                            "miss" => n + active + x % n,
                            "recent" => n + x % active,
                            _ => x % n,
                        }
                    })
                    .collect();
                let pts: Vec<_> = ids.iter().map(|&i| (key(i), 0)).collect();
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
                assert_eq!(got.len(), queries);
                for (v, i) in got.into_iter().zip(ids) {
                    assert_eq!(v, (path != "miss").then(|| value(i, 64)));
                }
                if trial != 0 {
                    println!("{stage},{path},{trial},{queries},{ns},{heap},{files}");
                }
            }
            paths.rotate_left(1);
        }
    }
    assert_eq!(
        db.get(&key(n + active - 1), 0).await?,
        Some(value(n + active - 1, 64))
    );
    db.close().await
}
