//! Warm page cache. Timings exclude fixture creation and Tokio startup.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DBOptions, IoBackend, ShardOptions, ShardedDB};
use std::time::Instant;

fn key(i: u64) -> Bytes {
    let mut k = [0; 32];
    k[..8].copy_from_slice(&i.to_le_bytes());
    Bytes::copy_from_slice(&k)
}
const VALUE: Bytes = Bytes::from_static(&[42; 64]);

async fn open(options: ShardOptions) -> Result<ShardedDB> {
    // SAFETY: the benchmark owns its private tempdir and never rewrites runs.
    unsafe { ShardedDB::open_mmap(options).await }
}

async fn hot(db: &ShardedDB, count: u64, quick: bool) -> Result<()> {
    let mut state = 123u64;
    let points: Vec<_> = (0..if quick { 512 } else { 65536 })
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (key((state >> 16) % count), 0)
        })
        .collect();
    for trial in 0..if quick { 1 } else { 9 } {
        let start = Instant::now();
        for (k, _) in &points[..points.len() / 8] {
            assert_eq!(db.get_key(k).await?.unwrap(), VALUE);
        }
        let point = start.elapsed().as_nanos() * 8 / points.len() as u128;
        let start = Instant::now();
        for chunk in points.chunks(256) {
            let got = db.get_many(chunk).await?;
            assert_eq!(got.len(), chunk.len());
            assert!(got.iter().all(|v| v.as_ref() == Some(&VALUE)));
        }
        println!(
            "hot,{trial},{point},{}",
            start.elapsed().as_nanos() / points.len() as u128
        );
    }
    Ok(())
}

fn options(dir: std::path::PathBuf, count: u64) -> ShardOptions {
    let mut config = DBOptions::new(dir, 4, 16 << 20, 4);
    config.wal_fsync_interval_ms = None;
    let mut opts = ShardOptions::new(config, 2);
    opts.io = IoBackend::Positional;
    if count == 4096 {
        opts.shards = 8;
    }
    opts
}

async fn seed(count: u64, dir: std::path::PathBuf) -> Result<()> {
    std::fs::create_dir(&dir)?;
    let opts = options(dir, count);
    let db = ShardedDB::open(opts.clone()).await?;

    for i in (0..count).step_by(131072) {
        db.put_many((i..(i + 131072).min(count)).map(|j| (key(j), VALUE)))
            .await?;
    }

    db.flush().await?;
    let mut bytes = 0;
    for s in 0..opts.shards {
        bytes += db
            .run_stats(s)
            .await?
            .iter()
            .map(|r| r.file_bytes)
            .sum::<u64>();
    }
    db.close().await?;
    println!("fixture,{count},{bytes}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    if std::env::args_os().nth(1).is_some_and(|a| a == "--seed") {
        return seed(
            std::env::args().nth(2).unwrap().parse()?,
            std::env::args_os().nth(3).unwrap().into(),
        )
        .await;
    }
    let quick = std::env::args().any(|a| a == "--quick");
    let reads = std::env::args().any(|a| a == "--reads");
    let sizes: &[u64] = if quick {
        &[4096]
    } else if reads {
        &[1 << 20]
    } else {
        &[1 << 14, 1 << 20, 11 << 20]
    };
    for &count in sizes {
        let dir = tempfile::tempdir()?;
        // Build in a separate process so millions of freed allocations
        // cannot stall the next thread creation in the measuring process.
        let path = dir.path().join("fixture");
        let status = std::process::Command::new(std::env::current_exe()?)
            .arg("--seed")
            .arg(count.to_string())
            .arg(&path)
            .status()?;
        anyhow::ensure!(status.success(), "building fixture failed");
        let mut opts = options(path, count);
        opts.lazy_open = true;
        let warm = Instant::now();
        let db = open(opts.clone()).await?;
        println!("initial_open_us,{}", warm.elapsed().as_micros());
        let mut probes = vec![None; opts.shards];
        for i in 0..count {
            let k = key(i);
            probes[db.shard_for(&k)].get_or_insert((k, 0));
            if probes.iter().all(Option::is_some) {
                break;
            }
        }
        let probes: Vec<_> = probes.into_iter().map(Option::unwrap).collect();
        if reads {
            db.get_many(&probes).await?;
            hot(&db, count, quick).await?;
            db.shutdown().await?;
            continue;
        }
        db.shutdown().await?;
        println!("lazy,trial,open_us,first_hit_us,all_shards_us,exit_us");
        for trial in 0..if quick { 2 } else { 11 } {
            for lazy in [trial % 2 == 0, trial % 2 != 0] {
                opts.lazy_open = lazy;
                let start = Instant::now();
                let db = open(opts.clone()).await?;
                let ready = start.elapsed().as_micros();
                assert_eq!(
                    db.get_key(&probes[trial % opts.shards].0).await?.unwrap(),
                    VALUE
                );
                let first = start.elapsed().as_micros();
                let got = db.get_many(&probes).await?;
                let all = start.elapsed().as_micros();
                assert!(got.iter().all(|v| v.as_ref() == Some(&VALUE)));
                let exit = Instant::now();
                if lazy {
                    db.shutdown().await?;
                } else {
                    db.close().await?;
                }
                println!(
                    "{lazy},{trial},{ready},{first},{all},{}",
                    exit.elapsed().as_micros()
                );
            }
        }
        opts.lazy_open = true;
        opts.db.wal_fsync_interval_ms = Some(1000);
        println!("shutdown,trial,one_clean_shard_us,one_dirty_shard_us");

        for trial in 0..if quick { 2 } else { 11 } {
            for light in [true, false] {
                let db = open(opts.clone()).await?;
                let probe = &probes[(trial * 2 + usize::from(light)) % opts.shards].0;
                assert_eq!(db.get_key(probe).await?.unwrap(), VALUE);
                let start = Instant::now();
                if light {
                    db.shutdown().await?;
                } else {
                    db.close().await?;
                }
                let clean = start.elapsed().as_micros();
                let db = open(opts.clone()).await?;
                db.put_many([(probe.clone(), VALUE)]).await?;
                let start = Instant::now();
                if light {
                    db.shutdown().await?;
                } else {
                    db.close().await?;
                }
                println!("{light},{trial},{clean},{}", start.elapsed().as_micros());
            }
        }
    }
    Ok(())
}
