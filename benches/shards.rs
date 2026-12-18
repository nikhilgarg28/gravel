//! End-to-end routing, queueing and disk reads with concurrent callers.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DBOptions, ShardOptions, ShardedDB, Table, WriteBatch};
use std::{sync::Arc, time::Instant};

fn key(n: u64) -> Bytes {
    Bytes::copy_from_slice(&n.to_le_bytes())
}

fn value(n: u64) -> Bytes {
    let mut buf = Vec::with_capacity(256);
    for i in 0..32 {
        let seed = n.wrapping_mul(32) + i;
        buf.extend_from_slice(&xxhash_rust::xxh3::xxh3_64(&seed.to_le_bytes()).to_le_bytes());
    }
    buf.into()
}

async fn measure(
    db: &Arc<ShardedDB>,
    keys: u64,
    per_client: u64,
    hit: bool,
    width: u64,
) -> Result<Vec<u128>> {
    let mut callers = tokio::task::JoinSet::new();
    for client in 0..32 {
        let db = db.clone();
        callers.spawn(async move {
            let mut times = Vec::with_capacity(per_client as usize);
            for i in 0..per_client {
                let base = (i * 32 + client) * width;
                let id = |j: u64| ((base + j) * 4051) % keys + if hit { 0 } else { keys };
                if width == 1 {
                    let k = key(id(0));
                    let start = Instant::now();
                    let got = db.get(&k, 0).await?;
                    times.push(start.elapsed().as_nanos());
                    assert_eq!(got, hit.then(|| value(id(0))));
                } else {
                    let queries: Vec<_> = (0..width).map(|j| (key(id(j)), 0)).collect();
                    let start = Instant::now();
                    let got = db.get_many(&queries).await?;
                    times.push(start.elapsed().as_nanos());
                    assert_eq!(got.len(), queries.len());
                    assert!(got.iter().all(Option::is_none));
                }
            }
            Ok::<_, anyhow::Error>(times)
        });
    }
    let mut samples = Vec::new();
    while let Some(task) = callers.join_next().await {
        samples.extend(task??);
    }
    Ok(samples)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|s| s == "--quick" || s == "--test");
    let keys = if quick { 512 } else { 8192 };
    let dir = tempfile::tempdir()?;
    let mut config = ShardOptions::new(DBOptions::new(dir.path().to_owned(), 4, 4 << 20, 4), 1);
    config.shards = if quick { 8 } else { 64 };
    let db = ShardedDB::open(config.clone()).await?;
    let mut batches: Vec<_> = (0..config.shards).map(|_| WriteBatch::new()).collect();
    for n in 0..keys {
        let k = key(n);
        batches[db.shard_for(&k)].set(k, 0, value(n), None);
    }
    for b in batches {
        db.update(b).await?;
    }
    db.close().await?;
    println!("workers,shards,callers,case,samples,p50_ns,p95_ns,p99_ns,keys_per_s");
    for workers in [1, 4] {
        config.workers = workers;
        let db = Arc::new(ShardedDB::open(config.clone()).await?);
        eprintln!("{workers} workers using {:?}", db.io_backends());
        for (hit, width) in [(false, 1), (true, 1), (false, 32)] {
            measure(&db, keys, 8, hit, width).await?;
            let start = Instant::now();
            let mut times =
                measure(&db, keys, if quick { 16 } else { 2048 / width }, hit, width).await?;
            let rate = width as f64 * times.len() as f64 / start.elapsed().as_secs_f64();
            times.sort_unstable();
            let p = |pct: usize| times[(times.len() * pct).div_ceil(100) - 1];
            let case = if hit {
                "hit"
            } else if width == 1 {
                "miss"
            } else {
                "miss32"
            };
            println!(
                "{workers},{},32,{case},{},{},{},{},{rate:.0}",
                config.shards,
                times.len(),
                p(50),
                p(95),
                p(99)
            );
        }
        Arc::into_inner(db).unwrap().close().await?;
    }
    Ok(())
}
