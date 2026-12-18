//! Read every byte of a 1 GiB payload in permuted order, through ShardedDB.
//! Run without --quick on a machine with at least 8 GiB free.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DBOptions, IndexResidency, ShardOptions, ShardedDB, Table, WriteBatch};
use std::{sync::Arc, time::Instant};
use xxhash_rust::xxh3::xxh3_64;

const CLIENTS: usize = 32;
const BATCH: usize = 256;
const SIZE: usize = 256;

fn key(i: usize) -> Bytes {
    Bytes::copy_from_slice(&(i as u64).to_le_bytes())
}

fn value(i: usize) -> Bytes {
    let mut data = [0u8; SIZE];
    for (j, block) in data.chunks_exact_mut(8).enumerate() {
        block.copy_from_slice(&xxh3_64(&((i as u64) * 32 + j as u64).to_le_bytes()).to_le_bytes());
    }
    Bytes::copy_from_slice(&data)
}

// Odd multiplication and xor shifts form a permutation modulo 2^bits.
fn permute(i: usize, n: usize, trial: usize) -> usize {
    let mask = n - 1;
    let x = (i + trial * 7919) & mask;
    let x = (x ^ (x >> 7)).wrapping_mul(0x9e3779b9) & mask;
    let x = (x ^ (x >> 11)).wrapping_mul(0x85ebca6b) & mask;
    x ^ (x >> 8)
}

async fn fill(db: &ShardedDB, n: usize) -> Result<Vec<u64>> {
    let mut batches: Vec<_> = (0..64).map(|_| WriteBatch::new()).collect();
    let mut digests = Vec::with_capacity(n);
    for i in 0..n {
        let k = key(i);
        let v = value(i);
        digests.push(xxh3_64(&v));
        let b = &mut batches[db.shard_for(&k)];
        b.set(k, 0, v, None);
        if b.len() == 2048 {
            db.update(std::mem::take(b)).await?;
        }
    }
    for b in batches {
        if !b.is_empty() {
            db.update(b).await?;
        }
    }
    Ok(digests)
}

async fn pass(
    db: &Arc<ShardedDB>,
    digests: &Arc<Vec<u64>>,
    trial: usize,
    width: usize,
    total: usize,
) -> Result<(u128, u128)> {
    let mut tasks = tokio::task::JoinSet::new();
    for c in 0..CLIENTS {
        let (db, expected) = (db.clone(), digests.clone());
        tasks.spawn(async move {
            let mut samples = Vec::new();
            let mut queries = Vec::with_capacity(width);
            let mut checks = Vec::with_capacity(width);
            for base in (c * width..total).step_by(CLIENTS * width) {
                queries.clear();
                checks.clear();
                for j in base..base + width {
                    let i = permute(j, expected.len(), trial);
                    queries.push((key(i), 0));
                    checks.push(expected[i]);
                }
                let start = Instant::now();
                if width == 1 {
                    let result = db.get(&queries[0].0, 0).await?.unwrap();
                    samples.push(start.elapsed().as_nanos());
                    assert_eq!(xxh3_64(&result), checks[0]);
                } else {
                    let results = db.get_many(&queries).await?;
                    samples.push(start.elapsed().as_nanos());
                    assert_eq!(results.len(), width);
                    for (v, &digest) in results.into_iter().zip(&checks) {
                        assert_eq!(xxh3_64(&v.unwrap()), digest);
                    }
                }
            }
            Ok::<_, anyhow::Error>(samples)
        });
    }
    let start = Instant::now();
    let mut samples = vec![];
    while let Some(task) = tasks.join_next().await {
        samples.extend(task??);
    }
    let elapsed = start.elapsed().as_nanos();
    assert_eq!(samples.len() * width, total);
    samples.sort_unstable();
    Ok((elapsed, samples[(samples.len() * 99).div_ceil(100) - 1]))
}

async fn measure(
    db: &Arc<ShardedDB>,
    digests: &Arc<Vec<u64>>,
    w: usize,
    case: &str,
    width: usize,
    quick: bool,
) -> Result<()> {
    let n = digests.len();
    // Same number of timed lookups on both working sets. The smaller
    // control repeats its permutation across 64 passes.
    let total = if width == 1 {
        n.min(65536)
    } else if quick {
        n
    } else {
        1 << 22
    };
    pass(db, digests, 0, width, if width == 1 { 4096 } else { n }).await?;
    for t in 1..=if quick { 1 } else { 3 } {
        let (ns, p99) = pass(db, digests, t, width, total).await?;
        println!(
            "{case},{w},{t},{},{total},{width},{ns},{:.0},{p99}",
            n * SIZE,
            total as f64 * 1e9 / ns as f64
        );
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|s| s == "--quick" || s == "--test");
    let small = std::env::args().any(|s| s == "--small");
    let n = if quick {
        8192
    } else if small {
        1 << 16
    } else {
        1 << 22
    };
    println!("case,workers,trial,payload_bytes,keys,width,elapsed_ns,keys_s,call_p99_ns");
    let dir = tempfile::tempdir()?;
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 128 << 20, 8), 4);
    opts.shards = 64;
    let db = Arc::new(ShardedDB::open(opts.clone()).await?);
    let digests = Arc::new(fill(&db, n).await?);
    measure(&db, &digests, 4, "memtable", BATCH, quick).await?;
    Arc::into_inner(db).unwrap().close().await?;
    for w in [1, 4] {
        opts.workers = w;
        opts.decoded_cache_bytes = n * 384 / w;
        let db = Arc::new(ShardedDB::open(opts.clone()).await?);
        measure(&db, &digests, w, "decoded", BATCH, quick).await?;
        Arc::into_inner(db).unwrap().close().await?;
    }
    opts.decoded_cache_bytes = 0;
    for (name, policy) in [
        ("full", IndexResidency::Full),
        ("offsets", IndexResidency::Offsets { min_level: 0 }),
        ("paged", IndexResidency::Paged { min_level: 0 }),
    ] {
        opts.db.index_residency = policy;
        let db = Arc::new(ShardedDB::open(opts.clone()).await?);
        measure(&db, &digests, 4, name, 1, quick).await?;
        Arc::into_inner(db).unwrap().close().await?;
    }
    Ok(())
}
