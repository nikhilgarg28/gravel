//! Compare single-thread callers routing to workers with co-located DB callers.
#[path = "scaling/profile.rs"]
mod profile;
use anyhow::Result;
use bytes::Bytes;
use gravel::{DB, DBOptions, ShardOptions, ShardedDB, Table, WriteBatch};
use profile::Stats;
use std::{
    sync::{Arc, Barrier},
    time::{Duration, Instant},
};

const KEYS: usize = 8192;
const CLIENTS: usize = 32;
fn key(i: usize) -> Bytes {
    Bytes::copy_from_slice(&(i as u64).to_le_bytes())
}
fn value(i: usize) -> Bytes {
    let mut v = Vec::with_capacity(256);
    for j in 0..32 {
        v.extend_from_slice(
            &xxhash_rust::xxh3::xxh3_64(&((i * 32 + j) as u64).to_le_bytes()).to_le_bytes(),
        );
    }
    v.into()
}
fn report(w: usize, case: &str, n: usize, elapsed: Duration, s: Option<Stats>) {
    print!(
        "{w},{case},{n},{},{:.0}",
        elapsed.as_nanos(),
        n as f64 / elapsed.as_secs_f64()
    );
    if let Some(s) = s {
        for val in s.delta() {
            print!(",{val}");
        }
    } else {
        print!(",,,,,,,,,");
    }
    println!();
}

// Independent standalone DBs remove cross-thread messaging. All keys are
// served from the active memtable. Exclude WAL population and teardown.
fn local(w: usize, n: usize) -> Result<()> {
    // Populate before spawning the synchronized readers. A setup failure
    // must not leave other threads waiting for a participant.
    let tmp = tempfile::tempdir()?;
    let setup = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let barrier = Arc::new(Barrier::new(w));
    let mut handles = Vec::new();
    for id in 0..w {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut opts = DBOptions::new(tmp.path().join(id.to_string()), 4, u64::MAX, 4);
        opts.wal_fsync_interval_ms = None;
        let db = setup.block_on(DB::open(opts))?;
        let mut b = WriteBatch::new();
        let keys: Vec<_> = (0..KEYS).map(key).collect();
        let values: Vec<_> = (0..KEYS).map(value).collect();
        for i in 0..KEYS {
            b.set(keys[i].clone(), 0, values[i].clone(), None);
        }
        setup.block_on(db.update(b))?;
        handles.push((id, rt, db, keys, values));
    }
    let handles: Vec<_> = handles
        .into_iter()
        .map(|(id, rt, db, keys, values)| {
            let barrier = barrier.clone();
            std::thread::spawn(move || -> Result<_> {
                rt.block_on(async {
                    barrier.wait();
                    let start = Instant::now();
                    for i in 0..n / w {
                        let j = (i * 4051 + id) % KEYS;
                        let result = db.get(&keys[j], 0).await?;
                        assert_eq!(result.as_ref(), Some(&values[j]));
                    }
                    let stop = Instant::now();
                    Ok((start, stop))
                })
            })
        })
        .collect();
    let spans = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect::<Result<Vec<_>>>()?;
    report(
        w,
        "local",
        n,
        spans.iter().map(|s| s.1).max().unwrap() - spans.iter().map(|s| s.0).min().unwrap(),
        None,
    );
    Ok(())
}

async fn phase(
    db: &Arc<ShardedDB>,
    w: usize,
    case: &str,
    hit: bool,
    width: usize,
    n: usize,
) -> Result<()> {
    // Repeat the high-throughput cases long enough to span many scheduling
    // quanta. Keep the same setup, warmup and correctness checks.
    let sustained = std::env::args().any(|arg| arg == "--sustained");
    if sustained && width != 256 {
        return Ok(());
    }
    let n = if sustained { 4 * 1024 * 1024 } else { n };
    let aligned = case.ends_with("aligned");
    let queries: Vec<_> = (0..KEYS)
        .map(|j| {
            let i = (j * 4051) % KEYS;
            (key(i + if hit { 0 } else { KEYS }), 0)
        })
        .collect();
    let mut order = queries;
    if aligned {
        order.sort_by_key(|q| db.shard_for(&q.0) % w);
    }
    let order = Arc::new(order);
    let expected: Vec<_> = order
        .iter()
        .map(|(k, _)| {
            if hit {
                Some(value(u64::from_le_bytes(k[..].try_into().unwrap()) as usize))
            } else {
                None
            }
        })
        .collect();
    let expected = Arc::new(expected);
    let mut groups = Vec::new();
    if aligned {
        for owner in 0..w {
            let start = order.partition_point(|q| db.shard_for(&q.0) % w < owner);
            let end = order.partition_point(|q| db.shard_for(&q.0) % w <= owner);
            groups.push((start, (end - start) / width));
        }
    } else {
        groups.push((0, KEYS / width));
    }
    for warmup in [true, false] {
        let rounds = if warmup {
            (KEYS / (CLIENTS * width)).max(1)
        } else {
            (n / (CLIENTS * width)).max(1)
        };
        let mut tasks = tokio::task::JoinSet::new();
        for c in 0..CLIENTS {
            let (start, count) = groups[c % groups.len()];
            let stride = CLIENTS / groups.len();
            let rank = c / groups.len();
            let (order, expected, db) = (order.clone(), expected.clone(), db.clone());
            tasks.spawn(async move {
                for j in 0..rounds {
                    let base = start + (j * stride + rank) % count * width;
                    if width == 1 {
                        let got = db.get(&order[base].0, 0).await?;
                        assert_eq!(got, expected[base]);
                    } else {
                        let got = db.get_many(&order[base..base + width]).await?;
                        assert_eq!(got, expected[base..base + width]);
                    }
                }
                Ok::<_, anyhow::Error>(())
            });
        }
        // These tasks cannot start until this single-threaded driver yields.
        let stats = Stats::now();
        let start = Instant::now();
        while let Some(t) = tasks.join_next().await {
            t??;
        }
        let elapsed = start.elapsed();
        if !warmup {
            report(w, case, CLIENTS * width * rounds, elapsed, Some(stats));
        }
    }
    Ok(())
}

async fn routed(w: usize, quick: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opt = ShardOptions::new(DBOptions::new(dir.path().to_owned(), 4, 4 << 20, 4), w);
    opt.shards = 64;
    let db = Arc::new(ShardedDB::open(opt.clone()).await?);
    let n = if quick { 8192 } else { 65536 };
    phase(&db, w, "empty", false, 1, n).await?;
    let mut batches: Vec<_> = (0..64).map(|_| WriteBatch::new()).collect();
    for i in 0..KEYS {
        let k = key(i);
        batches[db.shard_for(&k)].set(k, 0, value(i), None);
    }
    for b in batches {
        db.update(b).await?;
    }
    for (name, width) in [
        ("ram", 1),
        ("ram32", 32),
        ("ram256", 256),
        ("ram256_aligned", 256),
    ] {
        phase(
            &db,
            w,
            name,
            true,
            width,
            if width == 1 { n } else { n * 4 },
        )
        .await?;
    }
    db.flush().await?;
    phase(&db, w, "miss", false, 1, n).await?;
    phase(&db, w, "miss32", false, 32, n * 4).await?;
    phase(&db, w, "miss256", false, 256, n * 4).await?;
    phase(&db, w, "disk", true, 1, n / 2).await?;
    Arc::into_inner(db).unwrap().close().await?;
    opt.decoded_cache_bytes = 4 << 20;
    let db = Arc::new(ShardedDB::open(opt).await?);
    for (case, width) in [
        ("cache", 1),
        ("cache32", 32),
        ("cache256", 256),
        ("cache256_aligned", 256),
    ] {
        phase(
            &db,
            w,
            case,
            true,
            width,
            if width == 1 { n } else { n * 4 },
        )
        .await?;
    }
    Arc::into_inner(db).unwrap().close().await?;
    Ok(())
}
fn main() -> Result<()> {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--test");
    println!(
        "workers,case,keys,elapsed_ns,keys_s,caller_cpu,caller_wait,caller_slices,owner_cpu,owner_wait,owner_slices,helper_cpu,helper_wait,helper_slices"
    );
    for w in [1, 2, 4] {
        local(w, if quick { 65536 } else { 4 * 1024 * 1024 })?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(routed(w, quick))?;
    }
    Ok(())
}
