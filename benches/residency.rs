//! Compare the same physical runs with the default and all-offset policies.
//! A current-thread caller keeps the per-thread logical read counts accurate.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DB, DBOptions, IndexResidency, ResidentIndex, Table, WriteBatch, metrics};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

const FLUSHES: u64 = 76;
const LIST: u64 = 1 << 48;
const MISSING: u64 = 1 << 56;

fn key(id: u64) -> Bytes {
    Bytes::copy_from_slice(&id.to_le_bytes())
}

fn value(id: u64) -> Bytes {
    let mut bytes = [0u8; 256];
    for (j, chunk) in bytes.chunks_exact_mut(8).enumerate() {
        chunk.copy_from_slice(&xxh3_64(&(id * 32 + j as u64).to_le_bytes()).to_le_bytes());
    }
    Bytes::copy_from_slice(&bytes)
}

async fn build(opts: DBOptions, rows: u64) -> Result<()> {
    let db = DB::open(opts).await?;
    for run in 0..FLUSHES {
        let mut batch = WriteBatch::new();
        for i in 0..rows {
            let id = run * rows + i;
            // One eighth of rows reuse a key across all input runs.
            let (k, ord) = if i % 8 == 0 {
                (LIST + i / 8, 2 * run)
            } else {
                (id, 0)
            };
            batch.set(key(k), ord, value(id), None);
        }
        db.update(batch).await?;
        db.flush().await?;
    }
    Ok(())
}

type Query = (Bytes, u64, Option<Bytes>);

fn trace(case: &str, rows: u64, count: u64) -> Vec<Query> {
    (0..count)
        .map(|i| {
            let r = xxh3_64(&i.to_le_bytes());
            let point = |run| {
                let id = run * rows + (r % (rows / 8)) * 8 + 1 + (r >> 32) % 7;
                (key(id), 0, Some(value(id)))
            };
            match case {
                "uniform" => point((r >> 16) % FLUSHES),
                "oldest" => point((r >> 16) % 64),
                "newest" => point(FLUSHES - 1),
                "absent" => (key(MISSING + i), 0, None),
                "ordinal_gap" => (
                    key(LIST + r % (rows / 8)),
                    1 + 2 * ((r >> 16) % FLUSHES),
                    None,
                ),
                _ => unreachable!(),
            }
        })
        .collect()
}

async fn measure(db: &DB, queries: &[Query]) -> Result<(u64, u64, u128, u128)> {
    for (k, ordinal, expected) in queries.iter().take(128) {
        assert_eq!(&db.get(k, *ordinal).await?, expected);
    }
    let mut times = Vec::with_capacity(queries.len());
    metrics::take();
    let start = Instant::now();
    for (k, ordinal, expected) in queries {
        let t = Instant::now();
        let got = db.get(k, *ordinal).await?;
        times.push(t.elapsed().as_nanos());
        assert_eq!(&got, expected);
    }
    let rate = (queries.len() as f64 / start.elapsed().as_secs_f64()) as u64;
    let reads = metrics::take().reads;
    times.sort_unstable();
    Ok((
        reads,
        rate,
        times[times.len() / 2],
        times[times.len() * 99 / 100],
    ))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|s| s == "--quick" || s == "--test");
    let (rows, count, chunks, trials) = if quick {
        (224, 128, 1, 1)
    } else {
        (24_576, 2048, 4, 16)
    };
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, 8 << 20, 16);
    build(opts.clone(), rows).await?;
    let cases = ["uniform", "oldest", "newest", "absent", "ordinal_gap"]
        .map(|case| (case, trace(case, rows, (count * chunks) as u64)));
    let mut modes = [
        ("bottom", IndexResidency::default()),
        ("all", IndexResidency::Offsets { min_level: 0 }),
    ];
    let mut ids = None;
    println!("trial,policy,case,queries,group_bytes,index_bytes,data_reads,keys_s,p50_ns,p99_ns");
    // Short paired trials reduce drift on a shared host. Reverse order
    // on alternating trials and again on each full pass over the trace.
    for trial in 1..=trials {
        let chunk = (trial - 1) % chunks;
        if chunk == 0 && trial > 1 {
            modes.reverse();
        }
        for (name, policy) in modes {
            opts.index_residency = policy;
            metrics::take();
            let db = DB::open(opts.clone()).await?;
            let heap = metrics::take().index_bytes;
            let stats = db.run_stats().await;
            let current: Vec<_> = stats.iter().map(|s| s.id).collect();
            assert_eq!(*ids.get_or_insert_with(|| current.clone()), current);
            assert_eq!(
                stats.iter().map(|s| s.level).collect::<Vec<_>>(),
                [2, 1, 0, 0, 0, 0]
            );
            for (i, run) in stats.iter().enumerate() {
                let offsets = name == "all" || i == 0;
                assert_eq!(
                    run.index,
                    if offsets {
                        ResidentIndex::Offsets
                    } else {
                        ResidentIndex::Full
                    }
                );
            }
            let groups = stats.iter().map(|s| s.group_bytes).sum::<usize>();
            for (case, queries) in &cases {
                let slice = &queries[chunk * count..(chunk + 1) * count];
                let (reads, rate, p50, p99) = measure(&db, slice).await?;
                println!(
                    "{trial},{name},{case},{count},{groups},{heap},{reads},{rate},{p50},{p99}"
                );
            }
        }
        modes.reverse();
    }
    Ok(())
}
