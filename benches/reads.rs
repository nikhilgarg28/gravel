//! Deterministic, serial, warm-page-cache workloads through the public database API.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DB, DBOptions, Table, WriteBatch};
use std::time::Instant;

const ORDINALS: u64 = 64;
const LIST_BASE: u64 = 1 << 48;
const MISSING: u64 = 1 << 56;

// SplitMix64 produces repeatable keys and mostly incompressible values.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn blob(id: u64, size: usize) -> Bytes {
    let mut bytes = vec![0; size];
    for (i, chunk) in bytes.chunks_exact_mut(8).enumerate() {
        chunk.copy_from_slice(&mix(id.wrapping_add(i as u64)).to_le_bytes());
    }
    bytes.into()
}

fn key(id: u64) -> Bytes {
    blob(mix(id), 32)
}
fn value(id: u64, ordinal: u64) -> Bytes {
    let seed = mix(id ^ (ordinal << 32));
    blob(seed, if seed & 1 == 0 { 160 } else { 1120 })
}

#[derive(Clone, Copy, Debug)]
enum Case {
    Newest,
    Oldest,
    Miss,
    #[cfg(feature = "bench-metrics")]
    AbsentOrdinal,
    Scan8,
    ScanMiss,
}

struct Query {
    key: Bytes,
    start: u64,
    expected: Vec<(u64, Bytes)>,
}

fn query(case: Case, sample: u64, points: u64, runs: u64) -> Query {
    let r = mix(sample);
    let first = (r % (points / runs)) * runs;
    let list = LIST_BASE + r % (points / 256);
    let start = mix(r) % (ORDINALS - 7);
    let (id, start, count) = match case {
        Case::Newest => (first + runs - 1, 0, 1),
        Case::Oldest => (first, 0, 1),
        #[cfg(feature = "bench-metrics")]
        Case::AbsentOrdinal => (first, 1, 0),
        Case::Miss => (MISSING + r % points, 0, 0),
        Case::Scan8 => (list, start, 8),
        Case::ScanMiss => (MISSING + list, start, 0),
    };
    Query {
        key: key(id),
        start,
        expected: (start..start + count)
            .map(|ord| (ord, value(id, ord)))
            .collect(),
    }
}

async fn build(db: &DB, points: u64, runs: u64) -> Result<()> {
    // Keep the same records in both layouts. A list lives entirely in one run.
    for run in 0..runs {
        let mut batch = WriteBatch::new();
        for id in (run..points).step_by(runs as usize) {
            batch.set(key(id), 0, value(id, 0), None);
        }
        for n in (run..points / 256).step_by(runs as usize) {
            let id = LIST_BASE + n;
            let key = key(id);
            for ordinal in 0..ORDINALS {
                batch.set(key.clone(), ordinal, value(id, ordinal), None);
            }
        }
        db.update(batch).await?;
        db.flush().await?;
    }
    Ok(())
}

// The timer covers only the public call, excluding query generation and verification.
async fn run(db: &DB, case: Case, q: &Query) -> Result<u128> {
    match case {
        Case::Scan8 | Case::ScanMiss => {
            let start = Instant::now();
            let rows = db.scan(&q.key, q.start, q.start + 7, None).await?;
            let ns = start.elapsed().as_nanos();
            assert_eq!(rows, q.expected);
            Ok(ns)
        }
        _ => {
            let start = Instant::now();
            let hit = db.get(&q.key, q.start).await?;
            let ns = start.elapsed().as_nanos();
            assert_eq!(hit.as_ref(), q.expected.first().map(|v| &v.1));
            Ok(ns)
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|s| s == "--quick" || s == "--test");
    let linked = !std::env::args().any(|a| a == "--unlinked");
    let model = std::env::args().any(|s| s == "--index-model");
    anyhow::ensure!(
        !model || cfg!(feature = "bench-metrics"),
        "--index-model requires --features bench-metrics"
    );
    let policy = if std::env::args().any(|s| s == "--paged") {
        gravel::IndexResidency::Paged { min_level: 0 }
    } else if std::env::args().any(|s| s == "--offsets") {
        gravel::IndexResidency::Offsets { min_level: 0 }
    } else {
        gravel::IndexResidency::Full
    };
    anyhow::ensure!(
        model || policy == gravel::IndexResidency::Full,
        "residency flags require --index-model"
    );
    let points = if quick { 2048 } else { 32768 };
    let samples = if quick { 64 } else { 2048 };
    let rows = points + points / 256 * ORDINALS;
    if model {
        println!(
            "runs,rows,case,samples,index_heap_bytes,oldest_groups,oldest_probes,oldest_reads,oldest_exact_predecessors,storage,total_index_reads,total_data_reads"
        );
    } else {
        println!(
            "runs,rows,case,samples,p50_ns,p95_ns,p99_ns,index_file_bytes,index_heap_bytes,probes,groups,reads"
        );
    }
    for runs in [1, 8] {
        let dir = tempfile::tempdir()?;
        let mut opts = DBOptions::new(dir.path().to_owned(), 4, u64::MAX, 16);
        // This fixture deliberately holds the number of runs fixed.
        opts.compaction = gravel::Compaction::Manual;
        opts.link_runs = linked;
        let db = DB::open(opts.clone()).await?;
        build(&db, points, runs).await?;
        drop(db);
        let mut index_size = 0;
        for id in 1..=runs {
            index_size += dir
                .path()
                .join(format!("{id}.index.grvl"))
                .metadata()?
                .len();
        }
        #[cfg(feature = "bench-metrics")]
        gravel::metrics::take();
        #[cfg(feature = "bench-metrics")]
        if model {
            // Each fixture starts with a fresh manifest and publishes run 1 first.
            gravel::metrics::track_index(1);
        }
        opts.index_residency = policy;
        let db = DB::open(opts).await?;
        #[cfg(feature = "bench-metrics")]
        let heap = gravel::metrics::take().index_bytes;
        #[cfg(feature = "bench-metrics")]
        if model {
            let groups = gravel::metrics::take_index().groups;
            assert!(groups > 0 && heap > 0);
            let storage = db.run_stats().await[0].index;
            for case in [Case::Newest, Case::Oldest, Case::Miss, Case::AbsentOrdinal] {
                let n = if matches!(case, Case::Miss) {
                    samples * 16
                } else {
                    samples
                };
                for sample in 0..n {
                    run(&db, case, &query(case, sample, points, runs)).await?;
                }
                let m = gravel::metrics::take_index();
                let total = gravel::metrics::take();
                if storage == gravel::ResidentIndex::Offsets {
                    assert_eq!(m.reads, m.predecessors);
                }
                if storage == gravel::ResidentIndex::Paged {
                    assert_eq!(total.index_reads, total.groups);
                } else {
                    assert_eq!(total.index_reads, 0);
                }
                assert!(m.predecessors <= m.probes);
                if matches!(case, Case::Oldest | Case::AbsentOrdinal) {
                    assert_eq!(m.predecessors, n);
                }
                if matches!(case, Case::Oldest) {
                    assert!(m.reads >= n);
                }
                if runs > 1 && matches!(case, Case::Newest) {
                    assert_eq!(m.probes, 0);
                }
                println!(
                    "{runs},{rows},{case:?},{n},{heap},{groups},{},{},{},{storage:?},{},{}",
                    m.probes, m.reads, m.predecessors, total.index_reads, total.reads
                );
            }
            continue;
        }
        for case in [
            Case::Newest,
            Case::Oldest,
            Case::Miss,
            Case::Scan8,
            Case::ScanMiss,
        ] {
            let n = if matches!(case, Case::Miss) {
                samples * 16
            } else {
                samples
            };
            let queries: Vec<_> = (0..n).map(|i| query(case, i, points, runs)).collect();
            for q in queries.iter().take(256) {
                run(&db, case, q).await?;
            }
            let mut times = Vec::with_capacity(queries.len());
            #[cfg(feature = "bench-metrics")]
            gravel::metrics::take();
            for q in &queries {
                times.push(run(&db, case, q).await?);
            }
            #[cfg(feature = "bench-metrics")]
            let stats = {
                let m = gravel::metrics::take();
                if quick {
                    assert!(heap > 0);
                    match case {
                        Case::Newest | Case::Oldest | Case::Scan8 => assert!(m.reads >= n),
                        Case::Miss if runs == 8 && linked => assert!(m.runs < n),
                        Case::Miss if !linked => assert_eq!(m.runs, n * runs),
                        // Leave room for collisions, but catch reading every
                        // predecessor group or dropping the ordinal filter.
                        Case::ScanMiss if runs == 8 => assert!(m.reads <= n / 16),
                        _ => {}
                    }
                }
                format!("{heap},{},{},{}", m.runs, m.groups, m.reads)
            };
            #[cfg(not(feature = "bench-metrics"))]
            let stats = ",,,";
            times.sort_unstable();
            let p = |pct: usize| times[(times.len() * pct).div_ceil(100) - 1];
            println!(
                "{runs},{rows},{case:?},{n},{},{},{},{index_size},{stats}",
                p(50),
                p(95),
                p(99)
            );
        }
    }
    Ok(())
}
