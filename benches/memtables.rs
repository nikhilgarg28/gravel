//! Run the same public API trace against different memtable implementations.
#[path = "memtables/heap.rs"]
mod heap;
use anyhow::Result;
use bytes::Bytes;
use gravel::{Compaction, DB, DBOptions, Table, WriteBatch};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

fn hash(i: usize) -> usize {
    xxh3_64(&(i as u64).to_le_bytes()) as usize
}
fn key(i: usize) -> Bytes {
    let mut k = [0u8; 32];
    for (j, p) in k.chunks_exact_mut(8).enumerate() {
        p.copy_from_slice(&(hash(4 * i + j) as u64).to_le_bytes());
    }
    Bytes::copy_from_slice(&k)
}
fn value(i: usize) -> Bytes {
    let mut v = [0u8; 64];
    v[..8].copy_from_slice(&(i as u64).to_le_bytes());
    Bytes::copy_from_slice(&v)
}
fn point(i: usize, width: usize) -> (Bytes, u64) {
    // Odd multiplier permutes the ordinals of each power-of-two width.
    (key(i / width), ((i % width) * 77 % width) as u64)
}
const BATCH: usize = 4096;
async fn write(
    db: &DB,
    start: usize,
    n: usize,
    width: usize,
    replace: bool,
) -> Result<(u128, u128)> {
    let mut elapsed = 0;
    let mut slowest = 0;
    for base in (start..start + n).step_by(BATCH) {
        let mut b = WriteBatch::new();
        for i in base..(base + BATCH).min(start + n) {
            let (k, o) = point(i, width);
            b.set(k, o, value(if replace { !i } else { i }), None);
        }
        let t = Instant::now();
        db.update(b).await?;
        let ns = t.elapsed().as_nanos();
        elapsed += ns;
        slowest = slowest.max(ns);
    }
    Ok((elapsed, slowest))
}
async fn run(n: usize, width: usize, quick: bool, memory: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, 1 << 30, 64);
    opts.compaction = Compaction::Manual;
    opts.wal_fsync_interval_ms = None;
    // SAFETY: the benchmark exclusively owns the temporary directory.
    let db = unsafe { DB::open_mmap(opts.clone()).await? };
    let disk = if quick { 4096 } else { 65536 };
    write(&db, n, disk, 1, false).await?;
    db.flush().await?;
    assert_eq!(db.run_stats().await.len(), 1);
    let base = heap::live();
    heap::reset();
    let (ns, max) = write(&db, 0, n, width, false).await?;
    let live = heap::live().saturating_sub(base);
    let peak = heap::peak().saturating_sub(base);
    if !memory {
        println!("{n},{width},put,0,{n},{ns}");
        println!("{n},{width},slowest_batch,0,1,{max}");
        let queries = if quick { 256 } else { 16384 };
        let mut ops = vec!["active_hit", "miss", "published_hit"];
        if width > 1 {
            ops.push("scan");
        }
        for trial in 0..=if quick { 1 } else { 6 } {
            for &op in &ops {
                let ids: Vec<_> = (0..queries).map(|i| hash(trial * queries + i)).collect();
                let t = if op == "scan" {
                    let keys: Vec<_> = ids.iter().map(|i| key(i % (n / width))).collect();
                    let mut out = Vec::with_capacity(queries);
                    let t = Instant::now();
                    for k in keys.iter() {
                        out.push(db.scan(k, 0, 7, None).await?);
                    }
                    let ns = t.elapsed().as_nanos();
                    for (rows, i) in out.iter().zip(&ids) {
                        assert_eq!(rows.len(), 8);
                        for (j, (ord, v)) in rows.iter().enumerate() {
                            assert_eq!(*ord, j as u64);
                            let a = (0..width).find(|x| x * 77 % width == j).unwrap();
                            assert_eq!(*v, value(i % (n / width) * width + a));
                        }
                    }
                    ns
                } else {
                    let indices: Vec<_> = ids
                        .iter()
                        .map(|i| match op {
                            "published_hit" => n + i % disk,
                            "miss" => n + disk + i % n,
                            _ => i % n,
                        })
                        .collect();
                    let pts: Vec<_> = indices
                        .iter()
                        .map(|&i| point(i, if op == "active_hit" { width } else { 1 }))
                        .collect();
                    let mut out = Vec::with_capacity(queries);
                    let t = Instant::now();
                    for (k, o) in &pts {
                        out.push(db.get(k, *o).await?);
                    }
                    let ns = t.elapsed().as_nanos();
                    for (v, i) in out.into_iter().zip(indices) {
                        assert_eq!(v, (op != "miss").then(|| value(i)));
                    }
                    ns
                };
                if trial > 0 {
                    println!("{n},{width},{op},{trial},{queries},{t}");
                }
            }
            ops.rotate_left(1);
        }
    }
    let replace = n.min(16384);
    let (ns, _) = write(&db, 0, replace, width, true).await?;
    if !memory {
        println!("{n},{width},replace,0,{replace},{ns}");
    }
    assert_eq!(db.run_stats().await.len(), 1);
    heap::reset();
    let t = Instant::now();
    db.flush().await?;
    let ns = t.elapsed().as_nanos();
    if memory {
        println!(
            "{n},{width},{live},{peak},{}",
            heap::peak().saturating_sub(base)
        );
    } else {
        println!("{n},{width},flush,0,{n},{ns}");
    }
    drop(db);
    // SAFETY: the same temporary directory remains private on reopen.
    let db = unsafe { DB::open_mmap(opts).await? };
    for i in (0..n).step_by(257).chain([n - 1]) {
        let (k, o) = point(i, width);
        assert_eq!(
            db.get(&k, o).await?,
            Some(value(if i < replace { !i } else { i }))
        );
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--test");
    let memory = std::env::args().any(|a| a == "--memory");
    if memory {
        println!("rows,ordinals,active_bytes,write_peak_bytes,flush_peak_bytes");
    } else {
        heap::disable();
        println!("rows,ordinals,operation,trial,count,elapsed_ns");
    }
    for (n, width) in [
        (65536, 1),
        (393216, 1),
        (524288, 1),
        (1572864, 1),
        (262144, 8),
        (262144, 256),
    ] {
        if quick && width == 1 && n != 65536 {
            continue;
        }
        run(if quick { 8192 } else { n }, width, quick, memory).await?;
    }
    Ok(())
}
