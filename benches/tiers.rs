//! Follow two promotions of eight runs with a 1 MiB WAL target. Explicit
//! flush barriers attribute the full cost of a cascade to its triggering run.
//! --large drives the same cascade with 8 MiB WAL targets, just below
//! the default 512 MiB decoded merge ceiling at the final promotion.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DB, DBOptions, IndexResidency, ResidentIndex, Table, WriteBatch};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

fn data(i: u64) -> Bytes {
    let mut row = [0; 256];
    for (j, block) in row.chunks_exact_mut(8).enumerate() {
        block.copy_from_slice(&xxh3_64(&(i * 32 + j as u64).to_le_bytes()).to_le_bytes());
    }
    Bytes::copy_from_slice(&row)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|s| s == "--quick" || s == "--test");
    let scale = if std::env::args().any(|s| s == "--large") {
        8
    } else {
        1
    };
    let n = if quick { 28 } else { 3584 * scale };
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, scale << 20, 16);
    opts.index_residency = IndexResidency::Offsets { min_level: 2 };
    let db = DB::open(opts.clone()).await?;
    println!("flush,rows,level0,level1,level2,published_bytes,group_bytes,update_and_flush_ns");
    for k in 1..=64u64 {
        let mut b = WriteBatch::new();
        for i in (k - 1) * n..k * n {
            b.set(Bytes::copy_from_slice(&i.to_le_bytes()), 0, data(i), None);
        }
        let start = Instant::now();
        db.update(b).await?;
        db.flush().await?;
        let elapsed = start.elapsed().as_nanos();
        let stats = db.run_stats().await;
        let mut levels = [0; 3];
        for r in &stats {
            levels[r.level as usize] += 1;
        }
        assert_eq!(levels, [k % 8, k / 8 % 8, k / 64]);
        let disk: u64 = stats.iter().map(|s| s.file_bytes).sum();
        let groups: usize = stats.iter().map(|s| s.group_bytes).sum();
        println!(
            "{k},{},{},{},{},{disk},{groups},{elapsed}",
            k * n,
            levels[0],
            levels[1],
            levels[2]
        );
    }
    drop(db);
    let db = DB::open(opts).await?;
    assert_eq!(db.run_stats().await[0].index, ResidentIndex::Offsets);
    for run in 0..64 {
        for i in [run * n, (run + 1) * n - 1] {
            assert_eq!(
                db.get(&Bytes::copy_from_slice(&i.to_le_bytes()), 0).await?,
                Some(data(i))
            );
        }
    }
    Ok(())
}
