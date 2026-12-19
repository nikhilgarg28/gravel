//! Warm, owned-result reads from the same deterministic artifact set.
//! No application-level checksum or serialization in either backend.
use anyhow::Result;
use bytes::Bytes;
use gravel::{DBOptions, IoBackend, ShardOptions, ShardedDB, Table, WriteBatch};
use lmdb::{Database, Environment, Transaction, WriteFlags};
use std::{sync::Arc, time::Instant};
use xxhash_rust::xxh3::xxh3_64;

fn key(i: u64) -> Bytes {
    let mut k = [0; 32];
    for (j, chunk) in k.chunks_exact_mut(8).enumerate() {
        chunk.copy_from_slice(&xxh3_64(&(4 * i + j as u64).to_le_bytes()).to_le_bytes());
    }
    Bytes::copy_from_slice(&k)
}

fn value(i: u64, size: usize) -> Bytes {
    // Alternate high entropy records and repeating 128-byte snippets.
    let mut v = vec![0; size];
    for (j, chunk) in v.chunks_exact_mut(8).enumerate() {
        let word = if i % 2 == 0 { j } else { j % 16 };
        chunk.copy_from_slice(&xxh3_64(&((i << 24) + word as u64).to_le_bytes()).to_le_bytes());
    }
    v.into()
}

struct Lmdb {
    env: Environment,
    db: Database,
}
impl Lmdb {
    fn read(&self, points: &[(Bytes, u64)]) -> Result<Vec<Option<Bytes>>> {
        let txn = self.env.begin_ro_txn()?;
        points
            .iter()
            .map(|(k, _)| match txn.get(self.db, k) {
                Ok(bytes) => Ok(Some(Bytes::copy_from_slice(bytes))),
                Err(lmdb::Error::NotFound) => Ok(None),
                Err(e) => Err(e.into()),
            })
            .collect()
    }
}

enum Engine<'a> {
    Gravel(&'a ShardedDB),
    Direct(&'a Lmdb),
    Async(&'a Arc<Lmdb>),
}
impl Engine<'_> {
    async fn read(&self, points: &[(Bytes, u64)]) -> Result<Vec<Option<Bytes>>> {
        match self {
            Self::Gravel(db) => {
                if points.len() == 1 {
                    Ok(vec![db.get(&points[0].0, 0).await?])
                } else {
                    Ok(db.get_many(points).await?)
                }
            }
            Self::Direct(db) => db.read(points),
            Self::Async(db) => {
                let keys = points.to_vec();
                let db = Arc::clone(db);
                tokio::task::spawn_blocking(move || db.read(&keys)).await?
            }
        }
    }
}

async fn run(size: usize, quick: bool) -> Result<()> {
    let n = if quick { 256 } else { (320 << 20) / size };
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("gravel");
    let mut opts = ShardOptions::new(DBOptions::new(root, 4, 128 << 20, 8), 4);
    opts.shards = 16;
    opts.io = if std::env::args().any(|s| s == "--inline") {
        IoBackend::Inline
    } else if std::env::args().any(|s| s == "--ring") {
        IoBackend::IoUring
    } else {
        IoBackend::Positional
    };
    if std::env::args().any(|s| s == "--legacy-blocks") {
        opts.db.blocks = gravel::BlockOptions {
            target_bytes: usize::MAX,
            zstd_level: 3,
        };
    }
    eprintln!("Gravel {:?}, {:?}", opts.io, opts.db.blocks);
    let db = ShardedDB::open(opts.clone()).await?;
    let path = dir.path().join("lmdb");
    std::fs::create_dir(&path)?;
    let env = Environment::new().set_map_size(2usize << 30).open(&path)?;
    let handle = env.open_db(None)?;
    let lm = Arc::new(Lmdb { env, db: handle });
    let mut hashes = Vec::with_capacity(n);
    let step = (8 << 20) / size;
    for start in (0..n).step_by(step) {
        let mut batches: Vec<_> = (0..opts.shards).map(|_| WriteBatch::new()).collect();
        {
            let mut txn = lm.env.begin_rw_txn()?;
            for i in start..(start + step).min(n) {
                let k = key(i as u64);
                let v = value(i as u64, size);
                hashes.push(xxh3_64(&v));
                txn.put(handle, &k, &v, WriteFlags::empty())?;
                batches[db.shard_for(&k)].set(k, 0, v, None);
            }
            txn.commit()?;
        }
        for batch in batches {
            if !batch.is_empty() {
                db.update(batch).await?;
            }
        }
    }
    db.close().await?;
    let db = ShardedDB::open(opts).await?;
    let mut files = 0;
    let mut groups = 0;
    for shard in 0..16 {
        for run in db.run_stats(shard).await? {
            files += run.file_bytes;
            groups += run.group_bytes;
        }
    }
    let lm_size = std::fs::metadata(path.join("data.mdb"))?.len();
    for (case, width) in [("single", 1), ("batch", 64), ("repeat8", 64), ("miss", 64)] {
        let count = if quick {
            128
        } else {
            match size {
                256 => 16384,
                4096 => 8192,
                _ => 2048,
            }
        };
        let mut points = Vec::new();
        let mut checks = Vec::new();
        for j in 0..count {
            let pos = if case == "repeat8" {
                j / width * width + j % 8
            } else {
                j
            };
            let id = xxh3_64(&(pos as u64).to_le_bytes()) as usize % n;
            let miss = case == "miss";
            points.push((key((id + if miss { n } else { 0 }) as u64), 0));
            checks.push((!miss).then_some(hashes[id]));
        }
        let mut engines = [
            ("gravel", Engine::Gravel(&db)),
            ("lmdb_direct", Engine::Direct(&lm)),
            ("lmdb_async", Engine::Async(&lm)),
        ];
        for trial in 1..=if quick { 1 } else { 3 } {
            for (name, engine) in &engines {
                let mut times = Vec::with_capacity(count / width);

                for (batch, expected) in points
                    .chunks_exact(width)
                    .zip(checks.chunks_exact(width))
                    .take(128 / width)
                    .chain(points.chunks_exact(width).zip(checks.chunks_exact(width)))
                {
                    let begin = Instant::now();
                    let results = engine.read(batch).await?;
                    let ns = begin.elapsed().as_nanos();
                    assert_eq!(results.len(), expected.len());
                    for (v, want) in results.iter().zip(expected) {
                        assert_eq!(v.as_deref().map(xxh3_64), *want);
                    }
                    times.push(ns);
                }
                times.drain(..128 / width);
                let elapsed = times.iter().sum::<u128>();
                times.sort_unstable();
                let rate = count as u128 * 1_000_000_000 / elapsed;
                let (disk, heap) = if *name == "gravel" {
                    (files, groups)
                } else {
                    (lm_size, 0)
                };
                println!(
                    "{size},{case},{width},{trial},{name},{count},{disk},{heap},{rate},{},{}",
                    times[times.len() / 2],
                    times[times.len() * 99 / 100]
                );
            }
            engines.rotate_left(1);
        }
    }
    db.close().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--test");
    println!(
        "value_bytes,case,width,trial,engine,keys,file_bytes,group_bytes,keys_s,p50_ns,p99_ns"
    );
    for size in [256, 4096, 65536] {
        run(size, quick).await?;
    }
    Ok(())
}
