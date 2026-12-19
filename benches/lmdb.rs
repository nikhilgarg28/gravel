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
    Owner(&'a ShardedDB),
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
            Self::Owner(db) => {
                let client = db.shard(db.shard_for(&points[0].0))?;
                let owned = points.to_vec();
                Ok(client
                    .read_on_owner(async move |reader| {
                        let mut out = Vec::with_capacity(owned.len());
                        for (k, o) in owned {
                            out.push(reader.get(&k, o).await?);
                        }
                        Ok(out)
                    })
                    .await?)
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

// Four independent calling threads also let LMDB use four native readers.
// Hold replies until all clients finish so verification stays outside the clock.
fn parallel(
    engine: &Engine<'_>,
    points: &[(Bytes, u64)],
    checks: &[Option<u64>],
    width: usize,
) -> Result<(Vec<u128>, u128)> {
    let gate = std::sync::Barrier::new(4);
    let rt = tokio::runtime::Handle::current();
    assert_eq!(points.len() % (4 * width), 0);
    let results = std::thread::scope(|scope| {
        let clients: Vec<_> = points
            .chunks_exact(points.len() / 4)
            .map(|chunk| {
                let (rt, gate) = (&rt, &gate);
                scope.spawn(move || -> Result<_> {
                    let mut replies = Vec::with_capacity(chunk.len() / width);
                    gate.wait();
                    let start = Instant::now();
                    rt.block_on(async {
                        for batch in chunk.chunks_exact(width) {
                            let now = Instant::now();
                            let values = engine.read(batch).await?;
                            replies.push((now.elapsed().as_nanos(), values));
                        }
                        Ok::<_, anyhow::Error>(())
                    })?;
                    Ok((start, Instant::now(), replies))
                })
            })
            .collect();
        clients
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Result<Vec<_>>>()
    })?;
    let start = results.iter().map(|r| r.0).min().unwrap();
    let end = results.iter().map(|r| r.1).max().unwrap();
    let mut times = Vec::new();
    for ((ns, values), expected) in results
        .into_iter()
        .flat_map(|r| r.2)
        .zip(checks.chunks_exact(width))
    {
        assert_eq!(values.len(), width);
        for (v, want) in values.iter().zip(expected) {
            assert_eq!(v.as_deref().map(xxh3_64), *want);
        }
        times.push(ns);
    }
    assert_eq!(times.len() * width, points.len());
    Ok((times, (end - start).as_nanos()))
}

async fn open(opts: ShardOptions) -> Result<ShardedDB> {
    if std::env::args().any(|s| s == "--mmap") {
        // SAFETY: this benchmark owns a private temporary directory. No
        // published data file is ever modified or truncated in place.
        unsafe { ShardedDB::open_mmap(opts).await }
    } else {
        ShardedDB::open(opts).await
    }
}

async fn run(size: usize, quick: bool) -> Result<()> {
    let concurrent = std::env::args().any(|s| s == "--parallel");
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
            ..Default::default()
        };
    }
    for arg in std::env::args() {
        match arg.as_str() {
            "--raw" => opts.db.blocks.compression = gravel::Compression::Raw,
            "--adaptive" => opts.db.blocks.compression = gravel::Compression::Adaptive,
            _ => {}
        }
        if let Some(bytes) = arg.strip_prefix("--block-bytes=") {
            opts.db.blocks.target_bytes = bytes.parse()?;
        }
        if let Some(level) = arg.strip_prefix("--zstd-level=") {
            opts.db.blocks.zstd_level = level.parse()?;
        }
    }
    eprintln!(
        "Gravel {:?}, {:?}, parallel={concurrent}",
        opts.io, opts.db.blocks
    );
    let db = open(opts.clone()).await?;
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
    let db = open(opts).await?;
    let mut files = 0;
    let mut groups = 0;
    for shard in 0..16 {
        for run in db.run_stats(shard).await? {
            files += run.file_bytes;
            groups += run.group_bytes;
        }
    }
    let lm_size = std::fs::metadata(path.join("data.mdb"))?.len();
    let mut cases = vec![("single", 1), ("batch", 64), ("repeat8", 64), ("miss", 64)];
    let mut by_shard = vec![Vec::new(); 16];
    if std::env::args().any(|a| a == "--owner") {
        for i in 0..n {
            by_shard[db.shard_for(&key(i as u64))].push(i);
        }
        by_shard.retain(|group| !group.is_empty());
        cases.push(("owner", 64));
    }
    for (case, width) in cases {
        let count = if quick {
            256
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
            let hash = xxh3_64(&(pos as u64).to_le_bytes()) as usize;
            let id = if case == "owner" {
                let bucket = &by_shard[j / width % by_shard.len()];
                bucket[hash % bucket.len()]
            } else {
                hash % n
            };
            let miss = case == "miss";
            points.push((key((id + if miss { n } else { 0 }) as u64), 0));
            checks.push((!miss).then_some(hashes[id]));
        }
        let mut engines = vec![
            ("gravel", Engine::Gravel(&db)),
            ("lmdb_direct", Engine::Direct(&lm)),
            ("lmdb_async", Engine::Async(&lm)),
        ];
        if case == "owner" {
            engines.push(("gravel_owner", Engine::Owner(&db)));
        }
        for trial in 1..=if quick {
            1
        } else if case == "owner" {
            8
        } else if case == "batch" {
            9
        } else {
            3
        } {
            for (name, engine) in &engines {
                let (mut times, elapsed) = if concurrent {
                    for batch in points[..128].chunks_exact(width) {
                        engine.read(batch).await?;
                    }
                    parallel(engine, &points, &checks, width)?
                } else {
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
                    (times, elapsed)
                };
                times.sort_unstable();
                let rate = count as u128 * 1_000_000_000 / elapsed;
                let (disk, heap) = if name.starts_with("gravel") {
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

// Time publication of a single preloaded memtable. Keep WAL insertion,
// fixture generation and readback outside the measured interval.
async fn flush_sweep(quick: bool) -> Result<()> {
    let count = if quick { 256 } else { 16_384 };
    let rows: Vec<_> = (0..count).map(|i| (key(i), value(i, 4096))).collect();
    let mut policies = [(16, 1), (16, 3), (16, -2), (4, 1), (64, 1)];
    println!("target_kib,zstd_level,trial,value_bytes,records,flush_ns,file_bytes,group_bytes");
    for trial in 1..=if quick { 1 } else { 5 } {
        for (target, level) in policies {
            let dir = tempfile::tempdir()?;
            let mut opts = DBOptions::new(dir.path().into(), 4, 128 << 20, 8);
            opts.blocks = gravel::BlockOptions {
                target_bytes: target << 10,
                zstd_level: level,
                ..Default::default()
            };
            let db = gravel::DB::open(opts).await?;
            for chunk in rows.chunks(1024) {
                let mut batch = WriteBatch::new();
                for (k, v) in chunk {
                    batch.set(k.clone(), 0, v.clone(), None);
                }
                db.update(batch).await?;
            }
            assert!(db.run_stats().await.is_empty());
            let start = Instant::now();
            db.flush().await?;
            let ns = start.elapsed().as_nanos();
            let stats = db.run_stats().await;
            assert_eq!(stats.len(), 1);
            let run = &stats[0];
            for (k, v) in rows.iter().step_by(251) {
                assert_eq!(db.get(k, 0).await?.as_ref(), Some(v));
            }
            println!(
                "{target},{level},{trial},4096,{count},{ns},{},{}",
                run.file_bytes, run.group_bytes
            );
        }
        policies.rotate_left(1);
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--test");
    if std::env::args().any(|s| s == "--flush-sweep") {
        return flush_sweep(quick).await;
    }
    println!(
        "value_bytes,case,width,trial,engine,keys,file_bytes,group_bytes,keys_s,p50_ns,p99_ns"
    );
    for size in [256, 4096, 65536] {
        run(size, quick).await?;
    }
    Ok(())
}
