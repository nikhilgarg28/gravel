//! One immutable fixture copied before reopening under each policy.
use super::*;
use gravel::{Compaction, IndexResidency, ResidentIndex};
use std::{fs, path::Path};

fn copy_tree(from: &Path, to: &Path) -> Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let dest = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &dest)?;
        } else {
            fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

struct Sample {
    io: u64,
    usage: libc::rusage,
    start: Instant,
}
impl Sample {
    fn now() -> Result<Self> {
        let io = fs::read_to_string("/proc/thread-self/io")?
            .lines()
            .find_map(|line| line.strip_prefix("read_bytes: "))
            .ok_or_else(|| anyhow::anyhow!("missing read_bytes"))?
            .parse()?;
        let mut usage = std::mem::MaybeUninit::uninit();
        // SAFETY: the kernel initializes the entire rusage on success.
        let usage = unsafe {
            if libc::getrusage(libc::RUSAGE_THREAD, usage.as_mut_ptr()) != 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            usage.assume_init()
        };
        Ok(Self {
            io,
            usage,
            start: Instant::now(),
        })
    }
    fn cpu_us(&self) -> i64 {
        let u = &self.usage;
        ((u.ru_utime.tv_sec + u.ru_stime.tv_sec) * 1_000_000
            + u.ru_utime.tv_usec
            + u.ru_stime.tv_usec) as _
    }
    fn finish(self) -> Result<String> {
        let ns = self.start.elapsed().as_nanos();
        let end = Self::now()?;
        Ok(format!(
            "{ns},{},{},{},{}",
            end.cpu_us() - self.cpu_us(),
            end.usage.ru_minflt - self.usage.ru_minflt,
            end.usage.ru_majflt - self.usage.ru_majflt,
            end.io - self.io
        ))
    }
}

// Limit cache advice to this fixture’s files after closing the writer.
// It is only a hint. Check the measured read_bytes and major faults.
fn discard(path: &Path) -> Result<()> {
    use std::os::fd::AsRawFd;
    let file = fs::File::open(path)?;
    file.sync_all()?;
    // SAFETY: the descriptor stays open for the duration of the call.
    let error = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    if error != 0 {
        return Err(std::io::Error::from_raw_os_error(error).into());
    }
    Ok(())
}

pub(super) async fn compare(quick: bool, mixed: bool, cold: bool) -> Result<()> {
    let fixture = if mixed { "mixed" } else { "fixed" };
    let n: usize = if quick { 16384 } else { 3 << 20 };
    let queries = if quick {
        256
    } else if cold {
        1024
    } else {
        32768
    };
    let payload = |i| value(i, if mixed { 56 + 8 * (i % 3) } else { 64 });
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("lmdb");
    fs::create_dir(&path)?;
    let env = Environment::new().set_map_size(2usize << 30).open(&path)?;
    let handle = env.open_db(None)?;
    let source = dir.path().join("full");
    let mut opts = ShardOptions::new(DBOptions::new(source.clone(), 4, 1 << 30, 64), 1);
    opts.shards = 1;
    opts.io = IoBackend::Positional;
    opts.db.compaction = Compaction::Manual;
    opts.db.wal_fsync_interval_ms = None;
    let db = open(opts.clone()).await?;
    for run in 0..8 {
        let end = (run + 1) * n / 8;
        for start in (run * n / 8..end).step_by(8192) {
            let mut b = WriteBatch::new();
            {
                let mut txn = env.begin_rw_txn()?;
                for i in start..end.min(start + 8192) {
                    let k = key(i);
                    let v = payload(i);
                    txn.put(handle, &k, &v, WriteFlags::empty())?;
                    b.put(k, v);
                }
                txn.commit()?;
            }
            db.update(b).await?;
        }
        db.flush().await?;
    }
    db.compact().await?;
    db.close().await?;
    let (env, handle) = if cold {
        drop(env);
        discard(&path.join("data.mdb"))?;
        let env = Environment::new().set_map_size(2usize << 30).open(&path)?;
        let handle = env.open_db(None)?;
        (env, handle)
    } else {
        (env, handle)
    };
    let lm_file = fs::metadata(path.join("data.mdb"))?.len();
    let mut dbs = Vec::new();
    let mut paths = Vec::new();
    for (name, policy, expected) in [
        (
            "offsets",
            IndexResidency::Offsets { min_level: 0 },
            ResidentIndex::Offsets,
        ),
        ("mapped", IndexResidency::Bottommost, ResidentIndex::Mapped),
        ("full", IndexResidency::Full, ResidentIndex::Full),
    ] {
        opts.db.data_dir = dir.path().join(name);
        if name != "full" {
            copy_tree(&source, &opts.db.data_dir)?;
        }
        if cold {
            for entry in fs::read_dir(opts.db.data_dir.join("shard-00000"))? {
                let entry = entry?;
                if entry.file_name().to_string_lossy().ends_with(".data.grvl") {
                    discard(&entry.path())?;
                }
            }
        }
        opts.db.index_residency = policy;
        let db = open(opts.clone()).await?;
        let stats = db.run_stats(0).await?;
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].index, expected);
        paths.extend([(dbs.len(), "point"), (dbs.len(), "window")]);
        dbs.push((name, db, stats[0]));
    }
    paths.extend([(dbs.len(), "borrow"), (dbs.len(), "copy")]);
    println!(
        "fixture,rows,domain,engine,path,trial,queries,elapsed_ns,cpu_us,minor,major,read_bytes,file_bytes,index_bytes,group_bytes"
    );
    if cold {
        paths.retain(|&(_, path)| matches!(path, "point" | "borrow"));
    }
    let domains = [n, 1024];
    for &domain in &domains[..if cold { 1 } else { 2 }] {
        for trial in usize::from(cold)..=if quick || cold { 1 } else { 16 } {
            let ids: Vec<_> = (0..queries)
                .map(|i| xxh3_64(&((trial * queries + i) as u64).to_le_bytes()) as usize % domain)
                .collect();
            let keys: Vec<_> = ids.iter().map(|&i| (key(i), 0u64)).collect();
            let want: Vec<_> = ids.iter().map(|&i| Some(payload(i))).collect();
            for &(j, path) in &paths {
                let (name, ns, file, index, groups) = if let Some((name, db, stats)) = dbs.get(j) {
                    let pts = keys.clone();
                    let (ns, got) = db
                        .shard(0)?
                        .read_on_owner(async move |r| {
                            let t = Sample::now()?;
                            let got = if path == "window" {
                                r.get_many(&pts).await?
                            } else {
                                let mut out = Vec::with_capacity(pts.len());
                                for (k, o) in &pts {
                                    out.push(r.get(k, *o).await?);
                                }
                                out
                            };
                            Ok((t.finish()?, got))
                        })
                        .await?;
                    assert_eq!(got, want);
                    (
                        *name,
                        ns,
                        stats.file_bytes,
                        stats.index_bytes,
                        stats.group_bytes,
                    )
                } else {
                    let t = Sample::now()?;
                    let txn = env.begin_ro_txn()?;
                    let ns = if path == "borrow" {
                        let mut out = Vec::with_capacity(keys.len());
                        for (k, _) in &keys {
                            out.push(txn.get(handle, k)?);
                        }
                        let elapsed = t.finish()?;
                        assert!(out.iter().zip(&want).all(|(a, b)| Some(*a) == b.as_deref()));
                        elapsed
                    } else {
                        let mut out = Vec::with_capacity(keys.len());
                        for (k, _) in &keys {
                            out.push(Some(Bytes::copy_from_slice(txn.get(handle, k)?)));
                        }
                        let elapsed = t.finish()?;
                        assert_eq!(out, want);
                        elapsed
                    };
                    ("lmdb", ns, lm_file, 0, 0)
                };
                if trial > 0 {
                    let path = if cold { "cold" } else { path };
                    println!(
                        "{fixture},{n},{domain},{name},{path},{trial},{queries},{ns},{file},{index},{groups}"
                    );
                }
            }
            paths.rotate_left(1);
        }
    }
    for (_, db, _) in dbs {
        db.close().await?;
    }
    Ok(())
}
