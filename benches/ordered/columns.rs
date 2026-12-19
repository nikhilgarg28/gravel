//! Use the real writer, compactor, reopen path and owner callback.
use super::*;

pub(super) async fn compare(quick: bool, lists: bool, mixed: bool) -> Result<()> {
    let size = if lists { 256 } else { 64 };
    let per = if lists { 128 } else { 1 };
    let n = if quick {
        8192
    } else if lists {
        1280 << 10
    } else {
        3 << 20
    };
    let dir = tempfile::tempdir()?;
    let mut stores = Vec::new();
    let layouts = [
        ("rows", Compression::RawRows),
        ("columns", Compression::Columns),
        ("hybrid", Compression::Hybrid),
    ];
    let mut loading = Vec::new();
    for (name, codec) in layouts {
        let mut opts = ShardOptions::new(DBOptions::new(dir.path().join(name), 4, 1 << 30, 64), 1);
        opts.shards = 1;
        opts.io = IoBackend::Positional;
        opts.db.blocks.compression = codec;
        opts.db.compaction = Compaction::Manual;
        opts.db.index_residency = IndexResidency::Full;
        loading.push((name, open(opts.clone()).await?, opts, 0u128, 0u128));
    }
    // Interleave identical input batches and alternate publication order.
    for run in 0..8 {
        let end = (run + 1) * (n / 8);
        for from in (run * (n / 8)..end).step_by(8192) {
            let rows: Vec<_> = (from..end.min(from + 8192))
                .map(|i| (key(i / per), (i % per) as u64, value(i, size, mixed)))
                .collect();
            for (_, db, _, updates, _) in &mut loading {
                let mut b = WriteBatch::new();
                for (k, o, v) in &rows {
                    b.set(k.clone(), *o, v.clone(), None);
                }
                let t = Instant::now();
                db.update(b).await?;
                *updates += t.elapsed().as_nanos();
            }
        }
        for (_, db, _, _, flush) in &mut loading {
            let t = Instant::now();
            db.flush().await?;
            *flush += t.elapsed().as_nanos();
        }
        loading.rotate_left(1);
    }
    for (layout, db, opts, updates, flush) in loading {
        assert_eq!(db.run_stats(0).await?.len(), 8);
        let t = Instant::now();
        db.compact().await?;
        let compact = t.elapsed().as_nanos();
        db.close().await?;
        let db = open(opts).await?;
        let stats = db.run_stats(0).await?;
        assert_eq!(stats.len(), 1);
        let index = stats[0].index_bytes;
        let disk = stats[0].file_bytes;
        eprintln!("{layout} {n} records, {disk} file bytes");
        stores.push((
            Store {
                db,
                layout,
                index,
                disk,
            },
            updates,
            flush,
            compact,
        ));
    }
    assert!(stores.iter().all(|s| s.0.index == stores[0].0.index));
    println!(
        "value_bytes,mixed,per_key,rows,layout,updates_ns,flush_ns,compact_ns,index_bytes,file_bytes,trial,case,queries,elapsed_ns,queries_s"
    );
    let mut cases = vec!["point", "batch"];
    if lists {
        cases.push("scan");
    }
    for trial in 0..=if quick { 1 } else { 7 } {
        for &case in &cases {
            let width = if case == "scan" { 16 } else { 1 };
            let count = if quick {
                128
            } else if width == 1 {
                32768
            } else {
                4096
            };
            let ids: Vec<_> = (0..count)
                .map(|j| {
                    let h = xxh3_64(&((trial * count + j) as u64).to_le_bytes()) as usize;
                    (h % (n / per)) * per + (h / (n / per)) % (per + 1 - width)
                })
                .collect();
            let points: Vec<_> = ids
                .iter()
                .map(|i| (key(i / per), (i % per) as u64))
                .collect();
            let want: Vec<_> = ids
                .iter()
                .flat_map(|&i| (i..i + width).map(move |j| Some(value(j, size, mixed))))
                .collect();
            for (s, updates, flush, compact) in &stores {
                let input = points.clone();
                let (ns, results) =
                    s.db.shard(0)?
                        .read_on_owner(async move |r| {
                            let t = Instant::now();
                            let out = if case == "batch" {
                                r.get_many(&input).await?
                            } else {
                                let mut items = Vec::with_capacity(input.len() * width);
                                for (k, o) in &input {
                                    if width == 1 {
                                        items.push(r.get(k, *o).await?);
                                    } else {
                                        let rows = r.scan(k, *o, *o + 15, None).await?;
                                        items.extend(rows.into_iter().map(|(_, v)| Some(v)));
                                    }
                                }
                                items
                            };
                            Ok((t.elapsed().as_nanos(), out))
                        })
                        .await?;
                assert_eq!(results, want);
                if trial > 0 {
                    println!(
                        "{size},{mixed},{per},{n},{},{updates},{flush},{compact},{},{},{trial},{case},{count},{ns},{}",
                        s.layout,
                        s.index,
                        s.disk,
                        count as u128 * 1_000_000_000 / ns
                    );
                }
            }
            stores.rotate_left(1);
        }
        if lists {
            stores.rotate_left(1);
        }
    }
    for (s, ..) in stores {
        s.db.close().await?;
    }
    Ok(())
}

// Compare actual automatic promotion over the same 16 flushes.
pub(super) async fn fan(quick: bool) -> Result<()> {
    let n = if quick { 64 } else { 8192 };
    let mut order = [8, 16];
    println!("trial,fan_in,rows_per_flush,flush,live_runs,updates_ns,flush_ns,live_bytes");
    for trial in 1..=if quick { 1 } else { 5 } {
        for fan_in in order {
            let dir = tempfile::tempdir()?;
            let mut opts = DBOptions::new(dir.path().into(), 4, 32 << 20, 16);
            opts.blocks.compression = Compression::RawRows;
            opts.index_residency = IndexResidency::Full;
            opts.compaction = Compaction::Tiered {
                fan_in,
                max_input_bytes: 512 << 20,
            };
            // SAFETY: exclusive temporary directory owned for this trial.
            let db = unsafe { gravel::DB::open_mmap(opts).await? };
            for run in 1..=16 {
                let mut b = WriteBatch::new();
                for i in (run - 1) * n..run * n {
                    b.put(key(i), value(i, 64, true));
                }
                let t = Instant::now();
                db.update(b).await?;
                let updates = t.elapsed().as_nanos();
                let t = Instant::now();
                db.flush().await?;
                let ns = t.elapsed().as_nanos();
                let stats = db.run_stats().await;
                assert_eq!(stats.iter().filter(|s| s.level == 1).count(), run / fan_in);
                assert_eq!(stats.len(), run / fan_in + run % fan_in);
                let bytes: u64 = stats.iter().map(|s| s.file_bytes).sum();
                println!(
                    "{trial},{fan_in},{n},{run},{},{updates},{ns},{bytes}",
                    stats.len()
                );
            }
            for i in (0..16 * n).step_by(n) {
                assert_eq!(db.get(&key(i), 0).await?, Some(value(i, 64, true)));
            }
        }
        order.reverse();
    }
    Ok(())
}
