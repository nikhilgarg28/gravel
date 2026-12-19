use super::*;
use crate::{Compaction, Compression, DB, DBOptions, IndexResidency, Table, WriteBatch};

fn entry(i: u8, len: usize) -> Entry {
    (
        Bytes::from(vec![i; 32]),
        0,
        0,
        Value::Data {
            bytes: Bytes::from(vec![i; len]),
            expiry: None,
        },
    )
}

fn group(n: usize) -> Group {
    Group {
        header: GroupHeader {
            l2_offset: 0,
            count_and_layout: n as u8,
            frame_bytes: [0; 3],
        },
        fps: [0; 28],
    }
}

#[test]
fn compact_lanes_boundaries_collisions_and_corruption() -> anyhow::Result<()> {
    for mixed in [false, true] {
        for n in 1..=28 {
            let items: Vec<_> = (0..n as u8)
                .map(|i| entry(i, if mixed { i as usize * 5 } else { 64 }))
                .collect();
            let mut data = Vec::new();
            let wire = encode(&mut data, &items, 0)?.unwrap();
            assert_eq!(wire, [if mixed && n > 1 { VARIABLE } else { FIXED }, 32, 0]);
            let mut g = group(n);
            let mut frame = vec![0; 8];
            frame.extend_from_slice(&data);
            install(&mut g, wire, frame.len() as u64)?;
            assert_eq!(g.count() as usize, n);
            assert_eq!(frame_len(&g), frame.len());
            let map = Bytes::from(frame);
            let lanes = ((1u64 << (2 * n)) - 1) & 0x5555_5555_5555_5555;
            let decoded = decode(&map[8..], Some(&map), n, 0, |k, o| Some((k.to_vec(), o)))?;
            assert_eq!(decoded.len(), n);
            for (i, (k, _, _, v)) in items.iter().enumerate() {
                let Value::Data { bytes, .. } = v else {
                    unreachable!()
                };
                let Some(Value::Data {
                    bytes: hit,
                    expiry: None,
                }) = rows::selected(&map, &g, lanes).read(k, 0)?
                else {
                    panic!("missing lane")
                };
                assert_eq!(hit, *bytes);
                assert_eq!(decoded[i].0, (k.to_vec(), 0));
                let Value::Data { bytes: got, .. } = &decoded[i].1 else {
                    panic!("wrong kind")
                };
                assert_eq!(got, bytes);
                if !bytes.is_empty() {
                    assert_eq!(hit.as_ptr(), got.as_ptr());
                }
                assert!(get(&map, &g, lanes, k, 1)?.is_none());
            }
            let key = &items[n - 1].0;
            let lane = 1 << (2 * (n - 1));
            for pos in [map.len() - 1, hint(&g, n - 1)] {
                let mut corrupt = map.to_vec();
                corrupt[pos] ^= 1;
                assert!(get(&corrupt.into(), &g, lane, key, 0).is_err());
            }
            if wire[0] == VARIABLE {
                let mut bad = map.to_vec();
                bad[HEADER..HEADER + 2].copy_from_slice(&0u16.to_le_bytes());
                assert!(decode(&bad[8..], None, n, 0, |_, _| Some(())).is_err());
                assert!(get(&bad.into(), &g, 1, key, 0).is_err());
            }
            g.frame_bytes[0] -= 1;
            assert!(get(&map, &g, lane, key, 0).is_err());
        }
    }
    Ok(())
}

#[test]
fn selector_preserves_ordinary_rows_for_ineligible_fields() -> anyhow::Result<()> {
    let mut items = vec![entry(0, 4), entry(1, 4)];
    let mut out = Vec::new();
    for v in [
        Value::Tombstone,
        Value::Data {
            expiry: std::num::NonZeroU32::new(5),
            bytes: Bytes::new(),
        },
    ] {
        items[1].3 = v;
        assert_eq!(encode(&mut out, &items, 0)?, None);
    }
    items[1] = entry(1, 4);
    items[1].2 = 1;
    assert_eq!(encode(&mut out, &items, 0)?, None);
    items[1].2 = 0;
    items[1].0 = Bytes::from_static(b"short");
    assert_eq!(encode(&mut out, &items, 0)?, None);
    for e in &mut items {
        e.0 = Bytes::from(vec![0; 256]);
    }
    assert_eq!(encode(&mut out, &items, 0)?, None);
    assert_eq!(encode(&mut out, &[entry(1, 65536)], 0)?, None);
    assert!(out.is_empty());
    for wire in [
        [5, 0, 0],
        [FIXED, 32, 1],
        [SPLIT, 2, 0],
        [VARIABLE, 255, 0],
        [FIXED, 255, 0],
    ] {
        assert!(install(&mut group(2), wire, 80).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn mixed_v5_and_v7_repack_all_layouts() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, 8 << 20, 1);
    opts.compaction = Compaction::Manual;
    opts.blocks.compression = Compression::LegacyRows;
    opts.index_residency = IndexResidency::Full;
    let mut keys: Vec<_> = (0..85u64)
        .map(|i| Bytes::copy_from_slice(&i.to_le_bytes()))
        .collect();
    keys.sort_by_key(|k| utils::hash(k));
    let db = DB::open(opts.clone()).await?;
    let mut b = WriteBatch::new();
    b.put(keys[0].clone(), "previous".into());
    b.put(keys[1].clone(), "removed".into());
    db.update(b).await?;
    db.flush().await?;
    drop(db);
    opts.blocks.compression = Compression::RawRows;
    // SAFETY: private immutable runs in this test's temporary directory.
    let db = unsafe { DB::open_mmap(opts.clone()).await? };
    assert_eq!(db.get(&keys[0], 0).await?, Some("previous".into()));
    let mut b = WriteBatch::new();
    // The first two full groups are fixed and variable compact. The next
    // is a repeated list. A nonzero ordinal forces a raw tail group.
    for (i, k) in keys[..56].iter().enumerate() {
        b.put(
            k.clone(),
            Bytes::from(vec![i as u8; if i < 28 { 64 } else { i }]),
        );
    }
    for i in 0..28 {
        b.set(keys[56].clone(), i, "same".into(), None);
    }
    b.set(keys[57].clone(), 9, "tail".into(), None);
    db.update(b).await?;
    db.flush().await?;
    let pinned = db.get(&keys[0], 0).await?.unwrap();
    db.compact().await?;
    let stats = db.run_stats().await;
    assert_eq!(stats.len(), 1);
    let raw = std::fs::read(dir.path().join(format!("{}.index.grvl", stats[0].id)))?;
    assert_eq!(raw[raw.len() - 76], 7);
    assert_eq!(
        [raw[0], raw[64], raw[128], raw[192]],
        [FIXED, VARIABLE, SPLIT, 1]
    );
    drop(db);
    for policy in [
        IndexResidency::Full,
        IndexResidency::Bottommost,
        IndexResidency::Offsets { min_level: 0 },
        IndexResidency::Paged { min_level: 0 },
    ] {
        opts.index_residency = policy;
        for mmap in [true, false] {
            // SAFETY: as above, no external writers.
            let db = if mmap {
                unsafe { DB::open_mmap(opts.clone()).await? }
            } else {
                DB::open(opts.clone()).await?
            };
            for (i, k) in keys[..56].iter().enumerate() {
                let expected = Bytes::from(vec![i as u8; if i < 28 { 64 } else { i }]);
                assert_eq!(db.get(k, 0).await?, Some(expected.clone()));
                assert_eq!(db.scan(k, 0, 1, None).await?, vec![(0, expected)]);
            }
            assert_eq!(db.scan(&keys[56], 0, 27, None).await?.len(), 28);
            assert_eq!(db.get(&keys[56], 21).await?, Some("same".into()));
            assert_eq!(db.get(&keys[57], 9).await?, Some("tail".into()));
        }
    }
    assert_eq!(pinned, vec![0; 64]);
    Ok(())
}

#[tokio::test]
async fn checked_frames_and_indexes_reject_damage() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = DBOptions::new(dir.path().into(), 4, 8 << 20, 1);
    opts.blocks.compression = Compression::RawRows;
    let db = DB::open(opts.clone()).await?;
    let key = Bytes::from_static(b"key");
    let mut b = WriteBatch::new();
    b.put(key.clone(), Bytes::from_static(b"value"));
    db.update(b).await?;
    db.flush().await?;
    let run = db.run_stats().await[0];
    drop(db);
    let data = dir.path().join(format!("{}.data.grvl", run.id));
    let index = dir.path().join(format!("{}.index.grvl", run.id));
    let clean = std::fs::read(&data)?;
    let mut broken = clean.clone();
    *broken.last_mut().unwrap() ^= 1;
    std::fs::write(&data, broken)?;
    for policy in [
        IndexResidency::Full,
        IndexResidency::Bottommost,
        IndexResidency::Offsets { min_level: 0 },
        IndexResidency::Paged { min_level: 0 },
    ] {
        opts.index_residency = policy;
        // SAFETY: the private file is unchanged while mapped.
        let db = unsafe { DB::open_mmap(opts.clone()).await? };
        assert!(db.get(&key, 0).await.is_err());
        assert!(db.scan(&key, 0, 0, None).await.is_err());
    }
    std::fs::write(&data, clean)?;
    let original = std::fs::read(&index)?;
    for (position, byte) in [(0, 255), (1, 99), (7, 33)] {
        let mut bad = original.clone();
        bad[position] = byte;
        let end = bad.len() - 4;
        let crc = crc32fast::hash(&bad[..end]);
        bad[end..].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&index, bad)?;
        assert!(DB::open(opts.clone()).await.is_err());
    }
    Ok(())
}

#[test]
fn exact_offset_limit_and_rejected_split_leave_valid_output() -> anyhow::Result<()> {
    // Six directory bytes, two checksums, two 32-byte keys.
    let mut pair = [entry(0, 0), entry(1, 65535 - 6 - 8 - 64)];
    let mut out = Vec::new();
    let wire = encode(&mut out, &pair, 0)?.unwrap();
    assert_eq!(wire, [VARIABLE, 32, 0]);
    assert_eq!(out.len(), 4 + 65535);
    assert_eq!(decode(&out, None, 2, 0, |_, _| Some(())).unwrap().len(), 2);
    out.clear();
    pair[1] = entry(1, 65536 - 6 - 8 - 64);
    assert!(encode(&mut out, &pair, 0)?.is_none());
    assert!(out.is_empty());

    // Distinct large payloads make the column savings too small. The
    // ordinary row writer must get a clean buffer after trying columns.
    let mut list = Vec::new();
    for i in 0..8 {
        let mut e = entry(i, 512);
        e.0 = Bytes::from_static(b"k");
        e.2 = u64::from(i);
        list.push(e);
    }
    assert_eq!(encode(&mut out, &list, 0)?, None);
    assert!(out.is_empty());
    Ok(())
}

/// Isolate checksum and row selection from EF, paging, owner scheduling and I/O.
#[test]
#[ignore = "release CPU and streaming reference"]
fn frame_costs() -> anyhow::Result<()> {
    use std::{hint::black_box, time::Instant};
    let items: Vec<_> = (0..28).map(|i| entry(i, 64)).collect();
    let mut data = Vec::new();
    let wire = encode(&mut data, &items, 0)?.unwrap();
    let mut frame = Vec::from((data.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(&data).to_le_bytes());
    frame.extend_from_slice(&data);
    let map = Bytes::from(frame);
    let mut g = group(28);
    install(&mut g, wire, map.len() as u64)?;
    let stream = vec![0x5a_u8; 384 << 20];
    for trial in 0..9 {
        let now = Instant::now();
        black_box(xxhash_rust::xxh3::xxh3_64(black_box(&stream)));
        let rate = stream.len() as f64 / now.elapsed().as_nanos() as f64;
        let mut times = [0.; 4];
        for i in 0..4 {
            let mode = (trial + i) % 4;
            let now = Instant::now();
            const N: usize = 200000;
            for j in 0..N {
                let lane = black_box(j % 28);
                let k = black_box(&items[lane].0);
                let frame = black_box(&map);
                match mode {
                    0 => {
                        black_box(payload(frame)?);
                    }
                    1 | 2 => {
                        let body = if mode == 1 {
                            &frame[8..]
                        } else {
                            payload(frame)?
                        };
                        black_box(decode(body, Some(frame), 28, 0, |key, _| {
                            (key == k.as_ref()).then_some(())
                        })?);
                    }
                    _ => {
                        black_box(get(frame, black_box(&g), 1 << (2 * lane), k, 0)?);
                    }
                }
            }
            times[mode] = now.elapsed().as_nanos() as f64 / N as f64;
        }
        println!("trial={trial} stream_GB_s={rate:.2} crc_scan_both_lane_ns={times:?}");
    }
    Ok(())
}
