//! Component timings after the fingerprint match. Run explicitly in release mode.
use super::*;
use crate::{BlockOptions, Compression};
use std::{hint::black_box, time::Instant};
use xxhash_rust::xxh3::xxh3_64;

type Entry = (Bytes, u64, u64, Value);

fn entries(mixed: bool) -> Vec<Entry> {
    (0..28u8)
        .map(|i| {
            let len = if mixed { 56 + 8 * (i as usize % 3) } else { 64 };
            (
                Bytes::from(vec![i; 32]),
                0,
                0,
                Value::Data {
                    bytes: Bytes::from(vec![i; len]),
                    expiry: None,
                },
            )
        })
        .collect()
}

struct Fixture {
    groups: Vec<Group>,
    map: Bytes,
}

impl Fixture {
    async fn build(entries: &[Entry], mode: Compression, count: usize) -> Self {
        let file = tempfile::tempfile().unwrap();
        let mut out = BufWriter::with_capacity(256 << 10, File::from_std(file));
        let mut encoder = Encoder::new(BlockOptions {
            compression: mode,
            ..Default::default()
        })
        .unwrap();
        let mut groups = Vec::with_capacity(count);
        let mut offset = 0;
        for _ in 0..count {
            let (size, layout) = encoder.write(&mut out, entries, offset).await.unwrap();
            let mut g = Group {
                header: GroupHeader {
                    l2_offset: offset,
                    count_and_layout: entries.len() as u8,
                    frame_bytes: [0; 3],
                },
                fps: [0; 28],
            };
            offset += size as u32;
            if mode == Compression::RawRows {
                compact::install(&mut g, layout, offset as u64).unwrap();
            } else if mode == Compression::LegacyRows {
                rows::set_layout(&mut g, layout[0], offset as u64).unwrap();
            } else {
                g.frame_bytes.copy_from_slice(&size.to_le_bytes()[..3]);
            }
            groups.push(g);
        }
        Self::finish(groups, out).await
    }
    async fn finish(groups: Vec<Group>, mut out: BufWriter<File>) -> Self {
        out.flush().await.unwrap();
        let file = out.into_inner().into_std().await;
        // SAFETY: the unlinked private fixture is immutable from here on.
        let map = Bytes::from_owner(unsafe { memmap2::Mmap::map(&file).unwrap() });
        Self { groups, map }
    }
}

fn measure<T>(
    name: &str,
    trial: usize,
    trace: &[(usize, usize)],
    mut f: impl FnMut(usize, usize) -> T,
) {
    let t = Instant::now();
    for &(g, i) in trace {
        black_box(f(g, i));
    }
    let ns = t.elapsed().as_nanos();
    if trial > 0 {
        println!("{name},{trial},{},{ns}", trace.len());
    }
}

#[tokio::test]
#[ignore = "release profile, ~1.2 GiB of temporary files"]
async fn matched_lane() {
    println!("fixture,scope,path,trial,hits,elapsed_ns");
    for mixed in [false, true] {
        let entries = entries(mixed);
        let fixture = if mixed { "mixed" } else { "fixed" };
        // Keep query keys hot. Only the frame and group addresses vary.
        let count = 1 << 17;
        let raw = Fixture::build(&entries, Compression::LegacyRows, count).await;
        let hybrid = Fixture::build(&entries, Compression::Hybrid, count).await;
        let compact = Fixture::build(&entries, Compression::RawRows, count).await;
        let map = &hybrid.map;
        let p = payload(map, &hybrid.groups[0]).unwrap();
        let (meta, body) = sections(p, 28, 0).unwrap();
        let view = BlockView::open(p, 28, 0).unwrap();
        assert!(Simple::parse(meta, 28).unwrap().is_some());
        for (i, (k, _, _, v)) in entries.iter().enumerate() {
            let lanes = 1 << (2 * i);
            for hit in [
                rows::selected(&compact.map, &compact.groups[0], lanes).read(k, 0),
                rows::selected(&raw.map, &raw.groups[0], lanes).read(k, 0),
                get(map, &hybrid.groups[0], lanes, k, 0),
                lookup(BlockView::open(p, 28, 0).unwrap(), map, lanes, k, 0),
            ] {
                assert_eq!(value(&hit.unwrap().unwrap()), value(v));
            }
        }
        let mut phases = [
            "metadata_crc",
            "parse",
            "open",
            "row",
            "row_crc",
            "crc128",
            "stock_crc",
            "stock_row_crc",
            "fast_row_crc",
        ];
        let mut paths = ["rows", "hybrid", "simple", "compact"];
        for trial in 0..=9 {
            let trace: Vec<_> = (0..65536)
                .map(|i| {
                    let h = xxh3_64(&((trial * 65536 + i) as u64).to_le_bytes()) as usize;
                    (h % count, (h / count) % 28)
                })
                .collect();
            for phase in phases {
                let name = format!("{fixture},component,{phase}");
                let clock = |f: &mut dyn FnMut(usize, usize)| measure(&name, trial, &trace, f);
                match phase {
                    "stock_crc" => clock(&mut |_, _| {
                        black_box(crc32fast::hash(black_box(meta)));
                    }),
                    "stock_row_crc" => clock(&mut |_, _| {
                        black_box(crc32fast::hash(black_box(&body[..96])));
                    }),
                    "fast_row_crc" => clock(&mut |_, _| {
                        black_box(crc::hash(black_box(&body[..96])));
                    }),
                    "metadata_crc" => clock(&mut |_, _| {
                        black_box(crc::hash(black_box(meta)));
                    }),
                    "crc128" => clock(&mut |_, _| {
                        black_box(crc32fast::hash(black_box(&p[6..134])));
                    }),
                    "parse" => clock(&mut |_, _| {
                        black_box(BlockView::parse(black_box(meta), body, 28).unwrap());
                    }),
                    "open" => clock(&mut |_, _| {
                        black_box(BlockView::open(black_box(p), 28, 0).unwrap());
                    }),
                    _ => clock(&mut |_, i| {
                        black_box(
                            black_box(&view)
                                .row(i, Some(map), phase == "row_crc", |k, o| {
                                    (k == entries[i].0.as_ref() && o == 0).then_some(())
                                })
                                .unwrap()
                                .unwrap(),
                        );
                    }),
                }
            }
            phases.rotate_left(1);
            for (scope, mask) in [("hot", 0), ("random", count - 1)] {
                for path in paths {
                    let name = format!("{fixture},{scope},{path}");
                    match path {
                        "compact" => measure(&name, trial, &trace, |g, i| {
                            rows::selected(&compact.map, &compact.groups[g & mask], 1 << (2 * i))
                                .read(&entries[i].0, 0)
                                .unwrap()
                                .unwrap()
                        }),
                        "rows" => measure(&name, trial, &trace, |g, i| {
                            rows::selected(&raw.map, &raw.groups[g & mask], 1 << (2 * i))
                                .read(&entries[i].0, 0)
                                .unwrap()
                                .unwrap()
                        }),
                        "hybrid" => measure(&name, trial, &trace, |g, i| {
                            let g = &hybrid.groups[g & mask];
                            let v = BlockView::open(
                                payload(map, g).unwrap(),
                                g.count() as usize,
                                g.l2_offset,
                            )
                            .unwrap();
                            lookup(v, map, 1 << (2 * i), &entries[i].0, 0)
                                .unwrap()
                                .unwrap()
                        }),
                        _ => measure(&name, trial, &trace, |g, i| {
                            get(
                                map,
                                &hybrid.groups[g & mask],
                                1 << (2 * i),
                                &entries[i].0,
                                0,
                            )
                            .unwrap()
                            .unwrap()
                        }),
                    }
                }
                paths.rotate_left(1);
            }
        }
    }
}
