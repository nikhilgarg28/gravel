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
            let (size, uniform) = encoder.write(&mut out, entries, offset).await.unwrap();
            let mut g = Group {
                l2_offset: offset,
                num_entries: entries.len() as u8,
                frame_bytes: [0; 3],
                fps: [0; 28],
            };
            offset += size as u32;
            if mode == Compression::RawRows {
                rows::set_layout(&mut g, uniform as u8, offset as u64).unwrap();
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
        let raw = Fixture::build(&entries, Compression::RawRows, count).await;
        let hybrid = Fixture::build(&entries, Compression::Hybrid, count).await;
        let compact = Fixture::compact(&entries, count).await;
        let map = &hybrid.map;
        let p = payload(map, &hybrid.groups[0]).unwrap();
        let (meta, body) = sections(p, 28, 0).unwrap();
        let view = BlockView::open(p, 28, 0).unwrap();
        assert!(Simple::parse(meta, 28).unwrap().is_some());
        for (i, (k, _, _, v)) in entries.iter().enumerate() {
            let lanes = 1 << (2 * i);
            for hit in [
                compact.direct(0, lanes, k, 0),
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
                            compact
                                .direct(g & mask, 1 << (2 * i), &entries[i].0, 0)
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
                                g.num_entries as usize,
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
// Test-only alternative. Three resident bytes hold constant key width
// and a u16 stride, or zero stride for adjacent u16 offsets. Ordinal,
// expiry and kind are implicit. Bind the key width to every inline CRC.
// This only models direct hits, with no storage format or option added.
impl Fixture {
    async fn compact(entries: &[Entry], count: usize) -> Self {
        let width = u8::try_from(entries[0].0.len()).unwrap();
        let len = |e: &Entry| 4 + e.0.len() + value(&e.3).len();
        let first = len(&entries[0]);
        let stride = if entries.iter().all(|e| len(e) == first) {
            first as u16
        } else {
            0
        };
        let [lo, hi] = stride.to_le_bytes();
        let mut data = vec![width, lo, hi];
        if stride == 0 {
            let mut end = 2 * (entries.len() + 1);
            data.extend_from_slice(&(end as u16).to_le_bytes());
            for e in entries {
                end += len(e);
                data.extend_from_slice(&u16::try_from(end).unwrap().to_le_bytes());
            }
        }
        let mut crcs = Vec::new();
        for (i, (key, _, o, v)) in entries.iter().enumerate() {
            assert_eq!(*o, 0);
            assert!(matches!(v, Value::Data { expiry: None, .. }));
            assert_eq!(key.len(), width as usize);
            let pos = data.len();
            data.extend_from_slice(&[0; 4]);
            data.extend_from_slice(key);
            data.extend_from_slice(value(v));
            crcs.push((
                pos,
                crc32fast::hash(&data[pos + 4..]) ^ i as u32 ^ (u32::from(width) << 24),
            ));
        }
        let file = tempfile::tempfile().unwrap();
        let mut out = BufWriter::with_capacity(256 << 10, File::from_std(file));
        let mut offset = 0;
        let mut groups = Vec::with_capacity(count);
        for _ in 0..count {
            groups.push(Group {
                l2_offset: offset,
                num_entries: entries.len() as u8,
                frame_bytes: [width, lo, hi],
                fps: [0; 28],
            });
            for &(pos, crc) in &crcs {
                data[pos..pos + 4].copy_from_slice(&(crc ^ offset).to_le_bytes());
            }
            offset += write_frame(&mut out, &[], &data).await.unwrap() as u32;
        }
        Self::finish(groups, out).await
    }

    fn direct(
        &self,
        index: usize,
        mut lanes: u64,
        key: &Bytes,
        ord: u64,
    ) -> anyhow::Result<Option<Value>> {
        let g = &self.groups[index];
        let [width, lo, hi] = g.frame_bytes;
        let stride = u16::from_le_bytes([lo, hi]) as usize;
        let data = self
            .map
            .get(g.l2_offset as usize + 11..)
            .context("bad offset")?;
        while lanes != 0 {
            let i = lanes.trailing_zeros() as usize / 2;
            lanes &= lanes - 1;
            let (start, end) = if stride != 0 {
                (i * stride, (i + 1) * stride)
            } else {
                let pair = data.get(2 * i..2 * i + 4).context("short directory")?;
                let start = u16::from_le_bytes(pair[..2].try_into()?) as usize;
                ensure!(start >= 2 * (g.num_entries as usize + 1), "bad start");
                (start, u16::from_le_bytes(pair[2..].try_into()?) as usize)
            };
            let (sum, row) = data
                .get(start..end)
                .and_then(|r| r.split_at_checked(4))
                .context("short record")?;
            ensure!(
                rows::checksum(row, g.l2_offset ^ (u32::from(width) << 24), i) == sum,
                "bad checksum"
            );
            let (k, v) = row.split_at_checked(width as usize).context("short key")?;
            if ord == 0 && k == key.as_ref() {
                return Ok(Some(Value::Data {
                    bytes: self.map.slice_ref(v),
                    expiry: None,
                }));
            }
        }
        Ok(None)
    }
}
