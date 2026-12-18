//! Isolate filter memory latency and the costs inside a positional group read.
//! Synthetic workloads only. This is not an end-to-end DB benchmark.
use std::{hint::black_box, time::Instant};
use xxhash_rust::xxh3::xxh3_64;

#[repr(align(64))]
struct Line([u64; 8]);

// Same bucket, five bit positions and eight lanes as a full routing band.
// Precompute hashes to isolate memory accesses. No conditional disk work.
#[inline(never)]
fn probe<const AHEAD: usize>(data: &[Line], hashes: &[u64]) -> usize {
    let bucket = |hash: u64| (((hash >> 32) * data.len() as u64) >> 32) as usize;
    let mut total = 0usize;
    for (i, &h) in hashes.iter().enumerate() {
        #[cfg(target_arch = "x86_64")]
        if AHEAD != 0 && i + AHEAD < hashes.len() {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            let ptr = &data[bucket(hashes[i + AHEAD])] as *const Line;
            // SAFETY: the bounds-checked reference is live for this whole pass.
            unsafe {
                _mm_prefetch(ptr.cast(), _MM_HINT_T0);
            }
        }
        let mut bits = 0u64;
        for shift in [0, 6, 12, 18, 24] {
            bits |= 1u64 << ((h >> shift) & 63);
        }
        for lane in data[bucket(h)].0 {
            total += usize::from(lane & bits == bits);
        }
    }
    total
}

fn cost<T>(n: usize, mut f: impl FnMut(usize) -> T) -> f64 {
    black_box(f(0));
    let t = Instant::now();
    for i in 0..n {
        black_box(f(black_box(i)));
    }
    t.elapsed().as_secs_f64() * 1e9 / n as f64
}

fn main() {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--test");
    let hashes: Vec<_> = (0..if quick { 16384 } else { 1 << 21 })
        .map(|n: u64| xxh3_64(&n.to_le_bytes()))
        .collect();
    println!("component,size_bytes,variant,trial,ns_per_op");
    for size in [1 << 20, if quick { 2 << 20 } else { 512 << 20 }] {
        let data: Vec<_> = (0..size / 64)
            .map(|i: usize| {
                let seed = xxh3_64(&i.to_le_bytes());
                Line(std::array::from_fn(|j| seed.rotate_left((j * 7) as u32)))
            })
            .collect();
        let expected = probe::<0>(&data, &hashes);
        for t in 0..if quick { 1 } else { 5 } {
            let variants = if cfg!(target_arch = "x86_64") { 4 } else { 1 };
            for k in 0..variants {
                let start = Instant::now();
                let (ahead, hits) = match (k + t) % variants {
                    0 => (0, probe::<0>(&data, &hashes)),
                    1 => (4, probe::<4>(&data, &hashes)),
                    2 => (8, probe::<8>(&data, &hashes)),
                    _ => (16, probe::<16>(&data, &hashes)),
                };
                let ns = start.elapsed().as_secs_f64() * 1e9 / hashes.len() as f64;
                assert_eq!(hits, expected);
                println!("filter,{size},{ahead},{t},{ns:.2}");
            }
        }
    }
    for size in [256usize, 4096] {
        let raw: Vec<u8> = (0..(size + 8 + 19) * 28)
            .map(|i| xxh3_64(&i.to_le_bytes()) as u8)
            .collect();
        let compressed = zstd::bulk::compress(&raw, 3).unwrap();
        let mut dst = Vec::with_capacity(raw.len());
        let mut d = zstd::bulk::Decompressor::new().unwrap();
        d.decompress_to_buffer(&compressed, &mut dst).unwrap();
        assert_eq!(dst, raw);
        let mut frame = vec![0; compressed.len()];
        #[cfg(unix)]
        let file = {
            use std::io::Write;
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(&compressed).unwrap();
            file
        };
        let bytes = bytes::Bytes::copy_from_slice(&raw);
        for t in 0..if quick { 1 } else { 5 } {
            let n = if quick {
                10
            } else if size == 256 {
                10000
            } else {
                2000
            };
            let report = |name: &str, ns: f64| println!("block,{size},{name},{t},{ns:.2}");
            #[cfg(unix)]
            report(
                "pread",
                cost(n, |_| {
                    use std::os::unix::fs::FileExt;
                    file.read_exact_at(&mut frame, 0).unwrap();
                    black_box(&frame);
                }),
            );
            report("crc", cost(n, |_| crc32fast::hash(black_box(&compressed))));
            report(
                "stream",
                cost(n, |_| zstd::decode_all(black_box(&compressed[..])).unwrap()),
            );
            report(
                "bulk",
                cost(n, |_| {
                    d.decompress_to_buffer(black_box(&compressed), &mut dst)
                        .unwrap()
                }),
            );
            report(
                "copy",
                cost(n * 10, |i| {
                    let start = (i % 28) * (size + 27);
                    bytes::Bytes::copy_from_slice(&bytes[start..start + size])
                }),
            );
            report(
                "slice",
                cost(n * 10, |i| {
                    let start = (i % 28) * (size + 27);
                    bytes.slice(start..start + size)
                }),
            );
        }
    }
}
