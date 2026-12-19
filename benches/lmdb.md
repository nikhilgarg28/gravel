# Warm reads against LMDB

These historical measurements use the harness at [9c0b1d0](https://github.com/nikhilgarg28/gravel/commit/9c0b1d0a8046cdbb0537be04435eb7fe5e844ab34c4e3a51085cd928ff589d93).
See [mapped reads and owner-local callbacks](mmap.md) for the newer comparison.

The main win for large values came from bounding how much unrelated data
Gravel decompresses. At 64 KiB per value, a 28-row group could contain
1.75 MiB of payload. The new policy isolates each such row. For small
values the main win came from overlapping work within a batch and
amortizing the handoff to blocking helpers.

## Random hits in batches of 64

Each cell is median keys/s across three release trials. One caller waits
for a complete batch before starting the next. Both stores return owned
values, including the cost of copying LMDB's borrowed data.

| Value | Previous Gravel | New blocks only | New blocks + batched I/O | With inline I/O | LMDB async | LMDB direct |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 B | 38,905 | 34,004 | 109,227 | 238,028 | 260,523 | 505,656 |
| 4 KiB | 24,081 | 38,114 | 111,044 | 200,059 | 339,729 | 627,776 |
| 64 KiB | 2,526 | 29,741 | 60,533 | 85,612 | 73,367 | 103,160 |

Gravel's positional path improved by 2.8×, 4.6× and 24.0×. The blocks
column combines sizing and encoder changes. For 256 B the 28-row limit
still binds, and blocks alone showed no improvement. With eight random
positions repeated eight times per batch, positional Gravel reached
218,447, 220,431 and 103,350 keys/s. Probes for a shared block in one
round of a worker's 32-point window share the read and decompression.

### One key per call

| Value | Previous Gravel | Positional | Inline | LMDB async | LMDB direct |
| --- | ---: | ---: | ---: | ---: | ---: |
| 256 B | 7,234 | 6,681 | 16,073 | 17,452 | 371,271 |
| 4 KiB | 5,798 | 6,251 | 13,847 | 14,508 | 148,181 |
| 64 KiB | 735 | 5,407 | 9,644 | 16,461 | 126,423 |

Small single hits still pay for routing, a positional read and decoding.
A direct LMDB lookup has a major advantage here. Inline reads avoid
one helper handoff, keeping shard routing. They can block the owner on
cold pages and remain opt-in.

### Four callers, 64 keys per call

| Value | Positional | Inline | LMDB async | LMDB direct |
| --- | ---: | ---: | ---: | ---: |
| 256 B | 197,906 | 383,493 | 802,336 | 1,728,195 |
| 4 KiB | 235,713 | 343,036 | 674,381 | 1,088,328 |
| 64 KiB | 63,199 | 48,647 | 87,038 | 52,071 |

Four threads split the same requests. Throughput uses wall time from
first start to last finish after a barrier. Replies stay live until all
threads finish so verification cannot interfere with another reader.
That changes allocation pressure compared with the single-caller test.
For 64 KiB the trial retains 128 MiB of replies and has just eight batches
per caller. Do not infer a consistent winner or scaling factor from that row.
The LMDB columns throughout use the trials paired with positional Gravel.
[All trials](lmdb.csv) include the separate controls for inline runs.

## Block size and compression

A separate [five-trial sweep](flush.csv) times a standalone DB flushing
one 64 MiB memtable of 16,384 values at 4 KiB each. Each trial uses a
fresh directory. The policy order rotates. Timing includes publication
and excludes WAL insertion, data generation and sampled readback.

| Target | Zstd | Median flush, ms | Run bytes | Group heap bytes |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 525 | 37,063,268 | 82,432 |
| 16 KiB | 1 | 419 | 36,232,219 | 27,827 |
| 16 KiB | 3 | 424 | 35,956,995 | 27,827 |
| 16 KiB | −2 | 424 | 36,266,330 | 27,827 |
| 64 KiB | 1 | 253 | 35,862,708 | 5,992 |

The 16 KiB default fits three of these rows including metadata. A
64 KiB target fits fifteen and makes fewer groups, helping flush speed
at the cost of decoding more data per random hit. At 16 KiB the level
differences in time are small relative to trial variability. Level 3
saved 0.76% of run bytes over level 1. Retest with real artifacts.

## Method and limits

- Shared Linux host, Xeon Platinum 8573C, four CPUs of quota, 260 MiB
  reported L3, 16 GiB memory limit, Rust 1.100.1. No cache eviction.
  Each size has a separate 320 MiB logical dataset. Compressed files
  and the sampled pages can fit in L3. This tests warm reads, with no
  claims about cold SSD performance or a dataset larger than RAM.
- Deterministic 32-byte keys, ordinal zero. Values alternate between
  pseudorandom words and a repeating 128-byte snippet. One call per
  caller outstanding, 128 warm-up keys, then 16,384, 8,192 or 2,048 keys
  per trial respectively. Requests are generated in advance and sampled
  with replacement. Every timed result is checked by content hash or
  expected absence outside timing. Engine order rotates between trials.
  Single-caller throughput uses summed call time. CSV p50 and p99 are
  per call in nanoseconds. With 32 calls, p99 is the maximum.
- Gravel uses four owners, 16 shards, one reopened run per shard,
  bottommost offsets and no decoded cache. Positional uses bounded
  blocking helpers. Inline runs reads and decoding on the owner.
  LMDB uses the Rust `lmdb` crate, one read transaction per call, either
  directly or in Tokio's blocking pool with cloned request handles.
  Both paths copy values before ending the transaction. This is a
  storage comparison, without Proverb's serialization and checksums.
- File bytes are Gravel data and index lengths excluding WALs and
  manifests, or LMDB's `data.mdb` length including reusable pages.
  Group bytes measure Gravel's group heap only. Zero for LMDB means
  unmeasured. Neither field measures total memory usage.

## Reproduction

```sh
cargo bench --locked --features bench-lmdb --bench lmdb
cargo bench --locked --features bench-lmdb --bench lmdb -- --inline
cargo bench --locked --features bench-lmdb --bench lmdb -- --parallel
cargo bench --locked --features bench-lmdb --bench lmdb -- --parallel --inline
cargo bench --locked --features bench-lmdb --bench lmdb -- --flush-sweep
```

Use `--quick` for a smoke test. Read benchmarks also accept
`--block-bytes=65536`, `--zstd-level=3`, or `--legacy-blocks` for the old
packing policy with current code. Use `--features bench-lmdb,io-uring`
and pass `--ring` for strict Linux ring mode on a supported host.

CSV variants follow the implementation stages. `base` uses 78ad528,
`blocks` uses 04148bd, `concurrent` uses the positional batching path
from 9b6775b and `inline` uses the inline path from 245c4b7. The four-caller
runs are `par` and `par-inline`. Stages ran separately on the shared host.
