# Small random reads against LMDB

The old raw mmap path still checked an entire block on each point hit.
With 32-byte keys, 28 rows occupy 3,220 bytes for 64-byte values and
8,596 bytes for 256-byte values, before the frame header. Indexed raw
mmap checks one 115-byte or 307-byte row and returns a shared slice.
The new hash table supports point reads. Scans and compaction retain
the sorted group index.

## One worker, one logical shard, one immutable run

Median hits/s across seven trials. All Gravel measurements use mmap,
raw values and no decoded cache. LMDB returns owned values copied out
of its transaction. Each lookup checks a 32-byte key, at ordinal zero
in Gravel. [Raw results](small.csv) include LMDB controls in both builds.
The LMDB column here is paired with indexed Gravel.

| Value | Call path | Original raw | Indexed raw | LMDB direct | Indexed / LMDB |
| --- | --- | ---: | ---: | ---: | ---: |
| 64 B | Inside owner | 511,101 | 516,366 | 533,560 | 0.97× |
| 64 B | Callback, 64 | 336,164 | 428,182 | 487,982 | 0.88× |
| 64 B | Callback, 512 | 451,001 | 472,056 | 386,377 | 1.22× |
| 64 B | get_many, 64 | 250,640 | 397,533 | 487,982 | 0.81× |
| 256 B | Inside owner | 325,440 | 949,687 | 503,446 | 1.89× |
| 256 B | Callback, 64 | 185,969 | 410,881 | 531,023 | 0.77× |
| 256 B | Callback, 512 | 262,182 | 766,090 | 514,965 | 1.49× |
| 256 B | get_many, 64 | 136,301 | 329,765 | 531,023 | 0.62× |

- **Inside owner** times 65,536 `reader.get` operations in a single
  callback, excluding the queue. LMDB uses one read transaction for the
  same number of lookups on the calling thread.
- **Callback** includes request preparation, dispatch, sequential local
  reads and receipt of 64 or 512 results. LMDB does a direct transaction
  per batch on the caller. **get_many** uses the regular sharded API
  and the same direct 64-key LMDB baseline.
- Results varied on this shared host. For 64 B, indexed reads inside
  the owner ranged from 325k to 912k/s. Their median was close to direct
  LMDB and the original group path. For 256 B the indexed range was
  679k to 1.12M/s. The two Gravel builds ran separately.

### Cost outside the callback loop

For each indexed trial, subtract the sum of the inner timings from the
elapsed time around the calls. This includes cloning request handles,
queueing, scheduling, wakeups, dropping the request and returning the
result. It does not isolate the channel implementation itself.

| Value | Keys/call | Median share outside loop | Median extra µs/call |
| --- | ---: | ---: | ---: |
| 64 B | 64 | 53% | 79.0 |
| 64 B | 512 | 26% | 230.9 |
| 256 B | 64 | 51% | 79.8 |
| 256 B | 512 | 27% | 156.5 |

A larger batch amortizes the queue trip, with a higher latency budget
for each call. Single worker throughput does not measure CPU utilization
or establish scaling across cores.

## Original raw path profile

[Instrumented phase timings](point-phases.csv) use the same owner loop
with monotonic timestamps around each stage. Percentages are medians
of per-trial shares. They need not add to 100%. The measurements include
timer overhead, memory stalls and any preemption. The CRC phase also
touches the mapped payload. Timers were removed before throughput tests.

| Phase | 64 B | 256 B |
| --- | ---: | ---: |
| Hash and validate shard | 5.2% | 9.4% |
| Read view and memtables | 4.4% | 4.0% |
| Bloom, run selection and async dispatch | 9.5% | 9.9% |
| Partition, signature and Elias–Fano | 10.9% | 8.0% |
| Group and lane selection | 5.1% | 3.3% |
| Prepare frame and check decoded cache | 4.8% | 6.0% |
| Frame bounds and CRC, including data loads | 44.8% | 46.0% |
| Parse rows and slice value | 8.4% | 5.4% |
| Return value | 4.0% | 2.6% |

## Space and startup

Run bytes include both files. The row index adds roughly 21.3 bytes per
record on disk and as resident slot payload. It is loaded from the
checksummed index without scanning the data file. Reopen timings below
are one observation per build and include worker startup.

| Value | Path | Records | Run bytes | Row index bytes | Open ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 64 B | group | 3,145,728 | 375,860,214 | 0 | 1,730 |
| 64 B | point | 3,145,728 | 442,969,366 | 67,109,152 | 1,781 |
| 256 B | group | 1,310,720 | 408,630,394 | 0 | 14 |
| 256 B | point | 1,310,720 | 436,592,762 | 27,962,368 | 71 |

## Eight runs with and without Bloom routing

The same eight immutable runs are reopened with `link_runs` on and off.
Only the per-key run filters change. Both configurations keep Elias–Fano
and group fingerprints or offsets. The point variant additionally keeps
its per-row hash tables. Newest and oldest are hits in that specific
run. Uniform draws from all eight. Miss draws from a disjoint key range.

One worker and shard, 131,072 rows per run, 256-byte values, 32,768
local reads per case after 2,048 warm-up reads. Six paired trials alternate
order. Throughput columns show medians. Ratio is the median of paired
on/off throughput ratios. Wins count pairs favoring filters.
[Filter trials](point-filters.csv)

| Path | Case | Off, keys/s | On, keys/s | On / off | Wins of 6 |
| --- | --- | ---: | ---: | ---: | ---: |
| point | newest | 1,281,032 | 1,317,362 | 1.01× | 3 |
| point | oldest | 535,321 | 1,326,422 | 2.58× | 6 |
| point | uniform | 638,520 | 840,668 | 1.32× | 5 |
| point | miss | 754,982 | 4,162,436 | 5.93× | 6 |
| group | newest | 532,779 | 500,157 | 0.97× | 3 |
| group | oldest | 336,102 | 418,858 | 1.28× | 6 |
| group | uniform | 264,212 | 260,672 | 0.94× | 3 |
| group | miss | 347,018 | 3,298,132 | 9.24× | 6 |

The filters helped most on misses and oldest-run hits. On the point
path newest hits were effectively unchanged. The single-run point
path skips the filter entirely, while scans still use it.

## Write cost

[Six alternating trials](point-writes.csv) per configuration, 131,072
records, one shard, 64 partitions. Both configurations use the new
256 KiB data and 64 KiB index write buffers. Updates include synced WAL
batches of 8,192 and memtable insertion. Flush includes building and
publishing a single run and opening it for reads. Each column reports a
median. The point index is built during flush.

| Value | Path | Updates ms | Flush ms | Total ms |
| --- | --- | ---: | ---: | ---: |
| 64 B | group | 119 | 86 | 203 |
| 64 B | point | 129 | 152 | 276 |
| 256 B | group | 159 | 113 | 272 |
| 256 B | point | 180 | 149 | 381 |

## Reproduction

```sh
cargo bench --locked --features bench-lmdb --bench small -- --indexed
cargo bench --locked --features bench-lmdb --bench small -- --indexed --64
cargo bench --locked --features bench-lmdb --bench small -- --filters
cargo bench --locked --features bench-lmdb --bench small -- --filters --indexed
cargo bench --locked --features bench-lmdb --bench small -- --writes
cargo bench --locked --features bench-lmdb --bench small -- --writes --64
```

Use [5622cf7](https://github.com/nikhilgarg28/gravel/commit/5622cf7e1b777d1f809b901e3062c007b1bda50b411a64abee83f2ff58b58759)
without `--indexed` for the original raw measurements.
For stage timings check out [37ded7c](https://github.com/nikhilgarg28/gravel/commit/37ded7c041137881c683f2dde2591bfe1f1e723d6f267f2c0d1dec23319083a7)
and run `cargo bench --locked --features bench-lmdb,phase-profile --bench small -- --profile`
with and without `--64`. Phase rows go to stderr.
Indexed throughput was measured at [e5fec4a](https://github.com/nikhilgarg28/gravel/commit/e5fec4acf57ce8bfd10ddaa0de648156ff1dd1da8a545b526c77bd118def52de).

Linux, Rust 1.100.1, shared Xeon Platinum 8573C, four CPUs of quota,
260 MiB reported last-level cache and 16 GiB memory limit. Each single-run
file pair exceeds L3. OS pages were warm. A separate untimed trial
precedes seven traces of 65,536 hits sampled with replacement. Input IDs
change between trials, engine order rotates and returned data is checked
outside timing. Timed calls exclude dropping returned values. This is
an owned-result API comparison. An LMDB client borrowing values within
a transaction could have different costs. Native SSD latency, mixed
workloads and production traces remain unmeasured.
