# Tiered compaction, index memory and large working sets

These are synthetic release builds on a shared Linux x86-64 machine with
an Intel Xeon Platinum 8573C, a 260 MiB last-level cache, a four-CPU quota
and 16 GiB memory limit. Timed disk reads used the positional backend
with warm OS pages. The data sets fit in RAM. A cold SSD workload and a
native io_uring performance run are still needed.

## Compaction

The [tier benchmark](tiers.rs) used a 1 MiB WAL threshold, 16 partitions
and the default fan-in of eight. Each of 64 batches introduced 3,584
distinct 8-byte keys with pseudorandom 256-byte values. Each batch crossed
the threshold and the caller explicitly waited for publication via
`flush()`. After close and reopen, the benchmark checked the first and
last value from each input and verified the level-two offsets directory.

| Completed batches | Level 0 | Level 1 | Level 2 | Published bytes | Group heap bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 0 | 0 | 969,549 | 9,088 |
| 7 | 7 | 0 | 0 | 6,787,298 | 63,616 |
| 8 | 0 | 1 | 0 | 7,737,251 | 66,368 |
| 16 | 0 | 2 | 0 | 15,474,665 | 132,800 |
| 63 | 7 | 7 | 0 | 60,953,608 | 527,872 |
| 64 | 0 | 0 | 1 | 61,884,922 | 33,440 |

The [64 individual samples](tiers.csv) include WAL append, sync,
publication and any promotions. The 56 updates without a promotion had
a median of 46 ms. Seven single promotions had a median of 408 ms. The
final two-level cascade took 3.10 s. This intentionally measures the
cost of waiting for maintenance. A threshold-triggered writer normally
returns after WAL rotation, while a background builder does the merge.
A slow builder can still cause write throttling. Avoid placing a flush
barrier on the latency-sensitive path.

## Index residency

The [residency measurements](residency.csv) repeat the original
[40,960-row fixture](README.md) with compaction explicitly disabled.
The same v2 files are represented differently on reopen. All modes
keep Bloom filters and Elias–Fano structures. The threshold is level
zero so every run uses the chosen mode. The index heap counts allocated
capacities for those structures and the group directory. It excludes
allocator overhead, file handles, OS cache and transient startup memory.

| Mode | One run | Eight runs | Reduction with one run |
| --- | ---: | ---: | ---: |
| Full | 169,976 B | 200,856 B | — |
| Offsets | 81,912 B | 111,344 B | 51.8% |
| Paged | 76,280 B | 105,240 B | 55.1% |

Each cell below gives **index page reads / data block reads** summed
over all eight runs. These count logical requests. Some can hit the OS
page cache. The decoded cache is disabled.

| Workload | Full | Offsets | Paged |
| --- | ---: | ---: | ---: |
| 2,048 oldest hits | 0 / 2,048 | 0 / 2,183 | 2,183 / 2,048 |
| 32,768 absent keys | 0 / 2 | 0 / 2,560 | 2,560 / 2 |
| 2,048 absent ordinals of present keys | 0 / 6 | 0 / 2,183 | 2,183 / 5 |

An exact Elias–Fano predecessor can reduce the number of fingerprint
probes in paged mode. A positive Bloom result without fingerprints
goes straight to data in offsets mode. Choose full residency for frequent
misses when it fits. Test offsets for cold, hit-heavy plain KV workloads.
Paged groups are worth considering when memory is tighter and accessing
or decompressing an unnecessary block would be expensive.

## Working set above CPU cache

See the [working-set harness](working_set.rs). A 1 GiB payload contains
4,194,304 distinct keys and is 3.94 times the reported last-level cache.
The 16 MiB control contains 65,536 keys. Both use 64 shards, eight
partitions per shard, 32 tasks on a single caller thread, 8-byte keys and
256-byte values. An invertible permutation visits every key once in
each large memory trial. The smaller control repeats its permutation
64 times so that each reported memory trial contains 4,194,304 lookups.
The timer includes key generation, routing, public API calls and hashing
every returned value against its precomputed digest. These extra costs
make the older [scaling fixture](scaling.md) a different workload.

The memtable case runs before publication. For decoded reads the store
reopens with a total decoded payload budget of 1.5 times the data size,
split among owners. A full warmup pass populates the cache. The index
itself is smaller than the last-level cache, even for the 1 GiB data set.
The disk cases disable the decoded cache and sample 65,536 individual
hits per trial across the data set after 4,096 warmup requests. The
recorded p99 is per API call and covers 256 results for batched reads.

The [raw per-pass results](working-set.csv) include three trials per
case. The table uses medians in keys/s and the median of the three call
p99 values in milliseconds. `ws-small` and `ws-isolated` were run
without other local builds in the timed region. During the first large
run (`ws`), compilation overlapped the one-worker decoded case. That
column is included for transparency. Use the isolated run for comparisons.

| Case | Width | Owners | 16 MiB | 1 GiB first | 1 GiB isolated | Isolated p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Memtable | 256 | 4 | 786,641 | 298,774 | 574,676 | 40.45 ms |
| Decoded | 256 | 1 | 710,125 | 293,720 | 419,798 | 217.84 ms |
| Decoded | 256 | 4 | 848,517 | 970,610 | 617,599 | 50.21 ms |
| Full | 1 | 4 | 35,993 | 54,404 | 30,277 | 7.35 ms |
| Offsets | 1 | 4 | 22,338 | 64,571 | 43,357 | 5.77 ms |
| Paged | 1 | 4 | 12,683 | 30,874 | 29,939 | 8.70 ms |

With the larger data set, four-owner decoded throughput was 1.47×
one-owner throughput in the isolated series. Neither memory case
sustained 1M verified lookups per second per core. Hardware counters
were unavailable. The change in working set also changes tree depth,
page locality and memory traffic. The variation between runs makes a
firm latency ranking of the disk modes unreliable. Use the logical read
counts above when choosing which workload to test on target storage.

These trials characterize the tier and index implementation before the
subsequent change to relay remote I/O wakeups through the owner thread.
The first large run used the same default workload before the small
control flag and sharded stats were added.

## Peak memory during a large cascade

The `--large` variant uses 64 flushes of 28,672 distinct keys, 256-byte
values, an 8 MiB WAL target, 16 partitions and eight-way promotion. Both
revisions use full groups at levels zero and one, offsets at level two
and linked filters. The last merge processes 1,835,008 rows (495.25 MiB
of decoded rows). Both produced a 495,058,142-byte run, then reopened
it and verified boundary keys from all 64 inputs.

| Library revision | Peak process RSS (KiB) |
| --- | ---: |
| `16284a5` with the same enlarged benchmark | 71,884 |
| Streaming merge and index open at `b6a3204` | 58,544 |

These are individual Linux `wait4` high-water marks on the release binary,
excluding Cargo. This includes the input batches, memtables, runtime,
allocator, index and filters over the whole process lifetime. It excludes
the kernel's buffered file cache. The machine also ran other jobs, so
this comparison makes no timing claim. The observed reduction is about
19%. A different key density, value size, partition skew or number of
concurrent builds can change the peak substantially.

## Reproduction

Run in the repository root with Rust 1.89 or newer. The original timings
used rustc 1.100.1 and the benchmark code at `9833528`. The `--quick`
option checks correctness on smaller data in CI.

```sh
cargo bench --locked --bench tiers
cargo bench --locked --bench tiers -- --large
cargo bench --locked --bench working_set -- --small
cargo bench --locked --bench working_set
cargo bench --locked --features bench-metrics --bench reads -- --index-model
cargo bench --locked --features bench-metrics --bench reads -- --index-model --offsets
cargo bench --locked --features bench-metrics --bench reads -- --index-model --paged
```
