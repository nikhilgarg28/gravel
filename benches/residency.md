# One bottommost run versus offsets everywhere

The default keeps fingerprints in the smaller, newer runs on this
fixture. It spends 618 KiB more on the measured index structures and
avoids most unnecessary data reads on misses. A single-run shard uses
the same representation under both policies.

## Method

Run the [benchmark](residency.rs) in a release build with counters enabled.

```sh
cargo bench --locked --features bench-metrics --bench residency > bottommost.csv
```

One standalone shard holds 76 flushes of 24,576 rows, a total of
1,867,776 rows with 456 MiB of pseudorandom 256-byte values. Each
flush uses one batch and an explicit barrier. With fan-in eight the
result is one level-two run, one level-one run and four level-zero
runs. The bottom run contains 64/76 of the rows (84.2%). The runner
reopens the **same six run IDs** under both policies and checks each
run's level and actual residency. Bloom filters are enabled.

Seven eighths of the rows have unique 8-byte keys and ordinal zero.
The other eighth use 3,072 keys shared across all flushes. Each flush
adds an even ordinal to each list. The gap workload asks for odd
ordinals. Every run passes its key filter on these probes, so this is
a stress test for ordinal misses. The three hit cases sample unique
keys from all flushes, the first 64 or the last one respectively.

The [raw trials](bottommost.csv) use a current-thread Tokio caller on
a shared Linux Xeon Platinum 8573C host with 260 MiB of last-level
cache, four CPUs of quota and 16 GiB RAM. Data fits in the OS page
cache. Positional reads use no decoded block cache. Reads here count
logical data block requests, including page-cache hits. Cold SSD
latency and sharded message dispatch are outside this measurement.

Each policy gets the same 8,192 queries per case in four chunks of
2,048. The harness repeats the full trace four times, alternating
policy order within and across passes. A warmup of 128 queries precedes
each timed chunk. Key preparation and reopen are outside timing. Rates
include verifying every result, while individual latencies time only
the lookup. The table reports medians across 16 chunks per policy.
Block counts are per full 8,192-query pass and repeated exactly.

## Index memory

| Heap capacity in bytes | Bottommost | Offsets everywhere |
| --- | ---: | ---: |
| Group metadata | 903,696 | 270,836 |
| Groups, Elias–Fano and linked filters | 4,417,184 | 3,784,324 |

The second row includes the first. These counters exclude allocator
overhead, transient buffers, memtables, other process memory and OS
pages. The measured increase is 16.7%. The fraction depends on the
run sizes. A shard with several equal-sized bottom runs will keep
more fingerprints than this fixture.

## Warm point lookups

| Case | Policy | Block reads | Keys/s | p50 (µs) | p99 (µs) |
| --- | --- | ---: | ---: | ---: | ---: |
| Uniform hit | Bottommost | 8,193 | 12,500 | 49.42 | 674.27 |
| Uniform hit | All offsets | 8,683 | 14,848 | 47.05 | 520.45 |
| Bottom hit | Bottommost | 8,192 | 16,054 | 40.06 | 570.15 |
| Bottom hit | All offsets | 8,710 | 13,054 | 45.06 | 765.30 |
| Newest hit | Bottommost | 8,194 | 12,994 | 42.25 | 708.04 |
| Newest hit | All offsets | 8,192 | 15,673 | 37.81 | 513.25 |
| Absent key | Bottommost | 88 | 587,436 | 0.50 | 43.60 |
| Absent key | All offsets | 646 | 190,082 | 0.57 | 91.54 |
| Absent ordinal | Bottommost | 8,587 | 13,910 | 46.97 | 660.30 |
| Absent ordinal | All offsets | 49,119 | 2,107 | 302.84 | 2,889.19 |

The default reduced block requests by 86% on absent keys and 83% on
absent ordinals. Median throughput was 3.1× and 6.6× higher respectively.
For ordinary hits both modes usually need one value block. The default
was slower for uniform and newest hits in these trials and faster for
bottom hits. Uniform hit throughput ranged from 4.4k to 23.5k keys/s
with the default and 4.3k to 26.7k with all offsets. Given the overlap
and the shared host, the block counts are more reproducible than the
timing differences. Select the policy using a representative hit and
miss mix at the intended RAM budget.
