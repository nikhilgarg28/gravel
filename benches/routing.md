# Cross-run routing and worker measurements

On the 40,960-row [read fixture](README.md), enabling routing cost **48 KiB**
of extra index capacity. With eight runs it reduced the median point miss
from **505 ns to 147 ns** and the number of per-run probes from **262,144
to 2,567** for 32,768 misses. The same compressed group reads remain
necessary for newest-run hits. Their p50 increased slightly in this sample.

The tables use release builds from `c3b53e3` on a shared Linux x86-64
host, Intel Xeon Platinum 8573C, four-CPU quota, rustc 1.100.1. Each timing
is the median of three process-level percentiles. Runs used the warm OS
page cache and positional I/O. These numbers cover synthetic data only.
They do not establish performance on a particular SSD or application.

## Direct DB calls

The [raw trials](routing.csv) compare the same on-disk layout with
`link_runs` disabled and enabled. Timings are in nanoseconds, with counters
disabled. The probe and group counts come from separate instrumented runs.
One probe means consulting a run's Elias–Fano index after checking the
cross-run filter. The filter itself remains work even when zero runs match.

| Runs | Case | p50 off | p50 on | p99 off | p99 on | Probes off | Probes on | Reads off | Reads on |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Newest | 89,061 | 94,697 | 884,741 | 771,819 | 2,048 | 2,048 | 2,049 | 2,049 |
| 1 | Oldest | 88,834 | 94,075 | 1,171,106 | 612,510 | 2,048 | 2,048 | 2,049 | 2,049 |
| 1 | Miss | 203 | 143 | 533 | 502 | 32,768 | 361 | 26 | 0 |
| 1 | Scan8 | 113,392 | 113,135 | 943,598 | 1,156,159 | 2,048 | 2,048 | 2,569 | 2,569 |
| 1 | ScanMiss | 253 | 153 | 997 | 372 | 2,048 | 13 | 1 | 0 |
| 8 | Newest | 72,401 | 73,670 | 1,193,594 | 1,425,171 | 2,048 | 2,048 | 2,048 | 2,048 |
| 8 | Oldest | 109,877 | 95,096 | 1,790,025 | 1,521,237 | 16,384 | 2,184 | 2,063 | 2,048 |
| 8 | Miss | 505 | 147 | 2,749 | 803 | 262,144 | 2,567 | 180 | 2 |
| 8 | Scan8 | 121,168 | 121,277 | 1,653,797 | 1,264,982 | 16,384 | 2,255 | 2,604 | 2,557 |
| 8 | ScanMiss | 768 | 159 | 78,850 | 860 | 16,384 | 201 | 42 | 0 |

The index files totaled 189,976 bytes across eight runs in both modes.
The measured heap capacities were 151,704 bytes off and 200,856 bytes on,
or 3.70 and 4.90 bytes per row. The delta counts interleaved filter arrays.
It excludes control structures, allocator overhead and OS cache. Exact
sizes depend on the number of distinct keys, occupancy and run sizes.
Up to eight adjacent runs with the same filter size share a lookup. More
sizes or runs can require more cache lines.

## ShardedDB with 32 concurrent callers

See [the follow-up profile](scaling.md) for scheduling costs and updated results.

The [worker trials](workers.csv) include routing, backpressure, task
scheduling, the reply channel and any disk reads. Call latency is in
nanoseconds. Throughput counts keys per second and includes generating
requests and checking results. Each row covers 65,536 keys. A `miss32`
sample is one call returning 32 misses, so its latency is per batch.

| Workers | Case | p50 | p95 | p99 | Keys/s |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | miss | 52,008 | 434,423 | 1,003,922 | 263,774 |
| 1 | hit | 485,115 | 1,865,806 | 4,127,926 | 43,914 |
| 1 | miss32 | 114,103 | 2,139,905 | 6,894,782 | 1,715,343 |
| 4 | miss | 143,126 | 681,979 | 1,697,824 | 142,700 |
| 4 | hit | 658,513 | 3,718,302 | 6,095,990 | 25,440 |
| 4 | miss32 | 1,409,755 | 3,629,038 | 4,835,742 | 519,529 |

One worker outperformed four in these trials. The benchmark uses a single
caller runtime, and a batch may wait on multiple owners. More workers
also compete for the shared CPU quota with the driver and blocking pool.
Measure with the intended concurrency and storage before choosing worker
count. For example, the one-worker batched miss case achieved 1.72 million
keys/s, about 6.5 times its single-key throughput, at higher per-call latency.
