# Filtering ordinal scans in Gravel v2

With eight immutable runs, **2,048 absent-key scans requested 42 compressed
groups, down from 16,384**. Scans that returned eight rows requested 2,604
groups, down from 16,892. Both still probed all eight runs. The filters
save data reads and decompression while keeping the same index files.

## Reproduce the comparison

Run the two [benchmark commands](README.md) at each revision. Use separate
processes for three timing runs and one run with counters. The
[CSV](results.csv) contains each trial's percentiles and the separate
counter rows. The benchmark verifies the returned bytes and ordinals.

| Revision | Change |
| --- | --- |
| `cccfe7a` | Baseline with the benchmark harness |
| `0ef146c` | Check the key hash byte during scans, align and preallocate index groups, use SSE2 on x86-64 and reuse the key hash within a probe |
| `121ac68` | Also test full fingerprints for up to 16 consecutive ordinals after a key hash byte match |

The last step bounds the extra CPU work on sparse and wide scans. The
cutoff is a heuristic. A full fingerprint collision can still cause a read,
so Gravel always checks the actual key and ordinal in the decoded group.

## Logical reads and memory

Counts below cover 2,048 queries per scan case on the 40,960-row fixture.
A group read can be served entirely by the OS page cache.

| Runs | Case | Groups checked | Baseline reads | Key hash byte only | With short-range check |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Scan8 | 2,569 | 2,569 | 2,569 | 2,569 |
| 1 | ScanMiss | 2,048 | 2,048 | 90 | 1 |
| 8 | Scan8 | 16,892 | 16,892 | 3,813 | 2,604 |
| 8 | ScanMiss | 16,384 | 16,384 | 1,574 | 42 |

Point reads requested the same groups at all revisions. With eight runs,
32,768 point misses caused 262,144 run probes, 430,079 group checks and
180 group reads. Filtering still leaves work proportional to run count.

Allocating the group vectors to the count in the footer reduced their
unused capacity. The following totals include the Elias–Fano allocations
and partition vectors. They exclude allocator overhead and page cache.

| Runs | Index file bytes | Baseline heap bytes | Final heap bytes | Final heap bytes/row |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 119,464 | 157,688 | 120,824 | 2.95 |
| 8 | 140,824 | 189,208 | 151,704 | 3.70 |

## Warm-cache latency

Each cell is the median of three run-level percentiles in **nanoseconds**,
with counters disabled. Measurements used release builds with rustc 1.100.1
on a shared Linux x86-64 host reporting a Xeon Platinum 8573C and a four-CPU
quota. Each process submitted one operation at a time on Tokio. These
synthetic cases measure neither concurrent throughput nor cold SSD latency.

| Runs | Case | p50 before | p50 final | p95 before | p95 final | p99 before | p99 final |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Newest | 141,145 | 135,360 | 1,038,573 | 716,751 | 2,130,431 | 1,902,552 |
| 1 | Oldest | 149,393 | 126,369 | 1,342,440 | 1,369,057 | 2,777,917 | 2,854,129 |
| 1 | Miss | 257 | 212 | 402 | 337 | 1,018 | 935 |
| 1 | Scan8 | 180,702 | 208,799 | 1,413,929 | 2,036,199 | 2,997,342 | 4,101,043 |
| 1 | ScanMiss | 141,433 | 325 | 999,414 | 460 | 2,203,337 | 899 |
| 8 | Newest | 150,928 | 142,543 | 893,014 | 1,018,991 | 2,071,874 | 2,687,448 |
| 8 | Oldest | 108,052 | 95,566 | 865,752 | 588,118 | 1,787,446 | 1,591,863 |
| 8 | Miss | 967 | 668 | 1,534 | 945 | 29,077 | 3,535 |
| 8 | Scan8 | 1,677,192 | 155,798 | 5,621,387 | 1,022,628 | 9,380,879 | 1,840,947 |
| 8 | ScanMiss | 1,411,113 | 1,222 | 4,289,717 | 2,578 | 6,517,118 | 425,491 |

The blocking pool and shared host introduce substantial variance on hits.
One-run Scan8 p50 rose from 181 to 209 µs with no reduction in group reads.
Eight-run newest-hit p99 also rose. Treat small timing differences with
caution. The largest repeatable change is the reduction in groups fetched
for scans across many runs. For eight-run absent scans the occasional
false positive still shows up in p99 even when p95 stays below 3 µs.
