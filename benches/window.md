# Ordered owner reads against LMDB

[Trials after the change](window.csv) and [earlier control](window-baseline.csv).
All rates are medians of seven trials, in successful lookups per second.

| Values and runs | Gravel sequential | Gravel window | Window / sequential | LMDB owned | LMDB borrowed |
| --- | ---: | ---: | ---: | ---: | ---: |
| 64 B, one run | 737,063 | 1,053,035 | 1.43× | 534,533 | 524,852 |
| 64 B, four runs | 660,182 | 1,132,804 | 1.72× | 532,288 | 606,296 |
| 56–72 B, four runs | 580,541 | 926,179 | 1.60× | 458,969 | 545,456 |
| 256 B, four runs | 1,004,141 | 1,443,675 | 1.44× | 529,243 | 611,909 |

The owner window beat the sequential path in 24 of 28 paired trials,
and borrowed LMDB in 27 of 28. Three of four window medians exceeded
one million reads per second. The advantage applies to independent
hits available together on one owner. It does not predict performance
for dependent lookups, cross-thread requests or storage-bound traffic.

## What the comparison covers

- One Clockworker thread and one shard. Warm mmap, full EF fingerprints,
  linked Bloom filters, 64 partitions, no compression, no separate point
  index. Ordinal zero. New data is flushed into one or four equally
  sized runs. Both use the same keys and record count. Gravel closes
  and reopens before reading. LMDB keeps its environment open.
- The 64-byte and mixed cases have 3,145,728 rows. Mixed lengths cycle
  through 56, 64 and 72 bytes. The 256-byte case has 1,310,720 rows.
  Keys are 32 bytes. Each Gravel data set exceeds the reported 260 MiB
  L3. Its resident index is much smaller.
- Each path processes the same 65,536 random hits per trial. Rotate the
  order after each trial. Exclude one warmup. Verify every returned
  value by hash outside the timer. This is a throughput comparison.
  It excludes queue latency, cold-device reads, misses and writes.
- Sequential calls `ShardReader::get` in a loop on the owner. Window
  calls `ShardReader::get_many` once on the owner. Both time the
  result vector and reads, excluding submission and input preparation.
  Both return independently owned `Bytes` sharing mmap storage and
  verify row checksums. The window stages 32 probes before reading their
  data. This combines lock and scheduling savings with prefetching.
- Both LMDB paths start a read transaction per trial. Owned copies into
  `Bytes` and drops the transaction inside the timer. Borrowed keeps
  slices inside the transaction, ending timing before verification and
  transaction teardown. It has the shortest result lifetime and need
  not touch every value byte during timing. Neither LMDB path performs
  the per-record checksums used by Gravel.
- Intel Xeon Platinum 8573C, shared Linux VM, four CPU quota. Wall
  times vary with host scheduling, page faults and cache warming. The
  column `index_bytes` in both CSVs describes the Gravel fixture only.

## Variability

Minimum and maximum lookups per second in the same seven trials.

| Values and runs | Gravel sequential | Gravel window | LMDB owned | LMDB borrowed |
| --- | ---: | ---: | ---: | ---: |
| 64 B, one run | 707,427–850,729 | 656,872–1,350,791 | 171,963–563,732 | 187,625–625,142 |
| 64 B, four runs | 319,049–778,437 | 780,089–1,327,771 | 293,152–567,136 | 564,796–657,509 |
| 56–72 B, four runs | 448,382–644,004 | 279,898–1,062,167 | 335,856–539,835 | 345,920–626,867 |
| 256 B, four runs | 850,378–1,158,153 | 805,441–1,745,854 | 453,532–574,384 | 579,471–747,236 |

The earlier binary used the same LMDB harness with the pre-change
library at `7e0b33f`. Some baseline fixtures overlapped local builds
and tests. The final runs were serialized with no competing local
builds. Use the within-fixture comparisons above to judge the window.
The two passes cannot isolate the effect of the BMI2 select instruction.

| Earlier control | Gravel sequential | LMDB owned | LMDB borrowed |
| --- | ---: | ---: | ---: |
| 64 B, one run | 742,328 | 537,010 | 600,173 |
| 64 B, four runs | 553,861 | 517,920 | 586,224 |
| 56–72 B, four runs | 462,726 | 471,818 | 585,325 |
| 256 B, four runs | 330,662 | 333,217 | 541,886 |

## Reproduction

```sh
cargo bench --locked --features bench-lmdb --bench small -- --rows --local --64
cargo bench --locked --features bench-lmdb --bench small -- --rows --local --64 --four
cargo bench --locked --features bench-lmdb --bench small -- --rows --local --64 --four --mixed
cargo bench --locked --features bench-lmdb --bench small -- --rows --local --four
```
