# Plain puts, write-once keys and random reads

These measurements use the B-tree memtable at `f319dda`. The current
[Hashbrown memtable](memtables.md) retains the filter. The `read_order`
control now bypasses it on Hashbrown and is labeled `unfiltered`.

The biggest repeatable gain came from avoiding B-tree searches for
keys absent from a busy memtable. This works for immutable objects and
for databases with updates and deletes. A second change saves heap
space when the first record of each group has ordinal zero.

## End-to-end owner reads

One owner, one shard, 64 partitions and eight mmap v7 runs totaling
3,145,728 unique 32-byte keys, all at ordinal zero, with 64-byte values.
The files total about 314 MiB, larger than the reported 260 MiB L3
cache. The active stage adds 65,536 distinct keys to the memtable
without flushing them. The merged stage compacts all 3,211,264 keys
into a single run. Inputs are the same between builds. Each query
selects a random key from the indicated population.

Median ns per lookup across 24 measured traces per cell. Lower is better.
The last column shows throughput with the changes.

| Stage | Request | Previous ns | Current ns | Current M/s |
| --- | --- | ---: | ---: | ---: |
| 8 runs | Disk hit | 1,011 | 984 | 1.02 |
| 8 runs | Batch of disk hits | 516 | 518 | 1.93 |
| 8 runs | Miss | 298 | 292 | 3.42 |
| 8 runs + active | Disk hit | 1,960 | 1,065 | 0.94 |
| 8 runs + active | Batch of disk hits | 1,232 | 506 | 1.98 |
| 8 runs + active | Miss | 858 | 326 | 3.07 |
| 8 runs + active | Memtable hit | 801 | 782 | 1.28 |
| Merged | Disk hit | 909 | 865 | 1.16 |
| Merged | Batch of disk hits | 503 | 481 | 2.08 |
| Merged | Miss | 297 | 289 | 3.46 |

The two passes ran in opposite build order. Active-stage point hits,
batches of disk hits and misses improved in both passes. For instance,
point hits went from 1,987 to 1,042 ns in the first pass and from
1,717 to 1,117 ns in the second. Small differences on empty or recently
hit memtables were inconsistent. The shared host varied enough that
the write and compaction timings in the CSV are diagnostics only.

**Costs.** The active filter used 128 KiB for 65,536 entries. Its
geometric rebuild walks the memtable under the write lock, which can
raise write tail latency. Each active or sealed table retains its own
filter until release. Small tables below 256 entries have none.
For the eight immutable runs the combined index heap fell from
12,351,256 to 11,561,336 bytes. After merging it fell from 5,938,472
to 5,178,192 bytes, or 1.61 bytes/key. These measurements include
Elias–Fano, Bloom filters and heap group metadata, excluding the OS
page cache. File sizes were unchanged.

## Which assumptions help?

**No deletes or expiry.** Plain v7 compact rows already have no
per-row ordinal, type or TTL field. A fixed row here stores a 4-byte
CRC, the key and the value. A put with no TTL skips clock access.
Updates remain possible under this assumption, so a newer version
can still shadow an older one. The WAL retains its existing general
format. A separate plain-put log could omit the 8-byte ordinal, 1-byte
tag and 4-byte expiry, saving 13 of 125 bytes per example record, but
would need a compatibility plan. Actual throughput would need a separate measurement.

**Zero ordinals.** Group boundaries are ordered by a 128-bit signature
of hash followed by ordinal. When the packed low field exceeds 64 bits
and all boundary ordinals in a partition are zero, Gravel stores the
remaining low hash bits in one aligned u64 per group. Refinement
restores the zero suffix for comparison. A single nonzero boundary
keeps the original packed representation. This also works if a group
has nonzero ordinals after its first row. No uniqueness assumption is
needed, and exact key comparisons still reject hash collisions.

**Write once.** There are no obsolete versions to reclaim by merging.
Keeping the eight files avoids rewriting the payload, at the cost of
more resident fingerprints and more candidates on reads. The existing
bounded cache policy already skips promotion. A retained database can
still benefit from tiering to lower read cost and memory use.

### Would searching disk first help?

For truly disjoint keys we could search published runs before the active
table. This could return stale data in the presence of updates or deletes,
so the experiment lives only in a test. The production path keeps the
newest value first.

The [read-order test](../src/db/immutable.rs) holds the same fixture,
hashing, read guard and mapped lookup code constant. It rotates three
paths through identical queries. The B-tree path always probes the
active table. The filtered path checks its Bloom word first. The
disk-first path checks memory only on disk misses, using the same
filter. This direct synchronous test uses a fixed view of disjoint
keys with no sealed memtables. It excludes the asynchronous owner API.
Compare within this table only.

| Median ns per point, 15 paired trials | B-tree | Filtered | Disk first |
| --- | ---: | ---: | ---: |
| Published hit | 1,217 | 607 | 625 |
| Active hit | 427 | 470 | 551 |
| Miss | 496 | 114 | 115 |

The filtered path eliminated most of the cost of checking for newer
writes. Disk first won 9 of 15 paired published-hit trials despite a
slightly slower median. In an earlier run during compilation the
published-hit medians were 1,200 ns filtered and 1,107 ns disk first.
The ranking varied, and disk first consistently had the worst median
on recent hits. The filter itself adds a lookup on active hits. These
results favor keeping a single read path with full update semantics.

## Cold point reads

On Unix the lookup mappings request `MADV_RANDOM`. Compaction uses
a separate normal mapping of the same data file so streaming reads
can benefit from read-ahead without changing foreground advice.
Long ordinal scans use the foreground mapping. They can incur more
page faults, especially on cold files.

A [cold diagnostic](immutable-cold.csv) requested eviction of the
temporary data files before reopening. Linux reported 4.06 MiB read
and 1,039 major faults for the first 1,024 random mapped hits versus
301.1 MiB and 56 major faults in the [prior run](fingerprints.md).
The OS read roughly one page per point instead of nearly the whole
data file. The aim is to reduce speculative I/O and page-cache churn.
Latency can increase when requests serialize on storage. These are
separate VM runs with cold data and a validated index, so elapsed
times do not support a latency ranking.

## Reproduce

[End-to-end driver](small/immutable.rs) · [Raw traces](immutable.csv) ·
[Read-order experiment](../src/db/immutable.rs) · [Paired timings](read-order.csv)

The previous build is `e0a1f85` with the same end-to-end driver added.
The CSV labels it `old`. The current implementation is `0c8fd09` with
the driver from `de7f6f4`. The shared Xeon Platinum 8573C host ran
the previous and current builds, then the current and previous builds.
Each pass loaded eight runs in 8,192-key batches with synchronous WAL
acknowledgement. One callback per trace excludes queue handoff. Each
stage used one warm-up and 12 trials of 32,768 requests with rotating
operation order. Query creation and full result verification are outside
the timer. Run stats exclude active memory. The workload uses synthetic
keys and small values. It does not model the distribution of compiler
artifact sizes.

```sh
cargo bench --locked --features bench-lmdb --bench small -- --immutable
cargo test --release --locked --lib db::immutable::read_order -- --ignored --nocapture
cargo bench --locked --features bench-lmdb --bench small -- --fingerprints --cold
```
