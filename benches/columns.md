# Adaptive columns and level width

See the [follow-up profile](hybrid.md) for the short CRC and Hybrid
reader changes. The measurements below predate those optimizations.

For a read-first cache I would keep direct rows and an eight-file
promotion threshold. Adaptive columns saved 15–17% of file bytes on
the tested fixtures at the same index size. Direct rows led in every
batch test. Sixteen files reduced the number of promotions, but
increased the longest flush per trial and slowed absent-key checks
in the linked prototype.

## Database measurements

[Raw trials](columns.csv). The two v6 modes use the same adaptive
[encoder library](../src/disk/columns/encoding.rs). Columns stores keys
and values separately. Hybrid stores adjacent key and value bytes.
RawRows is the v5 direct-row control. The existing default write policy
is unchanged.

One Clockworker owner, one logical shard, 64 partitions, mmap, full
fingerprints, cross-run Bloom filters and no decoded cache. All three
stores use the same inputs, group boundaries and EF directory. For each
fixture, write eight runs, compact into one and reopen before reading.
The benchmark asserts identical resident index size across layouts.

- **Fixed** uses 3,145,728 distinct 32-byte keys at ordinal zero and
  64-byte values. **Mixed** cycles value lengths through 56, 64 and
  72 bytes on those same keys.
- **Lists** stores 128 ordinals per 32-byte key, 1,310,720 total records,
  256-byte values. Repeated keys exercise constant and dictionary coding.
- All compacted runs exceed the VM's reported 260 MiB L3 cache. The
  index fits. File bytes include the immutable index and data files.
  Exclude WAL, manifests and transient files. Index RAM excludes the
  OS page cache and allocator overhead.
- Seven timed trials after one warmup with rotating layout order. Each
  point trial uses 32,768 random hits, either individually on the owner
  or using its 32-point windows. A scan trial uses 4,096 inclusive
  16-record scans. Rates count whole queries per second. The owner loop
  includes producing results and excludes dispatch and verification.
  The fixture verifies the returned bytes for every query.

| Fixture | Layout | Disk B/row | Saved | Index B/row | Point/s | Batch hits/s | Scans/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| fixed | rows | 123.59 | 0.0% | 4.16 | 721,666 | 1,170,391 | — |
| fixed | columns | 105.16 | 14.9% | 4.16 | 514,482 | 799,935 | — |
| fixed | hybrid | 105.05 | 15.0% | 4.16 | 558,424 | 896,074 | — |
| mixed | rows | 127.73 | 0.0% | 4.16 | 558,737 | 1,010,850 | — |
| mixed | columns | 106.52 | 16.6% | 4.16 | 528,175 | 689,387 | — |
| mixed | hybrid | 106.55 | 16.6% | 4.16 | 573,225 | 850,418 | — |
| lists | rows | 314.28 | 0.0% | 2.86 | 869,202 | 1,460,577 | 141,189 |
| lists | columns | 265.53 | 15.5% | 2.86 | 654,896 | 996,556 | 132,317 |
| lists | hybrid | 296.03 | 5.8% | 2.86 | 558,200 | 863,655 | 118,526 |

### What the size selector buys

For 28 zero ordinals, the constant code uses one byte. The 29 offsets
0, 64, …, 1792 need three bytes with linear encoding including the
tag and the encoded step. For 28 timestamps cycling from 1,700,000,000
to 1,700,000,003, frame of reference takes 14 bytes including the base
and 28 two-bit differences. The selector computes each candidate size
and emits just the winning representation. It never decodes earlier
positions to recover an offset. Checksums typically occupy 113 bytes
per full group, including the packed-column tag.

For a point hit, constant-time access to one lane still requires checking
the metadata CRC and decoding descriptors for that block. Split keys
and values can add a dependent payload access. The v5 stride calculation
avoids most of this work on equal-sized records. Full-index mmap reads
verify the selected record in all layouts. Frame CRCs cover complete
groups for scans and compaction.

### Write costs and variability

One load per fixture and layout in each pass. Updates include WAL work
but exclude building input batches. The flush total spans eight explicit
calls. Compaction is one eight-to-one rewrite. Times are repeated on
each CSV line for convenience. Each pair below gives the exploratory
pass followed by the final pass. A single run of the writer is noisy.
The median read rates above are from the final binary.

The [first pass](columns-pilot.csv) preceded the faster paths for common
column headers, aligned integers and contiguous payload verification
and prefetching additional metadata lines. Local temporary probes on a
warm fixed group found opening and checking the metadata more expensive
than verifying one selected row after opening. Wall times varied on the
shared host. The two builds cannot isolate any individual optimization.

| Fixture | Layout | Update s | Flush s | Compact s | Final point range/s | Final batch range/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| fixed | rows | 4.39 / 8.09 | 4.19 / 5.52 | 2.73 / 2.61 | 621,107–790,715 | 981,525–1,326,498 |
| fixed | columns | 4.49 / 6.78 | 4.01 / 5.54 | 2.28 / 2.50 | 141,599–579,624 | 731,632–863,226 |
| fixed | hybrid | 4.48 / 7.08 | 4.11 / 7.37 | 2.77 / 2.79 | 472,030–588,452 | 773,133–981,693 |
| mixed | rows | 4.69 / 4.94 | 4.47 / 5.77 | 2.70 / 3.79 | 424,632–640,356 | 780,616–1,150,810 |
| mixed | columns | 5.41 / 5.44 | 5.33 / 5.17 | 2.87 / 3.45 | 464,981–577,398 | 367,267–802,835 |
| mixed | hybrid | 5.25 / 5.55 | 4.34 / 4.98 | 2.65 / 3.41 | 166,705–624,358 | 343,378–931,286 |
| lists | rows | 1.66 / 1.34 | 1.45 / 1.46 | 1.44 / 1.42 | 717,396–946,577 | 645,033–1,601,971 |
| lists | columns | 1.56 / 1.36 | 1.38 / 1.66 | 1.38 / 1.23 | 610,295–710,494 | 753,060–1,043,754 |
| lists | hybrid | 1.70 / 1.31 | 1.59 / 1.61 | 2.04 / 2.04 | 277,244–639,233 | 755,055–1,020,763 |

## Consecutive groups of four files

[Level trials](level.csv). This is the [linked-index experiment](linked.md)
over 8 or 16 files at **one** level. Each consecutive group of four has
its own independent index. The four-file layouts are isolated in-memory
prototypes. They do not participate in the DB benchmarks above.

The total stays at 3,145,728 physical rows. Doubling the file count
halves the rows per file. All queries use ordinal zero. In the overlap
fixture half of each file is shared across all files, so distinct key
counts differ between widths. Uniform hits sample distinct keys.
Oldest and newest sample only keys unique to those files. Every hit
checks the source file, including newest-version precedence. Rates are
medians across seven trials of 65,536 queries after warmup.

Full uses separate directories and four interleaved filter words per
group. Linked uses one directory per four files without Bloom. Union
adds one four-bit-per-distinct-key Bloom per four files. Production
can interleave up to eight per-run filters. These results compare
routing choices inside the prototype only.

| Keys | Files | Layout | Index B/row | Uniform/s | Oldest/s | Newest/s | Absent/s |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| disjoint | 8 | Full | 4.145 | 901,203 | 1,437,290 | 1,926,118 | 9,610,913 |
| disjoint | 8 | Linked | 3.479 | 950,417 | 1,304,227 | 1,703,211 | 3,958,528 |
| disjoint | 8 | Union | 3.979 | 1,067,188 | 1,478,702 | 1,905,356 | 9,099,649 |
| disjoint | 16 | Full | 4.150 | 1,024,645 | 1,490,084 | 2,290,632 | 6,009,575 |
| disjoint | 16 | Linked | 3.484 | 933,500 | 1,121,790 | 2,154,749 | 2,272,623 |
| disjoint | 16 | Union | 3.984 | 1,031,479 | 1,419,381 | 2,264,632 | 5,688,790 |
| shared | 8 | Full | 4.145 | 1,109,700 | 1,557,392 | 2,002,262 | 10,140,050 |
| shared | 8 | Linked | 2.228 | 1,105,247 | 1,434,097 | 1,804,951 | 4,610,979 |
| shared | 8 | Union | 2.541 | 1,180,444 | 1,642,611 | 1,718,973 | 11,625,268 |
| shared | 16 | Full | 4.150 | 947,458 | 1,583,790 | 2,153,500 | 5,610,185 |
| shared | 16 | Linked | 2.232 | 876,241 | 1,198,406 | 2,173,550 | 2,285,017 |
| shared | 16 | Union | 2.544 | 1,054,587 | 1,532,454 | 2,461,860 | 6,035,778 |

Newest hits benefited from the smaller files and the narrower set
of queried keys. Absent keys have to check four groups with 16 files,
double the number with eight. There is no consistent uniform-hit benefit to 16.

## Actual tiered compaction

[Flush timings](fan.csv). Separate from the routing experiment, the
real DB uses full-index RawRows mmap runs with its normal filters.
Each trial writes the same 16 batches of 8,192 unique keys and mixed
56–72 byte values, flushing after each. At fan-in eight we observe
two promotions. At 16 there is one. Each flush includes any automatic
merge it triggers. The two passes each ran five trials with alternating
order. The table reports medians of per-trial results. Peak flush is
the maximum in one trial. This short test excludes deeper cascades.

| Fan-in | Total flush ms | Peak flush ms | Final live runs |
| ---: | ---: | ---: | ---: |
| 8 | 454.0 | 104.6 | 2 |
| 16 | 409.4 | 149.8 | 1 |

Across both passes the median peak increased by 43% at fan-in 16.
Median aggregate flush time was 10% lower, though the two passes
disagreed on which setting had the lower total time. A full tree
with fewer levels could behave differently.

## Reproduction

Run each command separately on an idle host. The checked-in level
trial data uses the same four-file layouts in both widths.

```sh
cargo bench --locked --bench ordered -- --columns
cargo bench --locked --bench ordered -- --columns --mixed
cargo bench --locked --bench ordered -- --columns --lists
cargo bench --locked --bench linked -- --level
cargo bench --locked --bench linked -- --level --overlap
cargo bench --locked --bench ordered -- --fan
```
