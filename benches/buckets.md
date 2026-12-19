# Direct hash buckets for key-only reads

The optional v4 layout follows the [Go Gravel hash table](https://github.com/fennel-ai/rexer/blob/main/go/fennel/gravel/hashtable.go).
Go uses 32-byte buckets and a secondary fingerprint array. Rust uses
one aligned 64-byte cache line with 28 two-byte tags, a four-byte data
offset, a one-byte count, a 23-bit stride and a continuation bit.
The existing SSE2 comparison checks all live tags on x86-64. Other
targets use the scalar path.

The key hash selects a partition as before. In each partition, multiply
the high 32 bits by the number of home buckets and keep the high half
of the product. Bits 16 through 31 supply the tag. Target 23 records
per bucket, fill in hash order and spill forward. The continuation bit
is set only if another row whose home is at or before this bucket
remains. A miss stops at the first clear bit. Skew can make chains long.
This order also lets compaction merge runs with different bucket counts.

On a tag match, uniform buckets use the stride to address a single
row. Variable-size buckets fetch two adjacent 32-bit offsets in the
mapped data before fetching the row. Both check its CRC and full key.
Row headers use 11 bytes including expiry and deletion state. Variable
buckets add four bytes per row plus a final four-byte boundary.
These bytes occupy file space and may enter the OS page cache.
There is no per-row heap allocation in an opened immutable index.

## Index lines per lookup

I simulated bucket placement with the same key generator and partition
function as the benchmark. The index sizes matched the two runs exactly.
For each partition, sort the stored hashes and place each row at the
greater of its home and the previous row's bucket, advancing once if
full. Count the distance from home plus one for every hit. For an
absent key, count from home through the first bucket with a clear
continuation bit and compare the tag in every occupied lane. Absent
keys use the next N key IDs after the N stored keys.

| Keys | Hits in first bucket | Mean buckets/hit | Mean buckets/miss | Misses with any tag match |
| ---: | ---: | ---: | ---: | ---: |
| 3,145,728 | 97.38% | 1.026 | 1.264 | 1,466 (0.047%) |
| 1,310,720 | 97.41% | 1.026 | 1.260 | 582 (0.044%) |

These are logical 64-byte bucket visits per run. They exclude the
partition descriptor, data, memtables and hardware prefetch effects.
The counts describe the layout and do not measure CPU cache misses.

## One warm immutable run

[Raw trials](buckets.csv). Median random hits/s inside one owner on
one logical shard, with 32-byte keys. Each layout was built separately
and paired with its own direct LMDB control. Each pair alternated order
for seven measured trials after warmup. Each trial used 65,536 random
keys. Results were verified outside the timer. Gravel returns owned
handles to mapped slices, while LMDB copies bytes out of one read
transaction. This measures owned results, and excludes queue overhead.

| Value bytes | Layout | Index B/key | Files B/key | Gravel hits/s | LMDB hits/s | Gravel range |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 64 | Ordinal raw | 2.021 | 119.48 | 422,545 | 395,535 | 277,957–483,613 |
| 64 | Ordinal + row table | 23.354 | 140.82 | 924,372 | 435,295 | 775,604–1,027,351 |
| 64 | Buckets | 2.784 | 109.78 | 919,995 | 538,424 | 525,985–1,157,790 |
| 56–72 | Buckets, mixed | 2.784 | 113.96 | 689,999 | 490,002 | 332,260–1,012,337 |
| 256 | Ordinal raw | 2.301 | 311.76 | 145,352 | 430,511 | 117,777–210,396 |
| 256 | Ordinal + row table | 23.635 | 333.09 | 1,075,911 | 538,353 | 919,472–1,292,818 |
| 256 | Buckets | 2.786 | 301.79 | 761,830 | 407,217 | 324,470–1,152,318 |
| 248–264 | Buckets, mixed | 2.786 | 305.96 | 791,073 | 497,206 | 396,373–950,430 |

- The 64-byte test uses 3,145,728 records. The 256-byte test uses
  1,310,720. Mixed tests cycle through the nominal size minus eight,
  the nominal size, and the nominal size plus eight. The smallest
  Gravel run is 329 MiB. The shared Xeon Platinum 8573C VM reports
  260 MiB L3. The indexes fit in cache. Data files exceed it. These
  are warm mmap timings, with no decoded block cache or compression.
- Index bytes include partition descriptors, group storage, Elias–Fano
  allocations, any resident row table and the allocated Bloom words,
  as applicable. Both ordinal runs use default bottommost offsets.
  In the bucket layout the entire measured index is the bucket array
  and its partition descriptors. Totals exclude allocator overhead,
  fixed run handles, WAL, memtables and OS page cache. Files count
  immutable data plus index. Small partitions cost more per key.
- The machine had other work, including builds during part of testing.
  Timing varied substantially. The ranges and the same-trial LMDB
  controls matter more than small differences between medians.
  Read trials used the initial bucket implementation before the build
  scratch cap and additional open checks. The lookup code and on-disk
  layout are unchanged. Use the separate write trials for build costs.

## Eight runs

[Raw trials](bucket-runs.csv). Each run has 131,072 records with
256-byte values. Automatic compaction is off. Each number is the median
of six owner-local trials of 32,768 keys. Ordinal runs use their
default linked filters in the table. The CSV also includes unlinked
controls. Bucket runs have no Bloom filters.

| Layout | Newest hits/s | Oldest hits/s | Uniform hits/s | Absent keys/s |
| --- | ---: | ---: | ---: | ---: |
| raw | 512,054 | 552,692 | 293,404 | 3,510,396 |
| indexed | 1,396,217 | 1,241,095 | 766,528 | 4,135,412 |
| buckets | 1,431,657 | 624,606 | 475,010 | 1,084,560 |

Every absent key probes all eight bucket indexes. A tag collision
can trigger a mapped data read. A linked ordinal run can reject a
whole run before touching its group directory. The balance depends
on how many files a shard keeps and where hits occur.

## Durable writes

[Raw trials](bucket-writes.csv). Medians of six trials rotating
layout order on 131,072 prebuilt records. Each 8,192-row batch
syncs its WAL before acknowledgement. Flush publishes one run.
Point-only runs use the bounded builder. The layouts share the WAL and
memtable update path. Variation in update time indicates host noise.

| Value bytes | Layout | Updates (ms) | Flush (ms) |
| --- | --- | ---: | ---: |
| 64 | raw | 119.0 | 108.2 |
| 64 | indexed | 117.6 | 166.4 |
| 64 | buckets | 117.7 | 137.3 |
| 256 | raw | 224.1 | 257.0 |
| 256 | indexed | 245.2 | 170.7 |
| 256 | buckets | 164.9 | 153.1 |

## Reproduce

Run each command separately, with `--64` and without it for the two
value sizes. The eight-run measurements use only 256-byte values.
Add `--quick` for a correctness check on small fixtures.

```sh
cargo bench --locked --features bench-lmdb --bench small -- --local
cargo bench --locked --features bench-lmdb --bench small -- --local --indexed
cargo bench --locked --features bench-lmdb --bench small -- --local --buckets
cargo bench --locked --features bench-lmdb --bench small -- --local --buckets --mixed
cargo bench --locked --features bench-lmdb --bench small -- --writes
cargo bench --locked --features bench-lmdb --bench small -- --filters
cargo bench --locked --features bench-lmdb --bench small -- --filters --indexed
cargo bench --locked --features bench-lmdb --bench small -- --filters --buckets
```
