# How much of the oldest index should stay in RAM?

This historical model predates automatic compaction and the offsets and
paged implementations. See [the actual measurements](tiers.md) for the
current choices. The model used a sequence of immutable runs per shard
without a fixed bottom level. Open reads and validates each full v2
index, then retains per-partition Elias–Fano structures and 64-byte
groups in memory. Cross-run Bloom filters are optional. The OS may
also hold file pages. The following experiment changes no storage policy.

## Two ways to shrink the index

Keep the Bloom filters and Elias–Fano search in RAM. Consider an exact
predecessor search on the cold run instead of the current approximate
window, which can include multiple groups.

- **Paged groups.** Fetch the candidate fingerprint group on demand.
  A cold index page adds a dependent read before fetching data. A 4 KiB
  page can fit 64 groups before headers or checksums. Pages must be
  aligned and independently verifiable. v2 checksums the whole index
  and derives frame lengths from adjacent offsets at open. A new layout
  should encode lengths or boundary offsets so a lookup does not have to
  read the next page. Prefer asynchronous reads to a page fault stalling
  an owner thread.
- **Offsets only.** Replace each 64-byte group in RAM with just the
  four-byte start of its data frame. The next offset or the end of the
  file supplies its length. Keep the compact partition directory.
  This recovers 60 of the 64 bytes without an index read. Every key
  passing the Bloom filter with a predecessor now needs a data block
  lookup. The decoder must still check the full key and ordinal.
  A production design also needs row counts or a validated way to
  parse to the end of a frame.

## Measurements

Use revision `c071fc5` and run the following on the [read fixture](README.md). The [raw counts](index-model.csv)
come from checked public reads with no decoded cache. The added counters
run only with the benchmark feature. They track table 1, the oldest run
in a fresh directory. These are logical reads and modeled capacities.
They exclude the cost of an asynchronous page cache, page metadata,
outstanding slices and allocator overhead.

```sh
cargo bench --locked --features bench-metrics --bench reads -- --index-model
```

| 40,960 rows | Current index heap | Groups in oldest | Gross savings paging those groups | Gross savings keeping offsets |
| --- | ---: | ---: | ---: | ---: |
| Single run | 169,976 B | 1,472 | 94,208 B (55.4%) | 88,320 B (52.0%) |
| Eight equal-row runs | 200,856 B | 191 | 12,224 B (6.1%) | 11,460 B (5.7%) |

This is a large difference between a compacted base and one of eight
similarly sized runs. Even in the single-run case the offset savings
buy space for only 345 additional 256-byte values before any overhead.
Spending RAM on the index can prevent far more reads than caching a
small uniform sample of values. Concentrated reuse can change that.

| Oldest run of eight | Queries | Probes after Bloom | Current data reads | Modeled data reads with offsets only |
| --- | ---: | ---: | ---: | ---: |
| Newest-run hit | 2,048 | 0 | 0 | 0 |
| Oldest-run hit | 2,048 | 2,048 | 2,048 | 2,048 |
| Absent key | 32,768 | 361 | 0 | 361 |
| Existing oldest-run key, missing ordinal | 2,048 | 2,048 | 5 | 2,048 |

The last column counts nonempty exact predecessor results on the real
query stream. It assumes one candidate block per predecessor on this
fixture. Filters operate on keys, so they cannot reject an absent ordinal
of a present key. Paging the fingerprint group can still reject those
misses before reading data, at the cost of an index lookup. Neither
approach guarantees one extra I/O across overlapping runs, hash collision
chains or range scans. Both would need collision-safe routing and a
validated fallback before shipping.

## What to test next

Gravel defaults to offsets on [one run per shard](residency.md).
Compare the modes at fixed total RAM on a trace
that includes repeats, missing ordinals, scans, writes and eviction.
Measure page misses, decoded bytes pinned, actual SSD bytes and p99,
including reads that reach several runs. If a large cold base dominates
RAM, compare offset-only for plain point workloads with paged groups for
sparse ordinal workloads. Consider a small per-owner cache of hot values
before the disk index when a single row in each group gets most of the
traffic. Such a cache needs byte accounting, expiry checks, invalidation
on updates and run retirement, and protection against stale in-flight fills.
