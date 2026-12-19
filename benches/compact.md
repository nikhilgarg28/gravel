# Automatic groups, RawRows and LMDB

> Historical comparison. The bottommost policy here used offsets. The harness
> now selects offsets explicitly to reproduce these trials. See the
> [current mmap comparison](fingerprints.md).

Automatic selection is now the default for new ordinal runs. With
the default bottommost residency policy, v7 beat the original v5
RawRows in both passes for fixed and mixed values. Across the two
passes it won 24 of 28 fixed point trials and 19 of 28 mixed point
trials. Final point rates were 2.33× and 1.88× the previous Zstd
default. The resident index stayed the same size as v5. Immutable
file size fell by 15.4% for fixed values and 16.5% for mixed values.

Full fingerprints changed the comparison. Direct v7 and v5 fixed
lookups traded places across passes. The large fixed-hit gain in the
[isolated prototype](hybrid.md) did not repeat end to end. With mixed
values, the final build won 14 of 16 full-index trials in both modes.
Full-index v7 beat both LMDB paths on individual hits. With the default
bottommost policy, LMDB led on individual hits in the final pass.
The database was warm and all values were small. These measurements
do not establish cold-storage performance.

## Point reads per second

Medians from the final pass. Each row compares the same query trace.
Gravel returns owned `Bytes` handles to mapped data on v5 and v7 hits.
LMDB's borrowed slices are valid for one transaction. Its copy path
produces independently owned bytes. LMDB has no Gravel residency policy.
It was timed again in each comparison to show host variability.

| Values | Index | Auto | v5 | Zstd | Auto batch | v5 batch | Zstd batch | LMDB borrow | LMDB copy |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fixed | full | 867,686 | 913,368 | 265,882 | 1,998,155 | 2,031,465 | 283,834 | 500,029 | 652,562 |
| fixed | bottom | 487,257 | 372,423 | 209,379 | 571,320 | 411,709 | 236,857 | 586,822 | 596,887 |
| mixed | full | 854,043 | 731,361 | 210,996 | 2,336,553 | 1,800,968 | 226,416 | 559,906 | 599,910 |
| mixed | bottom | 456,145 | 415,208 | 242,771 | 550,330 | 480,417 | 256,983 | 579,985 | 617,794 |

**Full** retains one 64-byte fingerprint group per 28 rows plus EF
and Bloom filters. **Bottom** is the default. With just one run,
it uses offsets instead of resident fingerprints. It checks the
entire data frame on each hit, so the direct row path is unavailable.
These are mmap owner-local results. Ordinary file reads, cross-thread
dispatch, cold storage and mixed read/write traffic may behave differently.

## Did the gains repeat?

Each cell shows the median paired throughput change against v5 and
the number of faster trials. These compare times on the same trace,
which can differ from a ratio of the two independent medians above.
The first pass explicitly requested the new writer. In the final
pass the default selected it. That pass also added x86-64 prefetch
of an estimated payload address alongside variable-row offsets,
and support for cached non-mapped v7 frames. Neither build uses a
decoded cache in this benchmark. The builds ran at different times.
Differences between passes cannot isolate the effect of prefetch.

| Values | Index | Read | Initial | Final |
| --- | --- | --- | ---: | ---: |
| fixed | full | point | +8.2% (8/12) | -3.7% (7/16) |
| fixed | full | window | +7.0% (8/12) | -6.5% (6/16) |
| fixed | bottom | point | +7.7% (9/12) | +32.5% (15/16) |
| fixed | bottom | window | +16.0% (9/12) | +30.0% (14/16) |
| mixed | full | point | -3.8% (6/12) | +9.4% (14/16) |
| mixed | full | window | +5.2% (7/12) | +21.8% (14/16) |
| mixed | bottom | point | +28.1% (10/12) | +7.8% (9/16) |
| mixed | bottom | window | +27.6% (8/12) | +10.3% (11/16) |

## File sizes and build times

The final pass has one build per engine and fixture. File bytes include
data and the immutable index for Gravel, and the length of `data.mdb`
for LMDB. They exclude transient files, WALs, lock files and manifests.
Index bytes are Gravel's reported heap allocations per record. They
exclude mapped pages and allocator overhead. The dash for LMDB means
we did not measure an equivalent index allocation.

| Values | Engine | File B/row | Full B/row | Bottom B/row | Update s | Flush s | Compact s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| fixed | auto | 104.59 | 4.16 | 2.02 | 6.10 | 3.26 | 2.15 |
| fixed | rows | 123.59 | 4.16 | 2.02 | 5.74 | 3.15 | 2.56 |
| fixed | zstd | 105.98 | 4.16 | 2.02 | 5.91 | 4.86 | 4.19 |
| fixed | lmdb | 186.04 | — | — | 47.56 | — | — |
| mixed | auto | 106.66 | 4.16 | 2.02 | 5.37 | 3.55 | 1.67 |
| mixed | rows | 127.73 | 4.16 | 2.02 | 5.52 | 4.23 | 2.07 |
| mixed | zstd | 108.79 | 4.16 | 2.02 | 6.06 | 5.66 | 4.17 |
| mixed | lmdb | 186.00 | — | — | 47.56 | — | — |

Gravel writes a synced WAL batch, flushes eight runs, compacts them
into one and reopens. The flush column sums eight explicit calls.
LMDB performs one synchronous write transaction per batch including
B-tree insertion. Its update time includes each put. Gravel's update
time excludes building the batch in memory. These workloads do different
work at commit. Write times are single observations repeated in the CSV
for convenience. The data is high entropy. Zstd may save considerably
more space on real compressible records.

## Method

[All trials](compact.csv) and [benchmark source](../src/disk/compact/bench.rs).
One Clockworker owner, one logical shard, 64 partitions, manual compaction,
mmap, 16 KiB group target. The test-only v5 writer is the original
RawRows control. Zstd is the former v2 default. Auto uses v7 groups.
The benchmark uses only compact-eligible rows. Lists, sparse metadata,
deletions, TTLs and large records have correctness tests but are outside
these performance claims.

- Each fixture has 3,145,728 distinct 32-byte keys at ordinal zero.
  Fixed uses 64-byte values. Mixed cycles lengths through 56, 64 and
  72 bytes. Every immutable database exceeds the reported 260 MiB L3
  cache of this shared Intel Xeon Platinum 8573C host.
- Build all stores from identical batches of 8,192 records. Rotate
  Gravel build order. Reopen each Gravel database under each residency
  policy. LMDB keeps one environment. Run one warmup, then 12 initial
  or 16 final trials per case. Rotate all eight timed paths by one each
  trial. The final pass covers every position twice.
- Use 32,768 shuffled random hits per trial. Gravel times the owner loop
  with individual calls or `get_many` windows of 32. LMDB uses one read
  transaction per trial and includes transaction creation. Both include
  collecting results and exclude input construction, verification and
  result destruction. Check every value against expected bytes.

Run on an idle host with several GiB of temporary space. Prefix with
`GRAVEL_QUICK=1` for the small correctness fixture used in CI.

```sh
cargo test --locked --release --lib disk::compact::bench::compare -- --ignored --nocapture
```
