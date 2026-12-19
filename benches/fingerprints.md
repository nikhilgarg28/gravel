# Mapped bottommost fingerprints and LMDB

> These measurements predate random-access advice and the smaller EF
> directory. See the [updated cold and warm experiments](immutable.md).

An ordered mmap database now uses the existing fingerprint file for the
bottommost run of each shard. On warm 64-byte values the switch from
offsets to mapped fingerprints raised point throughput from 0.47 to
0.87 million hits/s on one owner. Staging independent reads raised it to
1.84 million. The full heap index was slightly faster by median in this
fixture. The two fingerprint paths traded places across trials.

## What the CPU does

The offsets-only reader knows the group address and row count. It has
no lane mask or decoded row layout. On a compact v7 hit, it checks the
whole frame and walks the group, even after a match. A full fixed group
has 28 rows, each with a 4-byte checksum, 32-byte key and 64-byte value.
The outer CRC covers 2,804 bytes. An offsets-only owner batch also
falls back to separate lookups.

With either fingerprint path, Elias–Fano selects a group. The reader
compares up to 28 tags, checks the selected row's checksum over 96 bytes
and verifies the key. The returned value shares the data mapping.
Mapped groups recover the stride from the next frame address or the
partition boundary. This can cost another cache line. Full groups have
the stride precomputed. Both can prefetch candidate data across 32 probes.

The following timings isolate one repeatedly accessed fixed group.
They exclude routing, EF, task overhead and random page access. The lane
test starts with the correct lane mask. Each number is the median of
nine passes of 200,000 operations in rotating order.

| Hot operation | ns/op |
| --- | ---: |
| Frame length and CRC | 131 |
| Decode and select across the group, excluding outer CRC | 160 |
| Both together | 294 |
| Direct checked row | 41 |

That explains part of the difference even with warm cache lines. The
remaining gap includes different lookup paths, allocation and memory
accesses. These isolated timings cannot assign exact shares to each.

## Warm reads

Median wall ns per hit across 16 trials. The small domain repeats
1,024 keys from the same large databases. The random domain samples
all 3,145,728 keys. Throughput uses the reciprocal of the random median.
Point reads are consecutive calls inside one owner callback. Windows
use that owner's `get_many`. LMDB uses one read transaction per trace
and either borrows slices or copies into owned `Bytes`.

| Path | Fixed hot | Fixed random | Fixed M hits/s | Mixed hot | Mixed random | Mixed M hits/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Offsets point | 1,059 | 2,136 | 0.47 | 1,154 | 2,175 | 0.46 |
| Mapped point | 591 | 1,150 | 0.87 | 518 | 1,209 | 0.83 |
| Full point | 483 | 1,098 | 0.91 | 513 | 1,112 | 0.90 |
| Offsets window | 993 | 1,858 | 0.54 | 1,075 | 1,972 | 0.51 |
| Mapped window | 235 | 544 | 1.84 | 278 | 518 | 1.93 |
| Full window | 209 | 507 | 1.97 | 241 | 497 | 2.01 |
| LMDB borrow | 863 | 1,763 | 0.57 | 804 | 1,798 | 0.56 |
| LMDB copy | 872 | 1,464 | 0.68 | 843 | 1,570 | 0.64 |

Mapped points beat offsets in all 32 paired random trials and each LMDB
path in 30 of 32. The borrowed and copying LMDB loops ran separately
on a shared VM. Their timing difference does not isolate the cost of
copying. Single mapped points stayed below one million random hits/s,
while owner batches cleared it on both fixtures.

### What limits these reads?

- Across the timed warm traces Linux reported zero major faults and
  zero thread storage bytes read. Mapped random points spent 94–95%
  of wall time on CPU, summed across trials. This includes memory stalls.
- The direct path roughly halved random point latency versus offsets.
  Even on the small domain, the fixed point gap was 468 ns. The hot
  frame test confirms substantial CPU work in the offsets path.
- Mapped points took about twice as long on the large domain as on
  the hot subset. Batches improved random throughput by 2.11× and
  2.33×. This is consistent with random memory latency. Batches also
  share a read guard and amortize the cost of dispatch within the owner.
- A separate sequential XXH3 pass over 384 MiB sustained a median
  6.05 GB/s on one core. At 468k hits/s the offsets reader checks about
  1.31 GB/s of fixed payloads. Mapped points check about 0.084 GB/s.
  These counts omit index, cache-line, key and other traffic. Actual
  DRAM traffic could not be measured in this VM. There is little
  evidence of bulk bandwidth saturation. The precise split between
  CPU work and stalls remains unknown without hardware counters.

## Memory cost

Both fixtures use the same heap sizes. The group column includes the
partition directory. The index column also includes EF and the shared
Bloom filter. These are allocated payload bytes, excluding mappings,
page tables, allocator overhead and page cache.

| Policy | Group bytes | Total index bytes | Index bytes/key |
| --- | ---: | ---: | ---: |
| Offsets | 453,624 | 6,356,528 | 2.02 |
| Mapped | 1,024 | 5,903,928 | 1.88 |
| Full | 7,193,984 | 13,096,888 | 4.16 |

Mapped mode avoids a heap copy. Opening still reads and validates the
index, which can warm its pages. Hot mapped pages still consume physical
RAM. The OS can reclaim them under pressure, at the risk of additional
page faults on reads. The file format and run sizes are identical for
all three policies.

## Cold data diagnostic

On a fresh fixed fixture the driver synced and requested eviction of
only its temporary Gravel data files and LMDB data file with
`POSIX_FADV_DONTNEED` while closed. Gravel validated the separate index
during reopen. The first 1,024 random points after opening had no
warm-up. LMDB used borrowed results. Each path ran once.

| Path | Wall ms | Thread CPU ms | Major faults | Storage MiB read |
| --- | ---: | ---: | ---: | ---: |
| Offsets | 644 | 55.8 | 56 | 301.1 |
| Mapped | 730 | 56.2 | 56 | 301.1 |
| Full | 363 | 52.9 | 56 | 301.1 |
| LMDB | 3,192 | 123.3 | 99 | 556.8 |

Here storage and page faults dominate. Mapped reads spent about 8% of
elapsed time on CPU. Linux read almost the entire data file to return
64 KiB of values, consistent with aggressive read-ahead. A major fault may involve many disk requests. The best next
storage experiment would compare random-access advice on point reads
with default read-ahead, including the trade-off for scans and merges.

This one cold pass measures a transition into cache on a shared VM.
Release compilation was running concurrently. Use the fault counts and
read volumes to interpret the stall, and avoid ranking engines by these
wall times. It does not simulate a steady workload larger than RAM or
a fully evicted index.

## Reproduce on Linux

[Trial CSV](fingerprints.csv) · [Driver](small/fingerprints.rs) ·
[Hot frame test](../src/disk/compact/tests.rs)

Shared Xeon Platinum 8573C VM, 260 MiB reported L3, Rust 1.100.1.
One shard, 64 partitions, one owner, mmap, default v7, no decoded cache
or automatic retention. Load eight runs and compact to one. Copy the
closed directory before reopening with each policy. Each trace has
32-byte keys, ordinal zero and either 64-byte values or a repeating mix
of 56, 64 and 72 bytes. Gravel files were 314 and 320 MiB, LMDB about
558 MiB. All exceed the reported L3. These are successful small reads.
Miss-heavy workloads, scans, shared worker queues, eviction tracking
and multi-run trees can behave differently.

Each warm trial covers 32,768 queries. The driver rotates path order and uses identical input IDs for all
engines. Exclude input preparation, callback dispatch, verification
and dropping results. Verify every returned byte after timing. Discard
one warm-up trial per domain. The thread counters bracket each trace
and include a small amount of measurement overhead. The cold run uses
a separate fixture. Add `--quick` for a small correctness run.

```sh
cargo bench --locked --features bench-lmdb --bench small -- --fingerprints
cargo bench --locked --features bench-lmdb --bench small -- --fingerprints --mixed
cargo bench --locked --features bench-lmdb --bench small -- --fingerprints --cold
cargo test --locked --release --lib frame_costs -- --ignored --nocapture
```
