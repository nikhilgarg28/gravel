# Where a Hybrid hit spends its time

A point lookup already knows the likely row number after the fingerprint
match. There is usually only one lane to check. Splitting a column helps
when many rows use it together, or when its value can be inferred without
fetching it. Fetching another array to read one field can cost more than
the bytes saved.

## Follow one fixed hit

Use 28 distinct 32-byte keys, ordinal zero, no expiry, no deletions and
64-byte values. The full-index mmap paths share Bloom routing, EF and a
64-byte fingerprint group. After that their dependencies differ.

- **RawRows** knows the frame address and the stride from the index. Lane
  `i` starts at `frame + 12 + 119*i`. It verifies the four-byte checksum
  against the other 115 bytes, checks the key and ordinal, and returns
  a shared slice. The batch reader can prefetch that exact address.
- **Hybrid** reads the frame length, then the metadata length and checksum.
  Its 123-byte metadata section includes 112 bytes of checksums for the
  28 lanes. Even a single lookup checks all 123 bytes. After decoding the
  key width and row offsets it checks the selected 96 bytes and compares
  the key and ordinal. A smaller file can still mean **219 vs 115 bytes
  checksummed per hit** in two separate areas of the mapping.
- **Mixed lengths** cost RawRows a dependent load too. It needs two
  adjacent u32 offsets. Hybrid's 165-byte directory in the component
  fixture includes bit-packed offsets. It happens to cross an important
  threshold for the checksum library.

There is no row-by-row search here. These costs all come after a match.
A miss with no matching fingerprint pays none of them. The offsets-only
and paged paths, scans, merges and ordinary file reads verify whole
frames and have different tradeoffs.

## Isolate the costs

[Component trials](hybrid-profile.csv) time the release build using
wall-clock loops with black-boxed results. Timings are independent
measurements. They include different loop and compiler costs and should
not be added. All times below are median ns per operation.

| One hot group | Fixed | Mixed |
| --- | ---: | ---: |
| Stock metadata CRC | 180 | 15 |
| Optimized metadata CRC | 28 | 16 |
| 128-byte CRC control | 9 | 8 |
| Stock 96-byte CRC control | 82 | 89 |
| Optimized 96-byte CRC control | 11 | 12 |
| Parse descriptors on checked metadata | 94 | 105 |
| Open group including optimized CRC | 130 | 106 |
| Select from open group without row CRC | 60 | 67 |
| Select from open group with optimized row CRC | 73 | 91 |

On x86-64 with PCLMUL and SSE4.1, crc32fast 1.5 switches algorithms at
128 bytes. The short-input helper fills a 128-byte stack buffer with
leading zeros and the input, calls the library and applies a length-only
correction from a shared 512-byte table. It preserves the IEEE CRC on
disk. For equal-length messages the XOR of their CRCs is independent of
a common prefix. The correction compares the zero message at both lengths.
A test compares all lengths through 256 at 64 different starting offsets.
Other CPUs keep the library path. This optimization trades a small stack
copy for faster verification. Returned mmap values still share the file.

The specialized Hybrid reader recognizes the existing encoding for zero
ordinal, zero expiry, constant Data kind, full-width checksums and a
constant key length encoded in one byte. It reads only the offsets with the general
integer decoder. The metadata and selected row checks remain mandatory.
Other groups fall back to the original decoder. No new write policy,
index allocation or disk version is needed.

## After the fingerprint match

Use one hot group or random addresses across 131,072 full groups per
layout (at least 351 MiB of data per layout, exceeding 260 MiB reported
L3). The groups repeat the same 28 keys to keep query data hot. Mixed
values cycle through 56, 64 and 72 bytes within each group. The writer
uses actual frame offsets. A trace selects one matching lane and returns
the value, excluding hashing, EF, fingerprint matching and dispatch.
Each pass has a warmup and nine measured trials of 65,536 hits. Rotate
path order and report the median over three passes on the shared Xeon
Platinum 8573C VM. RawRows and both Hybrid readers use the same short
CRC optimization. Both Hybrid readers share **the same mapped bytes**.

| Layout | Hot fixed | Hot mixed | Random fixed | Random mixed |
| --- | ---: | ---: | ---: | ---: |
| RawRows | 103 | 103 | 677 | 899 |
| Generic Hybrid | 213 | 246 | 769 | 803 |
| Specialized Hybrid | 135 | 148 | 564 | 651 |
| Compact prototype | 56 | 66 | 341 | 481 |

The compact layout won 22 of 27 paired random trials on fixed data and
23 of 27 on mixed data against RawRows. Specialized Hybrid also beat
RawRows here despite losing on one hot group. Random results depend on
the file footprint, access pattern and host. For example, the three
fixed compact medians were 337, 328 and 558 ns. This fixture has hot
query keys and repeats the same record contents at each address. Use
the real database below to judge overall performance.

The **compact prototype** models only this last step. The three layout
bytes in a resident group hold constant key width and a u16 stride.
A zero stride selects a directory of u16 offsets. Ordinal zero, no expiry
and Data kind are implicit. Each record keeps its CRC adjacent to its
key and value, binding the checksum to key width, frame address and lane.
A fixed group occupies 11 + 28 × 100 bytes, or 100.39 bytes per row
before the index. RawRows takes 119.43 and Hybrid 100.89. The prototype
keeps the space saving while letting the CPU issue the row load early.

This prototype is confined to the ignored profiling test. It assumes
eligible groups and has no persisted index reader, scans, compaction or
general fallback. Its timings are not database throughput. A production
version would need versioned dispatch, full-frame validation and fallback
for wider or nonconstant fields. Decide automatically at write time per
group if that design wins in end-to-end testing.

## Whole database

[Database trials](hybrid-db.csv) use the [ordered benchmark](columns.md)
with 3,145,728 distinct keys, one owner, one shard, eight runs compacted
to one, reopen, mmap, full fingerprints and 4.16 index bytes per record.
All queries hit. Each build has one warmup and seven measured trials per
case, each with 32,768 checks against expected results. Wins count paired
trials faster than RawRows in the same build. The two builds ran at
different times. Compare layouts within each build first.

Both builds include the short CRC optimization and automatic decoder.
`spec` is 602305f. `predict` (a5a8d24) also prefetches the approximate
row address in x86-64 batch windows. It assumes a common Hybrid prefix
of 25 + 4 × count bytes, then estimates stride from the remaining bytes
and count. That is exact for the fixed fixture's typical full group.
For other v6 groups it may fetch unrelated bytes. Hints are bounds
checked and never used for decoding.

| Build | Fixture | Layout | File B/row | Point/s | Wins / 7 | Batch hits/s | Wins / 7 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| spec | fixed | rows | 123.59 | 867,024 | — | 1,495,561 | — |
| spec | fixed | hybrid | 105.05 | 724,749 | 0 | 1,183,896 | 2 |
| spec | fixed | columns | 105.16 | 606,473 | 0 | 880,079 | 1 |
| spec | mixed | rows | 127.73 | 787,195 | — | 1,487,800 | — |
| spec | mixed | hybrid | 106.55 | 726,484 | 2 | 1,116,647 | 1 |
| spec | mixed | columns | 106.52 | 560,597 | 1 | 847,275 | 0 |
| predict | fixed | rows | 123.59 | 893,377 | — | 1,749,107 | — |
| predict | fixed | hybrid | 105.05 | 745,708 | 2 | 1,490,469 | 2 |
| predict | fixed | columns | 105.16 | 567,202 | 0 | 854,408 | 0 |
| predict | mixed | rows | 127.73 | 539,524 | — | 1,265,405 | — |
| predict | mixed | hybrid | 106.55 | 636,703 | 6 | 1,279,176 | 4 |
| predict | mixed | columns | 106.52 | 535,339 | 3 | 746,469 | 0 |

RawRows led fixed-size reads in both builds. Hybrid saved 15% of file
bytes and reached 79% and 85% of RawRows throughput in fixed batches.
The mixed results were less consistent. RawRows itself moved between
787K and 540K individual hits/s while its read algorithm stayed the
same. The batch ratio improved on both fixtures with prediction, but
the host variability makes a precise speedup hard to establish. Keep
RawRows as the read-first recommendation. The existing default write
policy (Zstd) and index residency policy remain unchanged.

## Reproduce

Use a release build on an otherwise idle host. Run each command separately.
The ignored profile needs about 1.2 GiB of temporary files per fixture.

```sh
cargo test --locked --release --lib disk::columns::profile::matched_lane -- --ignored --nocapture
cargo bench --locked --bench ordered -- --columns
cargo bench --locked --bench ordered -- --columns --mixed
```
