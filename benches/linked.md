# Four-file routing and columnar metadata

These experiments separate two questions. Can a merged fingerprint
directory replace four Bloom filters and four EF indexes? When the
resident index is small, is it worth putting searchable metadata together
in the data file? The linked and columnar formats live only in the
[benchmark](linked.rs). They do not change the database format.

The main benefit of linking was memory savings on repeated versions.
With half of each file shared, a linked index plus a small union filter
used 39% less RAM per physical row than Full. It retained 95% of Full's
absent-key throughput. With disjoint keys this combination saved only
4% of RAM. The simpler column of tags and offsets is worth evaluating
for the bottommost run, where keeping RAM low matters most.

## Finding an individual record in four files

Build a sorted union of the four sources by full `(key hash, ordinal)`
signature. A repeated signature occupies one slot with several file bits.
Distinct signatures that happen to have the same 16-bit tag occupy
**different** slots. A tag alone cannot determine either order or rank.

One Elias–Fano (EF) directory points to 64-byte lines. Each line holds
24 two-byte fingerprints followed by four 32-bit words. In each word,
the low 24 bits indicate which slots occur in that source. The upper
byte gives the starting lane in a source group of 28 records. This is
the four-bit mask per fingerprint transposed to make rank a popcount.

Every 16 lines, a 24-byte checkpoint stores four starting group numbers
and four 16-bit advance masks. One linked line can consume at most
24 records from any file. With full 28-record source groups there can
be at most one boundary crossing per line, even under extreme skew.

For a tag match at slot `j`, visit its source files newest first.

1. Add the number of earlier advance bits to the checkpoint group.
2. Add the number of membership bits before `j` to the starting lane.
   A sum of 28 or more carries into the next group.
3. Read the four-byte source group offset. In that group's mapped byte
   layout, read two adjacent record offsets, check the selected CRC and
   compare the entire key and ordinal. Try other matches on a collision.

Before EF and tail rounding the directory costs 64/24 + 24/(16×24)
bytes per distinct signature, plus 4/28 bytes per physical row for
source offsets. It needs no Bloom filter. The experiment counts each
representation's allocated index capacity separately even though all
representations coexist during the benchmark.

### Constraints on adopting this layout

- Real byte-limited groups can close early. With groups smaller than
  24 rows, a linked line can cross multiple boundaries. Such files
  need a fallback, extra rank information or shorter linked lines.
- The current files store full signatures only at group boundaries.
  A builder needs the ordered row stream to merge. It cannot relink
  files from existing fingerprints alone. The benchmark starts with a
  sorted union, excluding the cost of reconstructing or maintaining it.
- The linked structure replaces the original directories for **point
  lookup**. The reported footprint assumes they can be discarded.
  Persisting the structure, maintaining it through compactions and
  evictions, and using it to route arbitrary scans remain open work.
  Retaining the original indexes would change the memory tradeoff.
- Repeated versions of a key in the fixture share the same ordinal.
  The benchmark checks newest-file precedence, unique signatures,
  partial groups and every hit across every checkpoint. It does not
  simulate expiry, deletions or two keys with identical 64-bit hashes.

## Data layout experiment

Every representation uses variable-size records, a directory of 29
four-byte offsets for each group, and a per-row CRC. The data body
contains a 32-byte key, an eight-byte ordinal and a 56/64/72-byte value.
The synthetic data omits production framing and expiry fields.

- **Full** keeps 28 fingerprints and the group offset together in RAM.
  The matching lane already identifies the row. It has no use for a
  second copy of the same searchable tags on a point hit.
- **Linked** uses the four-file directory above and the same row data.
- **Union** adds one blocked Bloom filter to Linked, using four bits per
  distinct key and three bit positions within a 64-bit word. It can
  reject absent keys before EF. It carries no file information.
- **Offsets** retains only source group offsets alongside EF and Bloom.
  It searches row keys directly and checks the selected row's CRC.
  This is an optimistic linear-search control. Production offsets-only
  reads also verify a complete frame.
- **Columns** moves 28 hash fingerprints into a contiguous 56-byte
  column next to the start/end offsets in data. SSE2 compares the
  column on x86-64. **Scalar** uses a loop over the same tags. The
  compiler may vectorize the loop. Both keep the same resident index
  as Offsets and check the full key, ordinal and selected CRC on hits.
  A persistent version would also need integrity protection for these
  tags before trusting negatives.

Full, Offsets, Columns and Scalar use four interleaved blocked Bloom words and one EF
per file. Each file models one partition. Unlike the DB benchmarks,
these are warm lookup kernels over in-memory byte arrays. They return
borrowed slices and omit the WAL, owner, memtables, mmap faults and
publication. Compare layouts within this fixture only.

### Group scans

The scan fixture starts after locating a 28-row group. It compares
checking all row keys, SIMD matching the key byte of the tag column
in the data, and the same SIMD comparison on resident fingerprints.
Each path computes the whole frame checksum, compares candidate keys
and ordinals and returns an ordinal mask for the inclusive range 0–15.
The checksum and mask are verified outside the timer. One fixture
has 28 distinct keys per group, the other has 28 ordinals of one
key. Results measure processing a candidate group, excluding result
materialization and cross-file merging.

## Measurements

[Raw point trials](linked.csv) and [raw group scans](linked-scans.csv).
Medians on the same Xeon VM as the [LMDB comparison](window.md).
The rates below apply only to the isolated lookup code. Index bytes
are per **physical** record, so repeated versions count separately.

| Key sets | Layout | Index B/record | Hits/s | Absent key/s | Missing ordinal/s |
| --- | --- | ---: | ---: | ---: | ---: |
| disjoint | Full | 4.141 | 994,087 | 18,466,468 | 4,700,425 |
| disjoint | Linked | 3.474 | 917,878 | 5,171,672 | 6,488,312 |
| disjoint | Union | 3.974 | 1,073,657 | 15,085,326 | 7,070,845 |
| disjoint | Offsets | 1.998 | 844,919 | 9,699,933 | 954,818 |
| disjoint | Scalar | 1.998 | 1,086,810 | 19,544,158 | 2,202,896 |
| disjoint | Columns | 1.998 | 872,808 | 13,391,619 | 1,785,610 |
| overlap | Full | 4.141 | 1,073,638 | 23,161,926 | 3,462,383 |
| overlap | Linked | 2.225 | 1,125,577 | 5,997,506 | 6,343,653 |
| overlap | Union | 2.538 | 1,158,747 | 21,910,795 | 6,716,414 |
| overlap | Offsets | 1.998 | 936,618 | 11,833,607 | 651,938 |
| overlap | Scalar | 1.998 | 1,228,033 | 21,318,302 | 1,425,386 |
| overlap | Columns | 1.998 | 1,012,864 | 16,022,966 | 1,436,621 |

The [initial five-layout trials](linked-pilot.csv) at `8837666` preceded
the Union experiment. Linked reached 1.12M versus 1.05M Full hits/s
on disjoint data then, and trailed Full on the repeat above. There is
no consistent point-hit winner. In both passes removing the filter
made absent-key checks several times slower. A missing ordinal for an
existing key is different. The per-file key filters pass every version
and the single linked EF probe helps.

In both passes the scalar tag column beat the linear Offsets control
on successful reads. Explicit SIMD did not beat the scalar loop.
The column costs about two extra data bytes per row. These are warm
results. Compared with resident tags, even a tag mismatch requires
access to data once the Bloom check passes.

For group scans, each rate is groups processed per second including CRC.

| Key distribution | Row checks | Data column | Resident tags |
| --- | ---: | ---: | ---: |
| 28 keys | 814,622 | 806,687 | 842,403 |
| One key | 839,202 | 691,370 | 706,500 |

When every ordinal has the same key, all 28 key tags match. Screening
them again adds work without eliminating any candidates. The single-key
case favored the row loop. With many keys the small rate differences
are within the noise of this experiment.

## Reproduction

```sh
cargo bench --locked --bench linked
cargo bench --locked --bench linked -- --overlap
cargo bench --locked --bench linked -- --scan
```

The point fixtures use 3,145,728 physical records. In the first fixture
all keys are distinct. In the second, half the keys of each file are
shared by all four files. Sample uniformly over **distinct** keys.
An ordinal miss asks for the next ordinal of an existing key. A key
miss asks for a key outside the database. Scan fixtures use 131,072
groups each. Each layout's data exceeds the reported 260 MiB L3 cache.
Each case rotates layout order, warms up once, then runs seven trials
of 65,536 point queries or 32,768 group scans.
