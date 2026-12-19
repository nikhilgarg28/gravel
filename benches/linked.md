# Four-file routing and columnar metadata

These experiments separate two questions. Can a merged fingerprint
directory replace four Bloom filters and four EF indexes? When the
resident index is small, is it worth putting searchable metadata together
in the data file? The linked and columnar formats live only in the
[benchmark](linked.rs). They do not change the database format.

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

All except Linked use four interleaved blocked Bloom words and one EF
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
