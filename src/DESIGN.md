# Gravel: Frozen Ordinal KV Store with Linking and Incremental Compaction

## Summary

Gravel is an immutable ("frozen") key/value storage format optimized
for:

- Fast negative lookups using a few cache lines.
- Fast positive lookups using a few cache lines plus one data read.
- Efficient ordered scans within a single key
  (scan(k, o_min..o_max)).
- Cheap multi-file composition without rewriting data via linking (a
  virtual compaction that rewrites only indexes/metadata).
- Incremental compaction that rewrites data later as a sequential
  merge.

The user-facing data model is a (key, ordinal) → value store:

- **key**: arbitrary bytes
- **ordinal**: user-chosen u64
- **value**: arbitrary bytes

scan order is sorted by ordinal within a key

Users can encode common structures by choosing ordinals appropriately
(two-layer hash tables, time series, lists, sorted sets, etc.).

## Goals and Non-Goals

### Goals

- Frozen file format: once written, files are immutable.
- Point lookup: (k, o) returns value quickly.
- Per-key scans: scan(k, o_min, o_max) returns (o, v) ordered by o.
- Link: create a new logical "level" by combining a few consecutive
  files without rewriting their L2 data.
- Compact: later rewrite into a single compacted file via streaming
  merge.

### Non-Goals (initially)

- In-place updates.
- Cross-key range scans (scan_all(k_min..k_max)).
- Multi-version concurrency within a single file (can be layered via
  LSM levels).
- Fine-grained deletes inside a frozen file (use tombstones in newer
  files).

## API

```
store(k: &[u8], o: u64, v: &[u8])
get(k: &[u8], o: u64) -> Option<Vec<u8>>
delete(k: &[u8], o: u64) // tombstone
scan(k: &[u8], o_min: u64, o_max: u64) -> Iterator<(u64, Vec<u8>)>
```

**Notes:**

- store/delete apply to an in-memory structure; flushing creates a
  frozen file.
- Reads query multiple frozen files (LSM-style). Newer files shadow
  older ones.

## Core Ideas

Gravel uses three conceptual layers per immutable run (or linked run):

- **L2 (Data)**: sorted records, stored on disk; immutable.
- **L1 (Groups)**: RAM-resident group summaries for fast membership
  check + routing into L2.
- **L0 (EF)**: Elias–Fano index over group "fence keys" to locate
  candidate group(s) in a few cache lines.

## Key Order

Records in L2 are stored sorted by a total order over:

```
X = (H(key), key, ordinal)
```

Where:

- H(key) is a fixed-width hash (e.g., 128-bit).
- key breaks hash collisions.
- ordinal orders values within a key.

This ensures records for a key are contiguous (modulo hash collisions
resolved by key).

## 64-Way Partitioning (Within One Physical File)

Each file contains 64 partitions (P=64) but is stored as a single
physical file.

**Partition assignment:**

```
p = top6bits(H(key)) (or equivalent stable hash prefix)
```

Within each partition:

- records are sorted by (H(key), key, ordinal) restricted to that
  partition.
- partitions are laid out contiguously in the file.

Each partition has its own:

- L0 (EF) over fence keys for that partition
- L1 group summaries for that partition
- L2 group blocks for that partition

A global file header stores:

- per-partition offsets and lengths for L0/L1/L2 regions
- optional checksums / versioning

**Benefits**

- Better cache locality: queries only touch metadata for one
  partition.
- Bounded working set under skew (hot partitions stay hot).
- Linking/compaction can be performed partition-by-partition.

## File Format Overview

A frozen file is logically:

```
FileHeader
Partition[0..63] {
  L0_EF
  L1_Groups
  L2_DataGroups
}
FileFooter (optional checksums / manifest pointer)
```

## L2: Columnar Group Storage + zstd

Records are grouped into fixed-size logical groups of G records
(default G=28). Each group's payload is stored in a columnar layout
and then compressed with zstd.

### L2 Group Payload (before compression)

For G records in sorted order:

**Columns (example):**

- `key_lens[G]` (varint or u16/u32; choose based on max key length)
- `keys_bytes[sum(key_lens)]` (concatenated)
- `ordinals[G]` (u64 array)
- `value_lens[G]`
- `values_bytes[sum(value_lens)]` (concatenated)
- `kind[G]` (optional 1 byte per record: PUT/DEL)

Encode these columns into a single uncompressed group buffer, then:

1. compress with zstd → `compressed_group_bytes`
2. write to L2 at `group_offset` (as bytes or as block-aligned
   extent)

### On read

1. one L2 read fetches the compressed group
2. decompress group into scratch buffer
3. within the decompressed group:
   - locate record by scanning keys/ordinals (group is small), or
   - optionally do a tiny binary search if you also store per-group
     mini-index (future)

**Columnar helps:**

- compression ratio (repeated structure, similar key/value lengths)
- faster decode for scans (can decode only ordinals / only lengths
  first if desired)

## L1: Group Summaries (RAM)

Each partition has M = ceil(N_partition / G) groups.

Each group g has:

- `F[g]` = X_first_in_group (fence key)
- `data_ptr[g]`: pointer to L2 group payload (prefer 32-bit block id
  or 32-bit relative offset)

### L1 for single file (per partition)

Keep per-group entry small (ideally 1 cache line):

- `fp[]`: fingerprints for the G records (packed, 16 bits each: 8
  bits h(key) + 8 bits h(key, ordinal))
- `data_ptr`: pointer to compressed group in L2

**Fingerprint:**

Each fingerprint is 16 bits:
- 8 bits: `low8bits(H(key))` - used for early termination when
  scanning for a key
- 8 bits: `low8bits(H(key, ordinal))` - used for matching specific
  (key, ordinal) pairs

This allows early termination during scans: if none of the 8-bit key
hashes in a group match the target key's hash, the group can be
skipped without reading L2 data.

## L0: Elias–Fano (EF) over Fence Keys (per partition)

Build EF over the sequence F[0..M-1] for each partition. EF supports:

- `lower_bound(X)` → candidate group index g

**Read cost:**

- a small constant number of cache line touches (rank directory +
  bitvector superblock + low bits)

**Cache behavior:**

- L0 is small (typically a few KB per partition) and is likely to
  remain in CPU caches during active use
- Super blocks (used for rank queries) are much smaller than the full
  L0 structure, so CPU cache hit rate for them should be very high
- This makes EF lookups extremely fast, requiring minimal memory
  bandwidth

EF never replaces correctness checks; it positions to the right
group(s).

## Linking: Virtual Composition Without L2 Rewrite

### Terminology

- **Link**: create a new logical run from a few consecutive runs by
  building a new L0/L1, while keeping L2 data in source files.
- **Compact**: physically rewrite L2 into a new file by streaming
  merge, optionally dropping shadowed entries and recompressing.

### Linked Run Structure

A linked run is defined by:

- an ordered list of source runs R0..R(K-1) (K small, e.g., up to 8)
- per partition:
  - a new linked L0 (EF over linked-group fences)
  - a new linked L1 (linked groups routing into source L2s)

Source L2 data remains unchanged and referenced.

### Linked L1: Routing to Source Groups (K up to 8)

Linked L1 is built as linked groups of size G in merged order (within
each partition independently).

**Key invariant (typical, enforceable with escape)**

Within a linked group, entries from a given source file tend to come
from either:

- one source group g_f, or
- the next source group g_f + 1

We exploit this to route using small metadata.

### Linked Group Summary (Target: 2 cache lines for K=8)

Assume L2 pointers are u32 block_id (preferred).

**Cache Line 0 (64B): per-source-file group pointers**

For each source file f in [0..K):

- `off0[f]`: pointer to source group g_f
- `off1[f]`: pointer to source group g_f + 1

If each pointer is 4 bytes:

- total = K * 2 * 4B
- for K=8 → 64B exactly

**Cache Line 1 (64B): per-entry metadata**

Per entry (28 entries):

- routing bits: file_id (3 bits) + delta (1 bit) = 4 bits/entry → 14B
  total
- fingerprints: 16 bits per entry (8 bits h(key) + 8 bits h(key,
  ordinal))

**Packing example (G=28, K=8):**

- fp16: 28×16 bits = 56B
- routing: 14B
- total: 70B → exceeds 64B

**Solution options:**
- Reduce group size to G=24: 24×16 bits = 48B, routing = 12B, total =
  60B → fits
- Or use 14-bit fingerprints: 8 bits h(key) + 6 bits h(key, ordinal):
  28×14 bits = 49B, routing = 14B, total = 63B → fits

This yields a linked L1 group summary in 2 cache lines.

### Point lookup in linked run

Given (k,o):

1. Determine partition p from H(k) top bits.
2. Use linked L0 EF for partition p to get candidate linked group id
   lg.
3. Read linked group summary (2 cache lines).
4. Check fingerprints:
   - First check 8-bit key hash: if none match `low8bits(H(k))`, miss
     (no disk)
   - Then check 8-bit (key, ordinal) hash: if none match
     `low8bits(H(k, o))`, miss (no disk)
5. On fingerprint match:
   - decode (file_id, delta)
   - use `off{delta}[file_id]` to jump directly to the source L2
     group
   - read + zstd-decompress that source group
   - scan group to verify exact (k,o) and return value

### Scan in linked run

For scan(k, o_min, o_max):

1. Partition p from H(k).
2. EF lower_bound to starting linked group.
3. Iterate linked groups forward in order; for each linked group:
   - Check 8-bit key hash fingerprints: if none match
     `low8bits(H(k))`, skip group (early termination)
   - optionally batch source group reads: for each file appearing,
     read off0/off1 once and reuse
   - zstd-decompress and scan to emit records for key k and ordinals
     in [o_min, o_max]
4. Stop when key changes or ordinal exceeds o_max.

## Compaction (Physical Rewrite)

When needed (too many linked sources, space amplification, improved
compression):

compact per partition independently:

1. k-way merge source iterators in sorted order
2. apply shadowing/tombstones
3. emit a new single-file run with fresh L2 (columnar+zstd groups),
   L1, and L0(EF)

Compaction is a streaming, sequential IO operation.

## Read Path Across Multiple Runs (LSM)

Reads consult runs newest-first:

1. memtable
2. newest frozen runs
3. linked runs (if present)
4. older frozen runs

Point lookup returns first visible value; tombstone hides older
values.

Per-key scans do a merge across runs restricted to (H(k), k,
ordinals); linked runs reduce merge fan-in.

## Performance Targets

### Point lookup miss

- EF: a few cache lines
- L1 group summary: ~2 cache lines
- usually no disk
- rare fp false positive may trigger one L2 read + decompress

### Point lookup hit

- EF + L1: a few cache lines
- one L2 read (compressed group) + zstd decompress
- scan within decompressed group (G small)

### Scan start

- EF positions to first group
- then sequential linked-group iteration + batched source group
  reads/decompress

## Parameters

- **Partitions**: P=64 (top6bits(H(key)))
- **Group size**: G=28 (or 24 if packing constraints demand fp16 with
  routing)
- **Fingerprint bits**:
  - single-file L1: 16 bits (8 bits h(key) + 8 bits h(key, ordinal))
  - linked L1 (K=8, 2 cache lines): 16 bits at G=24, or 14 bits (8+6)
    at G=28
- **L2 pointer type**:
  - prefer u32 block_id (4KB blocks → 16TiB addressable)
- **Compression**:
  - zstd per group, configurable level

## Milestones

### Single-file per-partition format:

- write L2 columnar+zstd groups
- build per-partition L1+EF
- get/scan for one run

### Multi-run reads (LSM semantics):

- tombstones
- newest-first point lookups
- per-key scan merge

### Linking (K=2):

- build linked groups per partition
- build linked EF per partition
- point lookup + scans

### General linking (K up to 8):

- 2-cache-line linked group layout
- escape path for rare invariant violations

### Physical compaction (per partition):

- streaming merge rewrite into a new run
- recompress groups

## Notes on "Link" vs "Compact"

Link is cheap and fast to build, reduces read amplification, and
defers write amplification.

Compact is the durability/space optimization endgame: rewrites data to
reduce space and improve scan throughput.

A typical policy:

- link aggressively to keep read latency low,
- compact opportunistically based on space amplification and linked
  fan-in thresholds.
