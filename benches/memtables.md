# Hashbrown versus BTreeMap for Gravel memtables

**Default since `a4f0f0c`** — Hashbrown with the blocked Bloom filter.
The active table takes ownership of each batch after WAL append. Sealed
tables keep the same representation. The disk format, recovery protocol,
public API and run filters are unchanged.

## 1,572,864 distinct keys

Median nanoseconds per operation through the single-DB API, lower is better.
Flush time is divided by the number of rows. A published hit finds the key
in an older mmap run after checking the active table.

| Memtable | Active hit | Miss | Published hit | Insert | Replace | Flush/row |
|---|---:|---:|---:|---:|---:|---:|
| B-tree + Bloom, previous default | 1,395 | 188 | 550 | 2,175 | 1,781 | 1,988 |
| Hashbrown | 751 | 238 | 576 | 1,342 | 1,049 | 2,118 |
| Hashbrown + Bloom | 727 | 184 | 544 | 1,341 | 1,038 | 2,062 |
| B-tree + Bloom, owned | 1,914 | 244 | 614 | 2,286 | 1,774 | 1,753 |
| Hashbrown, owned | 755 | 253 | 595 | 1,219 | 1,055 | 1,721 |
| **Hashbrown + Bloom, owned** | **740** | **177** | **496** | **948** | **852** | **1,694** |

The first three rows use identical batch cloning. Switching just the table
with Bloom retained cut active lookup time by 48% and insert time by 38%.
Flush cost rose 4% in that comparison. Taking ownership also removes the
first clone of each freshly allocated key and value from the write path.
Compared with the previous default, the combined change cut active lookup
time by 47% and insert time by 56%.

Bloom costs 2 MiB here. It avoids most hash probes for absent keys, including
queries that must continue to disk. Skipping it raised miss latency by
54 ns with cloned batches and 76 ns with owned batches. The smaller
differences in active hits and the write advantage of the filtered build
varied between runs. The reason to keep Bloom is the consistent saving on
misses with large tables.

The combined change reduced median flush time from 3.13 to 2.66 seconds.
The three individual runs ranged from 2.11 to 3.22 s for the previous
default and 2.53 to 2.74 s for the new one. Treat the flush result as
noisy. The median of the slowest 4,096-row insert batches was 66 ms and
68 ms respectively. This benchmark shows throughput gains and leaves
tail latency under concurrent writes open.

## Heap usage

MiB of additional live allocations relative to a database with the
published run already installed. All columns include the key and value
buffers. Active is sampled immediately after the inserts, before any reads.

| Memtable at 1,572,864 keys | Active | Write peak | Flush peak |
|---|---:|---:|---:|
| B-tree + Bloom, previous default | 435.0 | 435.3 | 442.4 |
| Hashbrown | 394.5 | 395.1 | 401.9 |
| Hashbrown + Bloom | 396.5 | 397.1 | 403.9 |
| B-tree + Bloom, owned | 363.0 | 363.3 | 442.4 |
| Hashbrown, owned | 322.5 | 323.3 | 401.9 |
| **Hashbrown + Bloom, owned** | **324.5** | **325.3** | **403.9** |

Of the 110.5 MiB active saving, 72 MiB came from deferring shared
`Bytes` bookkeeping for unique buffers. A value returned to a reader
can incur that cost later. The flush iterator clones handles for the
merge, so those savings disappear by the end of a flush. Callers passing
already shared buffers should expect smaller savings on writes.

Each partition has its own hash table. Growth leaves spare capacity,
so **budget for the peak at your configured flush size**. Flush sorts
(hash, reference) pairs for one partition at a time. On this 64-bit
host the temporary vector uses 16 bytes per distinct key in that partition,
about 384 KiB for an average partition at the largest size. It never
holds a second copy of all the payloads.

| Rows | Ordinals/key | Active MiB, old → new | Flush peak MiB, old → new | Hit ns, old → new | Eight-row scan ns, old → new |
|---:|---:|---:|---:|---:|---:|
| 65,536 | 1 | 18.7 → 17.7 | 19.2 → 21.2 | 607 → 344 | — |
| 393,216 | 1 | 109.2 → 81.5 | 110.7 → 101.0 | 1,092 → 603 | — |
| 524,288 | 1 | 145.8 → 138.5 | 148.1 → 164.8 | 1,118 → 609 | — |
| 262,144 | 8 | 75.7 → 35.1 | 76.1 → 42.2 | 891 → 661 | 2,653 → 1,622 |
| 262,144 | 256 | 77.8 → 36.8 | 78.1 → 43.2 | 1,086 → 573 | 1,981 → 1,314 |

Multi-ordinal rows share one key and one hash. The first ordinal is
inline. A sorted vector handles appends and short lists. Inserting before
more than 128 existing rows promotes only that key to a B-tree, bounding
subsequent shifts. Bloom is sized by distinct keys. Lookup and flush
break hash ties by comparing full keys.

## Method

- Intel Xeon Platinum 8573C, shared Linux host, Rust 1.100.1, release bench
  profile. The largest active heap exceeded the reported 260 MiB L3.
  One current-thread Tokio runtime, 64 partitions, manual compaction,
  1 GiB flush threshold, mmap, sync before every batch acknowledgement.
- Seed and flush 65,536 keys before timing. Insert 32-byte keys and
  64-byte values in batches of 4,096. For repeated keys, permute the
  ordinal sequence within each key. Time the public update call, including
  WAL work. Build inputs outside the timed intervals.
- Warm each read operation, then rotate the order over six traces of
  16,384 random queries per operation. Check all results outside timing.
  Replace the first 16,384 rows, flush durably, reopen and check a sample
  including the final row. This is a warm single-client test with no
  worker messaging or overlapping compaction.
- Three process runs per configuration. Medians use all 18 read traces
  per operation and three observations for each write or flush. Run
  the three cloning builds in rotating order, then alternate the two
  owned Hashbrown builds. The owned B-tree is a subsequent control.
  Machine load can affect comparisons between phases.
- One separate memory pass per configuration skips reads, performs the
  same replacements and measures peaks through the system allocator.
  Counts requested bytes including temporary buffers. Excludes allocator
  slack, stacks, mmap pages and the OS page cache. Reallocation records
  the change in size. Process RSS will differ.

[Timing samples](memtables.csv) · [Heap samples](memtables-heap.csv)

## Reproduce

Run from the repository root. Add `--quick` after the argument separator
for the smaller CI fixtures.

```sh
cargo bench --locked --bench memtables
cargo bench --locked --bench memtables -- --memory
```

Use separate source trees for the controls. The CSV engine IDs correspond
to these revisions and changes.

| CSV engine | Source |
|---|---|
| `btree` | `f319dda` with the benchmark files and Cargo manifest and lock from `2e336b7` |
| `hash+bloom` | `2e336b7` |
| `hash` | `2e336b7` with `USE_FILTER` set to false in `src/memtable.rs` |
| `owned+bloom` | `a4f0f0c` |
| `owned` | `a4f0f0c` with the same filter edit |
| `owned-btree` | `btree` with the ownership changes below |

For the last control, take `src/db.rs` and `src/table.rs` from `a4f0f0c`.
In the original B-tree's `Memtable::apply`, take `impl IntoIterator<Item =
Entry>`, call `utils::hash(&key)` and insert `(partition, hash, key, ordinal)`
and `value` directly. The benchmark needs only the library build. The
filter switch is internal to the memtable and leaves published runs alone.
