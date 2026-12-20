# Gravel

Gravel is an experimental Rust key-value store. It maps a byte key and a
64-bit ordinal to a byte value. Use ordinal zero for a plain key-value
lookup, or scan a range of ordinals within one key.

For content-addressed caches see [plain puts and write-once workloads](#plain-puts-and-write-once-workloads)
and [measurements with writes in flight](benches/immutable.md).
For point reads and ordinal scans together, see [ordered raw mmap](#ordered-raw-mmap),
[mapped fingerprints against LMDB](benches/fingerprints.md),
the [automatic layout benchmark against v5 and LMDB](benches/compact.md)
and the [read path comparison](benches/ordered.md).
For small random reads without scans, see [point-only mmap](#point-only-mmap)
and its [footprint and LMDB measurements](benches/buckets.md).

By default, immutable tables group records by key hash, key and ordinal. A compact
Elias–Fano index locates groups. Each shard's deepest, oldest run uses
file-backed fingerprints on ordered mmap reads and four-byte group
offsets on ordinary file reads. Other runs retain full fingerprints.
Each 64-byte group holds up to 28 fingerprints. With fingerprints, scans check the
high byte first, then the full fingerprints for ranges of up to 16
ordinals. Comparisons use SSE2 on x86-64 and a scalar loop elsewhere.

## Embedded disk cache

Use `ShardedDB` for independent worker threads. This example gives two
workers 16 logical shards. Each shard can retain eight immutable runs or
64 MiB of published index and data files, whichever limit is hit first.

```rust
use gravel::{CacheLimits, DBOptions, ShardOptions, ShardedDB, Table, WriteBatch};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
let dir = tempfile::tempdir()?;
let mut storage = DBOptions::new(dir.path().to_owned(), 3, 2 << 20, 8);
storage.cache_limits = Some(CacheLimits { max_runs: 8, max_bytes: 64 << 20 });
let mut options = ShardOptions::new(storage, 2);
options.shards = 16;
options.decoded_cache_bytes = 4 << 20; // 4 MiB of decoded payload per worker
let cache = ShardedDB::open(options).await?;

let mut write = WriteBatch::new();
write.set("doc".into(), 0, "title".into(), None);
write.set("doc".into(), 1, "excerpt".into(), Some(3600));
cache.update(write).await?;
let values = cache.get_many(&[("doc".into(), 1), ("absent".into(), 0)]).await?;
assert_eq!(values, vec![Some("excerpt".into()), None]);
assert_eq!(cache.scan(&"doc".into(), 0, 1, None).await?.len(), 2);
// Optional destructive cleanup across the entire cache.
let stats = cache.trim_to_size(512 << 20).await?;
assert!(stats.after_bytes <= 512 << 20);
cache.close().await?;
# Ok(())
# }
```

- **Ownership.** The default is 256 logical shards. Each hashes the whole
  key, so every ordinal stays together. The shard count and partition
  count are fixed on disk. Change the number of workers on reopen without
  moving data. Each worker owns shards where `shard % workers == worker_id`.
  Use a separate directory from a standalone `DB`.
- **Scheduling.** Each owner runs the pinned [Clockworker](https://github.com/nikhilgarg28/clockworker)
  executor over a single-thread Tokio runtime. Foreground requests and
  background builds have weights 8 and 1. The default queue holds 128
  messages per worker with up to 128 more in flight. Sending waits for
  space. Cross-thread I/O wakeups return through the owner’s Tokio driver
  before entering Clockworker. The positional backend uses up to four blocking helpers per owner.
- **Batching.** `get_many` sends one message per participating worker.
  Each owner handles windows of up to 32 points, combining probes for
  the same data block in each round into a single read and decode. For
  unmapped data, a window uses up to two positional helper jobs or eight
  concurrent ring reads. Independent messages can still read the same
  block. Results
  preserve order, duplicates and misses but can reflect different
  versions. A `WriteBatch` must
  target one logical shard. Cross-shard `update` calls fail before any
  write. Use `put_many` for independent writes. Scan endpoints are
  inclusive and limits apply after deletion and expiry checks.
- **Hot data.** `decoded_cache_bytes` defaults to zero. Set a per-worker
  budget to keep validated groups in a FIFO. Ordinary v7 file reads
  cache the checked payload with its own directory. Mapped v7 reads
  use the file directly. Cached v2/v3 reads reuse row positions. Returned `Bytes` values share the
  group, so even a small value can keep it alive after eviction or close.
  Budget separately for these handles, in-flight requests, cache metadata
  (including 112 bytes of offsets per group) and the OS page cache.
  Uncached positional reads copy the selected value out of scratch space.
- **Retention.** Setting `cache_limits` authorizes permanent FIFO eviction
  on open and publication. Gravel removes whole oldest runs, including live
  values. A run larger than the byte budget can evict the entire shard.
  WALs, temporary builds and files pinned by readers require additional
  space. Without limits only an explicit trim can evict live data. Settings apply per shard, including the memtable threshold.
- **Sizing.** Unused shards allocate no database files. Each initialized
  shard has its own directory, lock, manifest and WAL. Each immutable run
  has its own data and index file pair, even on the same worker. Each
  run keeps a data descriptor open. Compaction never crosses shards.
  Budget for all shards and concurrent builds. Small caches may benefit
  from fewer shards. Share the handle with
  `Arc` and stop new work before calling `close()` or `shutdown()` on
  the owned handle.
- **Resident workloads.** Set `options.io = IoBackend::Inline` to run
  positional reads, decoding and shard recovery reads directly on each
  owner. This includes marker checks, manifest and run index reads and
  WAL replay. Repairs and writes still use Tokio. This saves a
  thread handoff on warm reads. A page fault or slow read can stall
  unrelated shards on the worker. `Auto` never chooses this mode.
- **Linux.** Build with `--features io-uring` to let `IoBackend::Auto`
  select io_uring for compressed block reads when permitted. Inspect
  `io_backends()` to see the actual choice per worker. Set `options.io`
  to `IoBackend::IoUring` to require ring setup or `IoBackend::Positional`
  to force the portable path. Frames of 16 MiB or larger use positional
  reads. Outside inline mode, startup reads also use the blocking pool.

## Short-lived CLI processes

```rust
# use gravel::{DBOptions, ShardOptions, ShardedDB};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
# let dir = tempfile::tempdir()?;
let storage = DBOptions::new(dir.path().to_owned(), 4, 2 << 20, 4);
let mut options = ShardOptions::new(storage, 2);
options.lazy_open = true;
let cache = ShardedDB::open(options).await?;
let hit = cache.get_key(&"artifact".into()).await;
cache.shutdown().await?;
let value = hit?;
# Ok(())
# }
```

By default, opening validates and recovers every initialized shard.
With `lazy_open`, both `open` and [`open_mmap`](#memory-mapped-reads)
still lock the root, check the layout and start the owners. First access
to a shard performs recovery, including index verification, mapping when
enabled, WAL replay and any pending builds. A failed open returns an error
to the request. Untouched shards can have undetected damage or exceed
new cache limits until opened.

Concurrent requests share successful recovery. Each owner admits up to
four shard opens at once. A wide `get_many` overlaps opens within a window.
A hot lookup skips the open lock. Explicit `flush`, `compact` and
`trim_to_size` include dormant shards.

Both exit methods drain accepted calls, finish pending builds, report errors
and join the owners. They only visit opened databases. Choose `shutdown()`
to sync active WALs and avoid creating tiny runs on every CLI invocation.
The next access replays those WALs. Choose `close()` to publish the active
tables as well. A smaller memtable threshold bounds typical replay work at
the cost of more frequent flushes. A single large batch can exceed it.
See [lifecycle and read measurements](benches/lifecycle.md).

## Plain puts and write-once workloads

Use `WriteBatch::put` and ordinal zero with default ordered runs. No
write-once promise or separate file format is required. Use the complete
dependency-sensitive identity as the key. Scope it by artifact type and
format version. Repeated builds may safely put the same key again.

- The v7 writer automatically drops ordinal, expiry and record-kind
  fields for eligible [compact groups](#automatic-group-selection).
  Overwrites, deletes and TTLs remain supported in the same database.
- If every group starts at ordinal zero within a partition, Gravel can
  keep just the hash portion of each wide Elias–Fano low value. It still
  compares the full key and ordinal. A later ordinal inside a group is
  valid even if the group's boundary has ordinal zero.
- Each active or sealed memtable uses one Hashbrown table per partition.
  Gravel reuses the key hash and compares full keys on a match. A single
  ordinal lives inline. Additional ordinals share a sorted vector until
  an insertion would shift more than 128 rows, at which point that key
  moves to a B-tree. Flush sorts references in one partition at a time
  (16 bytes per distinct key in that partition on 64-bit systems).
- At 256 distinct keys a blocked Bloom filter starts rejecting absent
  keys before the hash lookup. It grows geometrically under the write
  lock and stays with the sealed table. Budget roughly 1.33–2.67 bytes
  per distinct key, including deleted and expired keys that shadow disk
  values. Memtable allocations are outside `RunStats::index_bytes`.
  See the [read, write, flush and heap measurements](benches/memtables.md).
- For a disposable cache use `cache_limits` to bound runs per shard
  without rewriting immutable values during promotion. This trades
  additional probes and index space for less write amplification.
  For retained data, tiered merging reduces the number of runs searched.

## Trimming a disposable cache

`db.trim_to_size(max_bytes).await?` flushes pending writes and permanently
removes whole runs. On `ShardedDB` the target applies **across all shards**.
Owners pause for the snapshot and eviction. On a single `DB`, writes can
continue during maintenance. Either way, later writes can exceed the target.
A zero target clears the published cache. A large run may take the result
well below the budget, even to zero.

`TrimStats` reports `before_bytes` after the flush, `after_bytes` and
`retired_runs`. Both sizes sum the lengths of live data and index files.
Allow extra space for the flush itself, WALs, manifests, filesystem
allocation and temporary files. Returned slices can pin unlinked files.
Publishing the new manifest precedes unlinking. Each shard commits
independently, so a failure can leave a partially trimmed database.

Only the oldest visible run of each shard is eligible at each step.
This keeps an old value from resurfacing when a newer run contains its
tombstone or replacement. With `cache_limits`, successful point reads
(including owner batches) refresh one timestamp per run. Across eligible
runs Gravel evicts the least recently used first. Scans do not refresh
timestamps. Untouched runs and reopened databases start with data-file
modification times. Without `cache_limits`, explicit trimming uses these
file times alone. Automatic per-shard limits still use FIFO. A single
shard always retires an oldest prefix.

## Batch consistency and conditional writes

| Operation | Scope | Guarantee |
|---|---|---|
| `ShardedDB::put_many` | Any plain keys | One independent atomic write per participating shard |
| `Table::update` | One shard | One atomic WAL batch, including ordinal writes, TTLs and deletes |
| `get_many` | Independent lookups | Results in input order, possibly from different versions |
| `read_batch` | One shard | One view and one expiry time, preserving order, duplicates and misses |
| `cas` / `cas_at` | One plain key / one ordinal | Compare visible bytes and conditionally replace or delete |

```rust
# use gravel::{DBOptions, ShardOptions, ShardedDB};
# use bytes::Bytes;
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
# let dir = tempfile::tempdir()?;
# let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 65536, 8), 2);
# opts.shards = 8;
# let db = ShardedDB::open(opts).await?;
db.put_many([("a".into(), "one".into()), ("b".into(), "two".into())]).await?;
let key = Bytes::from("a");
let changed = db.cas(key.clone(), Some("one".into()), Some("new".into())).await?;
assert!(changed);
let rows = db.read_batch(&[(key.clone(), 0), (key, 1)]).await?;
assert_eq!(rows, [Some("new".into()), None]);
# db.close().await?;
# Ok(())
# }
```

`put_many` groups by logical shard, preserves input order within each
group (last duplicate wins), and waits for every group. On error,
`PutManyError::failures` maps each failed shard ID to its error. Other
groups succeeded. Use `shard_for` to associate keys with failures.
Cancellation can leave only some groups submitted. Check the outcome
before retrying after cancellation or I/O errors. There is no rollback
across shards.

On `DB` and `ShardedDB`, CAS compares bytes under the shard writer lock.
An expected `None` matches absent, deleted or expired entries. An empty
value is distinct from absence. A replacement of `None` deletes the entry,
and a new value has no expiry. A mismatch returns `Ok(false)` without
logging a write. Errors propagate. Include a generation in the value if a
change away and back must be detected. Normal WAL sync settings apply.
CAS may hold up other writers during a disk read. Replacing an expiring
record also excludes new readers during the WAL append.

`DB`, `ShardedDB` and owner-local `ShardReader` expose `read_batch`.
Use `shard_for` to check placement. A mixed-shard request on `ShardedDB`
returns `CrossShardBatch`, even on a single worker. The read copies
in-memory handles under one read lock and pins the immutable runs before
releasing the lock for disk I/O. Large batches can delay writes during
capture and keep retired files alive until completion. A snapshot covers
only that call. Separate reads and writes do not form a transaction.

## Shard channels and local reads

`db.shard(id)?` returns a borrowed endpoint. All endpoints for one owner
share its bounded queue and its flush and close barriers. You can start
several lookups before waiting for replies. A wrong-shard key fails before
enqueueing. Dropping a reply does not cancel work already accepted.

```rust
# use gravel::{DBOptions, ShardOptions, ShardedDB};
# use bytes::Bytes;
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
# let dir = tempfile::tempdir()?;
# let opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 65536, 8), 2);
# let db = ShardedDB::open(opts).await?;
let key = Bytes::from("document");
let client = db.shard(db.shard_for(&key))?;
let (tx, rx) = tokio::sync::oneshot::channel();
client.send_get(key.clone(), 0, tx).await?;
let header = rx.await??;

// Only the final result crosses back to the client.
let first_chunk = client.read_on_owner(async move |reader| {
    if reader.get(&key, 0).await?.is_none() {
        return Ok(None);
    }
    reader.get(&key, 1).await
}).await?;
# db.close().await?;
# Ok(())
# }
```

Within a callback, `reader.get_many(&points).await?` accepts a slice of
`(Bytes, u64)` pairs for that shard. It returns results in input order
and preserves duplicates. For ordered mmap runs with resident or mapped fingerprints, each window
of up to 32 probes shares a view and stages matching rows before reading
them. On x86-64 the reader prefetches the candidate row, offset pair or
column headers. A tag
collision without a matching key or a different candidate layout falls
back to ordinary reads for that window. There is no batch snapshot
guarantee.

Owner callbacks can read or scan one shard. Keep callbacks short.
Do not block, call maintenance or enqueue
nested work on the same worker. This can deadlock a full queue or a
maintenance barrier. Prefer `get_many` for independent cross-shard keys.

## Blocks and compression

For new runs and compaction outputs, `DBOptions::blocks` defaults to
`BlockOptions { target_bytes: 16 << 10, zstd_level: 1, ..Default::default() }`. Each group
holds up to 28 rows and at most the target number of encoded bytes before
compression, including keys and row metadata. One larger row occupies a
group by itself. Builders reuse their buffers.
Smaller targets reduce decoding per random hit and create more groups,
increasing index memory. Negative Zstandard levels favor encoding speed.

`blocks.compression` chooses the encoding for new files.

- `Compression::RawRows` (default) writes ordered v7 runs. Each flush
  and compaction selects the layout independently for each group.
  The byte target and compaction ceiling count the ordinary v5 row size,
  including its checksum and excluding frame and directory overhead.
  See [automatic group selection](#automatic-group-selection).
- `Compression::Zstd` keeps writing v2 blocks. Consider it for highly
  compressible data or compatibility with an older reader.
- `Compression::Adaptive` tries Zstandard and keeps it when it saves at
  least one eighth of the encoded bytes. Otherwise the block stays raw.
  This decision covers the whole group, which may contain both repetitive
  and high-entropy rows.
- `Compression::Raw` skips compression. Adaptive and raw write v3 runs
  with a codec byte covered by each block's checksum. Older binaries
  reject these runs on open.
- `Compression::Columns` and `Compression::Hybrid` opt into v6
  [column encoding](#column-encoding). They use the same row sizes as
  RawRows for group boundaries and the compaction byte ceiling. The
  final encoded size includes column headers and can differ.

With `Zstd`, set `target_bytes` to `usize::MAX` and `zstd_level` to 3 to restore the
original write policy. Existing v2 runs remain readable under all
policies. Reopening leaves them unchanged until compaction rewrites them.
See [mapped reads against LMDB](benches/mmap.md) for throughput and
file sizes and [the flush sweep](benches/lmdb.md#block-size-and-compression)
for the effects of compression level and block size.

## Memory-mapped reads

Use `DB::open_mmap` or `ShardedDB::open_mmap` for read-only mappings
of immutable data and index files. Both entry points are **unsafe**. Ensure no
other code or process can modify or truncate those files until the last
read and returned slice are gone, even after closing the database.
Gravel creates new files and unlinks old ones during compaction.
The directory lock only coordinates cooperating writers.

On Unix Gravel applies `MADV_RANDOM` to data and fingerprint mappings
on open. This limits speculative I/O on cold point reads. Scans share
these mappings, so long cold scans may take more faults. A streaming
merge uses a separate temporary mapping per nonempty data input with
normal OS read-ahead. The two mappings share page-cache pages but use
additional virtual address space and page tables during the merge.

```rust
# use gravel::{Compression, DBOptions, ShardOptions, ShardedDB};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
let dir = tempfile::tempdir()?;
let mut storage = DBOptions::new(dir.path().into(), 4, 8 << 20, 8);
storage.blocks.compression = Compression::Adaptive;
let options = ShardOptions::new(storage, 4);
// SAFETY: this private directory is used exclusively by Gravel.
let cache = unsafe { ShardedDB::open_mmap(options).await? };
cache.close().await?;
# Ok(())
# }
```

Raw hits return `Bytes` slices that own the mapping. Even one small
slice can delay reclamation of an entire retired run. Compressed hits
share the decoded group and still pay for decompression. The group
path checks block checksums and row structure. Cold page faults may stall
the caller or the shard owner. Paged index reads still use the selected
I/O backend. WALs and publication retain their usual I/O paths.

### Automatic group selection

Each v7 group has at most 28 records. Its layout is a writer decision
and takes no additional space in the 64-byte fingerprint group.

- **Compact rows** apply to ordinary data at ordinal zero with no expiry,
  equal key lengths of at most 255 bytes and room for all records plus
  the offset directory in 65,535 bytes. Equal record lengths use a
  stride. Otherwise the group stores one more 16-bit offset than there
  are rows. Each record contains a CRC, key and value. The CRC also
  binds the record to the frame address, lane and key width.
- **Split columns** can share the key of a list. For at least four
  records with one key and at most 1 MiB of ordinary framed rows, the
  writer tries the column encodings below. It keeps them if the total
  frame is at least a quarter smaller. This threshold limits the extra
  work on point hits. It is an internal heuristic.
- **Ordinary rows** retain the full ordinal, expiry, record kind and
  lengths, using v5 row encoding. This covers other groups, including
  oversized records and mixed key widths.

A checked index descriptor gives mapped readers the address calculation.
A copy of the layout in the checksummed data frame lets scans, merges,
paged and offsets-only readers decode each group independently. Rewriting
a group can change its layout as records expire or are replaced.

### Ordered raw mmap

Use this option for point lookups and scans of `(key, ordinal)` records.
It preserves the cross-run key filters, Elias–Fano directory and aligned
fingerprint groups. No separate row hash table is needed.

```rust,no_run
use gravel::{DBOptions, IndexResidency, ShardOptions, ShardedDB};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
let mut db = DBOptions::new("ordered-cache".into(), 4, 8 << 20, 64);
db.index_residency = IndexResidency::Full;
db.link_runs = true;
// SAFETY: the caller controls the directory and prevents mutation or
// truncation of mapped files until all returned slices have been dropped.
let store = unsafe { ShardedDB::open_mmap(ShardOptions::new(db, 4)).await? };
store.close().await?;
# Ok(())
# }
```

A mapped v5 or v7 run with resident or mapped fingerprints uses the exact Elias–Fano
predecessor. After a 16-bit tag match it reads the candidate row,
checks that row's CRC, key and ordinal, and returns a shared slice.
A fixed stride gives the row address directly for equal-size records.
Variable rows use a small offset directory in the mapped data.
Split columns also verify the metadata checksum.
Unrelated damage in a group may surface later during a scan, compaction
or another point read. Those point reads bypass the decoded block cache.

Scans and compaction verify the entire frame CRC and parse each row. Ordinary
file reads and runs with paged or offsets-only indexes also use the
whole-frame path. The default bottommost policy maps the checked
index on v5–v7 mmap runs. Direct point and batched lookups work even
when a shard has only one run. See the [mapped index comparison](benches/fingerprints.md).

This write option only changes newly published runs. Ordinal databases
can mix v2, v3, v5, v6 and v7 runs. To rewrite existing ordinal runs, use
`compact()` where retention allows it. Older readers reject v7.
The key-only v4 layout below still requires a separate directory.

### Column encoding

To try the experimental v6 layout, set `db.blocks.compression` to
`gravel::Compression::Columns` or `gravel::Compression::Hybrid`. Both keep the same 64-byte fingerprint groups,
EF, Bloom filters and scan semantics. Each group contains up to 28 rows.

Each integer column chooses the smallest supported representation by
encoded bytes including its header. Ordinals, expiry, row kind, checksums
and addressing fields use the same encoder. It compares bit packing
(including full-width integers), a constant, an arithmetic progression,
frame of reference (minimum plus packed differences), and a bitmap of
nonzero positions plus their packed values. Sparse lookups use popcount
on one word. Integer and byte-range access take constant time without
decoding earlier lanes.

- `Columns` stores keys separately from values. Each byte column can use
  plain concatenation, one shared instance or a group-local dictionary.
  Dictionary IDs and offsets use the integer encoder. The size comparison
  charges both. Different records can reference the same mapped bytes.
- `Hybrid` keeps each key next to its value. Key lengths and cumulative
  row offsets are separate integer columns. This avoids a second payload
  address but repeats keys across ordinals.

Mapped reads with resident or file-backed fingerprints check the metadata CRC, verify the candidate key
and value checksum and compare the complete key and ordinal. Hashing,
comparing and verifying payloads still cost time proportional to bytes
touched. A scan, merge or ordinary file read verifies the entire frame.
For ordinary KV groups with zero ordinals, no expiry or tombstones,
a constant key length encoded in one byte and packed u32 checksums, Hybrid recognizes
the encoding automatically and only uses the general decoder for offsets.
The [point-read profile](benches/hybrid.md) compares this with v5 rows
and the prototype that led to v7. These formats add no per-record resident
table. They affect newly published runs only. Older binaries reject v6, so back up before opting
in. The v4 point-only store remains separate. See the
[read, write and tier measurements](benches/columns.md) before choosing
a format.

### Point-only mmap

For a plain byte-key cache, create a dedicated directory with
`DBOptions::point_only()`. Reopen with the same option and `open_mmap`.
The layout is fixed at creation, including in a sharded store. Existing
databases keep their original layout. There is no in-place conversion.

```rust,no_run
use gravel::{DBOptions, ShardOptions, ShardedDB, Table, WriteBatch};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
let options = DBOptions::new("point-cache".into(), 4, 8 << 20, 16).point_only();
let opts = ShardOptions::new(options, 4);
// SAFETY: only Gravel controls the directory. Published data files
// remain immutable while any mapping or returned slice can exist.
let db = unsafe { ShardedDB::open_mmap(opts).await? };
let mut batch = WriteBatch::new();
batch.put("book".into(), "page".into());
db.update(batch).await?;
db.flush().await?;
assert_eq!(db.get_key(&"book".into()).await?, Some("page".into()));
db.close().await?;
# Ok(())
# }
```

- Use `WriteBatch::put` and `WriteBatch::remove` for writes. Call
  `get_key` on the DB, sharded DB or owner reader. Other APIs use
  ordinal zero for the same key, including
  `set` with a TTL and `get_many`. Scans and nonzero ordinals return
  `GravelError::PointOnly`. The shared memtable and WAL still use ordinal
  zero internally. Immutable rows omit it.
- Each run hashes directly to a 64-byte bucket of up to 28 fingerprints.
  Overflow continues in adjacent buckets. Each candidate requires a row
  checksum and an exact key match. Equal-size rows use a stride. Other
  buckets keep row boundaries in the mapped data file. Returned slices
  can pin retired files. The [mapping safety requirements](#memory-mapped-reads)
  also apply here.
- The only resident disk index consists of buckets and partition
  descriptors. `RunStats::index_bytes` counts their allocations.
  Point-only runs omit Elias–Fano, Bloom filters, the optional row
  table and compression. Group residency and block size settings have
  no effect. Keep `link_runs` disabled. Each run uses about 2.8 bytes
  per stored key on large uniform hash distributions. Tiny runs pay
  for partial buckets and empty partitions. Multiple versions of a
  key count separately until compaction.

### Indexed raw mmap

For scans alongside a larger point index, use `BlockOptions::indexed_raw()`
with `open_mmap`. This trades additional RAM and disk space for one
direct row lookup. It works with the existing sharding and LSM policies.

```rust
# use gravel::{BlockOptions, DBOptions, IoBackend, ShardOptions, ShardedDB};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
# let dir = tempfile::tempdir()?;
let mut db = DBOptions::new(dir.path().into(), 4, 8 << 20, 64);
db.blocks = BlockOptions::indexed_raw();
let mut opts = ShardOptions::new(db, 4);
opts.io = IoBackend::Positional; // No ring needed for mapped data.
// SAFETY: only Gravel controls these files for the lifetime of all slices.
let store = unsafe { ShardedDB::open_mmap(opts).await? };
# store.close().await?;
# Ok(())
# }
```

- New raw runs gain an open-addressed hash table per partition. A slot
  contains a 32-bit tag, absolute row offset, row length and CRC. Each
  occupied slot costs about 21.3 bytes including empty slots, both on
  disk and in the heap. `run_stats` reports the heap payload in
  `point_bytes`, separately from `group_bytes`.
- Mapped point reads probe by key hash and ordinal, checksum the selected
  row, compare the full key and ordinal, then return a shared value.
  Errors elsewhere in that block may only surface during a scan, merge
  or another read. Scans, compaction and ordinary file reads keep the
  existing group index and whole-block checks.
- The optional table follows each partition's Elias–Fano data in the
  checksummed v3 index. Readers that understand v3 can skip the extension.
  Mapped opens load existing point tables independently of the write
  policy. Older runs use the group path until rewritten. The default
  uses automatic groups without a per-row table. Point tables require raw
  encoding. The group residency setting still governs the scan index.

## Read path and maintenance

Point-only databases check active and sealed memory, then probe each
run's buckets newest first. For the ordinal layout, after checking
active and sealed memory, Gravel goes directly to the
point table if there is just one indexed, mapped run. Otherwise it
searches newest first. With `link_runs = true` (the default), it first
checks a blocked Bloom filter for
the key across up to eight adjacent runs of the same filter size. A single
aligned cache line contains the relevant words. False positives go through
the normal index and full-key checks. These filters cover keys, including
tombstones, across all their ordinals. In a candidate run without a
mapped point table, Elias–Fano locates the group and full, mapped or paged
fingerprints can reject it before a data read. Older v2 files without filters always
participate. Set `link_runs = false` to keep these filters out of RAM on
reopen. New files still include them. The [benchmarks](benches/README.md)
include [filter costs](benches/routing.md) and a
[worker scaling and read profile](benches/scaling.md).

## Automatic incremental compaction

For retained data the default is size-tiered compaction. A run consists of
an immutable data file and its index. Each new flush creates a level-zero
run. Eight consecutive runs of the same level merge into one run at the
next level. With a 1 MiB WAL threshold, the approximate targets before
compression and deduplication are 1, 8, 64 and 512 MiB. These are **soft
targets**. Rotation happens between batches, explicit flushes create small
runs and overwrites can shrink a merge.

```rust
use gravel::{Compaction, DBOptions, IndexResidency};
# let dir = tempfile::tempdir().unwrap();
let mut options = DBOptions::new(dir.path().to_owned(), 4, 1 << 20, 16);
options.compaction = Compaction::Tiered {
    fan_in: 8,
    max_input_bytes: 512 << 20,
};
options.index_residency = IndexResidency::Paged { min_level: 2 };
# assert!(options.cache_limits.is_none());
```

- Set `fan_in` to 2–64. It controls both the merge count and the nominal
  size multiplier. Each automatic job is also limited by the **sum of
  uncompressed row bytes** in its inputs. The maximum allowed ceiling is
  2 GiB. If no complete window fits, those files stay separate. The ceiling
  bounds work per job. A shard can still accumulate terminal runs. There
  is no automatic output splitting.
- Background builds prioritize a pending flush between promotions.
  Readers pin the old run list while the replacement is built. The merge
  keeps one decoded group per input (up to 28 rows each), the next row,
  an output group and codec buffers. Large values can make groups large.
  Tombstones and expired rows must still hide any data in older runs.
  The oldest prefix can safely discard those markers.
- Opening a shard finishes pending builds and eligible cascades before
  returning. `flush()` also waits for eligible promotions. Normal writes
  can proceed during a build until the memtable limit applies. Budget for
  the output alongside its inputs and for files still pinned by readers.
- Use `Compaction::Manual` to suppress automatic merges. Explicit
  `compact()` rewrites the entire shard into one run one tier above its
  highest input level, bypassing the automatic size ceiling. Each output
  data file and index must fit in 32-bit offsets. Sharded `flush()` and
  `compact()` drain prior work and pause dispatch per owner.
- `cache_limits` takes precedence. FIFO eviction never promotes runs and
  rejects explicit compaction on initialized shards. A merge would change
  which live keys retire together.

### Memory during a merge

Point-only builds stage up to 65,536 shared key and value handles in
one partition to size its directory from surviving rows. Larger
partitions take a counting pass and replay the merge in bounded chunks.
Budget for one encoded output bucket, up to 28 records, plus one
input bucket per run and ordinary writer buffers.

The ordinal layout writes each output group immediately. It keeps one 128-bit
signature per group in the current partition to build its Elias–Fano
directory. Scratch capacity follows the largest partition. The output
Bloom filter is sized from input key counts, populated as rows pass and
folded in place when many keys disappear. Earlier v2 runs supply an upper
bound from filter size or row count. Indexed raw builds also retain
one partition of row descriptors and its encoded hash table during
construction. Budget for the largest partition, including skew from
many ordinals under one key. Each build buffers 256 KiB of data and
64 KiB of index output.

Relinking reuses untouched bands and streams surviving filter words
directly into rebuilt bands. It reads no values. Allow for simultaneous
old and new indexes and filter arrays, including resized bands and
snapshots held by readers. Concurrent shard builds add their own working
sets. The input byte ceiling limits automatic merge work. Peak RAM depends on the sizes above.

## Index residency

The default `IndexResidency::Bottommost` selects **one run per nonempty
shard** at the highest numbered level, breaking ties by oldest manifest
position. Other runs retain full fingerprints. For a single run this
applies even at level zero. On `open_mmap`, ordered v5–v7 runs selected
this way report `ResidentIndex::Mapped`. Older formats and ordinary file
reads use offsets for that run.

Gravel validates the index at open. Mapped fingerprints occupy file-backed,
reclaimable pages. They can still consume RAM when hot. The heap retains
partition boundaries, Elias–Fano and any Bloom filter. During lookup Gravel
reads a 64-byte descriptor and, except at partition ends, the next group's
data offset to recover the frame boundary. This can touch another cache line.
There is no per-row pointer table or on-disk format change.

Gravel revisits the choice on reopen, promotion, flush and eviction.
Readers of older snapshots keep their existing views.

Set `DBOptions::index_residency` on open to override this choice without
rewriting any run. For example, `IndexResidency::Offsets { min_level: 0 }`
uses offsets everywhere. Explicit thresholds cover **every** run at or
above the selected level. Shallower runs retain full groups. All modes
keep the Elias–Fano directory resident and honor `link_runs`.

| Mode | What stays resident | Cost of a point probe after Bloom filtering |
| --- | --- | --- |
| `Bottommost` (default) | Partition boundaries or offsets in one run, full groups elsewhere | Ordered mmap reads probe mapped fingerprints and jump to the matching lane. Other bottom runs use offsets |
| `Full` | 64-byte fingerprint groups | Fingerprint matches proceed to data |
| `Offsets { min_level }` | Four-byte data offsets plus partition boundaries | Exact predecessor, then a data lookup even on many misses |
| `Paged { min_level }` | Page checksums and boundary metadata | Exact predecessor, then a checksummed index read of up to 4 KiB before fingerprint filtering |

Offsets skip fingerprint filtering and require a whole-frame check on v7 hits. For sparse ordinals, an existing
key passes the Bloom filter even when an ordinal is absent. Paged mode can
reject such probes before decompression. Pages use positional I/O or the
selected Linux ring and may be served by the OS cache. A scan or merge
reuses the current page. Each paged run retains one extra file descriptor.
Index offsets in v2 are not necessarily page aligned. Open verifies the
whole file in 64 KiB chunks before decoding the immutable index. It reads
group pages directly into the chosen representation with 4 KiB of scratch,
plus the partition directory and one encoded Elias–Fano partition.

Inspect `db.run_stats().await` or `sharded.run_stats(shard).await?` for
the oldest-to-newest level sequence, file and row sizes, actual residency
and group heap capacity. The `index_bytes` field includes resident
index allocations and a share of any interleaved filter. The group capacity in bytes excludes filters,
Elias–Fano directories, page cache and decoded values. With offsets,
a partition with any short interior group also keeps one byte per group
for row counts. Dense partitions need just the final count.

See [bottommost versus all offsets](benches/residency.md),
[the tier benchmark](benches/tiers.md) and
[remaining deployment work](PRODUCTION.md).

## Standalone storage and persistence

Open a dedicated local directory once and share the database with
`Arc<DB>`. Gravel takes an exclusive file lock. For a clean handoff, stop
writers, await `db.flush()` and drop the last handle. A background build
can retain the lock until it finishes.

```rust
use gravel::{DB, DBOptions, Table, WriteBatch};
# #[tokio::main]
# async fn main() -> anyhow::Result<()> {
let dir = tempfile::tempdir()?;
let mut opts = DBOptions::new(dir.path().to_owned(), 4, 8 << 20, 64);
opts.wal_fsync_interval_ms = None;
let db = DB::open(opts.clone()).await?;
let mut batch = WriteBatch::new();
batch.set("book".into(), 42, "page".into(), None);
db.update(batch).await?;
db.flush().await?;
drop(db);

let reopened = DB::open(opts).await?;
assert_eq!(reopened.get(&"book".into(), 42).await?, Some("page".into()));
# Ok(())
# }
```

- Each batch is one checksummed write-ahead log (WAL) frame. The default
  sync interval is one second. Recent writes can be lost on power failure.
  Set `wal_fsync_interval_ms` to `None` to sync each batch before returning.
- At the configured WAL byte threshold, Gravel switches to a fresh log.
  The old log stays readable while a background worker builds a table.
  It syncs the index and data files, replaces the manifest atomically and
  then retires the old WAL. Directory sync is implemented on Unix.
- Opening the database replays the active WAL and completes pending builds.
  An incomplete final frame in the active log is discarded. A bad checksum,
  a short sealed log or a missing referenced file is an error.
- Retry `WritesThrottled` after a flush. A cancelled request or an I/O
  failure may have committed. Reopen after a persistence error and check
  the result before retrying.

**Experimental format.** Point-only databases use v4 manifests and v4
runs. Older versions reject them. Both layouts use the v2 WAL.
For the ordinal layout, v2 manifests remain readable. The first tiered
replacement upgrades the manifest to v3 because file IDs no longer imply
visibility order. Older binaries reject v3. Back up before upgrading.
The WAL remains v2. Ordinal runs may be v2, v3, v5, v6 or v7 independently
of the manifest version. **New default writes use v7.** Older binaries
reject these runs. To keep writing v2, explicitly select `Compression::Zstd`
before opening, including on recovery. This does not downgrade existing runs. Older runs without a decoded length are readable
but excluded from automatic merges. A
successful manual compaction rewrites them with the new metadata.
There is no migration from the original prototype. Keep partitions fixed.
Use disposable data until the format stabilizes. TTLs saturate at the
last second representable by a 32-bit Unix timestamp.

The [original design notes](src/DESIGN.md) describe an alternative linked
index with explicit source pointers. The current filters select candidate
runs and leave the original per-run indexes intact.

## Development

Use Rust 1.89 or later, rustfmt and a C compiler for
Zstandard. Run from the repository root.

```sh
cargo fmt --all -- --check
cargo test --locked
cargo test --locked --release
cargo test --locked --all-features
```

Ordinary builds use the checked-in Rust bindings. After changing
[`schema/manifest.fbs`](schema/manifest.fbs), install
[flatc 24.12.23](https://github.com/google/flatbuffers/releases/tag/v24.12.23),
run `./scripts/generate-manifest.sh`, and commit the generated changes
with the schema. CI checks that regeneration reproduces the bindings.

## Origin and license

The first eight commits preserve the history of the `gravel/` directory
from `nikhilgarg28/nugi` through `5b20459e02d03426e200cb8be1d6a88f77401971`.
Moving that directory to the repository root changed the commit IDs.

[MIT](LICENSE)
