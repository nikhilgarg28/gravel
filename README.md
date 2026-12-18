# Gravel

Gravel is an experimental Rust key-value store. It maps a byte key and a
64-bit ordinal to a byte value. Use ordinal zero for a plain key-value
lookup, or scan a range of ordinals within one key.

Immutable tables group records by key hash, key and ordinal. A compact
Elias–Fano index locates groups. Fingerprints filter candidates before
Gravel reads a compressed group and checks the full key and ordinal.
Each 64-byte index group holds up to 28 fingerprints. Scans check the
high byte of each fingerprint first. For ranges of up to 16 ordinals they
also check the full fingerprints before reading data. The comparisons use SSE2 on x86-64
and a scalar loop elsewhere.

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
  space. The positional backend uses up to four blocking helpers per owner.
- **Batching.** `get_many` sends one message per participating worker.
  It preserves order, duplicates and misses. Reads within a message run
  sequentially and can observe different versions. A `WriteBatch` must
  target one logical shard. Check `shard_for` to partition independent
  writes. Cross-shard batches fail before any write. Scan endpoints are
  inclusive and limits apply after deletion and expiry checks.
- **Hot data.** `decoded_cache_bytes` defaults to zero. Set a per-worker
  budget to keep validated decoded groups in a FIFO. Point hits reuse the
  fingerprint matches to locate rows. Returned `Bytes` values share the
  group, so even a small value can keep it alive after eviction or close.
  Budget separately for these handles, in-flight requests, cache metadata
  (including 112 bytes of offsets per group) and the OS page cache.
  Uncached reads copy the selected value out of scratch space.
- **Retention.** Setting `cache_limits` authorizes permanent FIFO eviction
  on open and publication. Gravel removes whole oldest runs, including live
  values. A run larger than the byte budget can evict the entire shard.
  WALs, temporary builds and files pinned by readers require additional
  space. Without limits all records are retained until overwritten, expired
  or deleted. Settings apply per shard, including the memtable threshold.
- **Sizing.** Unused shards allocate no database files. Each initialized
  shard needs a lock, a WAL and a descriptor per open immutable run.
  Budget for all shards and concurrent builds. Small caches may benefit
  from fewer shards. Closing publishes even a small active table, so reuse
  the handle. Share it with `Arc`, stop new work and call `close()` on
  the owned handle to drain requests, report errors and join the workers.
- **Linux.** Build with `--features io-uring` to let `IoBackend::Auto`
  select io_uring for compressed block reads when permitted. Inspect
  `io_backends()` to see the actual choice per worker. Set `options.io`
  to `IoBackend::IoUring` to require ring setup or `IoBackend::Positional`
  to force the portable path. Frames of 16 MiB or larger use positional
  reads. WALs, builds and metadata use Tokio file I/O.

## Read path and maintenance

Before probing individual indexes, Gravel tests a blocked Bloom filter for
the key across up to eight adjacent runs of the same filter size. A single
aligned cache line contains the relevant words. False positives go through
the normal index and full-key checks. Older v2 files without filters always
participate. Set `link_runs = false` to keep these filters out of RAM on
reopen. New files still include them. The [benchmarks](benches/README.md)
include [filter costs](benches/routing.md) and a
[worker scaling and read profile](benches/scaling.md).

By default there is no automatic physical compaction. For a store without
FIFO eviction, `db.compact().await?` merges each shard's runs and active
writes into a single table. Newer values win and obsolete tombstones and
expired values are discarded. The operation seals a WAL before the rewrite,
then publishes a replacement manifest before removing inputs. A sharded
compaction is a barrier per worker. Schedule it during quiet periods.

Compaction needs room for the replacement alongside the inputs, memory for
the largest decoded partition and a hash per distinct output key. The v2
table format uses 32-bit offsets. Keep each shard's compressed live data
and index individually below 4 GiB if you intend to compact. FIFO caches
use eviction instead and reject compaction on initialized shards.
See [deployment requirements](PRODUCTION.md) for the remaining work.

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

**Experimental format v2.** Start with a fresh directory. There is no
migration from the original prototype. Keep the partition count fixed.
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
