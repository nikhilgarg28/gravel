# Gravel

Gravel is an experimental Rust key-value store. It maps a byte key and a
64-bit ordinal to a byte value. Use ordinal zero for a plain key-value
lookup, or scan a range of ordinals within one key.

Immutable tables group records by key hash, key and ordinal. A compact
Elias–Fano index locates groups. Fingerprints filter candidates before
Gravel reads a compressed group and checks the full key and ordinal.
Each 64-byte index group holds up to 28 fingerprints. Scans check the
high byte of each fingerprint first. For ranges of up to 16 ordinals they also check the full
fingerprints before reading data. The comparisons use SSE2 on x86-64
and a scalar loop elsewhere.

See the [read benchmarks](benches/README.md) for commands and
[measurements across one and eight runs](benches/results.md).

## Persistence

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
Use disposable data until the format stabilizes. Tables accumulate until
compaction is implemented.

The [design notes](src/DESIGN.md) describe both existing components and
planned work, including linking and physical compaction.

## Development

Use Rust 1.89 or later, rustfmt and a C compiler for
Zstandard. Run from the repository root.

```sh
cargo fmt --all -- --check
cargo test --locked
cargo test --locked --release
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
