# CLI startup, shutdown and warm reads

Run on a quiet host with at least 3 GiB of temporary storage and enough
free memory for the fixture, active tables and page cache.

```sh
cargo bench --locked --bench lifecycle
cargo bench --locked --bench lifecycle -- --reads
```

Use `--quick` for a smoke test. The full lifecycle sweep uses 256 logical
shards, two workers, four partitions per shard, 32-byte keys, 64-byte
values, default ordered runs and mmap. A child process loads and flushes
each fixture so the measuring process never has to free the loader's heap.
The fixture line gives the row count and total live index plus data bytes.
The OS page cache is warm. No trial drops the page cache.

The first lazy open is reported separately. Each of 11 subsequent trials
alternates the order of eager and lazy startup. The first three times in
each row measure cumulative microseconds from just before `open_mmap`.

- **Open** includes locking the root, validating the layout and starting
  both owners. Eager mode also recovers every shard.
- **First hit** includes reading and checking one known value. The
  destination changes each trial.
- **All shards** includes an additional `get_many` with one hit per shard.
- **Exit** measures just the final call with all shards open and clean.
  Lazy uses `shutdown()` and eager uses `close()`.

The second table isolates the exit choice with lazy open in both cases.
It times exit after one read, then separately after a single write with
the default one-second WAL sync interval. Each write targets a different
shard. The write itself is outside the exit timer. Pending builds, a large
active WAL or a slow fsync can substantially change these costs.

The `--reads` run uses 1,048,576 keys. It opens all shards before timing
nine passes over the same deterministic random trace. The two columns
after the trial number report nanoseconds per key for 8,192 sequential
`get_key` calls and 65,536 points in batches of 256. Both include client
routing, replies and value checks. For comparison with the parent of the
lifecycle change, copy the benchmark and its Cargo target there, remove
assignments to `lazy_open` and substitute `close` for `shutdown`. Neither
open nor exit is in these read timers.

See [PR #4](https://github.com/nikhilgarg28/gravel/pull/4) for measurements.
