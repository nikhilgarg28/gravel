# Read benchmarks

See [Hashbrown and B-tree memtables with writes, flushes and heap usage](memtables.md),
[plain puts, write-once read order and random advice](immutable.md),
[mapped fingerprints, offsets and LMDB](fingerprints.md),
[automatic groups against v5 RawRows and LMDB](compact.md),
[RawRows and Hybrid point-read profiles](hybrid.md),
[adaptive encodings and 8 vs 16 files](columns.md),
[ordered owner batches against LMDB](window.md), [four-file routing and columnar metadata](linked.md),
[ordered row reads and scans](ordered.md), [point-only buckets](buckets.md), [small point reads and run filtering](small.md),
[mmap, adaptive compression and owner-local reads](mmap.md),
[the earlier LMDB comparison](lmdb.md), [bottommost versus all offsets](residency.md) and
[tiered compaction, residency and a 1 GiB working set](tiers.md).

Run from the repository root on an otherwise idle host.

```sh
cargo bench --locked --bench reads > timing.csv
cargo bench --locked --bench reads -- --unlinked > unlinked.csv
cargo bench --locked --bench reads --features bench-metrics > counts.csv
cargo bench --locked --bench reads --features bench-metrics -- --unlinked > unlinked-counts.csv
cargo bench --locked --bench shards > workers.csv
cargo bench --locked --bench scaling > scaling.csv
cargo bench --locked --bench scaling -- --sustained > sustained.csv
cargo bench --locked --bench components > components.csv
cargo bench --locked --bench tiers > tiers.csv
cargo bench --locked --features bench-metrics --bench residency > bottommost.csv
cargo bench --locked --bench working_set -- --small > small.csv
cargo bench --locked --bench working_set > large.csv
```

Add `-- --quick` to smoke-test the fixture. CI checks results and
logical work without enforcing a latency threshold. The quick fixture
allows up to four compressed group reads for 64 absent-key scans across
eight runs. Build output goes to stderr.

See [the worker and read profile](scaling.md) for CPU accounting, batch sizes,
prefetch and decoded caching. The [cold index model](index-model.md) examines
the tradeoff between index RAM and extra reads. The [routing study](routing.md) measures filters
and the earlier worker implementation.
The [earlier fingerprint study](results.md) predates cross-run filtering.
Use the specified revisions to reproduce the historical results. The CSV
redirections above write into the repository root, outside this directory.

## Single database

The harness writes a deterministic set of 32-byte keys, then flushes and
reopens it. The same 40,960 records are distributed across one or eight
immutable runs with 16 partitions each. There are 32,768 singletons and
128 lists with 64 ordinals each. Every list belongs to one run. Values
are pseudorandom bytes, either 160 or 1,120 bytes long. This is a synthetic
workload, with no application data or captured queries.

The single-thread Tokio runtime issues one public API call at a time.
The OS page cache is warm after population. Blocking file reads still
use Tokio's blocking pool. Each case warms up with up to 256 calls, then
takes 2,048 samples (32,768 for point misses). Query construction and exact
verification of every result occur outside the timed region. Each row reports
nearest-rank p50, p95 and p99 in nanoseconds. Timings include scheduling,
checksums, decompression and returning owned results. These results do not
measure cold-device latency or concurrent throughput.

- `Newest` and `Oldest` hit singletons in the newest and oldest run.
- `Miss` looks up absent keys.
- `Scan8` reads eight consecutive ordinals at a variable offset.
- `ScanMiss` requests the same range shape for absent list keys.

`index_file_bytes` sums the on-disk index files. The optional
`bench-metrics` feature fills the remaining four fields. Use the default
build for latency comparisons to keep counter updates out of the timed path.

- `index_heap_bytes` counts the capacities of reopened group, partition
  vector, Elias–Fano and interleaved filter allocations. It excludes allocator overhead, the
  database itself, transient buffers and OS caches.
- `probes`, `groups` and `reads` count immutable runs probed, candidate
  groups inspected and compressed groups requested during the measured
  calls. Divide by `samples` to compare logical work per call. Ordinary groups
  use one read for the header and compressed payload. The OS may serve
  the request entirely from cache. These counts do not measure physical I/O or CPU
  cache misses.

## Sharded database

The `shards` harness builds 8,192 eight-byte keys with deterministic 256-byte
values on 64 shards and reopens the same data with one and four workers.
A single-thread caller runtime runs 32 concurrent clients. Each sends
eight warmup requests per case. Each measured case covers 65,536 keys
using individual misses, individual hits or batches of 32 misses. Percentiles
time each API call, including queueing, with correctness checked afterwards.
Use `--features io-uring` to test automatic selection on Linux. The worker
backend list is printed to stderr. Use `-- --quick` for a smaller smoke test.
