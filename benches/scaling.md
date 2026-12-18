# Where the workers spend time

A small read is cheap enough for the cost of sending it to another thread
to dominate. Batching helps twice. It amortizes each handoff and gives
each owner more useful work before it has to wait for the next message.
If the application already knows the destination, sending independent
batches to each owner also avoids waiting for the slowest of four replies.

## Rerunning the original benchmark

Here is the same [32-caller fixture](shards.rs) that first exposed the
slowdown, with 65,536 keys per case. The [earlier](workers.csv) and
[updated](shards-after.csv) results are medians of three release runs.
Rates are thousands of keys/s. Latencies are per call, including a whole
batch for the last row. These runs include generating requests and
expected results in the throughput measurement.

| Case | Earlier 1 | Earlier 4 | Updated 1 | Updated 4 | Updated p99 1 | Updated p99 4 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Single miss | 264 | 143 | 774 | 103 | 0.45 ms | 2.16 ms |
| Warm file hit | 44 | 25 | 58 | 87 | 3.12 ms | 2.27 ms |
| 32 misses | 1,715 | 520 | 2,240 | 546 | 3.57 ms | 4.39 ms |

The warm file case now scales by 1.49×. Small misses still favor one
worker. In particular, single misses were slower with four workers even
compared with the earlier four-worker result. The timing spread is large
on this shared host. The experiments below separate the main costs.

## Controls and CPU profile

The [raw measurements](scaling.csv) use three separate release processes
per series on a shared Linux x86-64 host, Intel Xeon Platinum 8573C, five
visible logical CPUs with a four-CPU quota, rustc 1.100.1. All tables show
medians. The CPU quota also covers the caller and the blocking I/O pool.
CPU placement was uncontrolled. This is a scheduling profile and a set of
controlled experiments. It cannot attribute cycles to individual functions.

The baseline is `823ad02` and the updated implementation is `d5071b9`.
Each entry below is **thousands of verified keys per second**. A warm file
hit still needs a positional read of compressed data from the OS page cache.
A decoded hit is served from the optional in-process cache.

| Operation | Before 1 | Before 4 | After 1 | After 2 | After 4 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Co-located memtable | 2,975 | 7,704 | 2,585 | 4,527 | 7,761 |
| Empty shard | 986 | 108 | 793 | 235 | 120 |
| Routed memtable | 298 | 144 | 813 | 147 | 130 |
| Routed memtable, 32 keys | 1,368 | 843 | 1,133 | 2,433 | 998 |
| Miss after flush | 355 | 166 | 388 | 400 | 113 |
| Miss after flush, 32 keys | 1,543 | 966 | 1,476 | 2,637 | 1,074 |
| Warm file hit | 58 | 42 | 64 | 68 | 74 |
| Decoded hit | — | — | 247 | 315 | 214 |
| Decoded hit, 32 keys | — | — | 954 | 1,632 | 738 |

- **Empty shard.** This case sends the same request and reply without doing
  a tree search, probing the filters or reading a file. In the baseline,
  caller CPU rose from 582 to 7,688 ns/key for one versus four owners.
  Combined owner CPU rose from 877 to 5,202 ns/key. Over 65,536 requests the
  owners went from 71 to 33,933 scheduled time slices. More frequent
  scheduling and cross-thread communication are expensive even with no
  storage work. On the updated build four owners still needed 31,327
  slices for this control.
- **Small batches.** There are 32 concurrent tasks on one caller thread.
  Sending 32 random keys to four owners usually makes four requests
  and four replies with about eight keys per worker. Each task waits for
  its last reply before sending the next batch. `get_many` preserves
  order. Reads within a worker message are sequential. Concurrent messages
  can overlap I/O.
- **File hits.** Each positional owner can schedule up to four additional
  helpers. Before the changes, going from one to four owners raised helper
  runnable wait from 1.9 to 57.3 µs/key and owner runnable wait from 1.8 to
  40.2 µs/key. Reusing buffers and a bulk decoder cut four-owner helper
  CPU from 55.2 to 13.3 µs/key. Helper wait fell to 19.1 µs/key. The
  throughput improvement is smaller because the handoffs remain.
- **Resident work.** Gravel now hashes once during routing and can resolve
  a memtable hit or definitive filter miss in the dispatcher. It avoids
  spawning a task in those cases. Batches share a snapshot of the shard
  slots. Single-request throughput is still variable. No idle spinning
  is required.

## Longer batches

To reduce the effect of short trials, the sustained series processes
4,194,304 keys per row. Each routed call contains 256 keys. Throughput
is **millions of verified keys per second**. The last column divides the
four-worker median by the corresponding one-worker median.

| Workload | 1 | 2 | 4 | Speedup |
| --- | ---: | ---: | ---: | ---: |
| Co-located memtable, individual reads | 2.45 | 4.30 | 7.69 | 3.14× |
| Memtable, mixed owners | 1.81 | 2.01 | 3.34 | 1.85× |
| Memtable, one owner per batch | 1.87 | 3.48 | 4.79 | 2.56× |
| Miss after flush, mixed owners | 3.09 | 4.02 | 4.53 | 1.47× |
| Decoded hit, mixed owners | 1.63 | 2.44 | 4.17 | 2.55× |
| Decoded hit, one owner per batch | 1.43 | 2.58 | 5.58 | 3.89× |

At four workers the three one-owner decoded trials ranged from 5.45
to 5.59M keys/s. The one-worker baseline was noisy at 0.96 to 1.73M.
There is no routing distinction at one worker. Using the other one-worker
decoded median of 1.63M as the denominator gives 3.42×. The mixed case
ranged from 3.76 to 4.45M at four workers. Treat 3.89× as a result for
this particular setup. The strongest evidence is the absolute rate across
the three four-worker runs.

The `_aligned` cases group keys by `db.shard_for(key) % workers` before
timing, assign the same number of tasks to each owner and cycle through
complete batches, omitting each owner's partial tail. Gravel still hashes
and routes every point. These cases model already partitioned input. The
cost of assembling a batch and any added latency waiting for it are outside
the measurement. With mixed requests, `get_many` does the grouping inside
the timed region and returns results in input order.

**One million lookups per core.** The co-located case exceeds this on
one thread. The four-worker decoded mixed and aligned cases reached 1.04
and 1.39M per worker. They also used the caller thread. Dividing keys by
the sum of measured caller, owner and helper CPU time in each trial gives
medians of 1.16 and 1.46M keys per CPU-second respectively. Individual
routed calls and hits that need decompression remain far below this level.
These data sets fit in cache on this machine. Reaching the same rate on
a random working set larger than the CPU caches is an open question.

## Can one lookup overlap the next?

Yes. With independent keys we can compute the bucket addresses in advance,
prefetch a future line and check the current line while the next load is
in flight. This exposes memory-level parallelism. Existing SSE2 compares
fingerprints within a group. The two techniques can coexist.

The [component trials](components.csv) use 2,097,152 precomputed hashes,
five passes with rotating order, and an eight-run filter layout. The
x86-64 loop issues a T0 prefetch for a key several positions ahead and
checks that every variant returns the same count. Times are ns/probe.

| Filter footprint | No prefetch | 4 ahead | 8 ahead | 16 ahead |
| --- | ---: | ---: | ---: | ---: |
| 1 MiB | 7.49 | 6.82 | 6.51 | 6.54 |
| 512 MiB | 70.73 | 37.86 | 28.90 | 29.11 |

The 512 MiB case is a useful upper-end experiment. It excludes routing,
locking, hashing, Elias–Fano searches, membership-dependent branches
and fetching values. The [40,960-row fixture](routing.md) used only
48 KiB for its filters. Keep prefetch in the benchmark until representative
large-filter workloads show a net gain across the public API. If that
happens, stage probes within each owner's existing batch using pinned
run views. Avoid waiting for unrelated keys just to fill a prefetch window.

## What to copy

These are isolated costs in ns/op for 28 rows of pseudorandom data with
8-byte keys and 19 bytes of framing per row. Each trial reuses one hot
input. The read, checksum and decode cover a whole compressed group.
Copy and slice cover one value. The bulk decoder has a reusable destination
and sized frame. These are independent loops, so adding the columns does
not predict request latency.

| Value | Warm pread | CRC | Streaming decode | Bulk decode | Copy | Slice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 B | 411 | 444 | 29,196 | 94 | 29 | 24 |
| 4 KiB | 5,255 | 7,218 | 47,935 | 3,705 | 134 | 19 |

Small incompressible inputs in a hot loop make bulk decode particularly
cheap. Real values, cold storage and different compression ratios can
change this ordering. The store keeps the streaming fallback for legacy
frames without a declared length and for large frames. The positional
path reuses frame storage and the uncached path can reuse decoded storage.
The Linux ring path still obtains an owned read buffer. Both paths check
the frame checksum and must materialize decompressed bytes.

With `ShardOptions::decoded_cache_bytes` enabled, the owner retains
validated groups. The existing SIMD mask identifies candidate rows and
a 112-byte directory per cached group gives their offsets. Full key and
ordinal checks still resolve fingerprint collisions. `Bytes` slices share
the block with readers across threads, eviction, compaction and shutdown.
Without caching, copying the requested value frees the rest of the group
for reuse. Long-lived slices can pin many times their own size.

## Reproduction

Run these in the repository root. Redirect stdout to a distinct file for
each trial. Use `823ad02` for the original scaling harness and `1d3a056`
for the component trials. The short updated run used the code of
`d5071b9` before adding the optional sustained flag. No instrumentation
feature is required.

```sh
cargo bench --locked --bench scaling
cargo bench --locked --bench scaling -- --sustained
cargo bench --locked --bench components
cargo bench --locked --bench shards
```

- `local` uses a separate standalone DB and Tokio runtime per thread,
  8,192 resident keys per DB, a synchronized start and 4,194,304 checked
  lookups in total. Its aggregate working set grows with thread count.
- Routed cases use 64 logical shards, one caller runtime, 32 closed-loop
  tasks and 8,192 keys total. Each 8-byte key has a 256-byte value.
  Queries use a deterministic permutation. Inputs and expected values are
  prepared before timing. The reported time includes dispatch, result
  ordering and equality checks. Each phase has a warmup. Short runs issue
  65,536 single reads, 32,768 for warm file hits, or 262,144 keys in
  batches. Decoded trials reopen with 4 MiB per worker, enough for the
  entire working set even on one worker.
- Linux `/proc/self/task/*/schedstat` deltas at phase boundaries count
  CPU ns, runnable wait ns and scheduled slices by role. The caller is
  the main thread, owners are named `gravel-*`, and other threads are
  counted as helpers. Threads that exit before the second sample are
  absent. Wait excludes sleeping or blocked time. Per-role times overlap.
  Without procfs these counters are unavailable. Blank cells on local
  runs indicate that only wall time was measured.
- The original `shards` fixture also constructs requests and expected
  values during timing. Its per-call percentiles are in [the updated
  trials](shards-after.csv) and [the earlier trials](workers.csv).
  All disk throughput measurements here used positional I/O on a warm
  page cache. Native io_uring and cold SSD throughput need separate tests.
