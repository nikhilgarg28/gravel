# What would make Gravel ready to deploy?

Gravel is experimental. The first deployment to validate is an embedded,
rebuildable cache with one process owning the directory. A durable store
has additional requirements. The following are proposed release gates.

## What maintenance does today

1. Reaching the WAL byte threshold rotates the log between batches. A
   background job writes the sealed memtable to a new immutable run.
   Explicit `flush()` waits for publication. Neither operation merges old runs.
2. Without retention limits, old runs stay on disk until the application
   calls `compact()`. Repeated overwrites can grow space usage and the
   number of indexes and files that reads must consider. Expiry and deletes
   hide old values immediately according to read semantics. Reclaiming
   their storage takes a rewrite.
3. `compact()` seals the active WAL, includes all older runs, resolves
   versions per partition and writes one replacement table per initialized
   shard. Including all older runs makes dropping tombstones and expired
   rows safe. Gravel publishes the manifest before retiring the inputs.
   `ShardedDB::compact()` drains prior requests and pauses new dispatch
   on each owner while it rewrites that owner's shards in sequence.
4. For disposable caches, `cache_limits` instead permanently drops whole
   oldest runs on publication and reopen. Live values can disappear. A
   single oversized run can leave the shard empty. Manual compaction is
   rejected for initialized shards in this mode. A cache can ship with
   FIFO eviction if measured hit rates and write costs are acceptable.

## Before using it as a cache

- **Correctness and recovery.** Compare randomized writes, duplicate
  ordinals, scans, overwrites, TTLs, deletes, and evictions to a reference
  model. Interrupt publication at each sync, rename and retirement boundary.
  Inject short writes, delayed errors, corruption and full disks. Verify
  that an acknowledged deletion cannot expose an older value. Rehearse
  quarantining a broken directory and rebuilding from the source of truth.
- **Resource bounds.** Stress skewed keys, sustained writes, slow readers,
  large scans and cancellations. Bound outstanding request and response
  bytes as well as message counts. Track WALs, temporary output, pinned
  files, heap use, decoded blocks, outstanding slices and descriptors.
  Exercise backpressure and shutdown under load. Verify that steady-state
  resource use stabilizes. The per-shard file budget and per-worker decoded
  payload limit alone cannot guarantee a bound on physical usage.
- **Service behavior.** Replay representative sizes, reuse distances, skew
  and concurrency on the intended SSD, including a working set larger than
  RAM. Measure throughput and p50/p95/p99 latency during flushes, eviction
  and recovery. Test native io_uring and positional I/O separately. Compare
  the same total RAM budget across decoded data, OS page cache and filters.
  Include the time spent assembling batches. Use a timeout or a small batch
  for interactive calls. Never wait indefinitely to fill a throughput batch.
- **Operations.** Expose per-owner queue depth and delay, throttling, hit
  source, run count, filter probes, disk bytes, evictions, failed builds,
  sync latency, recovery time and backend selection. Establish alerts and
  rollback criteria before a canary. For a rebuildable cache, route
  failures to the source of truth and keep errors observable.

## Additional work for retained data

- Replace the full rewrite barrier with incremental background compaction
  triggered by run count and byte pressure. Budget read/write bandwidth,
  split output before the v2 32-bit index or data offsets overflow, and
  keep tombstones and expiry markers until every older overlapping input
  has been covered. Bound merge memory independent of partition skew.
  Today the replacement coexists with all inputs and needs the largest
  decoded partition plus a hash per distinct output key.
- Specify the acknowledgement contract. The default one-second periodic
  WAL sync permits recent data loss on power failure. Setting
  `wal_fsync_interval_ms = None` syncs before acknowledgement. Validate
  both modes with crash and filesystem fault tests on supported platforms.
  A write batch is atomic within one shard. A multi-key read does not
  provide a common snapshot.
- Stabilize the file format, bound decoding of damaged input, provide
  backup, restore and upgrade tooling, and verify rollback from a failed
  migration. An optional daemon also needs a versioned protocol, client
  isolation, overload handling and a plan for upgrading the sole owner
  of a directory.
