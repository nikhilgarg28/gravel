# What would make Gravel ready to deploy?

Gravel is experimental. The first deployment to validate is an embedded,
rebuildable cache with one process owning the directory. A durable store
has additional requirements. The following are proposed release gates.

## What maintenance does today

1. WAL rotation triggers a background flush. In retained mode the default
   planner replaces eight adjacent runs of the same tier with one file
   pair at the next tier, subject to a decoded input ceiling. Each merge
   streams sorted rows and publishes its own atomic manifest update.
   New WALs can be sealed while compaction is running. Recovery follows
   the manifest's visibility order, including when file IDs are out of order.
2. Expiry and deletes hide old values immediately. Partial merges keep
   shadow markers until all older runs have been covered. Reads pin
   old files until their snapshots finish. Opening or explicitly flushing
   a shard can wait for an entire cascade.
3. `compact()` remains an explicit full rewrite. It bypasses the automatic
   ceiling and has to fit in a single output run. Sharded maintenance
   operations drain requests and pause new dispatch on each owner.
4. For disposable caches, `cache_limits` permanently drops whole oldest
   runs on publication and reopen. Live values can disappear. This mode
   disables tiered merges and rejects manual compaction. A cache can ship
   with FIFO eviction if measured hit rates and write costs are acceptable.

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
- **Mapped data.** Before enabling mmap, verify that external cleanup,
  restore and maintenance jobs can never truncate or change a published
  file in place. Exercise FIFO retirement while clients hold slices.
  Measure bytes pinned by unlinked files, page faults, owner stalls and
  reclaim after the last slice is dropped. Keep the ordinary backend
  available for workloads with unpredictable cold reads.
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

- Add multi-file outputs for terminal tiers, bandwidth and CPU budgets
  shared across shards, and an explicit limit on outstanding merge debt.
  Today a job larger than the ceiling stays queued as separate files.
  Splitting must preserve ordinal scans, marker visibility and atomic
  publication. Budget for input and output indexes, the output filter,
  the largest partition's signatures and encoding, concurrent relinking,
  and the largest decoded group per input. Manual compaction has unbounded
  fan-in. Open validates all index bytes in chunks in every mode.
- Specify the acknowledgement contract. The default one-second periodic
  WAL sync permits recent data loss on power failure. Setting
  `wal_fsync_interval_ms = None` syncs before acknowledgement. Validate
  both modes with crash and filesystem fault tests on supported platforms.
  A write batch is atomic within one shard. Use `get_many_consistent`
  for a single-shard snapshot. Ordinary `get_many` reads and cross-shard
  `put_many` groups are independent.
- Stabilize the file format, bound decoding of damaged input, provide
  backup, restore and upgrade tooling, and verify rollback from a failed
  migration. An optional daemon also needs a versioned protocol, client
  isolation, overload handling and a plan for upgrading the sole owner
  of a directory.
