# Mapped data and shard-local reads

Both engines return values that survive the call. Gravel can return
slices of an immutable mapping or of a decoded group. LMDB copies the
value before ending its read transaction. A client that can process
LMDB data inside the transaction may see different results.

## Random hits

Median keys/s, 64 keys per request, nine trials. Each caller waits for
its current request to finish. The LMDB columns use the same trials as
adaptive mmap. [Raw trials](mmap.csv) also include controls for the other
policies. All modes use four Gravel workers and 16 shards.

| Callers | Value | Adaptive mmap | LMDB async | LMDB direct |
| ---: | --- | ---: | ---: | ---: |
| 1 | 256 B | 246,097 | 288,626 | 459,976 |
| 1 | 4 KiB | 244,383 | 307,334 | 522,846 |
| 1 | 64 KiB | 123,124 | 52,503 | 102,958 |
| 4 | 256 B | 401,046 | 842,016 | 1,528,836 |
| 4 | 4 KiB | 429,738 | 585,373 | 1,320,803 |
| 4 | 64 KiB | 193,169 | 82,196 | 73,913 |

In the paired four-caller trials direct LMDB led all nine times at
256 B and 4 KiB. Adaptive mmap led all nine times at 64 KiB.
The 64 KiB parallel case retains 128 MiB of logical replies for validation
and has eight batches per caller. Allocation, copy cost and scheduling
matter heavily here. These results describe this particular workload.

### Same API with one key at a time

Median keys/s over three trials with one caller. The cross-thread round
trip still dominates small mapped hits. Direct LMDB runs on the caller.

| Value | Adaptive mmap | LMDB async | LMDB direct |
| --- | ---: | ---: | ---: |
| 256 B | 12,264 | 17,896 | 294,150 |
| 4 KiB | 16,645 | 23,149 | 298,006 |
| 64 KiB | 6,307 | 12,858 | 132,959 |

## Isolating the read path and encoding

One caller, random batches of 64. Inline uses positional reads on the
owner. With mmap, Gravel reads immutable data directly and shares
decoder output. Adaptive tries Zstandard on the full group, retaining
it when it saves at least 12.5%. Raw skips compression. These policies
ran in separate processes, so small differences may be scheduling noise.

| Value | Inline Zstd | Mapped Zstd | Mapped adaptive | Mapped raw |
| --- | ---: | ---: | ---: | ---: |
| 256 B | 206,152 | 222,179 | 246,097 | 313,173 |
| 4 KiB | 223,956 | 293,506 | 244,383 | 277,172 |
| 64 KiB | 96,891 | 112,260 | 123,124 | 113,432 |

Mapped Zstd improved on inline Zstd by 8%, 31% and 16% in the three
sizes. Adaptive kept file sizes within 0.1% of always compressing on
these fixtures. Its throughput advantage over mapped Zstd varied by
size, with a lower result at 4 KiB.

Run sizes in bytes include data and index files. A raw slice can pin
an entire retired run until the client drops it.

| Value | Zstd | Adaptive | Raw |
| --- | ---: | ---: | ---: |
| 256 B | 312,760,614 | 312,886,796 | 408,646,830 |
| 4 KiB | 181,157,748 | 181,150,391 | 342,291,029 |
| 64 KiB | 168,893,167 | 168,872,687 | 336,286,468 |

## One shard per request

Each batch selects 64 random keys from one shard. The target shard rotates
between batches. Both Gravel paths make one trip to the owner. The
callback issues sequential local lookups and can use intermediate
results to decide what to read next. Normal `get_many` can coalesce
reads of a shared block. Median keys/s over eight trials, adaptive mmap.

| Callers | Value | get_many | read_on_owner | LMDB async | LMDB direct |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 256 B | 124,246 | 154,613 | 330,508 | 438,720 |
| 1 | 4 KiB | 159,888 | 209,386 | 302,449 | 540,244 |
| 1 | 64 KiB | 81,260 | 71,454 | 65,024 | 88,414 |
| 4 | 256 B | 272,769 | 451,543 | 752,996 | 1,395,644 |
| 4 | 4 KiB | 344,136 | 542,873 | 671,310 | 1,056,721 |
| 4 | 64 KiB | 105,721 | 158,674 | 93,106 | 47,321 |

With four callers, owner callbacks delivered 50–66% more keys/s than
`get_many` for these same-shard requests. With a single caller at 64 KiB,
the callback was slower. Neither path requires a queue per logical shard.

## Latency hiding experiment

At [fb3cbf8](https://github.com/nikhilgarg28/gravel/commit/fb3cbf8f716b56c97c81043ec02f64b8591c1f76442cf322eb5fb5c40e8cb58e)
the x86-64 path prefetched the candidate Elias–Fano select directory
during filtering, then the first cache line of each new mapped block
while queuing the other probes. Each trial alternated the two paths on
the same open DB. The table reports the median of paired throughput
changes, plus the count of pairs in which the hinted path was faster.

| Value | Adaptive | Pairs won | Raw | Pairs won |
| --- | ---: | ---: | ---: | ---: |
| 256 B | +5.9% | 8/12 | −11.5% | 4/12 |
| 4 KiB | +2.3% | 7/12 | −3.2% | 6/12 |
| 64 KiB | −3.6% | 2/12 | −3.5% | 5/12 |

The hints won 32 of 72 comparisons. The final path retains the staged
32-point probes and shared block reads without explicit prefetch.
To reproduce the [paired trials](prefetch.csv), use the experiment
commit and pass `--mmap --probes` with `--adaptive` or `--raw`.
The hinted row is labeled `gravel` and the control is `unhinted`.

## Reproduction and limits

```sh
cargo bench --locked --features bench-lmdb --bench lmdb -- --inline --owner
cargo bench --locked --features bench-lmdb --bench lmdb -- --mmap --owner
cargo bench --locked --features bench-lmdb --bench lmdb -- --mmap --adaptive --owner
cargo bench --locked --features bench-lmdb --bench lmdb -- --mmap --raw --owner
cargo bench --locked --features bench-lmdb --bench lmdb -- --mmap --adaptive --owner --parallel
```

The [original fixture description](lmdb.md#method-and-limits) covers the
hardware, data generator, validation and timings. The runner used Rust
1.100.1 on a shared Xeon Platinum 8573C with four CPUs of quota, 260 MiB
reported L3 and 16 GiB memory limit. Each size has its own 320 MiB
logical dataset. Compressed data and sampled pages may fit in L3.
These are warm OS page cache runs with no Gravel decoded cache. Each
result is checked after timing. Backend order rotates each trial.

The `parallel` variant uses adaptive mmap with four calling threads.
The other variants use one caller. The `owner` case groups points by
shard outside timing and includes dispatch and reply costs. Every
other case samples the entire database. Trials use 16,384 keys for 256 B,
8,192 for 4 KiB and 2,048 for 64 KiB. The single, repeat8
and miss cases run three trials. Timings vary significantly on this
host. For instance, adaptive 64 KiB batches with one caller ranged from
78,622 to 169,764 keys/s. Compare paired controls and retest on the
target hardware with real Proverb data before selecting defaults.
