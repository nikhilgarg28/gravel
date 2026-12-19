# Elias–Fano point lookup and scan costs

With full fingerprints, the old path paid for a whole frame after
a tag match. Addressing the selected row raised median single-run
hit throughput 1.60× at 64 bytes and 2.27× at 256 bytes at the same
resident index size. With eight runs the linked row layout and the
key-only baseline had similar uniform hit rates.

## Where the old read path spent time

The earlier [point-only comparison](buckets.md) used a single bottommost
ordinal run with offsets in RAM. It measured a path with **no resident
fingerprints**. In this experiment the `full` control opens a byte-for-byte
copy of the raw files used by the offsets control, with every
fingerprint resident.

Each ordinal run has an Elias–Fano (EF) index over the first
`(hash, ordinal)` of each group, one index per partition. An aligned
64-byte group carries a four-byte data address, a count, three metadata
bytes and 28 two-byte fingerprints. The 16 KiB target may close the
group early. SSE2 on x86-64 compares the live tags. The first tag byte
is common to a key's ordinals so scans can reject unrelated groups.
A positive tag still requires checking the full key and ordinal.

1. After the memtables, a blocked Bloom filter checks the key across
   up to eight equally sized adjacent run filters in one cache line.
   Several bands may be necessary. Each candidate **run** has its own
   locator. One LSM level can contain multiple runs.
2. Direct hash buckets compute their address from the hash. EF first
   reads a select directory and high bitvector. Exact search can also
   inspect packed low bits to find the predecessor. The old full mode
   skips that refinement for narrow ranges and may inspect the
   predecessor and up to four adjacent groups.
3. In v3 a matching tag identifies a frame. Even raw mmap reads verify
   its entire checksum, parse all rows and collect results. A full
   28-row group with 32-byte keys has 3,220 or 8,596 row bytes for
   64- or 256-byte values. Increasing fingerprint residency alone
   leaves that work intact on hits.
4. The opt-in v5 path gets the exact predecessor and checks one group
   for each candidate with a predecessor. A matching lane directly
   addresses a 119- or 311-byte checksummed row in uniform groups.
   Variable groups need an additional pair of adjacent mapped offsets.
   Collisions can require several candidate reads. Both paths validate
   key and ordinal. Scans and compaction validate whole frames and parse all rows.

## Logical work per query

These are counts from a separate instrumented run, averaged over
229,376 queries per case. The columns count candidate runs after
filtering, fingerprint groups or offset entries examined, and groups
that caused a data access. They exclude EF directory loads. A mapped
data access can hit RAM. None of these counters measures physical
I/O or CPU cache misses.

| Runs | Query | Layout | Candidate runs | Index groups | Data groups |
| ---: | --- | --- | ---: | ---: | ---: |
| 1 | hit | Buckets | 1.00000 | 1.02541 | 1.00000 |
| 1 | hit | EF offsets | 1.00000 | 1.00000 | 1.00000 |
| 1 | hit | EF full | 1.00000 | 1.39288 | 1.00013 |
| 1 | hit | EF rows | 1.00000 | 1.00000 | 1.00000 |
| 1 | hit | EF rows unlinked | 1.00000 | 1.00000 | 1.00000 |
| 1 | absent | Buckets | 1.00000 | 1.26095 | 0.00033 |
| 1 | absent | EF offsets | 0.00880 | 0.00880 | 0.00880 |
| 1 | absent | EF full | 0.00880 | 0.01518 | 0.00000 |
| 1 | absent | EF rows | 0.00880 | 0.00880 | 0.00000 |
| 1 | absent | EF rows unlinked | 1.00000 | 0.99997 | 0.00041 |
| 1 | ordinal | EF offsets | 1.00000 | 1.00000 | 1.00000 |
| 1 | ordinal | EF full | 1.00000 | 1.75061 | 0.00468 |
| 1 | ordinal | EF rows | 1.00000 | 1.00000 | 0.00424 |
| 8 | hit | Buckets | 4.50570 | 5.33058 | 1.00153 |
| 8 | hit | EF offsets | 1.03568 | 1.03567 | 1.03567 |
| 8 | hit | EF full | 1.03568 | 1.37517 | 1.00013 |
| 8 | hit | EF rows | 1.03568 | 1.03567 | 1.00003 |
| 8 | hit | EF rows unlinked | 4.50570 | 4.50389 | 1.00146 |
| 8 | absent | Buckets | 8.00000 | 9.86959 | 0.00370 |
| 8 | absent | EF offsets | 0.08298 | 0.08294 | 0.08294 |
| 8 | absent | EF full | 0.08298 | 0.13073 | 0.00008 |
| 8 | absent | EF rows | 0.08298 | 0.08294 | 0.00006 |
| 8 | absent | EF rows unlinked | 8.00000 | 7.99597 | 0.00326 |

For `ordinal`, the key exists at zero and the query asks for one.
The filter always passes the containing run. With full fingerprints
the same key shares eight tag bits across its ordinals. Only the
remaining eight distinguish ordinals, explaining the higher false
positive rate than for absent keys.

## Hit profile

[Instrumented phase totals and counts](ordered-profile.csv). Each
entry is the median nanoseconds per one-run hit across seven trials.
A temporary profiling build used monotonic timestamps around the
actual sequential owner loop, with counters enabled. The first
interval includes key hashing, shard validation, view and memtable
checks. Routing includes the Bloom check where applicable and
dispatch. Locating includes partition selection and EF for the ordinal
layouts. The group phase ends after tag matching or offset lookup.
Preparation covers addressing and frame setup. CRC includes the first
loads of the payload, memory stalls and any page faults. The final
interval includes parsing, slicing and return. Timer overhead and
preemption affect all stages. Medians need not add up.

| Value | Layout | Hash and view | Route | Locate | Group | Prepare | CRC and loads | Parse and return |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | Buckets | 232 | 58 | 37 | 245 | 44 | 2,242 | 134 |
| 64 | EF offsets | 208 | 276 | 326 | 193 | 140 | 1,205 | 446 |
| 64 | EF full | 212 | 267 | 169 | 293 | 119 | 1,751 | 407 |
| 64 | EF rows | 211 | 256 | 287 | 243 | 45 | 812 | 120 |
| 64 | EF rows unlinked | 194 | 94 | 251 | 208 | 44 | 954 | 114 |
| 256 | Buckets | 207 | 57 | 38 | 228 | 38 | 1,665 | 122 |
| 256 | EF offsets | 196 | 313 | 350 | 146 | 131 | 2,256 | 427 |
| 256 | EF full | 203 | 279 | 183 | 289 | 133 | 2,915 | 433 |
| 256 | EF rows | 200 | 241 | 228 | 206 | 37 | 1,034 | 122 |
| 256 | EF rows unlinked | 187 | 93 | 227 | 193 | 36 | 915 | 116 |

For the old full-fingerprint layout, the median share of measured
hit time in the checksum and payload loads was 51% at 64 bytes and
65% at 256 bytes. Locating the group took 5.7% and 3.9%. The exact
predecessor does more locator work in the new layout. It saves
candidate group probes. The largest saving comes from validating and
parsing one record. Comparing that layout to direct buckets also
introduces the cross-run filter, EF and ordinal-aware tag hashing.

## Throughput without instrumentation

[Raw trials](ordered.csv). Each fixture uses one logical shard, one
Clockworker owner, 64 partitions, mmap, no compression, no decoded
cache and no separate row hash table. The store is closed and reopened
after loading. The layouts remain open together. Probes run sequentially
inside one owner callback per layout, excluding request dispatch.
Every returned value is verified outside the timer. Results are medians
of seven trials after one warmup, with 32,768 random keys per trial.
Order rotates. File contents are warm in the OS cache, though mapping
faults can still occur. The VM reports 260 MiB of shared L3. Full data
sets exceed it, while individual indexes fit. Some layouts, especially
the bucket baseline, sped up across trials as mapping pages warmed.
There is no claim of a stable lead over the bucket baseline. Rates vary considerably
on this shared host. Interpret small differences cautiously.

- **Buckets** is the unchanged v4 key-only algorithm, with no EF or Bloom.
- **EF offsets** and **EF full** use identical v3 data with linked filters.
  The offsets control forces offsets on every run, even with eight runs.
- **EF rows** uses v5, full fingerprints, exact EF and linked filters.
  **EF rows unlinked** opens identical v5 files without loading filters,
  solely to isolate their overhead. The application configuration keeps
  them enabled.
- Index bytes include resident EF, filter capacity, partition descriptors
  and groups as applicable. They exclude memtables, WAL, fixed handles,
  allocator overhead and OS cache. The single-run tests use 3,145,728
  keys at 64 bytes and 1,310,720 at 256 bytes. Mixed values cycle
  through 56, 64 and 72 bytes. Keys are 32 bytes at ordinal zero.

| Value | Layout | Index B/key | Hits/s | Hit range | Absent/s | Missing ordinal/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 64 | Buckets | 2.784 | 915,056 | 549,578–1,084,680 | 3,473,960 | n/a |
| 64 | EF offsets | 2.021 | 444,390 | 408,660–458,752 | 2,612,294 | 458,155 |
| 64 | EF full | 4.163 | 431,432 | 394,851–472,007 | 2,920,930 | 1,684,510 |
| 64 | EF rows | 4.163 | 689,525 | 217,415–798,061 | 2,517,699 | 1,620,372 |
| 64 | EF rows unlinked | 2.83 | 687,224 | 296,957–908,052 | 2,215,535 | 2,021,656 |
| 256 | Buckets | 2.786 | 1,080,295 | 156,861–1,124,610 | 3,917,394 | n/a |
| 256 | EF offsets | 2.301 | 337,620 | 122,238–375,042 | 2,599,451 | 351,064 |
| 256 | EF full | 4.443 | 297,193 | 105,796–321,109 | 3,048,869 | 1,582,552 |
| 256 | EF rows | 4.443 | 676,106 | 155,661–981,628 | 3,300,222 | 1,855,678 |
| 256 | EF rows unlinked | 2.843 | 699,984 | 139,355–897,301 | 2,446,094 | 2,026,394 |
| mixed | Buckets | 2.784 | 550,352 | 118,071–896,246 | 3,471,337 | n/a |
| mixed | EF offsets | 2.021 | 455,492 | 419,005–494,209 | 2,886,684 | 470,910 |
| mixed | EF full | 4.163 | 406,940 | 325,658–463,413 | 2,970,753 | 1,816,404 |
| mixed | EF rows | 4.163 | 655,651 | 574,906–727,556 | 3,053,365 | 1,778,366 |
| mixed | EF rows unlinked | 2.83 | 581,331 | 196,232–723,982 | 2,050,256 | 1,932,325 |

With eight equally sized runs, one million keys (1,048,576) and
256-byte values, automatic merging was disabled. Uniform hits span
all runs. Newest and oldest hits each target one eighth of the data.

| Layout | Index B/key | Uniform hits/s | Newest hits/s | Oldest hits/s | Absent/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Buckets | 2.815 | 703,103 | 1,215,148 | 872,252 | 1,645,484 |
| EF offsets | 2.34 | 291,896 | 526,219 | 358,515 | 1,416,184 |
| EF full | 4.478 | 287,864 | 468,539 | 536,391 | 3,265,301 |
| EF rows | 4.478 | 706,452 | 1,213,214 | 907,748 | 2,776,613 |
| EF rows unlinked | 2.978 | 322,395 | 1,219,919 | 458,831 | 523,322 |

## Multiple ordinals and scans

[Scan trials](ordered-scans.csv). This separate fixture stores 128
ordinals per key across 8,192 keys with 256-byte values. Every trial
verifies 4,096 random individual hits or 4,096 inclusive 16-row scans.
The unit for scans is complete scans per second. Point reads share
mapped bytes. Both scan paths parse full groups. The v5 format
stores four extra bytes per row plus group metadata. The frame
checksum covers the entire directory, records and their checksums.
The first implementation also recomputed each individual CRC during
scans. [Earlier scan trials](ordered-initial-scans.csv) include this
redundant work. The final build validates the entire frame once and
checks each record's structure. Point-hit verification is unchanged.
These scan fixtures ran separately on a shared host.

| Layout | Random ordinal hits/s | 16-row scans/s |
| --- | ---: | ---: |
| full | 235,221 | 138,675 |
| rows | 598,478 | 131,045 |

## Reproduction

Run each configuration separately. The main timing pass ran serially
after builds completed. [Exploratory timings](ordered-pilot.csv)
also include the first pass with overlapping compilation. That
interference was particularly visible on mixed values. Both passes
are retained. Use `bench-metrics` only for counts. The temporary
per-stage timing probes are excluded from the shipping code.

```sh
cargo bench --locked --bench ordered -- --64
cargo bench --locked --bench ordered
cargo bench --locked --bench ordered -- --64 --mixed
cargo bench --locked --bench ordered -- --eight
cargo bench --locked --bench ordered -- --scans
cargo bench --locked --bench ordered --features bench-metrics -- --eight
```
