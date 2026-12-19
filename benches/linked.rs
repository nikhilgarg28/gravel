//! Warm, in-memory lookup kernels over four immutable, sorted files.
//! See linked.md for scope. These are experiments, not durable formats.
#[allow(dead_code, unused_imports)]
#[path = "../src/ef.rs"]
mod ef;
#[allow(dead_code, unused_imports)]
#[path = "../src/utils.rs"]
mod utils;
use ef::EliasFanoU128 as EF;
use std::time::Instant;
use utils::{fingerprint, hash};

const N: usize = 28;
const LINK: usize = 24;
const FILES: usize = 4;

fn key(i: usize) -> [u8; 32] {
    let mut k = [0; 32];
    for (j, b) in k.chunks_exact_mut(8).enumerate() {
        b.copy_from_slice(&hash(&((4 * i + j) as u64).to_le_bytes()).to_le_bytes());
    }
    k
}

fn signature(h: u64, ordinal: u64) -> u128 {
    (u128::from(h) << 64) | u128::from(ordinal)
}

#[derive(Clone, Copy)]
struct Entry {
    sig: u128,
    id: usize,
    files: u8,
}

impl Entry {
    fn tag(self) -> u16 {
        fingerprint((self.sig >> 64) as u64, self.sig as u64)
    }
}

// Like production, use the first signature of each group as its EF fence.
fn directory(rows: &[Entry], width: usize) -> EF {
    EF::build(
        &rows
            .iter()
            .step_by(width)
            .map(|e| e.sig)
            .collect::<Vec<_>>(),
    )
}

#[repr(C, align(64))]
#[derive(Default)]
struct Group {
    tags: [u16; N],
    base: u32,
}

// Bits 0..24 are the four transposed membership masks, one bit per lane.
// The top byte holds the starting position in that file's data group.
#[repr(C, align(64))]
#[derive(Default)]
struct Line {
    tags: [u16; LINK],
    files: [u32; FILES],
}

#[derive(Default)]
struct Anchor {
    group: [u32; FILES],
    advance: [u16; FILES],
}

struct Linked {
    ef: EF,
    lines: Vec<Line>,
    anchors: Vec<Anchor>,
}

impl Linked {
    fn build(rows: &[Entry]) -> Self {
        let mut anchors = Vec::with_capacity(rows.len().div_ceil(16 * LINK));
        let mut lines = Vec::with_capacity(rows.len().div_ceil(LINK));
        let mut rank = [0usize; FILES];
        for (i, chunk) in rows.chunks(LINK).enumerate() {
            if i % 16 == 0 {
                anchors.push(Anchor {
                    group: rank.map(|n| (n / N) as u32),
                    ..Default::default()
                });
            }
            let mut line = Line {
                files: rank.map(|r| ((r % N) as u32) << 24),
                ..Default::default()
            };
            for (j, e) in chunk.iter().enumerate() {
                line.tags[j] = e.tag();
                for (f, n) in rank.iter_mut().enumerate() {
                    if e.files & (1 << f) != 0 {
                        line.files[f] |= 1 << j;
                        *n += 1;
                    }
                }
            }
            let anchor = anchors.last_mut().unwrap();
            for (f, n) in rank.iter().enumerate() {
                // At most 24 source rows consumed, so at most one boundary.
                if (n % N) < (line.files[f] >> 24) as usize {
                    anchor.advance[f] |= 1 << (i % 16);
                }
            }
            lines.push(line);
        }
        Self {
            ef: directory(rows, LINK),
            lines,
            anchors,
        }
    }

    fn bytes(&self) -> usize {
        self.ef.heap_bytes()
            + self.lines.capacity() * size_of::<Line>()
            + self.anchors.capacity() * size_of::<Anchor>()
    }

    fn get<'a>(&self, files: &'a [File], k: &[u8; 32], sig: u128, tag: u16) -> Option<&'a [u8]> {
        let i = self.ef.upper_bound_exact(sig).checked_sub(1)?;
        let line = &self.lines[i];
        let mut found = matching(&line.tags, tag);
        while found != 0 {
            let lane = found.trailing_zeros() / 2;
            found &= found - 1;
            let bit = 1u32 << lane;
            for f in (0..FILES).rev() {
                let mask = line.files[f];
                if mask & bit == 0 {
                    continue;
                }
                let a = &self.anchors[i / 16];
                let crossed = (a.advance[f] & ((1 << (i % 16)) - 1)).count_ones();
                let start = (a.group[f] + crossed) as usize;
                let offset = ((mask >> 24) + (mask & (bit - 1)).count_ones()) as usize;
                let file = &files[f];
                let base = file.offsets[start + offset / N] as usize;
                if let Some(value) = row(&file.data[base..], offset % N, k, sig as u64) {
                    return Some(value);
                }
            }
        }
        None
    }
}

// Two bits per lane, as in the SSE2 matcher in src/disk.rs.
#[inline]
fn matching<const W: usize>(tags: &[u16; W], tag: u16) -> u64 {
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::x86_64::*;
        assert!(W == 24 || W == 28);
        // SAFETY: x86-64 has SSE2. Every load covers eight live u16
        // elements. The fourth load for W=28 overlaps the third by four.
        unsafe {
            let needle = _mm_set1_epi16(tag as i16);
            let cmp = |j| {
                _mm_movemask_epi8(_mm_cmpeq_epi16(
                    _mm_loadu_si128(tags.as_ptr().add(j).cast()),
                    needle,
                )) as u64
            };
            let bits = cmp(0) | cmp(8) << 16 | cmp(16) << 32;
            let bits = if W == 28 { bits | cmp(20) << 40 } else { bits };
            bits & 0x5555555555555555
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    scalar(tags, tag)
}

#[inline]
fn scalar(tags: &[u16], tag: u16) -> u64 {
    let mut matches = 0;
    for (j, &v) in tags.iter().enumerate() {
        if v == tag {
            matches |= 1 << (2 * j);
        }
    }
    matches
}

fn u32_at(data: &[u8], pos: usize) -> usize {
    u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize
}

fn row<'a>(data: &'a [u8], lane: usize, k: &[u8; 32], ord: u64) -> Option<&'a [u8]> {
    let b = &data[u32_at(data, lane * 4)..u32_at(data, lane * 4 + 4)];
    assert_eq!(u32_at(b, 0), crc32fast::hash(&b[4..]) as usize);
    (&b[4..36] == k && b[36..44] == ord.to_le_bytes()).then_some(&b[44..])
}

// The row body is identical for all variants. Columns place a packed
// fingerprint column alongside the existing start/end column in data.
struct File {
    count: usize,
    ef: EF,
    groups: Vec<Group>,
    offsets: Vec<u32>,
    columns: Vec<u32>,
    data: Vec<u8>,
    column_data: Vec<u8>,
}

impl File {
    fn build(rows: &[Entry], f: usize) -> Self {
        let n = rows.len().div_ceil(N);
        let mut groups = Vec::with_capacity(n);
        let mut offsets = Vec::with_capacity(n);
        let mut columns = Vec::with_capacity(n);
        let mut data = Vec::new();
        let mut column_data = Vec::new();
        for chunk in rows.chunks(N) {
            let base = data.len();
            let mut g = Group {
                base: base.try_into().unwrap(),

                ..Default::default()
            };
            offsets.push(g.base);
            columns.push(u32::try_from(column_data.len()).unwrap());
            data.resize(base + 4 * (N + 1), 0);
            for (j, &e) in chunk.iter().enumerate() {
                g.tags[j] = e.tag();
                let pos = data.len();
                let start = (pos - base) as u32;
                data[base + 4 * j..base + 4 * j + 4].copy_from_slice(&start.to_le_bytes());
                data.extend_from_slice(&[0; 4]);
                data.extend_from_slice(&key(e.id));
                data.extend_from_slice(&(e.sig as u64).to_le_bytes());
                let len = 56 + 8 * (e.id % 3);
                data.resize(data.len() + len, f as u8);
                let crc = crc32fast::hash(&data[pos + 4..]);
                data[pos..pos + 4].copy_from_slice(&crc.to_le_bytes());
            }
            let end = (data.len() - base) as u32;
            let j = chunk.len();
            data[base + 4 * j..base + 4 * j + 4].copy_from_slice(&end.to_le_bytes());
            for tag in g.tags {
                column_data.extend_from_slice(&tag.to_ne_bytes());
            }
            column_data.extend_from_slice(&data[base..]);
            groups.push(g);
        }
        Self {
            count: rows.len(),
            ef: directory(rows, N),
            groups,
            offsets,
            columns,
            data,
            column_data,
        }
    }
}

// Four interleaved blocked Bloom words, matching the production sizing
// and bit selection for equal runs without folding.
fn bits<const K: usize>(h: u64) -> u64 {
    let mut mask = 0;
    for s in (0..K).map(|j| j * 6) {
        mask |= 1u64 << ((h >> s) & 63);
    }
    mask
}
fn bucket(h: u64, n: usize) -> usize {
    (((h >> 32) * n as u64) >> 32) as usize
}

#[derive(Clone, Copy, Debug)]
enum Layout {
    Full,
    Linked,
    Union,
    Columns,
    Scalar,
    Offsets,
}

struct Fixture {
    files: Vec<File>,
    bloom: Vec<[u64; FILES]>,
    linked: Linked,
    union: Vec<u64>,
}

impl Fixture {
    fn build(rows: &[Entry], per_file: usize) -> Self {
        let words = (per_file * 10).div_ceil(64);
        let n = words.next_multiple_of((words.next_power_of_two() / 4).max(1));
        let mut bloom = vec![[0; FILES]; n];
        // One four-bit-per-distinct-key blocked filter shared by all
        // four runs. This fixture has one ordinal per distinct key.
        let count = rows.len().div_ceil(16);
        let mut union = vec![0u64; count];
        for e in rows {
            let h = (e.sig >> 64) as u64;
            union[bucket(h, count)] |= bits::<3>(h);
        }
        let mut files = Vec::new();
        for f in 0..FILES {
            let source: Vec<_> = rows
                .iter()
                .copied()
                .filter(|e| e.files & (1 << f) != 0)
                .collect();
            assert_eq!(source.len(), per_file);
            for e in &source {
                let h = (e.sig >> 64) as u64;
                bloom[bucket(h, n)][f] |= bits::<5>(h);
            }
            files.push(File::build(&source, f));
        }
        Self {
            files,
            bloom,
            linked: Linked::build(rows),
            union,
        }
    }

    fn bytes(&self, layout: Layout) -> usize {
        match layout {
            Layout::Linked | Layout::Union => {
                let extra = if matches!(layout, Layout::Union) {
                    self.union.capacity() * 8
                } else {
                    0
                };
                extra
                    + self.linked.bytes()
                    + self
                        .files
                        .iter()
                        .map(|f| f.offsets.capacity() * 4)
                        .sum::<usize>()
            }
            _ => {
                self.bloom.capacity() * 32
                    + self
                        .files
                        .iter()
                        .map(|f| {
                            f.ef.heap_bytes()
                                + match layout {
                                    Layout::Full => f.groups.capacity() * 64,
                                    _ => f.offsets.capacity() * 4,
                                }
                        })
                        .sum::<usize>()
            }
        }
    }

    #[inline]
    fn get(&self, layout: Layout, k: &[u8; 32], ord: u64) -> Option<&[u8]> {
        let h = hash(k);
        let sig = signature(h, ord);
        let tag = fingerprint(h, ord);
        if matches!(layout, Layout::Union) {
            let mask = bits::<3>(h);
            if self.union[bucket(h, self.union.len())] & mask != mask {
                return None;
            }
        }
        if matches!(layout, Layout::Linked | Layout::Union) {
            return self.linked.get(&self.files, k, sig, tag);
        }
        let words = &self.bloom[bucket(h, self.bloom.len())];
        let mask = bits::<5>(h);
        for f in (0..FILES).rev() {
            if words[f] & mask != mask {
                continue;
            }
            let file = &self.files[f];
            let Some(i) = file.ef.upper_bound_exact(sig).checked_sub(1) else {
                continue;
            };
            let count = (file.count - i * N).min(N);
            let (data, lanes) = match layout {
                Layout::Full => {
                    let g = &file.groups[i];
                    (&file.data[g.base as usize..], matching(&g.tags, tag))
                }
                Layout::Columns | Layout::Scalar => {
                    let group = &file.column_data[file.columns[i] as usize..];
                    // Copying a fixed-size column needs no alignment assumptions.
                    let tags: [u16; N] = std::array::from_fn(|j| {
                        u16::from_ne_bytes([group[2 * j], group[2 * j + 1]])
                    });
                    let lanes = if matches!(layout, Layout::Columns) {
                        matching(&tags, tag)
                    } else {
                        scalar(&tags, tag)
                    };
                    (&group[2 * N..], lanes)
                }
                Layout::Offsets => {
                    let data = &file.data[file.offsets[i] as usize..];
                    // Scan the row keys. Validate the selected record only.
                    let mut lanes = 0;
                    for j in 0..count {
                        let pos = u32_at(data, j * 4) + 4;
                        if &data[pos..pos + 32] == k
                            && data[pos + 32..pos + 40] == ord.to_le_bytes()
                        {
                            lanes = 1 << (j * 2);
                            break;
                        }
                    }
                    (data, lanes)
                }
                Layout::Linked | Layout::Union => unreachable!(),
            };
            let mut lanes = lanes & ((1 << (count * 2)) - 1);
            while lanes != 0 {
                let j = lanes.trailing_zeros() as usize / 2;
                lanes &= lanes - 1;
                if let Some(v) = row(data, j, k, ord) {
                    return Some(v);
                }
            }
        }
        None
    }
}

fn main() {
    assert_eq!(size_of::<Line>(), 64);
    assert_eq!(size_of::<Group>(), 64);
    let args: Vec<_> = std::env::args().collect();
    let flag = |s| args.iter().any(|a| a == s);
    let quick = flag("--quick") || flag("--test");
    if flag("--level") {
        return level_trials(quick, flag("--overlap"));
    }
    if flag("--scan") {
        return scan_trials(quick);
    }
    let per = if quick { 2051 } else { 3 << 18 };
    let common = if flag("--overlap") { per / 2 } else { 0 };
    let unique = common + FILES * (per - common);
    let mut rows: Vec<_> = (0..unique)
        .map(|id| {
            let files = if id < common {
                15
            } else {
                1 << ((id - common) / (per - common))
            };
            Entry {
                sig: signature(hash(&key(id)), (id % 19) as u64),
                id,
                files,
            }
        })
        .collect();
    rows.sort_unstable_by_key(|e| e.sig);
    assert!(rows.windows(2).all(|w| w[0].sig < w[1].sig));
    let fixture = Fixture::build(&rows, per);
    let mut layouts = [
        Layout::Full,
        Layout::Linked,
        Layout::Union,
        Layout::Columns,
        Layout::Scalar,
        Layout::Offsets,
    ];
    // Every hit, including partial tails and every checkpoint boundary.
    for e in &rows {
        let k = key(e.id);
        let v = fixture.get(Layout::Linked, &k, e.sig as u64).unwrap();
        let h = (e.sig >> 64) as u64;
        let mask = bits::<3>(h);
        assert_eq!(fixture.union[bucket(h, fixture.union.len())] & mask, mask);
        assert_eq!(v[0], 7 - e.files.leading_zeros() as u8);
        assert_eq!(v.len(), 56 + 8 * (e.id % 3));
    }
    let count = if quick { 1024 } else { 65536 };
    println!(
        "physical,unique,shared,case,layout,index_bytes,data_bytes,trial,queries,elapsed_ns,queries_s"
    );
    for trial in 0..=if quick { 1 } else { 7 } {
        for case in ["hit", "absent", "ordinal"] {
            let queries: Vec<_> = (0..count)
                .map(|j| {
                    let r = hash(&((trial * count + j) as u64).to_le_bytes()) as usize;
                    let id = r % unique + if case == "absent" { unique } else { 0 };
                    let ord = (id % 19) as u64 + u64::from(case == "ordinal");
                    let newest = if id < common {
                        3
                    } else {
                        (id - common) / (per - common)
                    };
                    (
                        key(id),
                        ord,
                        (case == "hit").then_some((newest as u8, 56 + 8 * (id % 3))),
                    )
                })
                .collect();
            for layout in layouts {
                let mut results = Vec::with_capacity(count);
                let t = Instant::now();
                for (k, o, _) in &queries {
                    results.push(fixture.get(layout, k, *o));
                }
                let ns = t.elapsed().as_nanos();
                for (got, (_, _, want)) in results.iter().zip(&queries) {
                    assert_eq!(got.map(|b| (b[0], b.len())), *want);
                }
                let size = fixture.bytes(layout);
                let data: usize = fixture
                    .files
                    .iter()
                    .map(|f| match layout {
                        Layout::Columns | Layout::Scalar => f.column_data.len(),
                        _ => f.data.len(),
                    })
                    .sum();
                if trial > 0 {
                    println!(
                        "{},{unique},{common},{case},{layout:?},{size},{data},{trial},{count},{ns},{}",
                        per * FILES,
                        count as u128 * 1_000_000_000 / ns
                    );
                }
            }
            layouts.rotate_left(1);
        }
        // Net stride five, so every layout leads each case.
        layouts.rotate_left(2);
    }
}

// Isolate the work after a scan has found its group. All variants
// checksum the complete frame. Verify that checksum outside the timer.
fn scan_trials(quick: bool) {
    let groups = if quick { 128 } else { 1 << 17 };
    let count = if quick { 256 } else { 32768 };
    println!("rows_per_key,layout,trial,groups,queries,elapsed_ns,queries_s");
    for per_key in [1, N] {
        let mut entries: Vec<_> = (0..groups * N)
            .map(|i| {
                let id = i / per_key;
                Entry {
                    id,
                    sig: signature(hash(&key(id)), (i % per_key) as u64),
                    files: 1,
                }
            })
            .collect();
        entries.sort_unstable_by_key(|e| e.sig);
        let file = File::build(&entries, 0);
        let frame = |i: usize, column: bool| {
            let (map, starts) = if column {
                (&file.column_data, &file.columns)
            } else {
                (&file.data, &file.offsets)
            };
            let end = starts.get(i + 1).map_or(map.len(), |&v| v as usize);
            &map[starts[i] as usize..end]
        };
        let mut order = ["rows", "columns", "resident"];
        for trial in 0..=if quick { 1 } else { 7 } {
            let queries: Vec<_> = (0..count)
                .map(|j| {
                    let r = hash(&((trial * count + j) as u64).to_le_bytes()) as usize;
                    let i = r % groups;
                    let id = entries[i * N + (r / groups) % N].id;
                    (i, key(id))
                })
                .collect();
            for layout in order {
                let column = layout == "columns";
                let mut out = Vec::with_capacity(count);
                let t = Instant::now();
                for &(i, k) in &queries {
                    let bytes = frame(i, column);
                    let crc = crc32fast::hash(bytes);
                    let data = if column { &bytes[2 * N..] } else { bytes };
                    let mut lanes = match layout {
                        "rows" => 0x0055555555555555u64,
                        _ => {
                            let tags = std::array::from_fn::<_, N, _>(|j| {
                                let tag = if column {
                                    u16::from_ne_bytes([bytes[2 * j], bytes[2 * j + 1]])
                                } else {
                                    file.groups[i].tags[j]
                                };
                                tag & 0xff00
                            });
                            matching(&tags, utils::key_tag(hash(&k)))
                        }
                    };
                    let mut matches = 0u32;
                    while lanes != 0 {
                        let j = lanes.trailing_zeros() as usize / 2;
                        lanes &= lanes - 1;
                        let pos = u32_at(data, j * 4) + 4;
                        let ord = u64::from_le_bytes(data[pos + 32..pos + 40].try_into().unwrap());
                        if data[pos..pos + 32] == k && ord < 16 {
                            matches |= 1 << ord;
                        }
                    }
                    out.push((matches, crc));
                }
                let ns = t.elapsed().as_nanos();
                for ((i, _), (matches, crc)) in queries.iter().zip(out) {
                    assert_eq!(matches, if per_key == 1 { 1 } else { 65535 });
                    assert_eq!(crc, crc32fast::hash(frame(*i, column)));
                }
                if trial != 0 {
                    println!(
                        "{per_key},{layout},{trial},{groups},{count},{ns},{}",
                        count as u128 * 1_000_000_000 / ns
                    );
                }
            }
            order.rotate_left(1);
        }
    }
}

// Hold physical row count constant. Consecutive files 0..4, 4..8,
// etc. form independent directories. Search newer groups first.
fn level_trials(quick: bool, overlap: bool) {
    let total = if quick { 16 * 1027 } else { 3 << 20 };
    let count = if quick { 512 } else { 65536 };
    println!("files,groups,rows,common,case,layout,index_bytes,trial,queries,elapsed_ns,queries_s");
    for files in [8, 16] {
        let per = total / files;
        let common = if overlap { per / 2 } else { 0 };
        let distinct = per - common;
        let keys = common + files * distinct;
        let mut level = Vec::new();
        for group in 0..files / FILES {
            let mut rows: Vec<_> = (0..common + FILES * distinct)
                .map(|local| {
                    let (id, files) = if local < common {
                        (local, 15)
                    } else {
                        (
                            local + group * FILES * distinct,
                            1 << ((local - common) / distinct),
                        )
                    };
                    Entry {
                        id,
                        files,
                        sig: signature(hash(&key(id)), 0),
                    }
                })
                .collect();
            rows.sort_unstable_by_key(|e| e.sig);
            level.push(Fixture::build(&rows, per));
        }
        let mut layouts = [Layout::Full, Layout::Linked, Layout::Union];
        for trial in 0..=if quick { 1 } else { 7 } {
            for case in ["uniform", "oldest", "newest", "absent"] {
                let queries: Vec<_> = (0..count)
                    .map(|j| {
                        let r = hash(&((trial * count + j) as u64).to_le_bytes()) as usize;
                        let id = match case {
                            "oldest" => common + r % distinct,
                            "newest" => keys - distinct + r % distinct,
                            "absent" => keys + r % keys,
                            _ => r % keys,
                        };
                        let newest = if id < common {
                            files - 1
                        } else {
                            (id - common) / distinct
                        };
                        (key(id), (id < keys).then_some((newest, 56 + 8 * (id % 3))))
                    })
                    .collect();
                for layout in layouts {
                    let mut out = Vec::with_capacity(count);
                    let start = Instant::now();
                    for (k, _) in &queries {
                        out.push(
                            level
                                .iter()
                                .enumerate()
                                .rev()
                                .find_map(|(g, dir)| dir.get(layout, k, 0).map(|v| (g, v))),
                        );
                    }
                    let ns = start.elapsed().as_nanos();
                    for (got, (_, want)) in out.iter().zip(&queries) {
                        assert_eq!(
                            got.map(|(g, v)| (g * FILES + v[0] as usize, v.len())),
                            *want
                        );
                    }
                    let bytes: usize = level.iter().map(|d| d.bytes(layout)).sum();
                    if trial > 0 {
                        println!(
                            "{files},{},{total},{common},{case},{layout:?},{bytes},{trial},{count},{ns},{}",
                            level.len(),
                            count as u128 * 1_000_000_000 / ns
                        );
                    }
                }
                layouts.rotate_left(1);
            }
        }
    }
}
