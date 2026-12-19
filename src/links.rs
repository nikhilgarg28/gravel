//! One cache line selects candidate runs before probing their Elias–Fano indexes.
//! A 64-bit blocked Bloom word belongs to one run. Adjacent runs of the same
//! filter size interleave their words. Older indexes have no filter and always
//! participate. All ordinals, including tombstones, use the same key hash.
use crate::disk::DiskTable;
use std::sync::Arc;

#[inline]
pub(crate) fn bucket(hash: u64, words: usize) -> usize {
    (((hash >> 32) * words as u64) >> 32) as usize
}

#[inline]
pub(crate) fn bits(hash: u64) -> u64 {
    let mut mask = 0;
    for shift in [0, 6, 12, 18, 24] {
        mask |= 1u64 << ((hash >> shift) & 63);
    }
    mask
}

/// Size once from the input counts and insert while merging. The count
/// recorded for the next generation excludes overwritten and retired keys.
pub(crate) struct FilterBuilder {
    words: Vec<u64>,
    last: Option<u64>,
    keys: u64,
}

fn filter_words(keys: u64) -> u64 {
    let needed = (keys * 10).div_ceil(64).max(1);
    let step = (needed.next_power_of_two() / 4).max(1);
    needed.next_multiple_of(step)
}

impl FilterBuilder {
    pub(crate) fn new(bound: u64) -> anyhow::Result<Self> {
        let words = filter_words(bound);
        anyhow::ensure!(words <= u64::from(u32::MAX) / 8, "filter too large");
        Ok(Self {
            words: vec![0; words as usize],
            last: None,
            keys: 0,
        })
    }

    pub(crate) fn insert(&mut self, hash: u64) {
        // Ordinals are consecutive in merge order.
        if self.last.replace(hash) != Some(hash) {
            self.keys += 1;
            let i = bucket(hash, self.words.len());
            self.words[i] |= bits(hash);
        }
    }

    pub(crate) fn finish(mut self) -> (Vec<u64>, u64) {
        // For even n, bucket(h, n) / 2 == bucket(h, n / 2).
        // Fold in place when overwrites or tombstones shrank the output.
        let target = filter_words(self.keys) as usize;
        while self.words.len() % 2 == 0 && self.words.len() / 2 >= target {
            let half = self.words.len() / 2;
            for i in 0..half {
                self.words[i] = self.words[2 * i] | self.words[2 * i + 1];
            }
            self.words.truncate(half);
        }
        (self.words, self.keys)
    }
}

#[repr(align(64))]
#[derive(Clone, Default)]
struct Line([u64; 8]);

#[derive(Clone, Default)]
struct Band {
    tables: Vec<Arc<DiskTable>>,
    first: usize,
    words: usize,
    lines: Vec<Line>,
}

impl Band {
    fn push(&mut self, table: Arc<DiskTable>, filter: impl ExactSizeIterator<Item = u64>) {
        let lane = self.tables.len();
        let old_width = lane.next_power_of_two();
        let width = (lane + 1).next_power_of_two();
        self.words = filter.len();
        if lane == 0 || width != old_width {
            let mut lines = vec![Line::default(); (self.words * width).div_ceil(8)];
            for i in 0..self.words {
                let dst = i * width;
                let src = i * old_width;
                if lane != 0 {
                    lines[dst / 8].0[dst % 8..dst % 8 + lane]
                        .copy_from_slice(&self.lines[src / 8].0[src % 8..src % 8 + lane]);
                }
            }
            self.lines = lines;
        }
        for (i, word) in filter.enumerate() {
            let j = i * width + lane;
            self.lines[j / 8].0[j % 8] = word;
        }
        self.tables.push(table);
    }

    fn candidates(&self, hash: u64, mask: u64) -> impl Iterator<Item = &Arc<DiskTable>> {
        let n = self.tables.len();
        let words = if self.words == 0 {
            &[u64::MAX; 8][..n]
        } else {
            let j = bucket(hash, self.words) * (n + self.first).next_power_of_two() + self.first;
            &self.lines[j / 8].0[j % 8..j % 8 + n]
        };
        self.tables
            .iter()
            .zip(words)
            .rev()
            .filter_map(move |(t, w)| (w & mask == mask).then_some(t))
    }
}

#[derive(Clone, Default)]
pub(crate) struct Runs(Vec<Arc<Band>>);

impl Runs {
    pub(crate) fn stats(&self) -> Vec<crate::RunStats> {
        self.0
            .iter()
            .flat_map(|band| {
                let bytes = band.lines.capacity() * size_of::<Line>();
                let n = band.tables.len();
                band.tables.iter().enumerate().map(move |(i, t)| {
                    let mut s = t.stats();
                    s.index_bytes += bytes / n + usize::from(i < bytes % n);
                    s
                })
            })
            .collect()
    }

    pub(crate) fn single(&self) -> Option<&DiskTable> {
        let [band] = self.0.as_slice() else {
            return None;
        };
        let [run] = band.tables.as_slice() else {
            return None;
        };
        Some(run)
    }

    pub(crate) fn tables(&self) -> impl Iterator<Item = &Arc<DiskTable>> {
        self.0.iter().flat_map(|b| b.tables.iter())
    }

    // Publication order, independent of file IDs, breaks ties at the
    // deepest level. Oversize runs can make levels non-monotone.
    fn bottommost(&self) -> Option<(usize, u8)> {
        self.tables()
            .enumerate()
            .map(|(i, t)| (i, t.level))
            .min_by_key(|&(i, level)| (std::cmp::Reverse(level), i))
    }

    /// Decode a newly promoted run directly into the right representation.
    pub(crate) fn promotion_is_bottom(&self, start: usize, level: u8) -> bool {
        self.bottommost()
            .is_none_or(|(i, deepest)| level > deepest || (level == deepest && start < i))
    }

    /// Adjust surviving runs before publication. The common case needs
    /// no file I/O or cloning. Existing snapshots retain their old roles.
    pub(crate) async fn reconcile(&mut self, options: &crate::DBOptions) -> anyhow::Result<()> {
        if options.index_residency != crate::IndexResidency::Bottommost {
            return Ok(());
        }
        let Some((bottom, _)) = self.bottommost() else {
            return Ok(());
        };
        let mut base = 0;
        for band in &mut self.0 {
            for lane in 0..band.tables.len() {
                let table = &band.tables[lane];
                if let Some(updated) = table.change_role(base + lane == bottom, options).await? {
                    Arc::make_mut(band).tables[lane] = Arc::new(updated);
                }
            }
            base += band.tables.len();
        }
        Ok(())
    }

    pub(crate) fn push(&mut self, mut table: DiskTable) {
        let filter = std::mem::take(&mut table.filter);
        self.append(Arc::new(table), filter.into_iter());
    }

    fn append(&mut self, table: Arc<DiskTable>, filter: impl ExactSizeIterator<Item = u64>) {
        if self
            .0
            .last()
            .is_none_or(|b| b.first != 0 || b.tables.len() == 8 || b.words != filter.len())
        {
            self.0.push(Arc::default());
        }
        let band = Arc::make_mut(self.0.last_mut().unwrap());
        #[cfg(feature = "bench-metrics")]
        let old = band.lines.capacity();
        band.push(table, filter);
        #[cfg(feature = "bench-metrics")]
        crate::metrics::record(|m| m.index_bytes += (band.lines.capacity() - old) * 64);
    }

    /// Retiring only an oldest prefix prevents deleted keys from resurfacing.
    /// Keep lane positions stable for a partially evicted band.
    pub(crate) fn trim(&mut self, limits: Option<crate::CacheLimits>) -> usize {
        let Some(limits) = limits else { return 0 };
        let mut bytes = limits.max_bytes;
        let mut keep = 0;
        let mut total = 0;
        for table in self.0.iter().rev().flat_map(|b| b.tables.iter().rev()) {
            if total == keep && keep < limits.max_runs && table.file_bytes <= bytes {
                bytes -= table.file_bytes;
                keep += 1;
            }
            total += 1;
        }
        let mut n = total - keep;
        while n > 0 {
            let count = self.0[0].tables.len();
            if count > n {
                let band = Arc::make_mut(&mut self.0[0]);
                band.tables.drain(..n);
                band.first += n;
                break;
            }
            n -= count;
            self.0.remove(0);
        }
        total - keep
    }

    pub(crate) fn candidates(&self, hash: u64) -> impl Iterator<Item = &Arc<DiskTable>> {
        let mask = bits(hash);
        self.0
            .iter()
            .rev()
            .flat_map(move |band| band.candidates(hash, mask))
    }
}

impl Runs {
    /// Pick the oldest complete tier first. Only contiguous runs can
    /// replace one another without changing the visibility of other runs.
    pub(crate) fn plan(&self, options: &crate::DBOptions) -> Option<std::ops::Range<usize>> {
        let crate::Compaction::Tiered {
            fan_in,
            max_input_bytes,
        } = options.compaction
        else {
            return None;
        };
        if options.cache_limits.is_some() {
            return None;
        }
        // Drop only the oldest item on overflow. A smaller suffix can
        // still form a complete eligible window with subsequent files.
        let mut level = 0;
        let mut window = std::collections::VecDeque::new();
        let mut bytes = 0;
        for (i, table) in self.tables().enumerate() {
            if level != table.level || table.row_bytes > max_input_bytes {
                level = table.level;
                window.clear();
                bytes = 0;
            }
            if level == u8::MAX || table.row_bytes > max_input_bytes {
                continue;
            }
            while table.row_bytes > max_input_bytes - bytes {
                bytes -= window.pop_front().unwrap();
            }
            window.push_back(table.row_bytes);
            bytes += table.row_bytes;
            if window.len() == fan_in {
                return Some(i + 1 - fan_in..i + 1);
            }
        }
        None
    }

    /// Share untouched bands and rebuild only those intersecting the merge.
    pub(crate) fn replace(&self, span: std::ops::Range<usize>, replacement: DiskTable) -> Self {
        let mut result = Self::default();
        let mut replacement = Some(replacement);
        let mut base = 0;
        for band in &self.0 {
            let end = base + band.tables.len();
            if end <= span.start || base >= span.end {
                result.0.push(band.clone());
            } else {
                let width = (band.first + band.tables.len()).next_power_of_two();
                for (lane, table) in band.tables.iter().enumerate() {
                    let i = base + lane;
                    if i == span.start {
                        result.push(replacement.take().unwrap());
                    }
                    if !span.contains(&i) {
                        let filter = (0..band.words).map(|j| {
                            let slot = j * width + band.first + lane;
                            band.lines[slot / 8].0[slot % 8]
                        });
                        result.append(table.clone(), filter);
                    }
                }
            }
            base = end;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folded_filters_match_direct_construction() {
        for bound in [1, 19, 63, 1000, 32_768] {
            for n in [0, 1, 17, 60, 1000].into_iter().filter(|n| *n <= bound) {
                let mut builder = FilterBuilder::new(bound).unwrap();
                let hashes = (0..n).map(|i| crate::utils::hash(&i.to_le_bytes()));
                for hash in hashes.clone() {
                    builder.insert(hash);
                    builder.insert(hash);
                }
                let (words, count) = builder.finish();
                assert_eq!(count, n);
                let mut expected = vec![0; words.len()];
                for hash in hashes {
                    expected[bucket(hash, words.len())] |= bits(hash);
                }
                assert_eq!(words, expected);
                assert!(words.len() as u64 <= 3 * filter_words(n));
            }
        }
    }
}
