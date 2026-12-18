//! One cache line selects candidate runs before probing their Elias–Fano indexes.
//! A 64-bit blocked Bloom word belongs to one run. Adjacent runs of the same
//! filter size interleave their words. Older indexes have no filter and always
//! participate. All ordinals, including tombstones, use the same key hash.
use crate::disk::DiskTable;
use std::sync::Arc;

#[inline]
fn bucket(hash: u64, words: usize) -> usize {
    (((hash >> 32) * words as u64) >> 32) as usize
}

#[inline]
fn bits(hash: u64) -> u64 {
    let mut mask = 0;
    for shift in [0, 6, 12, 18, 24] {
        mask |= 1u64 << ((hash >> shift) & 63);
    }
    mask
}

pub(crate) fn build(hashes: impl Iterator<Item = u64> + Clone) -> Vec<u64> {
    // Hashes are contiguous within a partition. Count distinct keys so a
    // long list costs no more space than a singleton.
    let mut last = None;
    let keys = hashes.filter(move |h| last.replace(*h) != Some(*h));
    let needed = (keys.clone().count() * 10).div_ceil(64).max(1);
    // Round to a few common sizes so nearby run sizes can share lines.
    let step = (needed.next_power_of_two() / 4).max(1);
    let words = needed.next_multiple_of(step);
    let mut filter = vec![0; words];
    for h in keys {
        filter[bucket(h, words)] |= bits(h);
    }
    filter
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
    fn push(&mut self, table: Arc<DiskTable>, filter: &[u64]) {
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
        for (i, &word) in filter.iter().enumerate() {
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
    pub(crate) fn tables(&self) -> impl Iterator<Item = &Arc<DiskTable>> {
        self.0.iter().flat_map(|b| b.tables.iter())
    }

    pub(crate) fn push(&mut self, mut table: DiskTable, link: bool) {
        let mut filter = std::mem::take(&mut table.filter);
        if !link {
            filter.clear();
        }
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
        band.push(Arc::new(table), &filter);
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
