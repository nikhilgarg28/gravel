//! Optional instrumentation for the single-threaded read benchmark.
//! Counts logical operations on the calling thread, before dispatching blocking I/O.
use std::cell::Cell;

#[derive(Clone, Copy, Default)]
pub struct Counters {
    pub runs: u64,
    pub groups: u64,
    pub reads: u64,
    pub index_bytes: usize,
    pub index_reads: u64,
}

thread_local! {
    static COUNTERS: Cell<Counters> = Cell::default();
}

pub(crate) fn record(f: impl FnOnce(&mut Counters)) {
    let mut current = COUNTERS.get();
    f(&mut current);
    COUNTERS.set(current);
}

pub fn take() -> Counters {
    COUNTERS.take()
}

/// Model replacing the fingerprint groups of one table with a flat
/// directory of u32 offsets. Keep this separate from timed measurements.
#[derive(Clone, Copy, Default)]
pub struct IndexModel {
    pub groups: usize,
    pub probes: u64,
    pub reads: u64,
    pub predecessors: u64,
}

thread_local! {
    static TRACK: Cell<Option<u64>> = const {Cell::new(None)};
    static MODEL: Cell<IndexModel> = Cell::default();
}

pub fn track_index(id: u64) {
    TRACK.set(Some(id));
    MODEL.take();
}

pub fn take_index() -> IndexModel {
    MODEL.take()
}

pub(crate) fn observe(id: crate::TableId, f: impl FnOnce(&mut IndexModel)) {
    if TRACK.get() == Some(id.as_u64()) {
        let mut stats = MODEL.get();
        f(&mut stats);
        MODEL.set(stats);
    }
}
