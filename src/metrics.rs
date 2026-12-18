//! Optional instrumentation for the single-threaded read benchmark.
//! Counts logical operations on the calling thread, before dispatching blocking I/O.
use std::cell::Cell;

#[derive(Clone, Copy, Default)]
pub struct Counters {
    pub runs: u64,
    pub groups: u64,
    pub reads: u64,
    pub index_bytes: usize,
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
