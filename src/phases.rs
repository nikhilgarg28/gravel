//! Wall-clock attribution for the single sequential, raw mapped owner benchmark only.
use std::{cell::RefCell, time::Instant};
thread_local! {
    static LOG:RefCell<(Instant,[u64;10])>=RefCell::new((Instant::now(),[0;10]));
}
#[inline(never)]
pub fn mark(i: usize) {
    LOG.with(|l| {
        let t = Instant::now();
        let mut log = l.borrow_mut();
        log.1[i] += t.duration_since(log.0).as_nanos() as u64;
        log.0 = t;
    })
}
pub fn take() -> [u64; 10] {
    LOG.with(|l| std::mem::take(&mut l.borrow_mut().1))
}
