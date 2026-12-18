//! Keep the Clockworker ready queue single-producer. A helper completing
//! disk I/O can otherwise be descheduled between reserving a queue entry
//! and linking it. The pinned runtime has a finite spin limit for that gap.
//! Use the owner's current-thread Tokio driver for remote notifications.
//! Same-thread wakes go directly to Clockworker.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};
use std::thread::{self, ThreadId};
use tokio::sync::mpsc;

pub(super) type Sender = mpsc::UnboundedSender<Arc<LocalWake>>;
pub(super) struct LocalWake {
    task: Waker,
    owner: ThreadId,
    remote: Sender,
    queued: AtomicBool,
}

impl Wake for LocalWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if thread::current().id() == self.owner {
            self.task.wake_by_ref();
        } else if !self.queued.swap(true, Ordering::AcqRel) {
            // At most one outstanding notification per task. A closed
            // receiver means this worker has already shut down.
            let _ = self.remote.send(self.clone());
        }
    }
}

pub(super) fn relay() -> Sender {
    let (tx, mut rx) = mpsc::unbounded_channel::<Arc<LocalWake>>();
    tokio::spawn(async move {
        while let Some(wake) = rx.recv().await {
            debug_assert_eq!(thread::current().id(), wake.owner);
            // Clear before waking so a notification during the next poll
            // will always be delivered. Acquire even coalesced notifications.
            wake.queued.swap(false, Ordering::AcqRel);
            wake.task.wake_by_ref();
        }
    });
    tx
}

pub(super) async fn local<F: Future>(job: F, remote: Sender) -> F::Output {
    let mut job = std::pin::pin!(job);
    let mut waker = None;
    std::future::poll_fn(|cx| {
        // Each wrapper lives inside one Clockworker task with a stable
        // task waker throughout its lifetime.
        let waker = waker.get_or_insert_with(|| {
            Waker::from(Arc::new(LocalWake {
                task: cx.waker().clone(),
                owner: thread::current().id(),
                remote: remote.clone(),
                queued: AtomicBool::new(false),
            }))
        });
        job.as_mut().poll(&mut Context::from_waker(waker))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    struct Observer(ThreadId, AtomicUsize);
    impl Wake for Observer {
        fn wake(self: Arc<Self>) {
            assert_eq!(self.0, thread::current().id());
            self.1.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn remote_wakes_coalesce_and_run_on_owner() {
        let owner = thread::current().id();
        let observer = Arc::new(Observer(owner, AtomicUsize::new(0)));
        let waker = Waker::from(Arc::new(LocalWake {
            task: observer.clone().into(),
            owner,
            remote: relay(),
            queued: AtomicBool::new(false),
        }));
        waker.wake_by_ref();
        assert_eq!(observer.1.load(Ordering::Relaxed), 1);
        for expected in 2..=4 {
            thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| {
                        for _ in 0..100 {
                            waker.wake_by_ref();
                        }
                    });
                }
            });
            assert_eq!(observer.1.load(Ordering::Relaxed), expected - 1);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while observer.1.load(Ordering::Relaxed) < expected {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(observer.1.load(Ordering::Relaxed), expected);
        }
    }
}
