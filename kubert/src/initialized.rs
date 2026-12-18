//! A utility for waiting for components to be initialized.

use futures_core::{Future, Stream};
use futures_util::ready;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Tracks process initialization
///
/// Grants handles to components that need to be initialized and then waits for all handles to be
/// dropped to signal readiness.
#[derive(Debug)]
pub struct Initialized {
    semaphore: Arc<Semaphore>,
    issued: u32,
}

/// Signals a component has been initialized
#[derive(Debug)]
#[must_use]
pub struct Handle(#[allow(dead_code)] OwnedSemaphorePermit);

pin_project_lite::pin_project! {
    /// A wrapper that releases a `Handle` when the underlying `Future` or `Stream` becomes ready
    #[derive(Debug)]
    pub struct ReleasesOnReady<T> {
        #[pin]
        inner: T,
        handle: Option<Handle>,
    }
}

pin_project_lite::pin_project! {
    /// A wrapper that releases a `Handle` when the underlying `Stream` yields an item matching a
    /// predicate.
    ///
    /// If the stream ends without yielding a matching item, the handle is retained until this
    /// wrapper is dropped.
    #[derive(Debug)]
    pub struct ReleasesWhen<S, F> {
        #[pin]
        inner: S,
        handle: Option<Handle>,
        predicate: F,
    }
}

// === impl Initialized ===

impl Default for Initialized {
    fn default() -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(0)),
            issued: 0,
        }
    }
}

impl Initialized {
    /// Creates a new [`Handle`] for a component to be dropped when the component has been
    /// initialized
    pub fn add_handle(&mut self) -> Handle {
        let sem = self.semaphore.clone();
        sem.add_permits(1);
        let permit = sem
            .try_acquire_owned()
            .expect("semaphore must issue permit");
        self.issued += 1;
        Handle(permit)
    }

    /// Waits for all handles to be dropped
    pub async fn initialized(self) {
        let _permit = self
            .semaphore
            .acquire_many(self.issued)
            .await
            .expect("semaphore cannot be closed");
    }
}

// === impl Handle ===

impl Handle {
    /// Wraps a [`Future`] or [`Stream`] in a [`ReleasesOnReady`]
    pub fn release_on_ready<T>(self, unready: T) -> ReleasesOnReady<T> {
        ReleasesOnReady::new(unready, self)
    }

    /// Wraps a [`Stream`] in a [`ReleasesWhen`] that releases the handle once the stream yields an
    /// item matching `predicate`.
    ///
    /// The predicate is not called again after the first match. If the stream ends before yielding
    /// a matching item, the handle is retained until the wrapper is dropped.
    pub fn release_when<S, F>(self, stream: S, predicate: F) -> ReleasesWhen<S, F>
    where
        S: Stream,
        F: FnMut(&S::Item) -> bool,
    {
        ReleasesWhen::new(stream, self, predicate)
    }
}

// === impl ReleasesOnReady ===

impl<T> ReleasesOnReady<T> {
    fn new(inner: T, handle: Handle) -> Self {
        Self {
            inner,
            handle: Some(handle),
        }
    }
}

impl<F: Future> Future for ReleasesOnReady<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let mut this = self.project();
        let out = ready!(this.inner.as_mut().poll(cx));
        drop(this.handle.take());
        Poll::Ready(out)
    }
}

impl<S: Stream> Stream for ReleasesOnReady<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let mut this = self.project();
        let next = ready!(this.inner.as_mut().poll_next(cx));
        drop(this.handle.take());
        Poll::Ready(next)
    }
}

// === impl ReleasesWhen ===

impl<S, F> ReleasesWhen<S, F> {
    fn new(inner: S, handle: Handle, predicate: F) -> Self {
        Self {
            inner,
            handle: Some(handle),
            predicate,
        }
    }
}

impl<S, F> Stream for ReleasesWhen<S, F>
where
    S: Stream,
    F: FnMut(&S::Item) -> bool,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let mut this = self.project();
        let next = ready!(this.inner.as_mut().poll_next(cx));
        if this.handle.is_some() {
            if let Some(ref item) = next {
                if (this.predicate)(item) {
                    drop(this.handle.take());
                }
            }
        }
        Poll::Ready(next)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use tokio_stream::wrappers::ReceiverStream;
    use tokio_test::{assert_pending, assert_ready, assert_ready_eq, task};

    #[tokio::test]
    async fn initializes() {
        let mut init = task::spawn(Initialized::default().initialized());
        assert_ready!(init.poll());
    }

    #[tokio::test]
    async fn initializes_on_drop() {
        let mut init = Initialized::default();
        let handle0 = init.add_handle();
        let handle1 = init.add_handle();
        let mut init = task::spawn(init.initialized());
        assert_pending!(init.poll());
        drop(handle0);
        assert_pending!(init.poll());
        drop(handle1);
        assert_ready!(init.poll());
    }

    #[tokio::test]
    async fn initializes_on_future() {
        let mut init = Initialized::default();
        let (tx, mut rx) = {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let rx = task::spawn(ReleasesOnReady::new(rx, init.add_handle()));
            (tx, rx)
        };
        let mut init = task::spawn(init.initialized());

        assert_pending!(rx.poll());
        assert_pending!(init.poll());
        tx.send("hello").unwrap();
        assert_ready!(rx.poll()).unwrap();
        assert_ready!(init.poll());
    }

    #[tokio::test]
    async fn initializes_on_stream() {
        let mut init = Initialized::default();
        let (tx, mut rx) = {
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            let rx = task::spawn(ReleasesOnReady::new(
                ReceiverStream::new(rx),
                init.add_handle(),
            ));
            (tx, rx)
        };
        let mut init = task::spawn(init.initialized());

        assert_pending!(rx.poll_next());
        assert_pending!(init.poll());
        tx.try_send("hello").unwrap();
        assert_ready!(rx.poll_next());
        assert_ready!(init.poll());
    }

    #[tokio::test]
    async fn initializes_on_matching_item() {
        let mut init = Initialized::default();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_pred = calls.clone();
        let (tx, mut rx) = {
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let rx = task::spawn(init.add_handle().release_when(
                ReceiverStream::new(rx),
                move |ev: &&str| {
                    calls_pred.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    *ev == "done"
                },
            ));
            (tx, rx)
        };
        let mut init = task::spawn(init.initialized());

        assert_pending!(rx.poll_next());
        assert_pending!(init.poll());

        tx.try_send("init").unwrap();
        assert_ready_eq!(rx.poll_next(), Some("init"));
        assert_pending!(init.poll());

        tx.try_send("apply").unwrap();
        assert_ready_eq!(rx.poll_next(), Some("apply"));
        assert_pending!(init.poll());

        tx.try_send("done").unwrap();
        assert_ready_eq!(rx.poll_next(), Some("done"));
        assert_ready!(init.poll());

        // Predicate is not invoked again after the handle has been released.
        tx.try_send("after").unwrap();
        assert_ready_eq!(rx.poll_next(), Some("after"));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn does_not_initialize_if_stream_ends_before_match() {
        let mut init = Initialized::default();
        let (tx, mut rx) = {
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            let rx = task::spawn(
                init.add_handle()
                    .release_when(ReceiverStream::new(rx), |ev: &&str| *ev == "done"),
            );
            (tx, rx)
        };
        let mut init = task::spawn(init.initialized());

        tx.try_send("init").unwrap();
        drop(tx);
        assert_ready_eq!(rx.poll_next(), Some("init"));
        assert_pending!(init.poll());

        assert_ready_eq!(rx.poll_next(), None);
        assert_pending!(init.poll());

        // Dropping the wrapper releases its handle.
        drop(rx);
        assert_ready!(init.poll());
    }
}
