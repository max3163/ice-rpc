//! Tests of the remote cancellation of one call.

use super::*;
use crate::types::next_correlation_id;
use std::sync::atomic::AtomicBool;

/// A task under the wrapper's control: it records that it was polled and that
/// it was dropped, and stays pending until something ends it.
struct Controlled {
    polled: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

impl Controlled {
    /// The task, plus the two flags the test asserts on.
    fn new() -> (Self, Arc<AtomicBool>, Arc<AtomicBool>) {
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        (
            Self {
                polled: Arc::clone(&polled),
                dropped: Arc::clone(&dropped),
            },
            polled,
            dropped,
        )
    }
}

impl Future for Controlled {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        self.get_mut().polled.store(true, Ordering::SeqCst);
        Poll::Pending
    }
}

impl Drop for Controlled {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// Polls a boxed task once, with a waker that does nothing: the inline poll of
/// `Spawner::run_or_spawn`, where a handler that never awaits completes.
fn poll_once(task: &mut BoxResponseFuture) -> Poll<()> {
    let mut cx = Context::from_waker(std::task::Waker::noop());
    task.as_mut().poll(&mut cx)
}

/// The whole point of the wrapper: a Cancel ends the handler by dropping it,
/// and the registry entry goes with it.
#[test]
fn cancelling_a_call_drops_its_task_and_releases_its_entry() {
    let registry = Arc::new(InFlightCalls::new());
    let cid = next_correlation_id();
    let token = registry.register(cid);

    let (task, polled, dropped) = Controlled::new();
    let mut wrapped = CancellableCall::wrap(Arc::clone(&registry), cid, token, Box::pin(task));

    assert!(
        poll_once(&mut wrapped).is_pending(),
        "the handler is awaiting something"
    );
    assert!(polled.load(Ordering::SeqCst), "the handler ran");
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(registry.len(), 1, "the call is in flight");

    // The Cancel fires the token from the channel's thread.
    assert!(registry.cancel(&cid));
    assert!(poll_once(&mut wrapped).is_ready(), "the call is ended");

    // Dropping the wrapper drops the handler and its registry entry.
    drop(wrapped);
    assert!(dropped.load(Ordering::SeqCst), "the handler was dropped");
    assert_eq!(registry.len(), 0, "the entry was released");
    assert!(
        !registry.cancel(&cid),
        "a call ended by a Cancel is no longer in flight"
    );
}

/// A call cancelled before its first poll must not run at all: the token is
/// checked before the handler is polled, not only after.
#[test]
fn an_already_cancelled_call_never_reaches_its_handler() {
    let registry = Arc::new(InFlightCalls::new());
    let cid = next_correlation_id();
    let token = registry.register(cid);
    token.cancel();

    let (task, polled, _dropped) = Controlled::new();
    let mut wrapped = CancellableCall::wrap(Arc::clone(&registry), cid, token, Box::pin(task));

    assert!(poll_once(&mut wrapped).is_ready());
    assert!(
        !polled.load(Ordering::SeqCst),
        "a call cancelled before its first poll never runs"
    );
}

/// The wrapper installs the call's token as the ambient one, which is the only
/// way an implementation reads it: `CallContext::cancellation()`.
#[test]
fn the_wrapped_handler_reads_the_call_token_ambiently() {
    let registry = Arc::new(InFlightCalls::new());
    let cid = next_correlation_id();
    let token = registry.register(cid);

    let task: BoxResponseFuture = Box::pin(async move {
        let ambient =
            crate::CallContext::cancellation().expect("the wrapper installs the call's token");
        assert!(!ambient.is_cancelled(), "a fresh call is not cancelled");
        // The ambient handle must be the registry's token.
        ambient.cancel();
    });
    let mut wrapped = CancellableCall::wrap(Arc::clone(&registry), cid, token.clone(), task);

    assert!(
        poll_once(&mut wrapped).is_ready(),
        "the handler answers inline"
    );
    assert!(token.is_cancelled(), "the ambient handle is the call token");
    assert!(
        crate::CallContext::cancellation().is_none(),
        "the token is ambient for the poll only"
    );

    drop(wrapped);
    assert_eq!(registry.len(), 0, "an answered call releases its entry");
}

/// A Cancel for an id nobody registered is a no-op: a call that already
/// finished, or one this channel never served.
#[test]
fn cancelling_an_unknown_call_does_nothing() {
    let registry = InFlightCalls::new();
    let cid = next_correlation_id();
    let token = registry.register(cid);

    assert!(!registry.cancel(&next_correlation_id()), "unknown id");
    assert!(!token.is_cancelled(), "an unknown id fires no token");
    assert_eq!(registry.len(), 1, "the in-flight call is untouched");

    // Idempotent on a known id: the entry belongs to the task.
    assert!(registry.cancel(&cid));
    assert!(registry.cancel(&cid), "cancelling twice is fine");
    registry.unregister(&cid);
    assert!(!registry.cancel(&cid), "a call that ended is gone for good");
}
