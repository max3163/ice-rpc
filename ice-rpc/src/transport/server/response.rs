//! Response publication and remote cancellation, provider side.
//!
//! One [`ResponseHub`] per channel publishes the samples every in-flight call of
//! that channel produces, whatever thread that call is served on, and owns the
//! table of calls a remote `Cancel` can fire.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use iceoryx2::prelude::*;

use crate::CancellationToken;
use crate::hash::FastMap;
use crate::sync::lock;
use crate::types::{
    BoxResponseFuture, CORRELATION_ID_LEN, EventKind, RpcHeader, install_call_cancellation,
};

use super::super::bridge::ResponseEmitter;
use super::super::notify::Coalescer;
use super::super::publish::publish_until_delivered;
use super::super::{CONSUMER_WAIT_TIMEOUT, IoxNotifier, IoxPubSub, IoxPublisher};

/// Publishes the responses of one channel, from whatever thread answers.
///
/// **Shared by every in-flight call of the channel.** A handler that answers
/// during its inline poll publishes from the channel's own thread, one that
/// yielded from a thread of the executor; both go through this hub. The counter
/// is therefore atomic, and the request being answered is *not* hub state — it
/// belongs to the per-call [`CallEmitter`].
///
/// Publishing used to be handed to a single thread, with an outbox and a wake-up,
/// because `loan`+`send` on one publisher convoy when several threads call them
/// at once — measured here at 2.75 µs of mean on one thread against 10.9 µs with
/// eight, 4.3 % of the calls above 50 µs. That apparatus was removed after
/// measuring it against this: the hand-off costs more than the convoy it avoids
/// on a channel whose handlers answer in place, and those are precisely the ones
/// the inline poll keeps on a single thread anyway. The convoy, when it happens,
/// is between handlers that *awaited* — where its microseconds disappear next to
/// the wait they just served.
pub(super) struct ResponseHub {
    channel: String,
    publisher: IoxPublisher,
    /// Response service, read for its subscriber count before every publication.
    service: IoxPubSub,
    /// Wakes the consumers' response threads up.
    notifier: IoxNotifier,
    /// Per-channel monotonic sample counter, stamped into `RpcHeader::seq`.
    ///
    /// Atomic for the same reason as the coalescer below: one publisher per
    /// channel, but several tasks may reach it at the same instant.
    seq: AtomicU64,
    /// Coalescing window of the consumer wake-ups.
    coalescer: Coalescer,
    /// Calls in flight on this channel, keyed by correlation id; the token is the
    /// one a remote Cancel fires.
    ///
    /// Shared as an `Arc` with the task of each call: the guard that releases an
    /// entry needs the table, not the whole hub — which owns the ports.
    in_flight: Arc<InFlightCalls>,
}

/// Calls in flight on one channel, keyed by correlation id.
///
/// Split from [`ResponseHub`] deliberately: this is the only state a
/// cancellation touches, so it stays testable without opening an iceoryx2 port.
///
/// Per channel and not per service, because a Cancel names a **call**: it arrives
/// on the request channel that carried the request, and it must be served without
/// looking up a dispatcher — a Cancel for a method this build does not have still
/// has to stop the call it names.
///
/// The correlation id is process-unique (`pid ++ counter`), so one flat table
/// suffices however many consumers share the channel.
#[derive(Default)]
struct InFlightCalls {
    /// A [`FastMap`]: one insert and one remove per request, keyed by the 8-byte
    /// correlation id.
    calls: Mutex<FastMap<[u8; CORRELATION_ID_LEN], CancellationToken>>,
}

impl InFlightCalls {
    fn new() -> Self {
        Self::default()
    }

    /// Creates the token of one call and records it as in flight.
    ///
    /// Called **before** the handler is dispatched: a Cancel published right
    /// behind its request then always finds the token to fire, which is what the
    /// per-publisher FIFO order of the request channel guarantees.
    fn register(&self, cid: [u8; CORRELATION_ID_LEN]) -> CancellationToken {
        let token = CancellationToken::new();
        lock(&self.calls).insert(cid, token.clone());
        token
    }

    /// Fires the token of `cid`, reporting whether such a call was in flight.
    ///
    /// Idempotent and tolerant: an unknown id — a call already finished, or one
    /// this channel never served — is a no-op, not an error. The entry is removed
    /// by the task's own guard and never here, so a Cancel can never make the
    /// registry forget a call that is still running.
    fn cancel(&self, cid: &[u8; CORRELATION_ID_LEN]) -> bool {
        match lock(&self.calls).get(cid) {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }

    /// Forgets a call; called when its task ends, or is dropped by a Cancel.
    fn unregister(&self, cid: &[u8; CORRELATION_ID_LEN]) {
        lock(&self.calls).remove(cid);
    }

    /// Calls in flight: the tests' window on the registry.
    #[cfg(test)]
    fn len(&self) -> usize {
        lock(&self.calls).len()
    }
}

impl ResponseHub {
    pub(super) fn new(
        channel: String,
        publisher: IoxPublisher,
        service: IoxPubSub,
        notifier: IoxNotifier,
    ) -> Self {
        Self {
            channel,
            publisher,
            service,
            notifier,
            seq: AtomicU64::new(0),
            coalescer: Coalescer::new(),
            in_flight: Arc::new(InFlightCalls::new()),
        }
    }

    /// Builds the sink of the responses of **one** call.
    pub(super) fn emitter(self: &Arc<Self>, request: &RpcHeader) -> CallEmitter {
        CallEmitter {
            hub: Arc::clone(self),
            request: *request,
        }
    }

    /// Creates the token of one call and records it as in flight.
    pub(super) fn register(&self, cid: [u8; CORRELATION_ID_LEN]) -> CancellationToken {
        self.in_flight.register(cid)
    }

    /// Fires the token of `cid`, reporting whether the call was in flight.
    pub(super) fn cancel(&self, cid: &[u8; CORRELATION_ID_LEN]) -> bool {
        self.in_flight.cancel(cid)
    }

    /// Wraps the task of one call so a Cancel can drop it.
    ///
    /// Returns the boxed task the executor runs: the wrapper is the whole
    /// cancellation mechanism on the provider side, which is why the codegen never
    /// mentions it.
    pub(super) fn cancellable(
        self: &Arc<Self>,
        cid: [u8; CORRELATION_ID_LEN],
        token: CancellationToken,
        task: BoxResponseFuture,
    ) -> BoxResponseFuture {
        CancellableCall::wrap(Arc::clone(&self.in_flight), cid, token, task)
    }

    /// Publishes one response and wakes the consumers up.
    ///
    /// Returns `false` when the sample could not be delivered, which stops the
    /// producer of that call — the contract of [`ResponseEmitter::emit`].
    fn publish(&self, kind: EventKind, request: &RpcHeader, payload: &[u8]) -> bool {
        let header = RpcHeader::response_from(request, kind, request.service_version)
            .with_seq(self.seq.fetch_add(1, Ordering::Relaxed));

        match publish_until_delivered(
            &self.publisher,
            &self.service,
            header,
            payload,
            CONSUMER_WAIT_TIMEOUT,
        ) {
            Ok(()) => {
                if self.coalescer.should_notify() {
                    let _ = self.notifier.notify_with_custom_event_id(EventId::new(0));
                }
                true
            }
            Err(e) => {
                log::warn!(
                    "[transport] '{}': response publication failed: {e}",
                    self.channel
                );
                false
            }
        }
    }
}

/// Sink of the responses of **one** call, owned by the task that serves it.
///
/// It carries the request being answered — several calls share the hub, so the
/// request cannot be hub state — and publishes through it, from the thread the
/// call happens to be served on.
pub(super) struct CallEmitter {
    hub: Arc<ResponseHub>,
    request: RpcHeader,
}

impl ResponseEmitter for CallEmitter {
    fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool {
        self.hub.publish(kind, &self.request, payload)
    }
}

/// Removes the registry entry of a call once its task is gone.
///
/// A drop side effect on purpose: a cancelled call leaves `poll` without running
/// a single line of the handler, so the removal cannot live at the end of it — an
/// entry that outlived its call would keep a dead token in the table until the
/// process ends.
struct InFlightGuard {
    registry: Arc<InFlightCalls>,
    cid: [u8; CORRELATION_ID_LEN],
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.registry.unregister(&self.cid);
    }
}

/// Future that makes the task of one call cancellable, and drops it when asked.
///
/// Wrapping the task the dispatcher produced is what lets the transport own both
/// halves of a cancellation without the generated handler knowing anything about
/// it:
///
/// - it installs the call's [`CancellationToken`] as the **ambient** one around
///   every poll, so an implementation reads it with
///   [`CallContext::cancellation`](crate::types::CallContext::cancellation),
///   exactly like the context the generated code installs;
/// - it polls the token next to the task, so a Cancel arriving from the client
///   wakes that task at that instant instead of at its next timer.
///
/// When the token is cancelled the task is **dropped**, which *is* the
/// cancellation: a future nobody polls cannot keep working. Nothing is published
/// on the response channel — the caller that sent the Cancel stopped listening,
/// and silence costs the response channel nothing.
struct CancellableCall {
    /// Registry entry, released when this future is dropped.
    _guard: InFlightGuard,
    token: CancellationToken,
    /// The waker this task registered on `token`, kept so that later polls can
    /// recognise it without asking the token's waker list.
    ///
    /// The wrapper polls the token on **every** poll of the handler, and a plain
    /// `poll_cancelled` takes the token's lock on every call to compare the waker
    /// with the registered ones. Remembering the waker here turns that comparison
    /// into a pair of pointer compares: `benches/hot_path.rs` measures 10.6 ns per
    /// poll for the plain call against 0.73 ns for the cached one.
    ///
    /// It holds the **waker**, not a boolean, because the waker of this task
    /// changes once: [`Spawner::run_or_spawn`](crate::rt::Spawner) polls the task
    /// inline with a no-op waker before the executor polls it with its own. A
    /// boolean would keep the no-op registration and lose the remote `Cancel`.
    registered_waker: Option<Waker>,
    /// `Pin<Box<..>>` is `Unpin`, so this wrapper needs no pin projection.
    task: BoxResponseFuture,
}

impl CancellableCall {
    /// Wraps `task` with the cancellation token of its call, boxed for the
    /// executor — the shape [`Spawner::run_or_spawn`](crate::rt::Spawner) takes.
    fn wrap(
        registry: Arc<InFlightCalls>,
        cid: [u8; CORRELATION_ID_LEN],
        token: CancellationToken,
        task: BoxResponseFuture,
    ) -> BoxResponseFuture {
        Box::pin(Self {
            _guard: InFlightGuard { registry, cid },
            token,
            registered_waker: None,
            task,
        })
    }
}

impl Future for CancellableCall {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();

        if this.token.is_cancelled() {
            return Poll::Ready(());
        }

        // Ambient for this poll only: an await must not leak the token into the
        // next task polled on this thread.
        let _ambient = install_call_cancellation(this.token.clone());

        if this.task.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }

        // Polled after the task so a Cancel fired during that poll is seen at
        // once; the cached variant avoids a lock per poll (see `registered_waker`).
        if this
            .token
            .poll_cancelled_cached(cx, &mut this.registered_waker)
            .is_ready()
        {
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests;
