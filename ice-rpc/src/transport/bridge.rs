//! Bridge from a service `Observable` to the samples the transport publishes.

use std::pin::Pin;
use std::task::{Context, Poll};

use rkyv::util::AlignedVec;

use super::{PAYLOAD_ALIGNMENT, REQUEST_SCRATCH_CAPACITY, WireEncode};
use crate::hash::IdMap;
use crate::types::{
    Event, EventKind, MethodId, Observable, RpcError, RpcHeader, ServiceRef, WireEvent,
};

/// Sink of the encoded responses of one RPC method.
///
/// The producer **pushes** each sample into the sink instead of returning an
/// iterator: the encoded bytes stay in the producer's scratch buffer, so a
/// response reaches the transport with no allocation and no copy. An
/// `Iterator<Item = (EventKind, &[u8])>` cannot express that borrow, and
/// yielding owned vectors would cost one allocation plus one copy per response.
///
/// `emit` returns `false` when the sink asks the producer to stop, which the
/// transport uses when a response could not be published.
pub trait ResponseEmitter {
    /// Emits one sample, labelled with its real [`EventKind`].
    fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool;
}

/// A [`ResponseEmitter`] that collects the samples in memory.
///
/// For tests, examples and tooling that need the encoded samples rather than a
/// transport. Each sample is copied once, which is the price of collecting it.
#[derive(Default)]
pub struct CollectEmitter {
    samples: Vec<(EventKind, Vec<u8>)>,
}

impl CollectEmitter {
    /// Creates an empty collector.
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes the collected samples, leaving the collector empty.
    pub fn take(&mut self) -> Vec<(EventKind, Vec<u8>)> {
        std::mem::take(&mut self.samples)
    }
}

impl ResponseEmitter for CollectEmitter {
    fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool {
        self.samples.push((kind, payload.to_vec()));
        true
    }
}

pin_project_lite::pin_project! {
    /// Folds a stream of [`Event`] into the wire events the transport publishes.
    ///
    /// This is the **single** place where the local stream vocabulary becomes the
    /// wire one, and the **single** implementation of the `CompleteWith` rule: a
    /// `Next(value)` immediately followed by a `Complete` is one
    /// [`WireEvent::CompleteWith`] sample instead of two, so a single-response
    /// service travels as one iceoryx2 sample. The channels created by
    /// [`crate::types::channel`] carry plain events; the fold happens on the way
    /// out, where the wire format is known.
    ///
    /// The look-ahead is **non-blocking**: a value is never held back while
    /// waiting for the event that follows it, so a stream that emits a value and
    /// then stays silent is published immediately.
    struct WireFolding<T, E> {
        #[pin]
        source: Observable<T, E>,
        // Look-ahead: the event read while seeking the `Complete` of a sample.
        pending: Option<Event<T, E>>,
    }
}

impl<T, E> WireFolding<T, E> {
    /// Wraps the observable returned by one RPC method.
    fn new(source: Observable<T, E>) -> Self {
        Self {
            source,
            pending: None,
        }
    }

    /// Awaits the next wire event, or `None` when the source is exhausted.
    async fn next_wire(mut self: Pin<&mut Self>) -> Option<WireEvent<T, E>> {
        futures_lite::future::poll_fn(|cx| futures_lite::Stream::poll_next(self.as_mut(), cx)).await
    }
}

impl<T, E> futures_lite::Stream for WireFolding<T, E> {
    /// Wire event, ready to be framed and encoded.
    type Item = WireEvent<T, E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        // The look-ahead event or the next one; both go through the fold, so a
        // value never separates from its `Complete`.
        let event = match this.pending.take() {
            Some(event) => event,
            None => match futures_lite::Stream::poll_next(this.source.as_mut(), cx) {
                Poll::Ready(Some(event)) => event,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            },
        };

        match event {
            Event::Next(value) => {
                // The `Complete` may already be available: the pair is one sample.
                match futures_lite::Stream::poll_next(this.source.as_mut(), cx) {
                    Poll::Ready(Some(Event::Complete)) => {
                        Poll::Ready(Some(WireEvent::CompleteWith(value)))
                    }
                    Poll::Ready(other) => {
                        *this.pending = other;
                        Poll::Ready(Some(WireEvent::Next(value)))
                    }
                    Poll::Pending => Poll::Ready(Some(WireEvent::Next(value))),
                }
            }
            other => Poll::Ready(Some(other.into())),
        }
    }
}

/// Drives `observable` into `emitter`, encoding each event as it arrives.
///
/// The events go through `WireFolding`, which preserves the `CompleteWith`
/// single-sample optimization. The [`EventKind`] of each sample is derived from
/// the wire variant before serialization, so the transport can stamp it in the
/// zero-copy header and an out-of-band observer can label the response without
/// decoding the payload.
///
/// A technical error is framed as a **bare [`RpcError`]** labelled
/// [`EventKind::RpcError`], like every transport-level rejection: it must be
/// decodable without knowing the service types. Every other kind carries the
/// method's `WireEvent<T, E>`.
///
/// One scratch buffer serves the whole stream: encoding `n` responses costs one
/// allocation, and the bytes reach the emitter without being copied. The buffer
/// belongs to this call and is never shared: `benches/concurrency.rs` measures a
/// shared, locked scratch as 20 to 45 times slower than a local one.
///
/// **Async on purpose.** Awaiting the next wire event — instead of blocking on
/// it — is what lets the other calls served on the same executor make progress
/// while this one is silent, and what the emitter's own back-pressure needs.
///
/// **Always terminates the stream.** A consumer awaits a `Complete` or an
/// `Error`; a source that goes quiet without one is reported as a bare
/// [`RpcError::TransportError`]. A provider handler that drops its `Sender`
/// without sending `Complete` therefore fails the call instead of leaving the
/// remote caller waiting for a terminal that never comes. This is defense in
/// depth: an `Observable` already materializes that terminal at the source, so
/// the fallback here only covers a malformed inline stream.
pub async fn observable_to_responses<T, E, S>(observable: Observable<T, E>, emitter: &mut S)
where
    S: ResponseEmitter + ?Sized,
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: WireEncode,
{
    let mut scratch = AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY);
    // Pinned on the stack: `Observable` is not `Unpin`, and nothing is allocated.
    let mut stream = std::pin::pin!(WireFolding::new(observable));
    // Whether a terminal event reached the consumer. A source that goes quiet
    // without one must not leave the remote caller waiting.
    let mut terminated = false;

    loop {
        // Yields while the source is silent so other calls of the channel can run.
        let wire = match stream.as_mut().next_wire().await {
            Some(wire) => wire,
            // The source is exhausted. Whether that is a clean end is decided by
            // `terminated`: the code after the loop synthesizes a missing terminal.
            None => break,
        };
        terminated |= wire.is_terminal();
        // The buffer is emptied and reused across samples; `AlignedVec` moves
        // without copying the encoded bytes.
        scratch.clear();

        // Bare `RpcError` for a technical error, `WireEvent<T, E>` otherwise.
        let framed: (
            EventKind,
            Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error>,
        ) = match &wire {
            WireEvent::RpcError(err) => (EventKind::RpcError, err.to_wire_bytes(scratch)),
            _ => (wire.kind(), wire.to_wire_bytes(scratch)),
        };
        let (kind, result) = framed;

        match result {
            Ok(bytes) => {
                if !emitter.emit(kind, &bytes) {
                    return;
                }
                scratch = bytes;
            }
            Err(e) => {
                // A response that cannot be encoded must end the stream.
                log::error!("[bridge] response serialization failed: {e:?}");
                return;
            }
        }
    }

    // The producer ended without a terminal: report it as a technical error so
    // the remote consumer receives an error instead of waiting for a `Complete`
    // that will never come. The buffer is reused, like in the loop above.
    if !terminated {
        let error = RpcError::TransportError("stream closed before completion".to_string());
        scratch.clear();
        let encoded: Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> =
            error.to_wire_bytes(scratch);
        if let Ok(bytes) = encoded {
            emitter.emit(EventKind::RpcError, &bytes);
        }
    }
}

/// Sink of one call's responses, owned by the task that serves it.
///
/// Type-erased and `Send` so a handler never names the transport: a test hands it
/// a [`CollectEmitter`], a provider hands it the channel's sink.
pub type OwnedEmitter = Box<dyn ResponseEmitter + Send>;

/// Handler of one RPC method: the received payload, and the sink of its
/// responses.
///
/// **Borrowed, and returning a future.** The payload is the received sample's
/// slice, aligned by construction: the handler decodes straight from it — no
/// `to_vec`, no alignment realign — and the borrow ends **before** the future is
/// built (the decode is synchronous), so nothing outlives the sample. The header
/// travels with the payload so the task can build the
/// [`CallContext`](crate::types::CallContext) of the call it serves.
pub type MethodHandler =
    Box<dyn for<'a> Fn(RpcHeader, &'a [u8], OwnedEmitter) -> BoxResponseFuture + Send + Sync>;

/// A handler's boxed future, re-exported where the codegen names it.
pub type BoxResponseFuture = crate::types::BoxResponseFuture;

/// One registered **method**: its implementation, and whether a call expects an
/// answer.
///
/// This is the service's method table, not a table of calls: the entry is how the
/// provider knows what to execute when a sample carrying that `method_id` arrives,
/// so a one-way method needs one as much as any other — without it the sample
/// would be rejected as `UnknownMethod`. What a one-way method does not get is a
/// **call** entry in the in-flight table, which is created per request.
///
/// The flag is a property of the contract, decided once when the provider
/// registers its methods: it tells the transport that a call to this method has
/// no answer to await, hence no token to register and no cancellation wrapper.
struct MethodEntry {
    handler: MethodHandler,
    oneway: bool,
}

/// One dispatched request: the task that serves it, and what to do around it.
///
/// Returned by [`ServiceDispatcher::dispatch`] so the transport learns the
/// classification from the **same** table lookup that finds the handler — one
/// lookup per request, not two.
pub struct DispatchedRequest {
    /// The handler's boxed future, built but **not polled**.
    pub task: BoxResponseFuture,
    /// `false` for a one-way method: the caller registered no handler and reads
    /// nothing, so this call must not be registered as in flight and cannot be
    /// cancelled.
    pub expects_response: bool,
}

/// Per-service table of method handlers, built by a generated provider.
#[derive(Default)]
pub struct ServiceDispatcher {
    /// Identity (id + interface version) of the service contract.
    service: ServiceRef,
    /// Handlers keyed by [`crate::types::method_id_of`] of the method name.
    ///
    /// An [`IdMap`]: looked up on **every** request, so it uses the identity
    /// hasher rather than the default SipHash (see `src/hash.rs`).
    handlers: IdMap<u32, MethodEntry>,
}

impl ServiceDispatcher {
    /// Creates an empty dispatcher for `service`.
    pub fn new(service: ServiceRef) -> Self {
        Self {
            service,
            handlers: IdMap::default(),
        }
    }

    /// Returns the identity this dispatcher answers for.
    pub fn service(&self) -> ServiceRef {
        self.service
    }

    /// Registers the handler of one RPC method, keyed by its id.
    pub fn method<F>(&mut self, method_id: impl MethodId, handler: F) -> &mut Self
    where
        F: for<'a> Fn(RpcHeader, &'a [u8], OwnedEmitter) -> BoxResponseFuture
            + Send
            + Sync
            + 'static,
    {
        self.handlers.insert(
            method_id.method_id(),
            MethodEntry {
                handler: Box::new(handler),
                oneway: false,
            },
        );
        self
    }

    /// Registers the handler of one **one-way** method, keyed by its id.
    ///
    /// Same handler shape as [`method`](Self::method) — the generated body simply
    /// never touches its emitter — but the transport treats a call to it
    /// differently: no in-flight entry, no cancellation wrapper, and no response
    /// is ever expected from it.
    pub fn oneway_method<F>(&mut self, method_id: impl MethodId, handler: F) -> &mut Self
    where
        F: for<'a> Fn(RpcHeader, &'a [u8], OwnedEmitter) -> BoxResponseFuture
            + Send
            + Sync
            + 'static,
    {
        self.handlers.insert(
            method_id.method_id(),
            MethodEntry {
                handler: Box::new(handler),
                oneway: true,
            },
        );
        self
    }

    /// Builds the task that serves one request — **without running it**.
    ///
    /// Returns `None` when no handler is registered for `method`, which the
    /// transport turns into an immediate [`crate::types::RpcError::UnknownMethod`]
    /// — a silent drop would only reach the caller as a timeout. One lookup: the
    /// transport needs no separate `has_method` probe, and the same lookup answers
    /// whether the call expects a response.
    ///
    /// The future is handed back rather than awaited: the transport decides when
    /// it runs. It polls it once on the channel's thread — a handler that answers
    /// without yielding then costs no hop at all — and detaches it the moment it
    /// yields, so one slow call cannot hold back the next ones.
    pub fn dispatch(
        &self,
        method_id: u32,
        header: RpcHeader,
        payload: &[u8],
        emitter: OwnedEmitter,
    ) -> Option<DispatchedRequest> {
        self.handlers
            .get(&method_id)
            .map(|entry| DispatchedRequest {
                task: (entry.handler)(header, payload, emitter),
                expects_response: !entry.oneway,
            })
    }
}

/// Encodes a transport-level technical error and emits it.
///
/// The payload is the archived [`RpcError`] **alone**, labelled
/// [`EventKind::RpcError`] — never a `WireEvent<T, E>`. A rejection says nothing
/// about the service types, and the provider cannot name them at all for a
/// method it does not have, so a generic framing could not answer those calls.
pub fn emit_rpc_error(err: RpcError, emitter: &mut dyn ResponseEmitter) -> bool {
    let scratch = AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY);
    let encoded: Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> =
        err.to_wire_bytes(scratch);
    match encoded {
        Ok(bytes) => emitter.emit(EventKind::RpcError, &bytes),
        Err(e) => {
            log::error!("[bridge] rpc error serialization failed: {e:?}");
            false
        }
    }
}

/// Answers a request rejected by an interceptor, **before** its payload is decoded.
///
/// Same framing as [`reject_undecodable`] — a bare [`RpcError`] labelled
/// [`EventKind::RpcError`] — but the error is the interceptor's own refusal and no
/// decode ran, so a rate-limited or unauthorized call costs no payload work.
#[cold]
#[inline(never)]
pub fn reject_with(
    service: &'static str,
    method: &'static str,
    err: RpcError,
    mut emitter: OwnedEmitter,
) -> BoxResponseFuture {
    log::warn!("[interceptor] '{service}::{method}' rejected: {err}");
    let _ = emit_rpc_error(err, &mut *emitter);
    Box::pin(async {})
}

/// Why a request could not be decoded, for [`reject_undecodable`].
///
/// Owned rather than borrowing: the decoding runs in a closure, and a reference
/// to a locally formatted rkyv error could not outlive it. The path is cold, so
/// the message is formatted once, here.
pub enum DecodeFailure {
    /// The payload did not decode as the request enum.
    Invalid(String),
    /// The payload decoded, but as another method's request variant.
    WrongVariant,
}

/// Answers a request whose payload could not be decoded.
///
/// `#[cold]` and `#[inline(never)]` are the point: this path runs **never** in a
/// healthy deployment, and it used to be emitted — formatting, logging and
/// `emit_rpc_error` included — once per method inside every generated handler.
/// As one non-generic function it exists once per binary, and the decode match it
/// sits next to stays small enough to inline well in the hot path.
pub fn reject_undecodable(
    service: &'static str,
    method: &'static str,
    failure: DecodeFailure,
    mut emitter: OwnedEmitter,
) -> BoxResponseFuture {
    log_decode_failure(service, method, failure);
    // The caller registered a handler and waits for an answer: say why.
    let _ = emit_rpc_error(RpcError::SerializationError, &mut *emitter);
    Box::pin(async {})
}

/// Same as [`reject_undecodable`], for a **one-way** method.
///
/// Nothing is answered — the emitter is never touched — so the cause is logged
/// and the notification is dropped.
pub fn reject_undecodable_oneway(
    service: &'static str,
    method: &'static str,
    failure: DecodeFailure,
) -> BoxResponseFuture {
    log_decode_failure(service, method, failure);
    Box::pin(async {})
}

/// Logs why a request could not be decoded, in one place for every method.
#[cold]
#[inline(never)]
fn log_decode_failure(service: &'static str, method: &'static str, failure: DecodeFailure) {
    match failure {
        DecodeFailure::Invalid(error) => {
            log::error!("[{service}::{method}] request payload decoding failed: {error}");
        }
        DecodeFailure::WrongVariant => {
            log::error!("[{service}::{method}] request payload is another method's variant");
        }
    }
}

/// Answers a JSON-host call whose request could not be converted to a `Value`.
///
/// Called from inside the handler's task rather than from the channel's thread,
/// so it takes the emitter by reference and returns `()`: there is no future to
/// hand back. `#[cold]`/`#[inline(never)]` for the same reason as
/// [`reject_undecodable`] — the path exists once per binary, not once per method.
#[cfg(feature = "json")]
#[cold]
#[inline(never)]
pub fn reject_json_request(
    service: &'static str,
    method: &'static str,
    emitter: &mut dyn ResponseEmitter,
) {
    log::error!("[{service}::{method}] Failed to deserialize the request");
    let _ = emit_rpc_error(RpcError::SerializationError, emitter);
}

/// Answers a JSON-host call the host could not even be asked to serve.
#[cfg(feature = "json")]
#[cold]
#[inline(never)]
pub fn reject_json_dispatch(
    service: &'static str,
    method: &'static str,
    message: String,
    emitter: &mut dyn ResponseEmitter,
) {
    log::error!("[{service}::{method}] JSON dispatch failed: {message}");
    // The provider's failure, not the framing: an internal error, not dropped.
    let _ = emit_rpc_error(RpcError::Internal(message), emitter);
}

/// Answers a JSON-host call whose response could not be encoded back.
#[cfg(feature = "json")]
#[cold]
#[inline(never)]
pub fn reject_json_response(
    service: &'static str,
    method: &'static str,
    emitter: &mut dyn ResponseEmitter,
) {
    log::error!("[{service}::{method}] Failed to serialize the JSON response");
    let _ = emit_rpc_error(RpcError::SerializationError, emitter);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ObservableError;
    use std::time::Duration;

    /// Encodes a whole stream into its samples.
    ///
    /// An in-memory observable is ready on every poll, so this needs no runtime.
    fn encode(observable: Observable<i32, String>) -> Vec<(EventKind, Vec<u8>)> {
        let mut emitter = CollectEmitter::new();
        crate::rt::block_on(observable_to_responses(observable, &mut emitter));
        emitter.take()
    }

    /// Same, with every sample decoded back: a test then asserts on the wire
    /// framing a subscriber actually receives.
    fn fold(observable: Observable<i32, String>) -> Vec<(EventKind, WireEvent<i32, String>)> {
        encode(observable)
            .into_iter()
            .map(|(kind, payload)| {
                let event =
                    rkyv::from_bytes::<WireEvent<i32, String>, rkyv::rancor::Error>(&payload)
                        .expect("the payload of a service response is a WireEvent");
                (kind, event)
            })
            .collect()
    }

    #[test]
    fn a_single_value_response_travels_as_one_sample() {
        let samples = fold(Observable::from_events([Event::Next(42), Event::Complete]));
        assert_eq!(samples.len(), 1, "the pair must fold into one sample");
        assert_eq!(samples[0].0, EventKind::Complete);
        assert_eq!(samples[0].1, WireEvent::CompleteWith(42));
    }

    #[test]
    fn intermediate_values_keep_their_own_sample() {
        let samples = fold(Observable::from_events([
            Event::Next(1),
            Event::Next(2),
            Event::Complete,
        ]));
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0], (EventKind::Next, WireEvent::Next(1)));
        assert_eq!(
            samples[1],
            (EventKind::Complete, WireEvent::CompleteWith(2))
        );
    }

    /// The fold is the last step of a pipeline: an operator in front of the
    /// source must not cost the single-sample optimization.
    #[test]
    #[cfg(feature = "operators")]
    fn a_pipeline_single_value_keeps_one_wire_sample() {
        let samples = fold(
            Observable::<i32, String>::from_events([Event::Next(7), Event::Complete])
                .map(|v| v * 6),
        );
        assert_eq!(samples.len(), 1);
        assert_eq!(
            samples[0],
            (EventKind::Complete, WireEvent::CompleteWith(42))
        );
    }

    /// A technical error is framed as a bare `RpcError`, never as a
    /// `WireEvent<T, E>`: an observer must decode it without knowing the types.
    #[test]
    fn a_technical_error_is_framed_as_a_bare_rpc_error() {
        let samples = encode(Observable::from_events([Event::Error(
            ObservableError::Technical(RpcError::Timeout),
        )]));
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].0, EventKind::RpcError);

        // That failure is what lets a provider answer an unknown method.
        assert!(
            rkyv::from_bytes::<WireEvent<i32, String>, rkyv::rancor::Error>(&samples[0].1).is_err()
        );
        let error = rkyv::from_bytes::<RpcError, rkyv::rancor::Error>(&samples[0].1)
            .expect("a technical error carries a bare RpcError");
        assert_eq!(error, RpcError::Timeout);
    }

    /// A source that goes quiet without a terminal must not leave the caller
    /// waiting: the bridge synthesizes the missing terminal as a bare `RpcError`.
    #[test]
    fn a_source_that_ends_without_a_terminal_is_reported_as_a_transport_error() {
        // A single value, then exhaustion: the `Sender` was dropped with no
        // `Complete`, exactly what a buggy provider stream looks like.
        let samples = encode(Observable::from_events([Event::Next(1)]));
        assert_eq!(samples.len(), 2, "the value plus the synthesized terminal");
        assert_eq!(samples[0].0, EventKind::Next);
        assert_eq!(samples[1].0, EventKind::RpcError);

        let error = rkyv::from_bytes::<RpcError, rkyv::rancor::Error>(&samples[1].1)
            .expect("the synthesized terminal is a bare RpcError");
        assert!(matches!(error, RpcError::TransportError(_)), "{error:?}");
    }

    #[test]
    fn a_business_error_keeps_the_service_framing() {
        let samples = fold(Observable::from_events([Event::Error(
            ObservableError::Business("boom".into()),
        )]));
        assert_eq!(samples.len(), 1);
        assert_eq!(
            samples[0],
            (EventKind::Error, WireEvent::Error("boom".into()))
        );
    }

    /// The look-ahead must not hold a value back: a channel that emits a value
    /// and then stays open is published immediately, not after the next event.
    ///
    /// `test_block_on`, not `block_on`: `timeout` is built on the facade's
    /// `sleep`, which under the `tokio` feature needs an active runtime — exactly
    /// what the test helper supplies.
    #[test]
    fn a_value_followed_by_silence_is_published_at_once() {
        let (tx, rx) = crate::types::unbounded_channel::<i32, String>();
        tx.try_send_next(1).expect("the channel is unbounded");

        let mut stream = std::pin::pin!(WireFolding::new(rx));
        let wire = crate::rt::test_block_on(crate::rt::timeout(
            Duration::from_millis(500),
            stream.as_mut().next_wire(),
        ));
        assert_eq!(
            wire.expect("a value must not wait for the event that follows it"),
            Some(WireEvent::Next(1))
        );
    }

    /// Samples written by a handler into an emitter the test keeps a handle on.
    type Samples = std::sync::Arc<std::sync::Mutex<Vec<(EventKind, Vec<u8>)>>>;

    /// An emitter whose samples stay readable after the handler consumed it.
    #[derive(Clone, Default)]
    struct SharedEmitter(Samples);

    impl SharedEmitter {
        fn owned(&self) -> OwnedEmitter {
            Box::new(self.clone())
        }

        fn take(&self) -> Vec<(EventKind, Vec<u8>)> {
            let mut samples = self.0.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *samples)
        }
    }

    impl ResponseEmitter for SharedEmitter {
        fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((kind, payload.to_vec()));
            true
        }
    }

    /// A payload that cannot be decoded must still be answered: the caller is
    /// waiting, so the rejection is a bare `RpcError`, and the helper's future
    /// is already complete.
    #[test]
    fn an_undecodable_request_is_answered_with_a_serialization_error() {
        let emitter = SharedEmitter::default();
        let future = reject_undecodable(
            "Service",
            "method",
            DecodeFailure::WrongVariant,
            emitter.owned(),
        );
        crate::rt::block_on(future);

        let samples = emitter.take();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].0, EventKind::RpcError);
        let error = rkyv::from_bytes::<RpcError, rkyv::rancor::Error>(&samples[0].1)
            .expect("a rejection carries a bare RpcError");
        assert_eq!(error, RpcError::SerializationError);
    }

    /// A one-way request is never answered, not even when it is rejected: there
    /// is no caller waiting, and the emitter must stay untouched.
    #[test]
    fn an_undecodable_one_way_request_is_silently_dropped() {
        let emitter = SharedEmitter::default();
        let future = reject_undecodable_oneway(
            "Service",
            "method",
            DecodeFailure::Invalid("not this request".to_string()),
        );
        crate::rt::block_on(future);

        assert!(emitter.take().is_empty(), "a one-way call has no answer");
    }

    /// `send_complete_with` enqueues two events, so the channel must have room
    /// for both: this is the documented contract of the bounded constructor.
    #[test]
    fn send_complete_with_folds_on_a_two_slot_channel() {
        let (tx, rx) = crate::types::channel::<i32, String>(2);
        crate::rt::block_on(tx.send_complete_with(42)).expect("two slots are enough");
        drop(tx);

        let mut stream = std::pin::pin!(WireFolding::new(rx));
        assert_eq!(
            crate::rt::block_on(stream.as_mut().next_wire()),
            Some(WireEvent::CompleteWith(42))
        );
        assert_eq!(crate::rt::block_on(stream.as_mut().next_wire()), None);
    }
}
