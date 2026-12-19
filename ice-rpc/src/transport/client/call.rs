//! Registration and publication of one call, blocking and async.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use iceoryx2::prelude::*;
use rkyv::api::high::to_bytes_in;
use rkyv::util::AlignedVec;

use crate::interceptor::{self, CallInfo, CallOutcome};
use crate::sync::lock;
use crate::types::{
    Event, EventKind, MethodId, Observable, ObservableError, RpcError, RpcHeader, Sender,
    ServiceRef, WireEvent, normalize_wire_event, unbounded_channel,
};

#[cfg(any(feature = "tokio", feature = "smol", feature = "rt-async"))]
use super::super::publish::publish_until_deadline_async;
use super::super::publish::{FirstAttempt, first_attempt, publish_one_way, publish_until_deadline};
use super::super::{PAYLOAD_ALIGNMENT, REQUEST_SCRATCH_CAPACITY, WireDecode};
use ice_rpc_rx::CleanupAction;

use super::dispatch::{ResponseHandler, publish_cancel, release_handler};
use super::outgoing_trace;
use super::ports::{
    ConsumerPorts, probe_consumer_ports, provider_wait_timeout, try_consumer_ports,
    wait_for_consumer_ports_async, wait_for_consumer_ports_blocking,
};

/// Shared state of one in-flight call.
///
/// One `Arc` backs **both** the response handler and the stream's drop cleanup: the
/// handler table routes each response through it ([`ResponseHandler`]), and the
/// stream releases the call through it when dropped ([`CleanupAction`]). Sharing a
/// single allocation removes the second one a separate cleanup closure used to
/// cost — a call now allocates the `Arc` and the channel, nothing more.
struct CallState<T, E> {
    /// Producer of the call's event stream.
    tx: Sender<T, E>,
    /// Ports of the channel: to release the handler and publish the Cancel.
    ports: Arc<ConsumerPorts>,
    /// Header of the request, for the correlation id and the Cancel.
    header: RpcHeader,
    /// What the client interceptor learns about this call, kept for `after`.
    info: CallInfo,
    /// Whether a **successful** terminal (`Complete`) was delivered. A terminal
    /// error leaves it `false`, so `after` can tell a clean end from a failed one.
    succeeded: AtomicBool,
}

impl<T, E> CallState<T, E> {
    /// Releases the handler, returning whether the call was still in flight.
    fn release(&self) -> bool {
        release_handler(&self.ports, &self.header.correlation_id)
    }
}

impl<T, E> CallState<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: WireDecode,
{
    /// Routes one response sample to the call's stream.
    fn deliver(&self, kind: EventKind, bytes: &[u8]) {
        // A bare `RpcError`, decodable without naming `(T, E)`.
        if kind == EventKind::RpcError {
            let error = match super::super::decode_aligned::<RpcError>(bytes) {
                Ok(err) => err,
                Err(e) => super::super::transport_error("decode rpc error", e),
            };
            let _ = self
                .tx
                .try_send_event(Event::Error(ObservableError::Technical(error)));
            self.release();
            return;
        }

        match super::super::decode_aligned::<WireEvent<T, E>>(bytes) {
            Ok(wire) => {
                // Read on the wire event: a `CompleteWith` expands into `Next` +
                // `Complete` and the call is over there.
                let terminal = wire.is_terminal();
                let (event, follow_up) = normalize_wire_event(wire);
                // Record the outcome before the stream can observe the terminal and
                // drop, so the cleanup reads a settled flag. Success is the wire
                // kind, not the first normalized event: a one-value success travels
                // as `CompleteWith`, which normalizes to `Next` + `Complete`.
                if terminal {
                    self.succeeded
                        .store(kind == EventKind::Complete, Ordering::Relaxed);
                }
                if self.tx.try_send_event(event).is_err() {
                    self.release();
                    return;
                }
                if let Some(next) = follow_up {
                    let _ = self.tx.try_send_event(next);
                }
                if terminal {
                    self.release();
                }
            }
            Err(e) => {
                let _ = self
                    .tx
                    .try_send_event(Event::Error(ObservableError::Technical(
                        super::super::transport_error("decode response", e),
                    )));
                self.release();
            }
        }
    }
}

impl<T, E> ResponseHandler for CallState<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: WireDecode,
{
    fn on_response(&self, kind: EventKind, bytes: &[u8]) {
        self.deliver(kind, bytes);
    }
}

impl<T, E> CleanupAction for CallState<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
{
    fn cleanup(&self, terminated: bool) {
        // This drop is the last owner of the call.
        let in_flight = self.release();
        if !terminated && in_flight {
            publish_cancel(&self.ports, &self.header);
        }
        if let Some(interceptor) = interceptor::client() {
            // `terminated` only says a terminal was seen; the flag says it was a
            // successful `Complete` rather than an error or an abandoned call.
            let ok = terminated && self.succeeded.load(Ordering::Relaxed);
            interceptor.after(&self.info, &CallOutcome { ok });
        }
    }
}

/// A call whose response handler is registered and whose header is built, but
/// that has **not** been published yet.
///
/// Splitting the call here is what lets the blocking path and the async one share
/// the registration: the blocking one publishes inline, the async one makes one
/// inline attempt and offloads only what that attempt could not deliver.
struct PendingCall<T, E> {
    /// Ports of the channel the call travels on.
    ports: Arc<ConsumerPorts>,
    /// Header of the request, kept for the response correlation and the Cancel.
    header: RpcHeader,
    /// When the provider wait gives up, counted from the start of the call.
    deadline: Instant,
    /// Stream the caller receives once the request is out.
    stream: Option<Observable<T, E>>,
    /// Shared state backing both the response handler and the stream cleanup.
    state: Arc<CallState<T, E>>,
    /// Whether `Drop` still has to release the response handler.
    ///
    /// Every path that ends the call clears it, so the release happens exactly
    /// once. It exists for the future dropped while it waits — a timeout around the
    /// call, a cancelled task: without it the entry would stay in the handler table
    /// for the life of the process, since nothing else knows that correlation id.
    armed: bool,
}

impl<T, E> Drop for PendingCall<T, E> {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            release_handler(&self.ports, &self.header.correlation_id);
            if let Some(interceptor) = interceptor::client() {
                interceptor.after(&self.state.info, &CallOutcome { ok: false });
            }
        }
    }
}

/// A registered call and, when the inline attempt has to be retried, its request
/// as an owned buffer.
///
/// The alias names the reason the copy exists: a thread-local scratch cannot cross
/// an `await`, so the slow path hands the encoded request over by value.
type AttemptedCall<T, E> = (PendingCall<T, E>, Option<Vec<u8>>);

impl<T, E> PendingCall<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
{
    /// Removes the response handler: this call will never be answered.
    fn release(&mut self) {
        if self.armed {
            self.armed = false;
            release_handler(&self.ports, &self.header.correlation_id);
            if let Some(interceptor) = interceptor::client() {
                interceptor.after(&self.state.info, &CallOutcome { ok: false });
            }
        }
    }

    /// Ends a call whose publication failed.
    fn abandon(mut self, error: RpcError) -> Result<Observable<T, E>, RpcError> {
        self.release();
        Err(error)
    }

    /// Wakes the provider and wraps the stream with the remote-cancel cleanup.
    fn complete(mut self) -> Result<Observable<T, E>, RpcError> {
        // The stream owns the release from here on: it happens on its terminal
        // event, or when the caller drops it — which is also the cancellation point.
        self.armed = false;
        let Some(stream) = self.stream.take() else {
            return Err(RpcError::Internal("call completed twice".into()));
        };
        let ports = Arc::clone(&self.ports);
        if ports.last_request_notify.should_notify() {
            let _ = ports
                .request_notifier
                .notify_with_custom_event_id(EventId::new(0));
        }
        // The same `Arc` routes the responses and releases the call: no second box.
        let cleanup: Arc<dyn CleanupAction> = self.state.clone();
        Ok(stream.with_cleanup_action(cleanup))
    }
}

/// Registers the response handler of one call and builds its header.
///
/// The caller computes the provider-wait deadline once, before waiting for the
/// provider channel, so the channel wait and the subscriber wait share the same
/// total budget. The initial probe and the one-time iceoryx2 node bootstrap are
/// outside that budget: it covers waiting for the provider, not reaching the bus
/// the first time.
fn register_call<T, E>(
    service: ServiceRef,
    method_id: impl MethodId,
    ports: Arc<ConsumerPorts>,
    deadline: Instant,
) -> Result<PendingCall<T, E>, RpcError>
where
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: WireDecode,
{
    // A call from a provider handler continues its trace, elsewhere the collector
    // supplies it, and failing that it starts one; the value is copied immediately
    // and never held across an await.
    let trace = outgoing_trace();
    let header = RpcHeader::request(method_id, service.id, service.version)
        .with_trace(trace)
        .with_span_id(trace.parent_span_id)
        .with_seq(ports.seq.fetch_add(1, Ordering::Relaxed));

    // The client hook runs before the handler is registered and before anything is
    // published: a refusal never reaches the bus, and the caller gets the error.
    let info = CallInfo::client(&header);
    if let Some(interceptor) = interceptor::client()
        && let Err(error) = interceptor.before(&info)
    {
        interceptor.after(&info, &CallOutcome { ok: false });
        return Err(error);
    }

    let cid = header.correlation_id;
    let (tx, rx) = unbounded_channel::<T, E>();

    // One `Arc` backs both the response handler and the stream cleanup: the handler
    // table routes each response through it, and the stream releases the call
    // through the same allocation when dropped.
    let state = Arc::new(CallState {
        tx,
        ports: Arc::clone(&ports),
        header,
        info,
        succeeded: AtomicBool::new(false),
    });
    let handler: Arc<dyn ResponseHandler> = state.clone();
    lock(&ports.handlers).insert(cid, handler);

    Ok(PendingCall {
        ports,
        header,
        deadline,
        stream: Some(rx),
        state,
        armed: true,
    })
}

/// Sends `payload` as the call of `method_id` on `service`, and returns the
/// streamed responses as an [`Observable`].
///
/// `service` carries both the id and the interface version, so the version
/// cannot be dropped between the caller and the frame: it reaches
/// [`RpcHeader::request`] from the same value the provider registered.
/// `method_id` is [`crate::types::method_id_of`] of the method name, computed by
/// the generated caller as a constant.
///
/// Dropping the returned stream while the call is in flight **cancels the call
/// remotely**: the provider abandons it, so the work it was doing for a caller
/// that stopped listening does not keep running.
///
/// This is the **blocking** entry point: it waits for the provider on the calling
/// thread. A future must use [`serialize_and_call_async`] instead, which offloads
/// that wait.
pub fn native_call<T, E>(
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
    payload: &[u8],
) -> Result<Observable<T, E>, RpcError>
where
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: rkyv::Archive,
    <WireEvent<T, E> as rkyv::Archive>::Archived: rkyv::Deserialize<
            WireEvent<T, E>,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <WireEvent<T, E> as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
{
    // The first probe may bootstrap the process-wide iceoryx2 node: blocking
    // work paid once per process, not part of the provider-wait budget.
    let first_probe = probe_consumer_ports(channel)?;
    let deadline = Instant::now() + provider_wait_timeout();
    let ports = match first_probe {
        Some(ports) => ports,
        None => wait_for_consumer_ports_blocking(channel, deadline)?,
    };
    let pending = register_call::<T, E>(service, method_id, ports, deadline)?;
    match publish_until_deadline(
        &pending.ports.publisher,
        &pending.ports.request_service,
        pending.header,
        payload,
        pending.deadline,
    ) {
        Ok(()) => pending.complete(),
        Err(error) => pending.abandon(error),
    }
}

/// Sends `payload` as a **one-way** call of `method_id` on `service`.
///
/// Publishes exactly once and returns: no handler is registered, no terminal
/// event is awaited, and nothing is published when the caller moves on — the
/// three things that make a normal call a call. `Ok(true)` means at least one
/// subscriber took the sample; `Ok(false)` that nobody did (no provider, or a
/// full subscriber buffer), which is an expected outcome of a fire-and-forget
/// call rather than an error.
///
/// The trace travels like a normal call's, so the provider's
/// [`CallContext`](crate::types::CallContext) continues the emitter's trace even
/// though nothing comes back.
///
/// # Cost
/// Encoded into the thread-local buffer, published once, done: **115 ns** per
/// send with no subscriber (nothing is copied), **609 ns** with a provider
/// subscribed (measured in release on the development machine, 64-byte message).
/// A normal call pays all of that *plus* the whole response path.
pub fn send_one_way(
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
    payload: &[u8],
) -> Result<bool, RpcError> {
    // A one-way call never waits: without the provider's response service there
    // is no channel to deliver to, which is the ordinary "nobody took it" case.
    let Some(ports) = try_consumer_ports(channel)? else {
        return Ok(false);
    };

    let trace = outgoing_trace();
    let header = RpcHeader::request(method_id, service.id, service.version)
        .with_trace(trace)
        .with_span_id(trace.parent_span_id)
        .with_seq(ports.seq.fetch_add(1, Ordering::Relaxed));

    let info = CallInfo::client(&header);
    if let Some(interceptor) = interceptor::client()
        && let Err(error) = interceptor.before(&info)
    {
        interceptor.after(&info, &CallOutcome { ok: false });
        return Err(error);
    }

    let delivered = match publish_one_way(&ports.publisher, &ports.request_service, header, payload)
    {
        Ok(delivered) => delivered,
        Err(error) => {
            if let Some(interceptor) = interceptor::client() {
                interceptor.after(&info, &CallOutcome { ok: false });
            }
            return Err(error);
        }
    };

    // Only a delivered sample has a provider to wake.
    if delivered && ports.last_request_notify.should_notify() {
        let _ = ports
            .request_notifier
            .notify_with_custom_event_id(EventId::new(0));
    }

    if let Some(interceptor) = interceptor::client() {
        interceptor.after(&info, &CallOutcome { ok: delivered });
    }

    Ok(delivered)
}

thread_local! {
    /// Encoding buffer of the request path, one per thread.
    ///
    /// The generated client called `rkyv::to_bytes` per call, which allocates a
    /// buffer every time: `benches/hot_path.rs` measures 61.5 ns against 23.0 ns
    /// when the buffer is reused. Thread-local rather than shared, because a
    /// locked scratch measured 20 to 45 times slower than a local one in
    /// `benches/concurrency.rs` — the same reason the response path keeps its
    /// buffer local to one stream.
    ///
    /// A `Cell<Option<..>>` rather than a `RefCell`: the buffer is **taken** for
    /// the whole duration of a call, so a re-entrant call — a `Serialize`
    /// implementation that calls back into the framework — simply finds `None`
    /// and allocates its own. There is no borrow to violate, hence no runtime
    /// panic path.
    ///
    /// The buffer is pre-seeded so the first call allocates nothing, and the
    /// initializer stays non-`const` on purpose: a `const` thread-local would not
    /// run the `AlignedVec` destructor, leaking the buffer at thread exit.
    static REQUEST_SCRATCH: Cell<Option<AlignedVec<{ PAYLOAD_ALIGNMENT }>>> = Cell::new(Some(
        AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY),
    ));
}

/// Serializes `request` into the thread's buffer and publishes it as a call.
///
/// This is the whole body of a generated client method: encoding the request and
/// starting the call are one step, so the error mapping — a serialization failure
/// becomes [`RpcError::SerializationError`] — is written here once instead of
/// being repeated in every method of every service.
///
/// The buffer travels through `to_bytes_in` and comes back, so the request path
/// allocates once per **thread** and not once per call.
pub fn serialize_and_call<T, E, V>(
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
    request: &V,
) -> Result<Observable<T, E>, RpcError>
where
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: rkyv::Archive,
    <WireEvent<T, E> as rkyv::Archive>::Archived: rkyv::Deserialize<
            WireEvent<T, E>,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <WireEvent<T, E> as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
    for<'a> V: rkyv::Serialize<
            rkyv::rancor::Strategy<
                rkyv::ser::Serializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::ser::sharing::Share,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    REQUEST_SCRATCH.with(|cell| {
        // Taken for the whole call: a re-entrant serialization allocates its own.
        let mut buffer = cell.take().unwrap_or_else(|| {
            AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY)
        });
        buffer.clear();

        let encoded: Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> =
            to_bytes_in(request, buffer);
        let bytes = match encoded {
            Ok(bytes) => bytes,
            Err(e) => {
                log::error!("[ice-rpc] request serialization failed: {e:?}");
                return Err(RpcError::SerializationError);
            }
        };

        let call = native_call::<T, E>(channel, service, method_id, &bytes);

        // The buffer goes back whether the call started or not.
        cell.set(Some(bytes));
        call
    })
}

/// The async twin of [`serialize_and_call`]: same thread-local buffer, same error
/// mapping, but a provider wait never blocks the thread that polls.
///
/// The first delivery attempt happens inline, with the scratch still held: a call
/// that is delivered there costs exactly what it always did — no allocation, no
/// thread hop. Only a call that cannot be delivered copies its request out of the
/// scratch and spends the rest of its budget on a blocking thread, because a
/// thread-local buffer cannot cross an `await`: the generated method returns a
/// `Send` future, and holding the `Cell` across a suspension point would break it.
pub async fn serialize_and_call_async<T, E, V>(
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
    request: V,
) -> Result<Observable<T, E>, RpcError>
where
    T: Send + 'static,
    E: Send + 'static,
    V: Send + 'static,
    WireEvent<T, E>: rkyv::Archive,
    <WireEvent<T, E> as rkyv::Archive>::Archived: rkyv::Deserialize<
            WireEvent<T, E>,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <WireEvent<T, E> as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
    for<'a> V: rkyv::Serialize<
            rkyv::rancor::Strategy<
                rkyv::ser::Serializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::ser::sharing::Share,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // The first probe may bootstrap the process-wide iceoryx2 node and open the
    // channel's services: blocking work paid once per process, not part of the
    // provider-wait budget. The budget starts after it so a cold node cannot
    // expire the deadline before the first suspension point, which would
    // complete the future on its first poll.
    let first_probe = probe_consumer_ports(channel)?;
    let deadline = Instant::now() + provider_wait_timeout();

    // Fast path: the provider channel exists, so the scratch completes before
    // the first suspension point and the first attempt happens inline.
    if let Some(ports) = first_probe {
        let prepared: Result<AttemptedCall<T, E>, RpcError> =
            REQUEST_SCRATCH.with(|cell| -> Result<AttemptedCall<T, E>, RpcError> {
                let mut buffer = cell.take().unwrap_or_else(|| {
                    AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY)
                });
                buffer.clear();

                let encoded: Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> =
                    to_bytes_in(&request, buffer);
                let bytes = match encoded {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        log::error!("[ice-rpc] request serialization failed: {e:?}");
                        return Err(RpcError::SerializationError);
                    }
                };

                let attempt =
                    register_and_attempt::<T, E>(service, method_id, &bytes, ports, deadline);
                // The buffer goes back whether the call started or not.
                cell.set(Some(bytes));
                attempt
            });
        let (pending, retry_payload) = prepared?;
        // The request value has no use past this point; do not carry it into the wait.
        drop(request);
        return finish_async(pending, retry_payload).await;
    }

    // The provider has not created the response channel yet: encode into an
    // owned buffer (nothing thread-local can cross the wait), wait for the
    // channel within the deadline, then register and make the first attempt.
    let mut buffer = AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY);
    buffer.clear();
    let encoded: Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> =
        to_bytes_in(&request, buffer);
    let bytes = match encoded {
        Ok(bytes) => bytes,
        Err(e) => {
            log::error!("[ice-rpc] request serialization failed: {e:?}");
            return Err(RpcError::SerializationError);
        }
    };
    drop(request);

    let ports = wait_for_consumer_ports_async(channel, deadline).await?;
    let (pending, retry_payload) =
        register_and_attempt::<T, E>(service, method_id, &bytes, ports, deadline)?;
    drop(bytes);
    finish_async(pending, retry_payload).await
}

/// Completes a prepared call: inline success, or the delivery wait.
async fn finish_async<T, E>(
    pending: PendingCall<T, E>,
    retry_payload: Option<Vec<u8>>,
) -> Result<Observable<T, E>, RpcError>
where
    T: Send + 'static,
    E: Send + 'static,
{
    match retry_payload {
        // Delivered on the first attempt: the hot path, unchanged.
        None => pending.complete(),
        Some(payload) => {
            let ports = Arc::clone(&pending.ports);
            let header = pending.header;
            let deadline = pending.deadline;
            match wait_for_delivery(ports, header, payload, deadline).await {
                Ok(()) => pending.complete(),
                Err(error) => pending.abandon(error),
            }
        }
    }
}

/// Registers the call and makes the one inline attempt.
///
/// Returns the encoded request as an owned buffer only when that attempt has to be
/// retried: the copy is the price of leaving the thread-local scratch behind, and
/// it is paid on the slow path alone.
fn register_and_attempt<T, E>(
    service: ServiceRef,
    method_id: impl MethodId,
    payload: &[u8],
    ports: Arc<ConsumerPorts>,
    deadline: Instant,
) -> Result<AttemptedCall<T, E>, RpcError>
where
    T: Send + 'static,
    E: Send + 'static,
    WireEvent<T, E>: WireDecode,
{
    let mut pending = register_call::<T, E>(service, method_id, ports, deadline)?;
    match first_attempt(
        &pending.ports.publisher,
        &pending.ports.request_service,
        pending.header,
        payload,
    ) {
        Ok(FirstAttempt::Delivered) => Ok((pending, None)),
        Ok(FirstAttempt::Retry) => Ok((pending, Some(payload.to_vec()))),
        Err(error) => {
            pending.release();
            Err(error)
        }
    }
}

/// Spends what is left of the provider-wait budget waiting for a provider.
///
/// The offload is chosen from how many calls are already waiting on this channel:
///
/// - **few waiters** (a loan-limit surge, a handful of concurrent calls): one
///   dedicated thread runs the blocking retry loop and the caller's task parks on
///   the result, which keeps the per-call latency of a saturated pipeline low;
/// - **many waiters** (a burst of undelivered calls): the retry stays on the
///   executor, so a call costs a sleeping task instead of a thread per call and the
///   burst cannot exhaust the machine.
///
/// `rt-none` owns no executor, so every waiter takes the thread path.
async fn wait_for_delivery(
    ports: Arc<ConsumerPorts>,
    header: RpcHeader,
    payload: Vec<u8>,
    deadline: Instant,
) -> Result<(), RpcError> {
    /// Decrements the waiter count however the wait ends.
    struct Waiter(Arc<ConsumerPorts>);

    impl Drop for Waiter {
        fn drop(&mut self) {
            self.0.pending_waits.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Above this many concurrent waiters, the executor replaces a thread per call.
    #[cfg(any(feature = "tokio", feature = "smol", feature = "rt-async"))]
    const OFFLOAD_THRESHOLD: usize = 64;

    let waiting = ports.pending_waits.fetch_add(1, Ordering::Relaxed) + 1;
    let _waiter = Waiter(Arc::clone(&ports));

    #[cfg(any(feature = "tokio", feature = "smol", feature = "rt-async"))]
    {
        if waiting > OFFLOAD_THRESHOLD {
            return publish_until_deadline_async(
                &ports.publisher,
                &ports.request_service,
                header,
                &payload,
                deadline,
            )
            .await;
        }
    }
    #[cfg(not(any(feature = "tokio", feature = "smol", feature = "rt-async")))]
    let _ = waiting;

    // Few waiters (or no executor): one thread runs the blocking loop and the
    // caller parks on the result.
    let (result_tx, result_rx) = crate::rt::oneshot::channel::<Result<(), RpcError>>();
    let _thread = crate::rt::spawn_blocking(move || {
        let published = publish_until_deadline(
            &ports.publisher,
            &ports.request_service,
            header,
            &payload,
            deadline,
        );
        // The receiver is gone when the caller dropped the future: the sample is
        // already on the bus, so there is nothing left to report.
        let _ = result_tx.send(published);
    });
    // A panicking thread drops the sender without a result: report a transport
    // failure instead of hanging the call forever.
    result_rx.await.unwrap_or_else(|_| {
        Err(RpcError::TransportError(
            "the publication thread ended without a result".to_string(),
        ))
    })
}

/// Serializes `request` into the thread's buffer and sends it as a one-way call.
///
/// The fire-and-forget twin of [`serialize_and_call`]: same thread-local buffer,
/// same error mapping, but nothing comes back — neither a response nor a
/// [`RpcError`] from the provider, which never learns who sent the sample.
pub fn serialize_and_send_one_way<V>(
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
    request: &V,
) -> Result<bool, RpcError>
where
    for<'a> V: rkyv::Serialize<
            rkyv::rancor::Strategy<
                rkyv::ser::Serializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::ser::sharing::Share,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    REQUEST_SCRATCH.with(|cell| {
        let mut buffer = cell.take().unwrap_or_else(|| {
            AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(REQUEST_SCRATCH_CAPACITY)
        });
        buffer.clear();

        let encoded: Result<AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> =
            to_bytes_in(request, buffer);
        let bytes = match encoded {
            Ok(bytes) => bytes,
            Err(e) => {
                log::error!("[ice-rpc] one-way request serialization failed: {e:?}");
                return Err(RpcError::SerializationError);
            }
        };

        let sent = send_one_way(channel, service, method_id, &bytes);

        // The buffer goes back whether the sample went out or not.
        cell.set(Some(bytes));
        sent
    })
}
