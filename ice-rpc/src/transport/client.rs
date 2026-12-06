//! Consumer side: request publication and response routing.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use iceoryx2::prelude::*;
use rkyv::api::high::to_bytes_in;
use rkyv::util::AlignedVec;

use super::notify::Coalescer;
use super::open::{OpenMode, open_event_service, open_service, retry_open};
use super::publish::{
    FirstAttempt, first_attempt, publish_one_way, publish_until_deadline, try_publish,
};
use super::{
    Direction, IoxEvent, IoxListener, IoxNotifier, IoxPubSub, IoxPublisher, IoxSubscriber,
    OPEN_RETRY_ATTEMPTS, PAYLOAD_ALIGNMENT, PROVIDER_WAIT_DEFAULT, REQUEST_NOTIFY_SUFFIX,
    REQUEST_SCRATCH_CAPACITY, REQUEST_SUFFIX, RESPONSE_NOTIFY_SUFFIX, RESPONSE_SUFFIX, shared_node,
    transport_error,
};
use crate::global::Locked;
use crate::sync::lock;
use crate::types::{
    CORRELATION_ID_LEN, CallContext, Event, EventKind, MethodId, Observable, ObservableError,
    RpcError, RpcHeader, ServiceRef, TraceContext, WireEvent, fmt_correlation_id, next_span_id,
    normalize_wire_event, unbounded_channel,
};

/// Handler of one in-flight call: the sample's [`EventKind`] and its rkyv payload.
///
/// The kind is needed to pick the framing: a bare `RpcError` for a transport-level
/// rejection, the method's `WireEvent<T, E>` otherwise.
type ResponseHandler = Arc<dyn Fn(EventKind, &[u8]) + Send + Sync>;

/// Handlers of the calls in flight on one channel, keyed by correlation id.
///
/// A [`crate::hash::FastMap`]: one insert and one remove per call, plus a lookup
/// per response, so it uses the Fx hasher rather than the default SipHash.
type HandlerMap = crate::hash::FastMap<[u8; CORRELATION_ID_LEN], ResponseHandler>;

/// Removes the handler of one call, releasing its entry.
///
/// Returns `true` when the entry was still there — which is exactly what "the
/// call is still in flight" means, since the terminal event of a call removes it
/// too. That answer is what separates an abandoned call, which must be cancelled
/// remotely, from an answered one, which has nothing left to cancel.
///
/// Idempotent, because both the terminal event of the call and the drop of its
/// response stream call it.
fn release_handler(ports: &ConsumerPorts, cid: &[u8; CORRELATION_ID_LEN]) -> bool {
    lock(&ports.handlers).remove(cid).is_some()
}

/// Tells the provider to abandon the call of `request`, best-effort.
///
/// Published by the drop of a response stream whose call is **still in flight**,
/// and only then: a call already closed by a terminal event has nothing left to
/// cancel. This is what turns a local abandonment (`timeout`, `take_until_token`,
/// a dropped stream) into a remote one, instead of leaving a query, a report or a
/// scan running for a consumer that stopped listening.
///
/// Three properties, all deliberate:
///
/// - **one sample, no waiting**: the caller drops a stream on whatever thread it
///   happens to be on, so nothing here may block — not even the provider wait a
///   request is allowed;
/// - **the channel sequence is consumed**: a sample loss is detected in the gap
///   of [`RpcHeader::seq`], so a Cancel that skipped the counter would make the
///   observer report a loss that does not exist;
/// - **best-effort**: no subscriber connected, or a full buffer, and the Cancel
///   is simply lost. Cancelling a call nobody serves is not worth failing for.
fn publish_cancel(ports: &ConsumerPorts, request: &RpcHeader) {
    let header =
        RpcHeader::cancel_from(request).with_seq(ports.seq.fetch_add(1, Ordering::Relaxed));
    log::debug!(
        "[transport] cancelling call {}",
        fmt_correlation_id(&header.correlation_id)
    );

    publish_best_effort(ports, header);

    // Coalesced: the provider may see the Cancel one deadline (1 ms) later.
    if ports.last_request_notify.should_notify() {
        let _ = ports
            .request_notifier
            .notify_with_custom_event_id(EventId::new(0));
    }
}

/// Publishes one sample without ever waiting for anything.
///
/// Unlike [`publish_until_delivered`], this does **not** consult the global
/// shutdown tokens: a client asked to stop is precisely a client whose providers
/// should stop too, and one non-blocking write on shared memory is the right cost
/// for saying so. A failed attempt is logged and dropped.
fn publish_best_effort(ports: &ConsumerPorts, header: RpcHeader) {
    match try_publish(&ports.publisher, header, &[]) {
        // `Ok(false)`: no subscriber yet, or a full buffer.
        Ok(_) => {}
        Err(e) => log::debug!("[transport] best-effort sample not published: {e}"),
    }
}

/// Every port, handler table and counter of one consumed channel, kept alive for
/// the process lifetime.
///
/// Per channel rather than per service: the services of a channel share the same
/// request channel, routed by correlation id. The handler table is private to
/// the channel, so routing a response never contends with the other channels.
struct ConsumerPorts {
    /// Request service, read for its subscriber count before every publication.
    request_service: IoxPubSub,
    /// Response service, read for its **publisher** count by the liveness probe.
    ///
    /// The provider owns that publisher, so the count answers whether a provider
    /// is connected — and reading it costs one atomic load, where opening the
    /// service costs a file open plus a deserialization.
    response_service: IoxPubSub,
    _request_notify: IoxEvent,
    _response_notify: IoxEvent,
    /// Receives the responses of every call of the channel.
    subscriber: IoxSubscriber,
    /// Wakes the subscriber up when a response is published.
    listener: IoxListener,
    publisher: IoxPublisher,
    request_notifier: IoxNotifier,
    /// Handlers of the calls in flight, keyed by correlation id.
    handlers: Mutex<HandlerMap>,
    /// Coalescing window of the provider wake-ups.
    last_request_notify: Coalescer,
    /// Per-channel monotonic publication counter, stamped into
    /// [`RpcHeader::seq`](crate::types::RpcHeader::seq).
    ///
    /// Scoped to this channel on purpose: the correlation-id counter is
    /// process-wide, so reusing it would inject gaps whenever another channel
    /// publishes in between, defeating loss detection.
    seq: AtomicU64,
}

/// Ports of the channels this process consumes, keyed by channel name.
fn consumer_cache() -> &'static Locked<HashMap<String, Arc<ConsumerPorts>>> {
    static CACHE: Locked<HashMap<String, Arc<ConsumerPorts>>> = Locked::new();
    &CACHE
}

/// Answers the provider liveness of `channel` from ports already opened here.
///
/// `None` when this process never consumed the channel: the caller then has to
/// open the service, which is the expensive half of the probe (a name lookup, a
/// static-config open and a deserialization, measured at 131 µs in release on
/// the development machine, against a few nanoseconds for the count).
///
/// The signal is deliberately the **publisher** count of the response service,
/// not the subscriber count of the request one: an out-of-band observer
/// subscribes to either direction, so a subscriber count would report a peer
/// that can never answer.
pub(super) fn cached_provider_connected(channel: &str) -> Option<bool> {
    consumer_cache().with(|cache| {
        cache.get(channel).map(|ports| {
            ports
                .response_service
                .dynamic_config()
                .number_of_publishers()
                > 0
        })
    })
}

/// Drops the cached ports of every consumed channel, returning how many.
///
/// The cache lives in a `static`, and Rust never drops a `static`: without this,
/// a consumer that **created** a service — it opened it before any provider
/// existed — would keep that service alive on the bus after its own exit. Called
/// at shutdown, once the dispatch threads are joined.
pub(super) fn release_consumer_ports() -> usize {
    consumer_cache().with(|cache| {
        let count = cache.len();
        cache.clear();
        count
    })
}

/// Resolves [`PROVIDER_WAIT_DEFAULT`], allowing an environment override.
fn provider_wait_timeout() -> Duration {
    std::env::var("ICE_RPC_PROVIDER_WAIT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(PROVIDER_WAIT_DEFAULT)
}

/// Opens (once per process) the ports of `channel` on the consumer side and
/// starts the response dispatch thread.
///
/// The ports are per channel, not per service: every service of a channel sends
/// on the same request channel, routed by correlation id. The cache lock is held
/// across the creation so a single set of ports is created under a race.
fn consumer_ports(channel: &str) -> Result<Arc<ConsumerPorts>, RpcError> {
    // Held across creation so two threads never open the same channel twice.
    consumer_cache().with(|cache| {
        if let Some(ports) = cache.get(channel) {
            return Ok(ports.clone());
        }
        // Transient open failures are retried; others return at once.
        let ports = retry_open(
            channel,
            OPEN_RETRY_ATTEMPTS,
            crate::global_cancel_token(),
            || open_consumer_ports(channel),
        )?;
        cache.insert(channel.to_owned(), ports.clone());
        Ok(ports)
    })
}

/// Opens the ports of `channel` and starts its response dispatch thread.
///
/// Split from [`consumer_ports`] so the cache stays locked over the whole
/// creation while this function remains a straight-line setup.
fn open_consumer_ports(channel: &str) -> Result<Arc<ConsumerPorts>, RpcError> {
    let node = shared_node()?;
    let request_service = open_service(&node, channel, REQUEST_SUFFIX, OpenMode::CreateOrOpen)?;
    let response_service = open_service(&node, channel, RESPONSE_SUFFIX, OpenMode::CreateOrOpen)?;
    let request_notify = open_event_service(
        &node,
        channel,
        REQUEST_NOTIFY_SUFFIX,
        OpenMode::CreateOrOpen,
    )?;
    let response_notify = open_event_service(
        &node,
        channel,
        RESPONSE_NOTIFY_SUFFIX,
        OpenMode::CreateOrOpen,
    )?;

    // Declared by the service before its ports were opened (see
    // `declare_channel_max_slice_len`, `declare_channel_max_loaned_samples` and
    // `declare_channel_allocation_policy`); other publisher settings come from
    // the iceoryx2 configuration.
    let max_slice_len = super::channel_max_slice_len(channel);
    let max_loaned_samples = super::channel_max_loaned_samples(channel);
    let allocation_strategy = super::channel_allocation_strategy(channel);
    let publisher = request_service
        .publisher_builder()
        .initial_max_slice_len(max_slice_len)
        .max_loaned_samples(max_loaned_samples)
        .allocation_strategy(allocation_strategy)
        .create()
        .map_err(|e| transport_error("request publisher", e))?;
    let request_notifier = request_notify
        .notifier_builder()
        .create()
        .map_err(|e| transport_error("request notifier", e))?;
    let subscriber = response_service
        .subscriber_builder()
        .create()
        .map_err(|e| transport_error("response subscriber", e))?;
    let listener = response_notify
        .listener_builder()
        .create()
        .map_err(|e| transport_error("response listener", e))?;

    let ports = Arc::new(ConsumerPorts {
        request_service,
        response_service,
        _request_notify: request_notify,
        _response_notify: response_notify,
        subscriber,
        listener,
        publisher,
        request_notifier,
        handlers: Mutex::new(crate::hash::FastMap::default()),
        last_request_notify: Coalescer::new(),
        seq: AtomicU64::new(0),
    });

    // The thread owns a clone: its ports must outlive the receive loop.
    spawn_response_dispatcher(channel.to_owned(), Arc::clone(&ports));

    Ok(ports)
}

/// Blocks on the response event and routes every sample to its handler.
fn spawn_response_dispatcher(channel: String, ports: Arc<ConsumerPorts>) {
    let handle = crate::rt::spawn_blocking(move || {
        let cancel = crate::global_cancel_token().clone();
        super::pump::run_receive_loop(
            &channel,
            Direction::Response,
            &ports.subscriber,
            &ports.listener,
            || cancel.is_cancelled(),
            |header, payload| {
                // Cloned out so the lock is released before the handler runs.
                let handler = lock(&ports.handlers).get(&header.correlation_id).cloned();
                if let Some(handler) = handler {
                    handler(header.event_kind(), payload);
                }
            },
        );
        log::debug!("[transport] response dispatcher for '{channel}' stopped");
    });
    crate::locator::ServiceLocator::global().register_shutdown_handle(handle);
}

/// Trace to send on a call emitted from this thread.
///
/// Outside a handler the installed collector is asked for the caller's span, and
/// with no collector the call opens a trace of its own — the behaviour every build
/// had before the hook existed.
///
/// Inside a handler the ambient call context already carries the trace to
/// continue, and it also supplies the hop's span id. The collector's context wins
/// over it only when it carries that same trace: the span id it reports is then
/// the one its own export contains, which is what the next hop must parent on. A
/// collector span sitting in another trace belongs to the application around the
/// call, not to the call, and must not make the chain jump.
///
/// `inject` is a parameter rather than a direct call so the precedence rules are
/// testable without installing process-wide state.
pub fn outgoing_trace_with(inject: impl FnOnce() -> Option<TraceContext>) -> TraceContext {
    let injected = inject();

    if let Some(ctx) = CallContext::current() {
        return match injected.filter(|trace| trace.trace_id == ctx.trace().trace_id) {
            Some(trace) => trace,
            None => ctx.child_trace(),
        };
    }

    injected.unwrap_or_else(|| TraceContext::new_root().continued_or_root(next_span_id()))
}

/// [`outgoing_trace_with`] against the hooks installed for this process.
pub fn outgoing_trace() -> TraceContext {
    #[cfg(feature = "tracing")]
    {
        outgoing_trace_with(crate::trace::inject)
    }
    #[cfg(not(feature = "tracing"))]
    {
        outgoing_trace_with(|| None)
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
            release_handler(&self.ports, &self.header.correlation_id);
        }
    }
}

/// A registered call and, when the inline attempt has to be retried, its request
/// as an owned buffer.
///
/// The alias names the reason the copy exists: a thread-local scratch cannot cross
/// an `await`, so the slow path hands the encoded request over by value.
type AttemptedCall<T, E> = (PendingCall<T, E>, Option<Vec<u8>>);

impl<T, E> PendingCall<T, E> {
    /// Removes the response handler: this call will never be answered.
    fn release(&mut self) {
        if self.armed {
            self.armed = false;
            release_handler(&self.ports, &self.header.correlation_id);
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
        let header = self.header;
        if ports.last_request_notify.should_notify() {
            let _ = ports
                .request_notifier
                .notify_with_custom_event_id(EventId::new(0));
        }
        Ok(stream.with_cleanup(move |terminated| {
            // This drop is the last owner of the call.
            let in_flight = release_handler(&ports, &header.correlation_id);
            if !terminated && in_flight {
                publish_cancel(&ports, &header);
            }
        }))
    }
}

/// Registers the response handler of one call and builds its header.
///
/// The provider-wait deadline starts here, once, so an async caller that offloads
/// its wait spends the same total budget a blocking caller would.
fn register_call<T, E>(
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
) -> Result<PendingCall<T, E>, RpcError>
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
    let ports = consumer_ports(channel)?;
    let deadline = Instant::now() + provider_wait_timeout();

    // A call from a provider handler continues its trace, elsewhere the collector
    // supplies it, and failing that it starts one; the value is copied immediately
    // and never held across an await.
    let trace = outgoing_trace();
    let header = RpcHeader::request(method_id, service.id, service.version)
        .with_trace(trace)
        .with_span_id(trace.parent_span_id)
        .with_seq(ports.seq.fetch_add(1, Ordering::Relaxed));
    let cid = header.correlation_id;
    let (tx, rx) = unbounded_channel::<T, E>();

    let handler_ports = Arc::clone(&ports);
    let handler: ResponseHandler = Arc::new(move |kind: EventKind, bytes: &[u8]| {
        // A bare `RpcError`, decodable without naming `(T, E)`.
        if kind == EventKind::RpcError {
            let error = match super::decode_aligned::<RpcError>(bytes) {
                Ok(err) => err,
                Err(e) => transport_error("decode rpc error", e),
            };
            let _ = tx.try_send_event(Event::Error(ObservableError::Technical(error)));
            release_handler(&handler_ports, &cid);
            return;
        }

        match super::decode_aligned::<WireEvent<T, E>>(bytes) {
            Ok(wire) => {
                // Read on the wire event: a `CompleteWith` expands into `Next` +
                // `Complete` and the call is over there.
                let terminal = wire.is_terminal();
                let (event, follow_up) = normalize_wire_event(wire);
                if tx.try_send_event(event).is_err() {
                    release_handler(&handler_ports, &cid);
                    return;
                }
                if let Some(next) = follow_up {
                    let _ = tx.try_send_event(next);
                }
                if terminal {
                    release_handler(&handler_ports, &cid);
                }
            }
            Err(e) => {
                let _ = tx.try_send_event(Event::Error(ObservableError::Technical(
                    transport_error("decode response", e),
                )));
                release_handler(&handler_ports, &cid);
            }
        }
    });
    lock(&ports.handlers).insert(cid, handler);

    Ok(PendingCall {
        ports,
        header,
        deadline,
        stream: Some(rx),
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
    let pending = register_call::<T, E>(channel, service, method_id)?;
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
/// [`CallContext`] continues the emitter's trace even though nothing comes back.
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
    let ports = consumer_ports(channel)?;

    let trace = outgoing_trace();
    let header = RpcHeader::request(method_id, service.id, service.version)
        .with_trace(trace)
        .with_span_id(trace.parent_span_id)
        .with_seq(ports.seq.fetch_add(1, Ordering::Relaxed));

    let delivered = publish_one_way(&ports.publisher, &ports.request_service, header, payload)?;

    // Only a delivered sample has a provider to wake.
    if delivered && ports.last_request_notify.should_notify() {
        let _ = ports
            .request_notifier
            .notify_with_custom_event_id(EventId::new(0));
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
    // Everything that needs the scratch completes before the first suspension
    // point, so the future never holds the thread-local buffer.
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

            let attempt = register_and_attempt::<T, E>(channel, service, method_id, &bytes);
            // The buffer goes back whether the call started or not.
            cell.set(Some(bytes));
            attempt
        });
    let (pending, retry_payload) = prepared?;
    // The request value has no use past this point; do not carry it into the wait.
    drop(request);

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
    channel: &str,
    service: ServiceRef,
    method_id: impl MethodId,
    payload: &[u8],
) -> Result<AttemptedCall<T, E>, RpcError>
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
    let mut pending = register_call::<T, E>(channel, service, method_id)?;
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

/// Spends what is left of the provider-wait budget on a blocking thread.
///
/// The wait is a retry loop that sleeps between attempts, so it cannot run on the
/// thread that polls: a future must never park an executor worker for a deadline.
/// The thread exists only when the inline attempt could not deliver, and it ends at
/// the deadline or on a shutdown request, exactly like the inline loop.
async fn wait_for_delivery(
    ports: Arc<ConsumerPorts>,
    header: RpcHeader,
    payload: Vec<u8>,
    deadline: Instant,
) -> Result<(), RpcError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A context the injected hook could report, distinct from any minted one.
    fn injected() -> TraceContext {
        TraceContext {
            trace_id: [4u8; 16],
            parent_span_id: 0xfeed,
            flags: 1,
        }
    }

    /// Inside a handler, a collector span in another trace is around the call, not
    /// part of it: the ambient context is what the hop continues.
    #[test]
    fn the_ambient_context_wins_when_the_collector_is_in_another_trace() {
        let header = RpcHeader::request("method", 1, 1).with_trace(TraceContext::new_root());
        let ctx = CallContext::new(&header, "Svc", "method");
        let _scope = ctx.enter_ambient();

        let trace = outgoing_trace_with(|| Some(injected()));

        assert_eq!(
            trace.trace_id,
            ctx.trace().trace_id,
            "the call must not jump to the collector's trace"
        );
        assert_eq!(
            trace.parent_span_id,
            ctx.span_id(),
            "the hop is parented on the served call"
        );
    }

    /// Inside a handler, a collector that adopted the served trace owns the span id
    /// of the hop, because that is the id its own export contains.
    #[test]
    fn the_collector_of_the_served_trace_supplies_the_hop_span_id() {
        let header = RpcHeader::request("method", 1, 1).with_trace(TraceContext::new_root());
        let ctx = CallContext::new(&header, "Svc", "method");
        let _scope = ctx.enter_ambient();

        let current = TraceContext {
            trace_id: ctx.trace().trace_id,
            parent_span_id: 0x4242,
            flags: 1,
        };
        assert_eq!(
            outgoing_trace_with(|| Some(current)),
            current,
            "the collector's span id becomes the parent-id of the next hop"
        );
    }

    /// Outside a handler, the collector's context travels unchanged, ids included.
    #[test]
    fn the_hook_supplies_the_trace_outside_a_handler() {
        assert_eq!(
            outgoing_trace_with(|| Some(injected())),
            injected(),
            "the injected ids are copied to the header as-is"
        );
    }

    /// With no collector, a call still opens a valid trace of its own.
    #[test]
    fn no_hook_starts_a_root_trace() {
        let trace = outgoing_trace_with(|| None);

        assert!(
            trace.is_present(),
            "a call always opens or continues a trace"
        );
        assert_ne!(
            trace.parent_span_id, 0,
            "a traceparent parent-id is never zero"
        );
    }
}
