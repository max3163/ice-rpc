//! Ports of the channels this process consumes, and their process-wide cache.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use iceoryx2::prelude::PortFactory;

use crate::global::Locked;
use crate::types::RpcError;

use super::super::notify::Coalescer;
use super::super::open::{OpenMode, open_event_service, open_service, retry_open};
use super::super::{
    IoxEvent, IoxListener, IoxNotifier, IoxPubSub, IoxPublisher, IoxSubscriber,
    OPEN_RETRY_ATTEMPTS, PROVIDER_WAIT_DEFAULT, REQUEST_NOTIFY_SUFFIX, REQUEST_SUFFIX,
    RESPONSE_NOTIFY_SUFFIX, RESPONSE_SUFFIX, shared_node, transport_error,
};
use super::dispatch::{HandlerMap, spawn_response_dispatcher};

/// Every port, handler table and counter of one consumed channel, kept alive for
/// the process lifetime.
///
/// Per channel rather than per service: the services of a channel share the same
/// request channel, routed by correlation id. The handler table is private to
/// the channel, so routing a response never contends with the other channels.
pub(super) struct ConsumerPorts {
    /// Request service, read for its subscriber count before every publication.
    pub(super) request_service: IoxPubSub,
    /// Response service, read for its **publisher** count by the liveness probe.
    ///
    /// The provider owns that publisher, so the count answers whether a provider
    /// is connected — and reading it costs one atomic load, where opening the
    /// service costs a file open plus a deserialization.
    response_service: IoxPubSub,
    _request_notify: IoxEvent,
    _response_notify: IoxEvent,
    /// Receives the responses of every call of the channel.
    pub(super) subscriber: IoxSubscriber,
    /// Wakes the subscriber up when a response is published.
    pub(super) listener: IoxListener,
    pub(super) publisher: IoxPublisher,
    pub(super) request_notifier: IoxNotifier,
    /// Handlers of the calls in flight, keyed by correlation id.
    pub(super) handlers: Mutex<HandlerMap>,
    /// Coalescing window of the provider wake-ups.
    pub(super) last_request_notify: Coalescer,
    /// Per-channel monotonic publication counter, stamped into
    /// [`RpcHeader::seq`](crate::types::RpcHeader::seq).
    ///
    /// Scoped to this channel on purpose: the correlation-id counter is
    /// process-wide, so reusing it would inject gaps whenever another channel
    /// publishes in between, defeating loss detection.
    pub(super) seq: AtomicU64,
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
pub(in crate::transport) fn cached_provider_connected(channel: &str) -> Option<bool> {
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
pub(in crate::transport) fn release_consumer_ports() -> usize {
    consumer_cache().with(|cache| {
        let count = cache.len();
        cache.clear();
        count
    })
}

/// Resolves [`PROVIDER_WAIT_DEFAULT`], allowing an environment override.
pub(super) fn provider_wait_timeout() -> Duration {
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
pub(super) fn consumer_ports(channel: &str) -> Result<Arc<ConsumerPorts>, RpcError> {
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
    let max_slice_len = super::super::channel_max_slice_len(channel);
    let max_loaned_samples = super::super::channel_max_loaned_samples(channel);
    let allocation_strategy = super::super::channel_allocation_strategy(channel);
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
