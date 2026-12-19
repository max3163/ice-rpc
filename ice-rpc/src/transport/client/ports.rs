//! Ports of the channels this process consumes, and their process-wide cache.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use iceoryx2::prelude::PortFactory;

use crate::global::{Locked, RwLocked};
use crate::sync::lock;
use crate::types::RpcError;

use super::super::manifest::ChannelManifest;
use super::super::notify::Coalescer;
use super::super::open::{open_existing_event_service, open_existing_service};
use super::super::{
    IoxEvent, IoxListener, IoxNotifier, IoxPubSub, IoxPublisher, IoxSubscriber,
    PROVIDER_WAIT_DEFAULT, PUBLISH_RETRY_SLEEP, REQUEST_NOTIFY_SUFFIX, REQUEST_SUFFIX,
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
    /// Manifest read from the response service when these ports were opened.
    manifest: ChannelManifest,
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
    /// Calls currently waiting for a provider or a loan slot on this channel.
    ///
    /// The wait path picks its offload from this count (see `wait_for_delivery`):
    /// few waiters keep a dedicated thread for a low per-call latency, many stay on
    /// the executor so a burst cannot spawn a thread per call.
    pub(super) pending_waits: AtomicUsize,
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
///
/// A reader-writer lock, not a mutex: the map is **read on the hot path** (once
/// per call) and written only when a channel is opened for the first time, so a
/// shared read lets concurrent callers — on the same or on different channels —
/// look up their ports without serializing on each other.
fn consumer_cache() -> &'static RwLocked<HashMap<String, Arc<ConsumerPorts>>> {
    static CACHE: RwLocked<HashMap<String, Arc<ConsumerPorts>>> = RwLocked::new();
    &CACHE
}

/// One creation gate per channel, taken only on the slow path.
///
/// The gate is what keeps "open the ports and start the dispatcher" a single
/// event per channel under a race, **without** holding the cache lock across a
/// `retry_open` that may sleep for a second: a slow open of one channel no longer
/// stalls every other channel. A failed open leaves the cache empty, so the next
/// call retries instead of caching the failure.
fn creation_gates() -> &'static Locked<HashMap<String, Arc<Mutex<()>>>> {
    static GATES: Locked<HashMap<String, Arc<Mutex<()>>>> = Locked::new();
    &GATES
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
    consumer_cache().with_read(|cache| {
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
    consumer_cache().with_write(|cache| {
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

/// Decodes the manifest of an existing response service.
fn decode_channel_manifest(
    service: &IoxPubSub,
    channel: &str,
) -> Result<ChannelManifest, RpcError> {
    ChannelManifest::from_attributes(service.attributes()).map_err(|error| {
        RpcError::ProtocolMismatch(format!(
            "channel '{channel}': the response service exists without a valid service manifest \
             ({error}); rebuild and restart every participant together"
        ))
    })
}

/// Snapshot of a channel's response service, used by readiness.
#[derive(Debug)]
pub(crate) struct ChannelProbe {
    /// Number of providers publishing responses on the channel.
    pub(crate) publishers: usize,
    /// Services declared by the provider in the channel manifest.
    pub(crate) manifest: ChannelManifest,
}

/// Reads the response service of `channel` without creating it.
///
/// Returns `Ok(None)` while no provider created the channel; a response service
/// without a valid manifest is a [`RpcError::ProtocolMismatch`].
pub(crate) fn probe_channel(channel: &str) -> Result<Option<ChannelProbe>, RpcError> {
    let cached = consumer_cache().with_read(|cache| {
        cache.get(channel).map(|ports| ChannelProbe {
            publishers: ports
                .response_service
                .dynamic_config()
                .number_of_publishers(),
            manifest: ports.manifest.clone(),
        })
    });
    if let Some(probe) = cached {
        return Ok(Some(probe));
    }
    let node = shared_node()?;
    let Some(service) = open_existing_service(&node, channel, RESPONSE_SUFFIX)? else {
        return Ok(None);
    };
    let manifest = decode_channel_manifest(&service, channel)?;
    let publishers = service.dynamic_config().number_of_publishers();
    Ok(Some(ChannelProbe {
        publishers,
        manifest,
    }))
}

/// Returns the cached ports of `channel`, opening them once the provider's
/// response service exists.
///
/// The consumer never creates a service of the channel: `_resp` is created by
/// the provider alone, and `Ok(None)` means that creation has not happened yet.
pub(super) fn try_consumer_ports(channel: &str) -> Result<Option<Arc<ConsumerPorts>>, RpcError> {
    // Fast path: a warm channel is one shared read and one `Arc` clone, exactly
    // the cost of the old global mutex but without serializing concurrent readers.
    if let Some(ports) = consumer_cache().with_read(|cache| cache.get(channel).cloned()) {
        return Ok(Some(ports));
    }

    // Slow path: one creator per channel, and the open runs outside the cache lock.
    let gate = creation_gates().with(|gates| {
        Arc::clone(
            gates
                .entry(channel.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    });
    let _creator = lock(&gate);
    // Another caller may have opened the channel while we waited for the gate.
    if let Some(ports) = consumer_cache().with_read(|cache| cache.get(channel).cloned()) {
        return Ok(Some(ports));
    }
    let Some(ports) = open_consumer_ports(channel)? else {
        return Ok(None);
    };
    consumer_cache().with_write(|cache| {
        cache.insert(channel.to_owned(), Arc::clone(&ports));
    });
    Ok(Some(ports))
}

/// One probe of `channel`'s ports, folding a transient open failure into
/// "not ready yet".
///
/// The wait loops retry a retryable open failure until their deadline, so a
/// caller that probes once before starting its budget treats it the same way:
/// a transient failure means the provider's channel is not there yet, not that
/// the call failed. A non-retryable failure, such as a manifest mismatch, still
/// returns at once.
pub(super) fn probe_consumer_ports(channel: &str) -> Result<Option<Arc<ConsumerPorts>>, RpcError> {
    match try_consumer_ports(channel) {
        Ok(ports) => Ok(ports),
        Err(error) if error.is_retryable() => Ok(None),
        Err(error) => Err(error),
    }
}

/// Waits for the provider to create the response service of `channel`.
///
/// Blocks the calling thread until `deadline`; a retryable open failure is
/// retried, a [`RpcError::ProtocolMismatch`] returns at once.
pub(super) fn wait_for_consumer_ports_blocking(
    channel: &str,
    deadline: Instant,
) -> Result<Arc<ConsumerPorts>, RpcError> {
    loop {
        if let Some(ports) = probe_consumer_ports(channel)? {
            return Ok(ports);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(provider_channel_missing(channel));
        }
        if crate::global_cancel_token().is_cancelled() {
            return Err(RpcError::Cancelled);
        }
        std::thread::sleep(PUBLISH_RETRY_SLEEP.min(deadline - now));
    }
}

/// Waits for the provider's response service without blocking the executor.
pub(super) async fn wait_for_consumer_ports_async(
    channel: &str,
    deadline: Instant,
) -> Result<Arc<ConsumerPorts>, RpcError> {
    if let Some(ports) = probe_consumer_ports(channel)? {
        return Ok(ports);
    }
    wait_ports_with_timer(channel, deadline).await
}

/// Error returned when the provider never created the response service.
fn provider_channel_missing(channel: &str) -> RpcError {
    RpcError::TransportError(format!(
        "provider channel '{channel}' was not created before the provider wait deadline"
    ))
}

#[cfg(any(feature = "tokio", feature = "smol", feature = "rt-async"))]
async fn wait_ports_with_timer(
    channel: &str,
    deadline: Instant,
) -> Result<Arc<ConsumerPorts>, RpcError> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(provider_channel_missing(channel));
        }
        if crate::global_cancel_token().is_cancelled() {
            return Err(RpcError::Cancelled);
        }
        crate::rt::sleep(PUBLISH_RETRY_SLEEP.min(deadline - now)).await;
        if let Some(ports) = probe_consumer_ports(channel)? {
            return Ok(ports);
        }
    }
}

#[cfg(all(
    not(feature = "tokio"),
    not(feature = "smol"),
    not(feature = "rt-async")
))]
async fn wait_ports_with_timer(
    channel: &str,
    deadline: Instant,
) -> Result<Arc<ConsumerPorts>, RpcError> {
    let channel = channel.to_owned();
    let (tx, rx) = crate::rt::oneshot::channel::<Result<Arc<ConsumerPorts>, RpcError>>();
    let _thread = crate::rt::spawn_blocking(move || {
        let _ = tx.send(wait_for_consumer_ports_blocking(&channel, deadline));
    });
    rx.await.unwrap_or_else(|_| {
        Err(RpcError::TransportError(
            "the provider-channel wait thread ended without a result".to_string(),
        ))
    })
}

/// Opens the ports of `channel` when the provider's response service exists,
/// and starts its response dispatch thread.
///
/// Split from [`try_consumer_ports`] so the per-channel creation gate covers the
/// whole creation while this function remains a straight-line setup. Every open
/// is read-only: the consumer never creates a service of the channel.
fn open_consumer_ports(channel: &str) -> Result<Option<Arc<ConsumerPorts>>, RpcError> {
    let node = shared_node()?;
    // The response service is created last by the provider and carries the
    // manifest: its absence means the provider channel is not ready yet.
    let Some(response_service) = open_existing_service(&node, channel, RESPONSE_SUFFIX)? else {
        return Ok(None);
    };
    let manifest = decode_channel_manifest(&response_service, channel)?;
    let Some(request_service) = open_existing_service(&node, channel, REQUEST_SUFFIX)? else {
        return Ok(None);
    };
    let Some(request_notify) = open_existing_event_service(&node, channel, REQUEST_NOTIFY_SUFFIX)?
    else {
        return Ok(None);
    };
    let Some(response_notify) =
        open_existing_event_service(&node, channel, RESPONSE_NOTIFY_SUFFIX)?
    else {
        return Ok(None);
    };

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
        manifest,
        _request_notify: request_notify,
        _response_notify: response_notify,
        subscriber,
        listener,
        publisher,
        request_notifier,
        handlers: Mutex::new(crate::hash::FastMap::default()),
        pending_waits: AtomicUsize::new(0),
        last_request_notify: Coalescer::new(),
        seq: AtomicU64::new(0),
    });

    // The thread owns a clone: its ports must outlive the receive loop.
    spawn_response_dispatcher(channel.to_owned(), Arc::clone(&ports));

    Ok(Some(ports))
}
