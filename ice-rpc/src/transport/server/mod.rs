//! Provider side: channel creation, request dispatch, response publication and
//! the deferred channel start used during service initialization.
//!
//! [`response`] publishes the samples of one channel and owns the calls a remote
//! `Cancel` can fire, [`dispatch`] routes one request to its service dispatcher,
//! and [`registry`] defers the start of every channel until the dispatchers of
//! its services are complete.

use std::sync::Arc;
use std::thread::JoinHandle;

use super::bridge::ServiceDispatcher;
use super::manifest::ChannelManifest;
use super::open::{
    OpenMode, open_event_service, open_or_create_response_service, open_service, retry_open,
};
use super::{
    Direction, IoxEvent, IoxListener, IoxNotifier, IoxPubSub, IoxPublisher, IoxSubscriber,
    OPEN_RETRY_ATTEMPTS, REQUEST_NOTIFY_SUFFIX, REQUEST_SUFFIX, RESPONSE_NOTIFY_SUFFIX,
    shared_node, transport_error,
};
use crate::CancellationToken;
use crate::hash::IdMap;
use crate::types::RpcError;

mod dispatch;
mod registry;
mod response;

pub use registry::{register_native_service, start_registered_channels};

use dispatch::handle_request;
use response::ResponseHub;

/// The ports of one channel, provider side.
///
/// The service and event handles are kept even when no code reads them: dropping
/// one would close the iceoryx2 service the ports are attached to.
pub(super) struct ChannelPorts {
    _request_service: IoxPubSub,
    _response_service: IoxPubSub,
    _request_notify: IoxEvent,
    _response_notify: IoxEvent,
    /// Receives the requests of every service of the channel.
    pub(super) subscriber: IoxSubscriber,
    /// Wakes the subscriber up when a request is published.
    pub(super) listener: IoxListener,
    /// Publishes the responses of every service of the channel.
    pub(super) publisher: IoxPublisher,
    /// Wakes the consumers' dispatch threads up.
    pub(super) response_notifier: IoxNotifier,
}

/// Opens every port of one channel, provider side.
///
/// The response direction is the channel's **manifest**: it is opened or
/// created **last**, once `_req` and both notification services exist, so its
/// existence implies that every other service of the channel is there.
pub(super) fn open_channel_ports(
    channel: &str,
    manifest: &ChannelManifest,
) -> Result<ChannelPorts, RpcError> {
    let max_slice_len = super::channel_max_slice_len(channel);
    let max_loaned_samples = super::channel_max_loaned_samples(channel);
    let allocation_strategy = super::channel_allocation_strategy(channel);
    let node = shared_node()?;
    let request_service = open_service(&node, channel, REQUEST_SUFFIX, OpenMode::CreateOrOpen)?;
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
    let (response_service, adoption) = open_or_create_response_service(&node, channel, manifest)?;
    log::debug!(
        "[transport] channel '{channel}': response service {adoption:?} with manifest '{}'",
        manifest.describe()
    );

    let subscriber = request_service
        .subscriber_builder()
        .create()
        .map_err(|e| transport_error("request subscriber", e))?;
    let listener = request_notify
        .listener_builder()
        .create()
        .map_err(|e| transport_error("request listener", e))?;
    // Declared by the service before its ports were opened (see
    // `declare_channel_max_slice_len`, `declare_channel_max_loaned_samples` and
    // `declare_channel_allocation_policy`); other publisher settings come from
    // the iceoryx2 configuration.
    let publisher = response_service
        .publisher_builder()
        .initial_max_slice_len(max_slice_len)
        .max_loaned_samples(max_loaned_samples)
        .allocation_strategy(allocation_strategy)
        .create()
        .map_err(|e| transport_error("response publisher", e))?;
    let response_notifier = response_notify
        .notifier_builder()
        .create()
        .map_err(|e| transport_error("response notifier", e))?;
    Ok(ChannelPorts {
        _request_service: request_service,
        _response_service: response_service,
        _request_notify: request_notify,
        _response_notify: response_notify,
        subscriber,
        listener,
        publisher,
        response_notifier,
    })
}

/// Spawns the provider side of one channel: a thread that routes every request to
/// the dispatcher registered under its `service_id`, hands it to the executor and
/// publishes the responses the tasks produce.
///
/// `services` is the set of dispatchers sharing the channel; each one carries its
/// own identity, so a request whose id is unknown is logged and dropped.
///
/// **The thread routes, and polls each handler once before detaching it.** A
/// request whose handler answers without yielding completes here and costs no hop
/// at all; one that `await`s becomes a task on the execution facade, so a call
/// waiting on a database does not hold back the next request of the same channel
/// — which matters most for a `group`, since the group is exactly the unit that
/// owns this thread.
///
/// The ports are opened with a bounded retry on the failures that are transient:
/// a channel is not worth losing to a race with another process.
/// Spawns the provider side of one channel for raw dispatchers (test helpers,
/// gateways and other hosts that carry no logical service name).
///
/// The response service still needs a manifest; this entry derives one entry
/// per dispatcher from `Service<id>`, so `#[service]` channels must go through
/// [`register_native_service`](super::register_native_service), which writes the
/// real names.
pub fn spawn_native_service(
    channel: &str,
    services: Vec<ServiceDispatcher>,
    stop: CancellationToken,
) -> JoinHandle<()> {
    let entries: Vec<(String, u16)> = services
        .iter()
        .map(|dispatcher| {
            (
                format!("Service{:08x}", dispatcher.service().id),
                dispatcher.service().version,
            )
        })
        .collect();
    match ChannelManifest::from_services(entries) {
        Ok(manifest) => spawn_channel(channel, services, manifest, stop),
        Err(error) => {
            let channel = channel.to_owned();
            log::error!("[transport] '{channel}': cannot build the channel manifest: {error}");
            std::thread::spawn(move || {})
        }
    }
}

/// Spawns the provider side of one channel with the manifest of its named
/// services.
///
/// Shared by [`spawn_native_service`] (synthetic manifest) and the registry
/// (real service names written when the channel starts).
pub(super) fn spawn_channel(
    channel: &str,
    services: Vec<ServiceDispatcher>,
    manifest: ChannelManifest,
    stop: CancellationToken,
) -> JoinHandle<()> {
    // Keyed like the client frames it; `IdMap` because this table is consulted on
    // every request (see `src/hash.rs`).
    let table: IdMap<u32, ServiceDispatcher> = services
        .into_iter()
        .map(|dispatcher| (dispatcher.service().id, dispatcher))
        .collect();
    let channel = channel.to_owned();
    // Captured on the caller's thread: the channel thread has no runtime context.
    let spawner = crate::rt::Spawner::capture();

    std::thread::spawn(move || {
        // A port that cannot be opened makes the whole channel useless.
        let ports = match open_with_retries(&channel, &manifest, &stop) {
            Ok(ports) => ports,
            Err(e) => {
                if stop.is_cancelled() {
                    // Shutdown during open: not a failure.
                    log::debug!("[transport] '{channel}': open abandoned on shutdown: {e}");
                } else {
                    log::error!("[transport] '{channel}': {e}");
                }
                return;
            }
        };

        log::info!(
            "[transport] channel '{channel}' ready ({} service(s))",
            table.len()
        );

        // Shared with every call task, which publishes through it.
        let hub = Arc::new(ResponseHub::new(
            channel.clone(),
            ports.publisher,
            ports._response_service,
            ports.response_notifier,
        ));

        super::pump::run_receive_loop(
            &channel,
            Direction::Request,
            &ports.subscriber,
            &ports.listener,
            || stop.is_cancelled(),
            |header, payload| handle_request(&channel, &table, &hub, &spawner, header, payload),
        );
        log::info!("[transport] channel '{channel}' stopped");
    })
}

/// Opens the ports of one channel, retrying the failures that are worth retrying.
fn open_with_retries(
    channel: &str,
    manifest: &ChannelManifest,
    stop: &CancellationToken,
) -> Result<ChannelPorts, RpcError> {
    retry_open(channel, OPEN_RETRY_ATTEMPTS, stop, || {
        open_channel_ports(channel, manifest)
    })
}
