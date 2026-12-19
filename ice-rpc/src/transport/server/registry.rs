//! Deferred start of the channels a process provides.
//!
//! A generated provider registers its service from `on_init`; the channel thread
//! starts later, once the dispatcher table of that channel is complete.
//!
//! # One state, one lock
//!
//! Registration and sealing are two halves of one protocol, so they share one
//! mutex-protected value. They used to be a flag checked *before* a separate map
//! was locked, which left a window: a registration that had observed "not sealed
//! yet" could insert itself **after** the seal had drained the map, and the
//! `initialize_all` that had accepted it then saw "sealed" and returned without
//! starting anything — a provider that silently never subscribed. The value below
//! makes the choice and the insertion atomic, so a service is either drained by
//! the seal or starts its own channel thread.

use std::collections::HashMap;

use crate::CancellationToken;
use crate::global::Locked;
use crate::types::RpcError;

use super::super::bridge::ServiceDispatcher;
use super::super::manifest::ChannelManifest;
use super::super::open::verify_response_manifest;
use super::super::shared_node;
use super::spawn_channel;

/// One service waiting for its channel to be started.
///
/// The id is not duplicated here: it is read back from the dispatcher, which
/// carries the interface version too.
struct RegisteredChannelService {
    name: &'static str,
    dispatcher: ServiceDispatcher,
}

/// A channel the process provides, filled while its services initialize.
struct PendingChannel {
    services: Vec<RegisteredChannelService>,
    stop: CancellationToken,
}

/// Lifecycle of the channels this process provides.
///
/// A single value rather than a seal flag next to a map: [`register_into`] and
/// [`take_pending_channels`] then decide and mutate under the same lock, so no
/// registration can fall between "the seal is not set yet" and "the map has
/// already been drained".
enum ChannelState {
    /// Services are still being registered; their channels start at the seal.
    Pending(HashMap<String, PendingChannel>),
    /// Sealed by [`start_registered_channels`]: a service registered later starts
    /// its own channel thread immediately.
    Sealed,
}

impl Default for ChannelState {
    fn default() -> Self {
        Self::Pending(HashMap::new())
    }
}

/// The process-wide state of the channels this process provides.
fn channel_state() -> &'static Locked<ChannelState> {
    static STATE: Locked<ChannelState> = Locked::new();
    &STATE
}

/// Returns the name already registered under `id`, if any.
fn conflicting_name(entries: &[RegisteredChannelService], id: u32) -> Option<&'static str> {
    entries
        .iter()
        .find(|svc| svc.dispatcher.service().id == id)
        .map(|svc| svc.name)
}

/// What the caller must do with a service accepted by [`register_into`].
enum Registration {
    /// The service joined a channel that starts at the seal.
    Deferred,
    /// The state is sealed: the caller starts this channel thread immediately.
    StartNow {
        /// Logical name of the service that starts the channel.
        name: &'static str,
        /// Dispatcher of that service.
        dispatcher: ServiceDispatcher,
    },
}

/// Inserts `dispatcher` into `state`, reporting whether the caller has to start
/// the channel itself.
///
/// The decision and the insertion happen in one critical section, which is what
/// makes a lost channel impossible: a service is either in the map the next
/// [`take_pending_channels`] drains, or it is told to start its own thread.
fn register_into(
    state: &mut ChannelState,
    channel: &str,
    service_name: &'static str,
    dispatcher: ServiceDispatcher,
) -> Result<Registration, String> {
    let registry = match state {
        ChannelState::Sealed => {
            return Ok(Registration::StartNow {
                name: service_name,
                dispatcher,
            });
        }
        ChannelState::Pending(registry) => registry,
    };

    let service_id = dispatcher.service().id;
    let pending = registry
        .entry(channel.to_owned())
        .or_insert_with(|| PendingChannel {
            services: Vec::new(),
            stop: crate::global_cancel_token().clone(),
        });

    // Atomic: two services must never race into a duplicate `service_id`.
    if let Some(previous) = conflicting_name(&pending.services, service_id) {
        return Err(format!(
            "service_id collision on channel '{channel}': '{service_name}' and \
             '{previous}' both map to {service_id:#010x}"
        ));
    }

    pending.services.push(RegisteredChannelService {
        name: service_name,
        dispatcher,
    });
    Ok(Registration::Deferred)
}

/// Seals `state` and returns everything registered before the seal.
///
/// The `mem::replace` is the seal: a registration that runs after it observes
/// [`ChannelState::Sealed`] and starts its own thread, while every registration
/// that observed [`ChannelState::Pending`] is in the map this call returns.
fn take_pending_channels(state: &mut ChannelState) -> Vec<(String, PendingChannel)> {
    match std::mem::replace(state, ChannelState::Sealed) {
        ChannelState::Pending(registry) => registry.into_iter().collect(),
        ChannelState::Sealed => Vec::new(),
    }
}

/// Registers one service on the channel it belongs to.
///
/// Called by a generated provider from its `on_init`. The channel thread starts
/// later, in [`start_registered_channels`], once the dispatcher table is complete
/// — unless that seal already happened, in which case this call starts the
/// channel itself. The id and the interface version both come from `dispatcher`,
/// so neither can be passed — or lost — separately.
pub fn register_native_service(
    channel: &str,
    service_name: &'static str,
    dispatcher: ServiceDispatcher,
) -> Result<(), RpcError> {
    let registration = channel_state()
        .with(|state| register_into(state, channel, service_name, dispatcher))
        .map_err(RpcError::TransportError)?;

    match registration {
        Registration::Deferred => {
            log::debug!("[transport] '{service_name}' registered on channel '{channel}'");
        }
        Registration::StartNow { name, dispatcher } => {
            // Created after the seal: no later `initialize_all` drains the map for
            // it, so this registration is the one that starts the channel.
            log::debug!(
                "[transport] '{name}' registered after the seal on channel \
                 '{channel}'; starting it now"
            );
            let manifest = ChannelManifest::from_services([(name, dispatcher.service().version)])
                .map_err(|error| {
                RpcError::ProtocolMismatch(format!("channel '{channel}': {error}"))
            })?;
            let node = shared_node()?;
            verify_response_manifest(&node, channel, &manifest)?;
            let handle = spawn_channel(
                channel,
                vec![dispatcher],
                manifest,
                crate::global_cancel_token().clone(),
            );
            crate::locator::ServiceLocator::global().register_shutdown_thread(handle);
        }
    }
    Ok(())
}

/// Starts one thread per registered channel, after verifying every manifest.
///
/// Called once, after every provider `on_init`. A registration that arrives
/// afterwards starts its own thread; either way no channel is left without one.
///
/// The preflight checks any existing response service **before** spawning a
/// thread, so a manifest conflict fails `initialize_all` instead of leaving a
/// provider whose channel thread silently died.
pub fn start_registered_channels() -> Result<(), String> {
    let channels = channel_state().with(take_pending_channels);
    if channels.is_empty() {
        return Ok(());
    }

    let node =
        shared_node().map_err(|error| format!("cannot verify channel manifests: {error}"))?;
    let mut prepared = Vec::with_capacity(channels.len());
    for (channel, pending) in channels {
        let manifest = ChannelManifest::from_services(
            pending
                .services
                .iter()
                .map(|svc| (svc.name, svc.dispatcher.service().version)),
        )
        .map_err(|error| format!("service '{channel}': {error}"))?;
        verify_response_manifest(&node, &channel, &manifest)
            .map_err(|error| format!("service '{channel}': {error}"))?;
        prepared.push((channel, pending, manifest));
    }

    for (channel, pending, manifest) in prepared {
        let services = pending
            .services
            .into_iter()
            .map(|svc| svc.dispatcher)
            .collect();
        // Registered so the clean shutdown waits for the thread that owns the
        // ports.
        let handle = spawn_channel(&channel, services, manifest, pending.stop);
        crate::locator::ServiceLocator::global().register_shutdown_thread(handle);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
