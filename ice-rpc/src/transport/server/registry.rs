//! Deferred start of the channels a process provides.
//!
//! A generated provider registers its service from `on_init`; the channel thread
//! starts later, once the dispatcher table of that channel is complete.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::CancellationToken;
use crate::global::Locked;
use crate::types::RpcError;

use super::super::bridge::ServiceDispatcher;
use super::spawn_native_service;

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

/// Channels this process provides, keyed by channel name.
fn channel_registry() -> &'static Locked<HashMap<String, PendingChannel>> {
    static REGISTRY: Locked<HashMap<String, PendingChannel>> = Locked::new();
    &REGISTRY
}

/// `true` once [`start_registered_channels`] ran: later registrations start their
/// channel immediately instead of joining the registry.
static CHANNELS_SEALED: AtomicBool = AtomicBool::new(false);

/// Returns the name already registered under `id`, if any.
fn conflicting_name(entries: &[RegisteredChannelService], id: u32) -> Option<&'static str> {
    entries
        .iter()
        .find(|svc| svc.dispatcher.service().id == id)
        .map(|svc| svc.name)
}

/// Registers one service on the channel it belongs to.
///
/// Called by a generated provider from its `on_init`. The channel thread starts
/// later, in [`start_registered_channels`], once the dispatcher table is complete.
/// The id and the interface version both come from `dispatcher`, so neither can
/// be passed — or lost — separately.
pub fn register_native_service(
    channel: &str,
    service_name: &'static str,
    dispatcher: ServiceDispatcher,
) -> Result<(), RpcError> {
    let service_id = dispatcher.service().id;

    if CHANNELS_SEALED.load(Ordering::Acquire) {
        // Created after the seal: it starts its own thread.
        let handle = spawn_native_service(
            channel,
            vec![dispatcher],
            crate::global_cancel_token().clone(),
        );
        crate::locator::ServiceLocator::global().register_shutdown_thread(handle);
        return Ok(());
    }

    // Atomic: two services must never race into a duplicate `service_id`.
    let registered = channel_registry().with(|registry| {
        let pending = registry
            .entry(channel.to_owned())
            .or_insert_with(|| PendingChannel {
                services: Vec::new(),
                stop: crate::global_cancel_token().clone(),
            });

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
        Ok(())
    });
    registered.map_err(RpcError::TransportError)?;

    log::debug!("[transport] '{service_name}' registered on channel '{channel}'");
    Ok(())
}

/// Starts one thread per registered channel.
///
/// Called once, after every provider `on_init`.
pub fn start_registered_channels() {
    if CHANNELS_SEALED.swap(true, Ordering::AcqRel) {
        return;
    }

    let channels: Vec<(String, PendingChannel)> =
        channel_registry().with(|registry| registry.drain().collect());

    for (channel, pending) in channels {
        let services = pending
            .services
            .into_iter()
            .map(|svc| svc.dispatcher)
            .collect();
        // Registered so the clean shutdown waits for the thread that owns the
        // ports.
        let handle = spawn_native_service(&channel, services, pending.stop);
        crate::locator::ServiceLocator::global().register_shutdown_thread(handle);
    }
}

#[cfg(test)]
mod tests;
