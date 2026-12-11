//! Routing of one request to the dispatcher of its service.

use std::sync::Arc;

use crate::hash::IdMap;
use crate::types::{EventKind, PROTOCOL_VERSION, RpcError, RpcHeader, fmt_correlation_id};

use super::super::bridge::{DispatchedRequest, OwnedEmitter, ServiceDispatcher, emit_rpc_error};
use super::response::ResponseHub;

/// Reason a request must not reach its handler.
///
/// Classified from the **stable header alone**, so it stays readable whatever the
/// payload layout of the sender is.
#[derive(Debug, PartialEq, Eq)]
enum RequestRejection {
    /// The framing protocol of the sender differs from this build's.
    Protocol { actual: u16 },
    /// The service interface version of the sender differs from the provider's.
    ServiceVersion { expected: u16, actual: u16 },
}

impl RequestRejection {
    /// Returns why `header` cannot be served by `dispatcher`, if it cannot.
    ///
    /// The protocol is checked first: a peer whose framing differs cannot be
    /// trusted to have filled the rest of the header at all.
    fn classify(dispatcher: &ServiceDispatcher, header: &RpcHeader) -> Option<Self> {
        if header.protocol_version != PROTOCOL_VERSION {
            return Some(Self::Protocol {
                actual: header.protocol_version,
            });
        }
        let expected = dispatcher.service().version;
        if header.service_version != expected {
            return Some(Self::ServiceVersion {
                expected,
                actual: header.service_version,
            });
        }
        None
    }

    /// Technical error reported to the caller.
    fn rpc_error(&self) -> RpcError {
        match *self {
            Self::Protocol { actual } => RpcError::ProtocolMismatch(format!(
                "protocol_version {actual} != {PROTOCOL_VERSION}"
            )),
            Self::ServiceVersion { expected, actual } => {
                RpcError::IncompatibleVersion { expected, actual }
            }
        }
    }
}

/// Routes one request to the dispatcher of its service, and **spawns** the task
/// that serves it. It is also where a Cancel is honoured.
///
/// Nothing here runs a handler: the returned future goes to the executor, so this
/// call returns as soon as the task is queued — which is what keeps the channel's
/// thread free for the next request.
///
/// A Cancel is routed **before** any dispatcher lookup, by correlation id alone:
/// it names a call, not a service, and it must reach the token of a call whose
/// method this build may not even know.
pub(super) fn handle_request(
    channel: &str,
    table: &IdMap<u32, ServiceDispatcher>,
    hub: &Arc<ResponseHub>,
    spawner: &crate::rt::Spawner,
    header: &RpcHeader,
    payload: &[u8],
) {
    match header.event_kind() {
        EventKind::Request => {}
        EventKind::Cancel => {
            let in_flight = hub.cancel(&header.correlation_id);
            log::debug!(
                "[transport] '{channel}': cancel for {} ({})",
                fmt_correlation_id(&header.correlation_id),
                if in_flight {
                    "call in flight"
                } else {
                    "unknown call"
                }
            );
            return;
        }
        other => {
            log::warn!("[transport] '{channel}': unexpected {other:?} sample");
            return;
        }
    }

    // A channel hosts several services: the header id selects the dispatcher.
    let Some(dispatcher) = table.get(&header.service_id) else {
        reject(
            channel,
            header,
            hub,
            RpcError::UnknownService(format!("{:#010x}", header.service_id)),
        );
        return;
    };

    // Rejected on the stable header alone: the payload layout is what changes
    // with either version.
    if let Some(rejection) = RequestRejection::classify(dispatcher, header) {
        reject(channel, header, hub, rejection.rpc_error());
        return;
    }

    // No copy: the handler decodes synchronously, so the borrow never crosses an
    // await.
    let cid = header.correlation_id;
    let emitter: OwnedEmitter = Box::new(hub.emitter(header));
    // One lookup answers which handler serves `method_id` and whether it answers.
    match dispatcher.dispatch(header.method_id(), *header, payload, emitter) {
        // Polled once here: a handler that answers without yielding completes on
        // this thread with no hop (313 k req/s against 240 k with it). The token
        // exists before the task runs, so a Cancel cannot slip in between.
        Some(DispatchedRequest {
            task,
            expects_response,
        }) => {
            if expects_response {
                let token = hub.register(cid);
                spawner.run_or_spawn(hub.cancellable(cid, token, task));
            } else {
                // One-way: nothing to register or cancel; the task runs as-is.
                spawner.run_or_spawn(task);
            }
        }
        // Answered at once rather than left to time out; the id is hexadecimal
        // since the provider cannot invert a hash.
        None => reject(
            channel,
            header,
            hub,
            RpcError::UnknownMethod(format!("{:#010x}", header.method_id())),
        ),
    }
}

/// Answers a request that cannot be served, and logs the reason.
///
/// The rejection is framed as a bare [`RpcError`], so it needs neither the
/// service types nor even a registered handler: every request gets an answer.
///
/// Published in place rather than spawned as a task: a rejection must be
/// answered even when the executor is saturated, and this runs on the channel's
/// own thread, which owns the publisher.
fn reject(channel: &str, header: &RpcHeader, hub: &Arc<ResponseHub>, err: RpcError) {
    log::warn!(
        "[transport] '{channel}': rejecting '{:#010x}': {err}",
        header.method_id()
    );
    let mut emitter = hub.emitter(header);
    if !emit_rpc_error(err, &mut emitter) {
        log::error!("[transport] '{channel}': the rejection could not be published");
    }
}

#[cfg(test)]
mod tests;
