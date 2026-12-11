//! Response routing and the consumer side of remote cancellation.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use iceoryx2::prelude::*;

use crate::hash::FastMap;
use crate::sync::lock;
use crate::types::{CORRELATION_ID_LEN, EventKind, RpcHeader, fmt_correlation_id};

use super::super::Direction;
use super::super::publish::try_publish;
use super::ports::ConsumerPorts;

/// Handler of one in-flight call: routes the sample's [`EventKind`] and its rkyv
/// payload to the stream of the call.
///
/// The kind is needed to pick the framing: a bare `RpcError` for a transport-level
/// rejection, the method's `WireEvent<T, E>` otherwise. A trait rather than a
/// boxed closure so the transport can back it with the same `Arc` it also uses as
/// the stream's drop cleanup — one allocation for both.
pub(super) trait ResponseHandler: Send + Sync {
    /// Routes one response sample to the call's stream.
    fn on_response(&self, kind: EventKind, bytes: &[u8]);
}

/// Handlers of the calls in flight on one channel, keyed by correlation id.
///
/// A [`crate::hash::FastMap`]: one insert and one remove per call, plus a lookup
/// per response, so it uses the Fx hasher rather than the default SipHash.
pub(super) type HandlerMap = FastMap<[u8; CORRELATION_ID_LEN], Arc<dyn ResponseHandler>>;

/// Removes the handler of one call, releasing its entry.
///
/// Returns `true` when the entry was still there — which is exactly what "the
/// call is still in flight" means, since the terminal event of a call removes it
/// too. That answer is what separates an abandoned call, which must be cancelled
/// remotely, from an answered one, which has nothing left to cancel.
///
/// Idempotent, because both the terminal event of the call and the drop of its
/// response stream call it.
pub(super) fn release_handler(ports: &ConsumerPorts, cid: &[u8; CORRELATION_ID_LEN]) -> bool {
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
pub(super) fn publish_cancel(ports: &ConsumerPorts, request: &RpcHeader) {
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
///
/// [`publish_until_delivered`]: super::super::publish::publish_until_delivered
fn publish_best_effort(ports: &ConsumerPorts, header: RpcHeader) {
    match try_publish(&ports.publisher, header, &[]) {
        // `Ok(false)`: no subscriber yet, or a full buffer.
        Ok(_) => {}
        Err(e) => log::debug!("[transport] best-effort sample not published: {e}"),
    }
}

/// Blocks on the response event and routes every sample to its handler.
pub(super) fn spawn_response_dispatcher(channel: String, ports: Arc<ConsumerPorts>) {
    let handle = crate::rt::spawn_blocking(move || {
        let cancel = crate::global_cancel_token().clone();
        super::super::pump::run_receive_loop(
            &channel,
            Direction::Response,
            &ports.subscriber,
            &ports.listener,
            || cancel.is_cancelled(),
            |header, payload| {
                // Cloned out so the lock is released before the handler runs.
                let handler = lock(&ports.handlers).get(&header.correlation_id).cloned();
                if let Some(handler) = handler {
                    handler.on_response(header.event_kind(), payload);
                }
            },
        );
        log::debug!("[transport] response dispatcher for '{channel}' stopped");
    });
    crate::locator::ServiceLocator::global().register_shutdown_handle(handle);
}
