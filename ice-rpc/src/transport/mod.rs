//! Publish/subscribe transport: one request channel and one response channel per
//! **channel** (a `group` of services), correlated by the request id carried in
//! the zero-copy header.
//!
//! Every sample carries an `RpcHeader` in iceoryx2's `user_header` and the rkyv
//! bytes as payload. A subscribe port cannot be attached to a `WaitSet`, so each
//! side also owns an event service used as a wake-up signal.

use iceoryx2::service::ipc_threadsafe;

use crate::types::{RpcError, RpcHeader};

mod bridge;
mod channel_config;
mod client;
pub(crate) use client::{ChannelProbe, probe_channel};
// The provider-side JSON handler: one copy per binary, shared by every service.
#[cfg(feature = "json")]
mod json_host;
mod manifest;
mod monitor;
// The provider-side native handler, shared by every service.
mod native_host;
mod node;
mod notify;
mod open;
mod publish;
mod pump;
mod server;
mod tuning;
mod waitset;
mod wire;

pub use bridge::{
    BoxResponseFuture, CollectEmitter, DecodeFailure, OwnedEmitter, ResponseEmitter,
    ServiceDispatcher, emit_rpc_error, observable_to_responses, reject_undecodable,
    reject_undecodable_oneway,
};
#[cfg(feature = "json")]
pub use bridge::{reject_json_dispatch, reject_json_request, reject_json_response};
pub use client::{
    native_call, outgoing_trace, outgoing_trace_with, send_one_way, serialize_and_call,
    serialize_and_call_async, serialize_and_send_one_way,
};
#[cfg(feature = "json")]
pub use json_host::{
    RequestToValue, ValueToResponse, json_host_handler, json_host_handler_untraced,
    json_host_oneway_handler, json_host_oneway_handler_untraced,
};
pub use monitor::{DirectionView, Emitter, discover_channels, is_provider_connected};
pub use native_host::{
    native_handler, native_handler_untraced, native_oneway_handler, native_oneway_handler_untraced,
};
pub use server::{register_native_service, spawn_native_service, start_registered_channels};

pub use channel_config::{AllocationPolicy, ChannelConfig, declare_channel};
use channel_config::{
    channel_allocation_strategy, channel_max_loaned_samples, channel_max_slice_len,
};

pub(crate) use node::shared_node;
pub use node::{cleanup_dead_nodes, release_shared_node, sweep_orphan_shm_markers};
pub use wire::{WireDecode, WireEncode, decode_aligned};

// Tunables are read through these names so `tuning.rs` stays the single source.
use tuning::{
    CONSUMER_WAIT_TIMEOUT, IDLE_SPINS, OPEN_RETRY_ATTEMPTS, OPEN_RETRY_SLEEP,
    PROVIDER_WAIT_DEFAULT, PUBLISH_RETRY_SLEEP, PUBLISH_SPIN_ATTEMPTS, REQUEST_NOTIFY_SUFFIX,
    REQUEST_SCRATCH_CAPACITY, REQUEST_SUFFIX, RESPONSE_NOTIFY_SUFFIX, RESPONSE_SUFFIX,
    SIGNAL_CHECK_SAMPLES, WAITSET_SIGNAL_POLL,
};

// Re-exported so the default is defined in `tuning.rs` alone.
pub use tuning::DEFAULT_MAX_LOANED_SAMPLES;

pub use tuning::DEFAULT_MAX_SLICE_LEN;

pub use tuning::PAYLOAD_ALIGNMENT;

/// Concrete iceoryx2 service flavour used by the transport.
type Iox = ipc_threadsafe::Service;
type IoxNode = iceoryx2::node::Node<Iox>;
type IoxPubSub =
    iceoryx2::service::port_factory::publish_subscribe::PortFactory<Iox, [u8], RpcHeader>;
type IoxEvent = iceoryx2::service::port_factory::event::PortFactory<Iox>;
type IoxPublisher = iceoryx2::port::publisher::Publisher<Iox, [u8], RpcHeader>;
type IoxSubscriber = iceoryx2::port::subscriber::Subscriber<Iox, [u8], RpcHeader>;
type IoxListener = iceoryx2::port::listener::Listener<Iox>;
type IoxNotifier = iceoryx2::port::notifier::Notifier<Iox>;

/// Direction of the traffic on a channel.
///
/// One `(channel, direction)` pair is backed by one pub/sub service and one
/// wake-up event service, whose suffixes are defined here — the single source of
/// truth shared by the dispatch loops, the observer and the monitoring metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// `consumer → provider` requests.
    Request,
    /// `provider → consumer` responses.
    Response,
}

impl Direction {
    /// Suffix of the pub/sub service backing this direction.
    const fn pub_sub_suffix(self) -> &'static str {
        match self {
            Direction::Request => REQUEST_SUFFIX,
            Direction::Response => RESPONSE_SUFFIX,
        }
    }

    /// Suffix of the event service used as a wake-up signal.
    const fn notify_suffix(self) -> &'static str {
        match self {
            Direction::Request => REQUEST_NOTIFY_SUFFIX,
            Direction::Response => RESPONSE_NOTIFY_SUFFIX,
        }
    }

    /// Human-readable label of this direction, for the receive loops' logs.
    const fn label(self) -> &'static str {
        match self {
            Direction::Request => "request",
            Direction::Response => "response",
        }
    }
}

/// Wraps a transport error with its context.
pub(super) fn transport_error(context: &str, err: impl std::fmt::Debug) -> RpcError {
    RpcError::TransportError(format!("{context}: {err:?}"))
}

/// Drops the per-channel port caches this process still holds.
///
/// Called by [`shutdown_and_release`](crate::shutdown_and_release) once the
/// dispatch threads are joined. A dispatch thread owns its ports, so joining it
/// releases them — but the cache of consumed channels lives in a `static`, and
/// Rust never drops a `static`. Without this call, a consumer that created a
/// service (it opened it before any provider existed) would leave that service on
/// the bus after exiting.
pub fn release_process_ports() -> usize {
    client::release_consumer_ports()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::wire::is_sample_aligned;
    use super::*;

    #[test]
    fn direction_suffixes_match_the_transport() {
        assert_eq!(Direction::Request.pub_sub_suffix(), "_req");
        assert_eq!(Direction::Response.pub_sub_suffix(), "_resp");
        assert_eq!(Direction::Request.notify_suffix(), "_req_notify");
        assert_eq!(Direction::Response.notify_suffix(), "_resp_notify");
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
    struct Sample {
        id: u32,
        count: u64,
    }

    #[test]
    fn decode_aligned_tolerates_an_unaligned_payload() {
        let value = Sample {
            id: 7,
            count: 0x0102_0304_0506_0708,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&value).unwrap();

        // Simulate a payload starting at an odd offset.
        let mut shifted = vec![0u8];
        shifted.extend_from_slice(&bytes);

        let decoded = decode_aligned::<Sample>(&shifted[1..]).expect("aligned decode");
        assert_eq!(decoded, value);
    }

    /// The fast path is the one a real sample takes, so it must decode the same
    /// value as the copying one.
    #[test]
    fn decode_aligned_reads_an_aligned_payload_in_place() {
        let value = Sample {
            id: 11,
            count: 0x0a0b_0c0d_0e0f_1011,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&value).unwrap();

        assert!(
            is_sample_aligned(&bytes),
            "an encoded payload must be as aligned as a sample"
        );
        let decoded = decode_aligned::<Sample>(&bytes).expect("in-place decode");
        assert_eq!(decoded, value);
    }

    #[test]
    fn a_transport_error_carries_its_context_and_cause() {
        match transport_error("open service", "boom") {
            RpcError::TransportError(message) => {
                assert!(message.starts_with("open service: "), "{message}");
                assert!(message.contains("boom"), "{message}");
            }
            other => panic!("expected a transport error, got {other:?}"),
        }
    }

    #[test]
    fn the_shared_node_is_created_once_for_the_process() {
        let first = shared_node().expect("the node is created on first use");
        let second = shared_node().expect("the second call reuses it");
        assert!(
            Arc::ptr_eq(&first, &second),
            "one iceoryx2 node per process, whatever the number of channels"
        );
    }

    #[test]
    fn releasing_the_process_ports_is_safe_when_none_was_opened() {
        // Best-effort: nothing here depends on the reported count.
        let _ = release_process_ports();
    }
}
