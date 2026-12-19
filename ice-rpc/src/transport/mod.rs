//! Publish/subscribe transport: one request channel and one response channel per
//! **channel** (a `group` of services), correlated by the request id carried in
//! the zero-copy header.
//!
//! Every sample carries an `RpcHeader` in iceoryx2's `user_header` and the rkyv
//! bytes as payload. A subscribe port cannot be attached to a `WaitSet`, so each
//! side also owns an event service used as a wake-up signal.

use std::collections::HashMap;
use std::sync::Arc;

use iceoryx2::prelude::*;
use iceoryx2::service::ipc_threadsafe;

use crate::global::Locked;
use crate::types::{RpcError, RpcHeader};

mod bridge;
mod client;
pub(crate) use client::{ChannelProbe, probe_channel};
// The provider-side JSON handler: one copy per binary, shared by every service.
#[cfg(feature = "json")]
mod json_host;
mod manifest;
mod monitor;
// The provider-side native handler, shared by every service.
mod native_host;
mod notify;
mod open;
mod publish;
mod pump;
mod server;
mod tuning;
mod waitset;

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

// Tunables are read through these names so `tuning.rs` stays the single source.
use tuning::{
    CONSUMER_WAIT_TIMEOUT, IDLE_SPINS, OPEN_RETRY_ATTEMPTS, OPEN_RETRY_SLEEP,
    PROVIDER_WAIT_DEFAULT, PUBLISH_RETRY_SLEEP, PUBLISH_SPIN_ATTEMPTS, REQUEST_NOTIFY_SUFFIX,
    REQUEST_SCRATCH_CAPACITY, REQUEST_SUFFIX, RESPONSE_NOTIFY_SUFFIX, RESPONSE_SUFFIX,
    SIGNAL_CHECK_SAMPLES, WAITSET_DEADLINE,
};

// Re-exported so the default is defined in `tuning.rs` alone.
pub use tuning::DEFAULT_MAX_LOANED_SAMPLES;

pub use tuning::DEFAULT_MAX_SLICE_LEN;

pub use tuning::PAYLOAD_ALIGNMENT;

/// How a channel's publishers react when a payload exceeds `max_slice_len`.
///
/// The policy is a property of the **channel**: the requests and responses of
/// the same group must agree on it, so it is declared once by the service and
/// read when the channel's ports open.
///
/// [`AllocationPolicy::Grow`] is the default because the transport cannot know
/// the size of the messages an application will send. A deployment that needs
/// deterministic memory can opt into [`AllocationPolicy::Fixed`], which makes
/// `max_slice_len` a hard cap.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AllocationPolicy {
    /// Let the publisher grow past the initial slice length.
    ///
    /// Maps to iceoryx2's `AllocationStrategy::PowerOfTwo`: a larger sample is
    /// accepted and the data segment grows by powers of two. The initial
    /// `max_slice_len` remains a performance hint that limits reallocations.
    #[default]
    Grow,
    /// Refuse any payload larger than the initial slice length.
    ///
    /// Maps to iceoryx2's `AllocationStrategy::Static`: the data segment is
    /// allocated once, and a larger loan fails with an `RpcError`.
    Fixed,
}

impl AllocationPolicy {
    /// The iceoryx2 strategy this policy maps to.
    const fn strategy(self) -> AllocationStrategy {
        match self {
            Self::Grow => AllocationStrategy::PowerOfTwo,
            Self::Fixed => AllocationStrategy::Static,
        }
    }
}

/// Declared initial slice length of the channels this process opens, by channel.
fn max_slice_len_registry() -> &'static Locked<HashMap<String, usize>> {
    static REGISTRY: Locked<HashMap<String, usize>> = Locked::new();
    &REGISTRY
}

/// Declares the initial slice length of `channel`'s publishers.
///
/// The generated provider and consumer call this once, before the channel's ports
/// are opened — the value is a property of the **channel**, not of a call, so it
/// does not travel through the call path. The first declaration wins; a later,
/// different one is logged and ignored.
pub fn declare_channel_max_slice_len(channel: &str, max_slice_len: usize) {
    max_slice_len_registry().with(|registry| {
        if let Some(&declared) = registry.get(channel) {
            if declared != max_slice_len {
                log::warn!(
                    "[transport] channel '{channel}': max_slice_len {max_slice_len} ignored, \
                     already declared as {declared}"
                );
            }
            return;
        }
        registry.insert(channel.to_owned(), max_slice_len);
    });
}

/// The initial slice length of `channel`'s publishers, read when its ports open.
pub(super) fn channel_max_slice_len(channel: &str) -> usize {
    max_slice_len_registry()
        .with(|registry| registry.get(channel).copied())
        .unwrap_or(DEFAULT_MAX_SLICE_LEN)
}

/// Declared publisher loan limit of the channels this process opens, by channel.
fn max_loaned_samples_registry() -> &'static Locked<HashMap<String, usize>> {
    static REGISTRY: Locked<HashMap<String, usize>> = Locked::new();
    &REGISTRY
}

/// Declares how many samples `channel`'s publishers may loan in parallel.
///
/// Like [`declare_channel_max_slice_len`], this is a property of the **channel**
/// and must be declared before the channel's ports are opened. The first
/// declaration wins; a later, different one is logged and ignored.
pub fn declare_channel_max_loaned_samples(channel: &str, max_loaned_samples: usize) {
    max_loaned_samples_registry().with(|registry| {
        if let Some(&declared) = registry.get(channel) {
            if declared != max_loaned_samples {
                log::warn!(
                    "[transport] channel '{channel}': max_loaned_samples {max_loaned_samples} \
                     ignored, already declared as {declared}"
                );
            }
            return;
        }
        registry.insert(channel.to_owned(), max_loaned_samples);
    });
}

/// The publisher loan limit of `channel`'s publishers, read when its ports open.
pub(super) fn channel_max_loaned_samples(channel: &str) -> usize {
    max_loaned_samples_registry()
        .with(|registry| registry.get(channel).copied())
        .unwrap_or(DEFAULT_MAX_LOANED_SAMPLES)
}

/// Declared allocation policy of the channels this process opens, by channel.
fn allocation_policy_registry() -> &'static Locked<HashMap<String, AllocationPolicy>> {
    static REGISTRY: Locked<HashMap<String, AllocationPolicy>> = Locked::new();
    &REGISTRY
}

/// Declares how `channel`'s publishers grow.
///
/// Like [`declare_channel_max_slice_len`], this is a property of the **channel**
/// and must be declared before the channel's ports are opened. The first
/// declaration wins; a later, different one is logged and ignored.
pub fn declare_channel_allocation_policy(channel: &str, policy: AllocationPolicy) {
    allocation_policy_registry().with(|registry| {
        if let Some(&declared) = registry.get(channel) {
            if declared != policy {
                log::warn!(
                    "[transport] channel '{channel}': allocation policy {policy:?} ignored, \
                     already declared as {declared:?}"
                );
            }
            return;
        }
        registry.insert(channel.to_owned(), policy);
    });
}

/// The allocation policy of `channel`'s publishers, read when its ports open.
fn channel_allocation_policy(channel: &str) -> AllocationPolicy {
    allocation_policy_registry()
        .with(|registry| registry.get(channel).copied())
        .unwrap_or_default()
}

/// The iceoryx2 allocation strategy of `channel`'s publishers.
pub(super) fn channel_allocation_strategy(channel: &str) -> AllocationStrategy {
    channel_allocation_policy(channel).strategy()
}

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

/// The cell holding the process-wide iceoryx2 node.
///
/// A `Locked<Option<..>>` rather than a `Global`: a node owns state on the bus —
/// its `nodes/<id>/` directory and the `node_monitor*` files beside it — that
/// iceoryx2 removes when the node is dropped, and a cell nothing can empty would
/// hold that state until the process dies. See [`release_shared_node`].
fn node_slot() -> &'static Locked<Option<Result<Arc<IoxNode>, String>>> {
    static SLOT: Locked<Option<Result<Arc<IoxNode>, String>>> = Locked::new();
    &SLOT
}

/// Returns the **process-wide** iceoryx2 node, created on first use.
pub(super) fn shared_node() -> Result<Arc<IoxNode>, RpcError> {
    node_slot()
        .with(|slot| {
            slot.get_or_insert_with(|| {
                let config = crate::config::build_iceoryx2_config();
                NodeBuilder::new()
                    .config(&config)
                    .create::<Iox>()
                    .map(Arc::new)
                    .map_err(|e| format!("{e:?}"))
            })
            .clone()
        })
        .map_err(|e| RpcError::TransportError(format!("node creation: {e}")))
}

/// Drops the process-wide node, releasing the state it owns on the bus.
///
/// Called at shutdown, **after** the dispatch threads are joined and the cached
/// ports released: a node that outlives its ports cannot be released, and
/// iceoryx2 removes `nodes/<id>/` and its `node_monitor*` files only when the
/// last reference to the node goes away. Without this, every clean exit left one
/// node behind per run — state that the *next* process reaps, and that no
/// unprivileged one could even delete before the DACL fix.
///
/// Idempotent. A later `shared_node` would create a fresh node, which is
/// deliberate: the cell is a cache, not a lease.
///
/// Returns whether a node was actually released.
pub fn release_shared_node() -> bool {
    node_slot().with(|slot| slot.take().is_some())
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

/// Reaps the resources iceoryx2 left behind by processes that are gone.
pub fn cleanup_dead_nodes() -> u64 {
    let mut config = crate::config::build_iceoryx2_config();
    config.global.node.cleanup_dead_nodes_on_creation = false;

    let Ok(node) = iceoryx2::node::NodeBuilder::new()
        .config(&config)
        .create::<Iox>()
    else {
        return 0;
    };
    let state = node.try_cleanup_dead_nodes();

    if state.failed_cleanups > 0 {
        log::warn!(
            "[ice-rpc] {} dead node(s) could not be reaped, {} reaped \
             (insufficient permissions, or another process is on it)",
            state.failed_cleanups,
            state.cleanups
        );
    }

    state.cleanups
}

/// Reaps the `iox2_*.shm_state` markers iceoryx2 left behind on this machine.
///
/// `iceoryx2-pal-posix` emulates `shm_open` with memory-mapped files and keeps
/// one `<segment>.shm_state` marker per segment. The marker is deleted by
/// `shm_unlink` when a process releases its last reference, which is why a
/// process that is **killed** rather than exiting leaves it behind: the segment
/// is gone, the marker stays. [`cleanup_dead_nodes`] cannot reach those markers —
/// it removes the *service and port tags* of a dead node, never the dynamic
/// storage of an event service — and nothing ages them out, so they accumulate,
/// one per event service and per killed run.
///
/// This sweep is the missing half. `SharedMemory::list()` enumerates the markers
/// and `SharedMemory::does_exist()` answers, for each name, whether its segment is
/// still mapped. On Windows that call **is** the test: `shm_open` unlinks a name
/// it cannot open, which is exactly the orphan case — "the segment is gone, the
/// marker stays". Elsewhere it is a harmless no-op.
///
/// The primitive is iceoryx2's own, so it carries the assumption iceoryx2 makes
/// elsewhere: the state belongs to the current user, and a mapping owned by
/// another account may fail to open and lose its marker with it. That is why the
/// sweep runs at provider startup rather than in a shared or privileged context,
/// and why it is a one-shot before anything is created — the only race left is
/// another process that has written its marker but not yet its mapping.
///
/// # Returns
/// Number of markers removed.
pub fn sweep_orphan_shm_markers() -> usize {
    use iceoryx2_bb_posix::shared_memory::SharedMemory;

    let names = SharedMemory::list();
    let before = names.len();

    for name in &names {
        // Ignored on purpose: the wanted effect is the unlink done by `does_exist`.
        let _ = SharedMemory::does_exist(name);
    }

    before.saturating_sub(SharedMemory::list().len())
}

/// A payload the transport can encode with its rkyv strategy.
///
/// The strategy — `to_bytes_in` into the caller's [`AlignedVec`](rkyv::util::AlignedVec),
/// with rkyv's `ArenaHandle` allocator and `Share` sharing — is the wire
/// framing, and it used to be spelled as a `where` clause at every call site
/// that framed a response. It is written once, here: a change of strategy then
/// touches this file alone, and a caller states the property it needs instead
/// of repeating the machinery.
///
/// Implemented for every type rkyv can serialize that way, `WireEvent<T, E>`
/// and the bare `RpcError` included.
pub trait WireEncode {
    /// Encodes `self` into `scratch`, returning the buffer with the payload.
    fn to_wire_bytes(
        &self,
        scratch: rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>,
    ) -> Result<rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error>;
}

impl<T> WireEncode for T
where
    for<'a> T: rkyv::Serialize<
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
    fn to_wire_bytes(
        &self,
        scratch: rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>,
    ) -> Result<rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> {
        rkyv::api::high::to_bytes_in(self, scratch)
    }
}

/// A payload the transport can decode with [`decode_aligned`].
///
/// Same purpose as [`WireEncode`] for the receiving side: the archived type,
/// its `Deserialize` and its `CheckBytes` bounds are named once, so a signature
/// that decodes a response carries `WireEvent<T, E>: WireDecode` instead of the
/// three-line expansion.
pub trait WireDecode: Sized {
    /// Decodes one payload, in place when it is already aligned.
    fn from_wire_bytes(bytes: &[u8]) -> Result<Self, rkyv::rancor::Error>;
}

impl<T> WireDecode for T
where
    T: rkyv::Archive,
    <T as rkyv::Archive>::Archived:
        rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <T as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
{
    fn from_wire_bytes(bytes: &[u8]) -> Result<Self, rkyv::rancor::Error> {
        if is_sample_aligned(bytes) {
            return rkyv::from_bytes::<T, rkyv::rancor::Error>(bytes);
        }

        // The alignment of the buffer follows the one the transport requests.
        let mut aligned =
            rkyv::util::AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        rkyv::from_bytes::<T, rkyv::rancor::Error>(&aligned)
    }
}

/// Decodes a rkyv payload, in place when the payload is already aligned.
///
/// A sample payload is aligned by construction — `PAYLOAD_ALIGNMENT` is the
/// alignment `rkyv::to_bytes` produces — so the common path needs neither a
/// second buffer nor a copy. `benches/hot_path.rs` measures 45.6 ns per call
/// against 1.2 ns when the copy is skipped.
///
/// The copy stays for the callers that cannot promise the alignment (a payload
/// built by hand, a buffer read outside the transport):
/// [`rkyv::from_bytes`] rejects a slice whose address does not satisfy the
/// alignment of the root type, so the two paths are not interchangeable.
///
/// The bounds live on [`WireDecode`], implemented for every type rkyv can
/// decode that way.
pub fn decode_aligned<T: WireDecode>(bytes: &[u8]) -> Result<T, rkyv::rancor::Error> {
    T::from_wire_bytes(bytes)
}

/// Whether `bytes` starts on the alignment the transport guarantees a sample.
fn is_sample_aligned(bytes: &[u8]) -> bool {
    (bytes.as_ptr() as usize).is_multiple_of(PAYLOAD_ALIGNMENT)
}

#[cfg(test)]
mod tests {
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
    fn an_undeclared_channel_uses_the_default_loan_limit() {
        assert_eq!(
            channel_max_loaned_samples("UnitTestLoansNeverDeclared"),
            DEFAULT_MAX_LOANED_SAMPLES
        );
    }

    #[test]
    fn a_channel_declares_its_loan_limit_once() {
        // The registry is process-wide: the name is unique to this test.
        declare_channel_max_loaned_samples("UnitTestLoansDeclared", 8);
        assert_eq!(channel_max_loaned_samples("UnitTestLoansDeclared"), 8);

        // The first declaration wins: a different later value is ignored.
        declare_channel_max_loaned_samples("UnitTestLoansDeclared", 16);
        assert_eq!(channel_max_loaned_samples("UnitTestLoansDeclared"), 8);
    }

    #[test]
    fn a_channel_declares_its_slice_length_once() {
        // The registry is process-wide: the names are unique to this test.
        declare_channel_max_slice_len("UnitTestSliceDeclared", 4096);
        assert_eq!(channel_max_slice_len("UnitTestSliceDeclared"), 4096);

        // The first declaration wins: a different later value is ignored.
        declare_channel_max_slice_len("UnitTestSliceDeclared", 8192);
        assert_eq!(channel_max_slice_len("UnitTestSliceDeclared"), 4096);

        // Re-declaring the same value is not a conflict either.
        declare_channel_max_slice_len("UnitTestSliceDeclared", 4096);
        assert_eq!(channel_max_slice_len("UnitTestSliceDeclared"), 4096);
    }

    #[test]
    fn an_undeclared_channel_falls_back_to_the_default_slice_length() {
        assert_eq!(
            channel_max_slice_len("UnitTestSliceNeverDeclared"),
            DEFAULT_MAX_SLICE_LEN
        );
    }

    #[test]
    fn an_undeclared_channel_grows_by_default() {
        assert_eq!(
            channel_allocation_policy("UnitTestPolicyNeverDeclared"),
            AllocationPolicy::Grow
        );
    }

    #[test]
    fn a_channel_declares_its_allocation_policy_once() {
        // The registry is process-wide: the name is unique to this test.
        declare_channel_allocation_policy("UnitTestPolicyDeclared", AllocationPolicy::Fixed);
        assert_eq!(
            channel_allocation_policy("UnitTestPolicyDeclared"),
            AllocationPolicy::Fixed
        );

        // The first declaration wins: a different later value is ignored.
        declare_channel_allocation_policy("UnitTestPolicyDeclared", AllocationPolicy::Grow);
        assert_eq!(
            channel_allocation_policy("UnitTestPolicyDeclared"),
            AllocationPolicy::Fixed
        );
    }

    #[test]
    fn the_allocation_policies_map_to_the_iceoryx2_strategies() {
        assert_eq!(
            AllocationPolicy::Grow.strategy(),
            AllocationStrategy::PowerOfTwo,
            "grow lets the publisher accept a payload larger than the initial slice"
        );
        assert_eq!(
            AllocationPolicy::Fixed.strategy(),
            AllocationStrategy::Static,
            "fixed makes the initial slice length a hard cap"
        );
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
