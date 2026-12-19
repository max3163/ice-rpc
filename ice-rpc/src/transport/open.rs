//! Opening an iceoryx2 service, and what its failure means.
//!
//! iceoryx2 records the **static configuration** of a service when it is created
//! — wire format, payload alignment, buffer sizes, port limits — and refuses to
//! open it later if a process asks for a different one. A process killed while it
//! held a service leaves the same kind of state behind. Both cases look like a
//! transport failure from the call site, and neither is one: retrying changes
//! nothing, and the raw `Debug` of the iceoryx2 error tells the reader nothing
//! about what to do.
//!
//! The two cases have **opposite** remedies, so this module tells them apart: a
//! configuration mismatch is fixed by aligning the participants'
//! `iceoryx2.toml`, leftover state by removing the iceoryx2 root path. Confusing
//! the two sends the reader to a purge that cannot help — the same divergent
//! configuration comes back on the next start.

use iceoryx2::prelude::*;
use iceoryx2::service::builder::event::{EventCreateError, EventOpenError, EventOpenOrCreateError};
use iceoryx2::service::builder::publish_subscribe::{
    Builder as PubSubBuilder, PublishSubscribeCreateError, PublishSubscribeOpenError,
    PublishSubscribeOpenOrCreateError,
};

use super::manifest::ChannelManifest;
use super::{
    Iox, IoxEvent, IoxNode, IoxPubSub, OPEN_RETRY_SLEEP, PAYLOAD_ALIGNMENT, RESPONSE_SUFFIX,
    transport_error,
};
use crate::CancellationToken;
use crate::types::{RpcError, RpcHeader};

/// Whether opening a service may create it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OpenMode {
    /// Transport side: create the service when no peer owns it yet.
    CreateOrOpen,
    /// Observer side: attach to an existing service, never create one.
    ReadOnly,
}

/// What to do when the peers disagree on a service's configuration.
///
/// The service limits have a compiled-in floor from `build_iceoryx2_config` and
/// can be raised by the deployment through the iceoryx2 configuration, so this
/// failure is a deployment concern, not leftover state — removing the iceoryx2
/// root path would not help, because the same divergent configuration comes back
/// on the next start.
const REMEDY_CONFIG: &str = "the effective iceoryx2 configuration of this process differs from the \
                             one recorded when the service was created: payload alignment, \
                             overflow behavior, buffer sizes or port limits. Every participant of \
                             this channel must resolve the same configuration (the same compiled-in \
                             floors and the same `[defaults.publish-subscribe]` overrides) and \
                             speak the same protocol version";

/// What to do when the bus state itself is unusable.
///
/// A process killed while it held the service leaves an entry iceoryx2 can no
/// longer reconcile. The configuration may be right, so restarting will not help
/// until the leftover state is removed.
const REMEDY_STALE: &str = "the iceoryx2 state on this machine was left behind by a process that \
                            was killed while it held this service. Once no process still runs, \
                            remove the iceoryx2 root path (the `root-path` of the effective \
                            `iceoryx2.toml`, or iceoryx2's default: C:\\Temp\\iceoryx2 on Windows, \
                            /tmp/iceoryx2 elsewhere)";

/// Builds the pub/sub definition of one direction of `channel`.
///
/// The definition is shared by the transport, the observers and the liveness
/// probe, so all of them open the very service the provider created: the wire
/// types, the user header, the alignment and the overflow behaviour stay
/// single-sourced here.
fn pub_sub_builder(
    node: &IoxNode,
    channel: &str,
    suffix: &str,
) -> Result<PubSubBuilder<[u8], RpcHeader, Iox>, RpcError> {
    let topic = format!("{channel}{suffix}");
    let name = ServiceName::new(&topic).map_err(|e| transport_error("service name", e))?;
    let alignment = Alignment::new(PAYLOAD_ALIGNMENT)
        .ok_or_else(|| RpcError::Internal("invalid payload alignment".to_string()))?;
    Ok(node
        .service_builder(&name)
        .publish_subscribe::<[u8]>()
        .user_header::<RpcHeader>()
        .payload_alignment(alignment)
        // Must stay false: enabled, the receiver overwrites its oldest sample.
        .enable_safe_overflow(false))
}

/// Opens the pub/sub service of one direction of `channel`.
///
/// The definition is shared by the transport and the observer, so an
/// out-of-band observer is guaranteed to attach to the very service the
/// transport created.
pub(super) fn open_service(
    node: &IoxNode,
    channel: &str,
    suffix: &str,
    mode: OpenMode,
) -> Result<IoxPubSub, RpcError> {
    let builder = pub_sub_builder(node, channel, suffix)?;

    match mode {
        OpenMode::CreateOrOpen => builder.open_or_create().map_err(|e| match e {
            PublishSubscribeOpenOrCreateError::PublishSubscribeOpenError(inner) => {
                pub_sub_open_error("open service", inner)
            }
            PublishSubscribeOpenOrCreateError::PublishSubscribeCreateError(inner) => {
                pub_sub_create_error("create service", inner)
            }
            PublishSubscribeOpenOrCreateError::SystemInFlux => system_in_flux("open service"),
        }),
        OpenMode::ReadOnly => builder
            .open()
            .map_err(|e| pub_sub_open_error("open service (read-only)", e)),
    }
}

/// How the provider obtained the response service of a channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ManifestAdoption {
    /// This process created the response service with its manifest.
    Created,
    /// An existing response service carried the exact expected manifest.
    Adopted,
}

/// Opens or creates the **response service** of a channel with its manifest.
///
/// This is the provider-only creation path: `_resp` is the channel's manifest,
/// so an existing service without a manifest or with a different one is a
/// protocol mismatch, never adopted silently. The manifest is written as
/// iceoryx2 service attributes, which consumers read in read-only mode.
pub(super) fn open_or_create_response_service(
    node: &IoxNode,
    channel: &str,
    manifest: &ChannelManifest,
) -> Result<(IoxPubSub, ManifestAdoption), RpcError> {
    match pub_sub_builder(node, channel, RESPONSE_SUFFIX)?.open() {
        Ok(service) => return adopt_response_service(channel, manifest, service),
        Err(PublishSubscribeOpenError::DoesNotExist) => {}
        Err(error) => return Err(pub_sub_open_error("open response service", error)),
    }

    let specifier = manifest
        .to_attributes()
        .map_err(|error| RpcError::ProtocolMismatch(format!("channel '{channel}': {error}")))?;
    let created =
        pub_sub_builder(node, channel, RESPONSE_SUFFIX)?.create_with_attributes(&specifier);
    match created {
        Ok(service) => Ok((service, ManifestAdoption::Created)),
        // Another process won the creation race: adopt it only if it carries
        // the exact manifest we expect.
        Err(
            PublishSubscribeCreateError::AlreadyExists
            | PublishSubscribeCreateError::IsBeingCreatedByAnotherInstance,
        ) => {
            let service = pub_sub_builder(node, channel, RESPONSE_SUFFIX)?
                .open()
                .map_err(|error| pub_sub_open_error("open response service", error))?;
            adopt_response_service(channel, manifest, service)
        }
        Err(error) => Err(pub_sub_create_error("create response service", error)),
    }
}

/// Verifies the manifest of an existing response service and returns it.
fn adopt_response_service(
    channel: &str,
    expected: &ChannelManifest,
    service: IoxPubSub,
) -> Result<(IoxPubSub, ManifestAdoption), RpcError> {
    check_response_manifest(channel, expected, service.attributes())?;
    Ok((service, ManifestAdoption::Adopted))
}

/// Compares the manifest carried by a response service with `expected`.
fn check_response_manifest(
    channel: &str,
    expected: &ChannelManifest,
    attributes: &AttributeSet,
) -> Result<(), RpcError> {
    let actual = ChannelManifest::from_attributes(attributes).map_err(|error| {
        RpcError::ProtocolMismatch(format!(
            "channel '{channel}': the response service exists but {error}; \
             expected '{expected}'. Restart all peers of the group together, or purge the \
             iceoryx2 state if the service was left over by a killed process",
            expected = expected.describe(),
        ))
    })?;
    if &actual != expected {
        return Err(RpcError::ProtocolMismatch(format!(
            "channel '{channel}': the response service was created with manifest '{actual}' \
             instead of '{expected}'; restart all peers of the group together",
            actual = actual.describe(),
            expected = expected.describe(),
        )));
    }
    Ok(())
}

/// Fails when a response service already exists for `channel` without the exact
/// manifest `expected`; succeeds when it does not exist yet or matches.
///
/// Used by the provider's startup preflight, before any channel thread is
/// spawned, so a manifest conflict fails `initialize_all` instead of silently
/// killing the channel thread.
pub(super) fn verify_response_manifest(
    node: &IoxNode,
    channel: &str,
    manifest: &ChannelManifest,
) -> Result<(), RpcError> {
    match open_existing_service(node, channel, RESPONSE_SUFFIX)? {
        Some(service) => check_response_manifest(channel, manifest, service.attributes()),
        None => Ok(()),
    }
}

/// Opens the pub/sub service of one direction of `channel`, **if it exists**.
///
/// Never creates it: `Ok(None)` is the ordinary "no process owns this service"
/// answer, not a failure. This is what a liveness probe uses, so asking whether
/// a provider is connected cannot itself make a channel appear on the bus.
pub(super) fn open_existing_service(
    node: &IoxNode,
    channel: &str,
    suffix: &str,
) -> Result<Option<IoxPubSub>, RpcError> {
    match pub_sub_builder(node, channel, suffix)?.open() {
        Ok(service) => Ok(Some(service)),
        Err(PublishSubscribeOpenError::DoesNotExist) => Ok(None),
        Err(e) => Err(pub_sub_open_error("open service (read-only)", e)),
    }
}

/// Opens an event service of `channel` only if it exists, never creating it.
pub(super) fn open_existing_event_service(
    node: &IoxNode,
    channel: &str,
    suffix: &str,
) -> Result<Option<IoxEvent>, RpcError> {
    let topic = format!("{channel}{suffix}");
    let name = ServiceName::new(&topic).map_err(|e| transport_error("service name", e))?;
    match node.service_builder(&name).event().open() {
        Ok(service) => Ok(Some(service)),
        Err(EventOpenError::DoesNotExist) => Ok(None),
        Err(error) => Err(event_open_error("open event service (read-only)", error)),
    }
}

/// Opens the event service used as a wake-up signal for `channel`.
pub(super) fn open_event_service(
    node: &IoxNode,
    channel: &str,
    suffix: &str,
    mode: OpenMode,
) -> Result<IoxEvent, RpcError> {
    let topic = format!("{channel}{suffix}");
    let name = ServiceName::new(&topic).map_err(|e| transport_error("service name", e))?;
    let builder = node.service_builder(&name).event();

    match mode {
        OpenMode::CreateOrOpen => builder.open_or_create().map_err(event_error),
        OpenMode::ReadOnly => builder
            .open()
            .map_err(|e| event_open_error("open event service (read-only)", e)),
    }
}

/// Retries `attempt_open` while it fails with a retryable error, until it
/// succeeds, the budget runs out, or `stop` is cancelled.
///
/// iceoryx2 classifies the transient races — `SystemInFlux`, and the
/// `InternalFailure` a concurrent create yields on Windows — as retryable; this
/// loop is what makes that true, for the provider opening on its own thread and
/// the consumer opening on its first call. A non-retryable failure returns at
/// once, remedy included, and a cancelled `stop` returns after the sleep in
/// progress.
pub(super) fn retry_open<T>(
    channel: &str,
    attempts: u32,
    stop: &CancellationToken,
    mut attempt_open: impl FnMut() -> Result<T, RpcError>,
) -> Result<T, RpcError> {
    let mut attempt = 0;
    loop {
        match attempt_open() {
            Ok(opened) => return Ok(opened),
            Err(e) if !e.is_retryable() || attempt >= attempts || stop.is_cancelled() => {
                return Err(e);
            }
            Err(e) => {
                attempt += 1;
                log::warn!(
                    "[transport] '{channel}': {e} — attempt {attempt}/{attempts}, retrying in {:?}",
                    OPEN_RETRY_SLEEP
                );
                std::thread::sleep(OPEN_RETRY_SLEEP);
            }
        }
    }
}

/// Whether the failure means "the peers disagree on this service's configuration".
///
/// The `Incompatible*` variants are the identity properties — wire types,
/// messaging pattern, overflow behavior. They are pinned protocol invariants, so
/// they can only differ between two builds that disagree on the protocol. The
/// `DoesNotSupportRequested*` variants are the capacity properties, which the
/// deployment now owns through the iceoryx2 configuration: they mean a peer
/// asked for more than the creator of the service had reserved.
fn is_config_mismatch(error: &PublishSubscribeOpenError) -> bool {
    use PublishSubscribeOpenError as E;
    matches!(
        error,
        E::IncompatibleTypes
            | E::IncompatibleMessagingPattern
            | E::IncompatibleAttributes
            | E::IncompatibleOverflowBehavior
            | E::DoesNotSupportRequestedMinBufferSize
            | E::DoesNotSupportRequestedMinHistorySize
            | E::DoesNotSupportRequestedMinSubscriberBorrowedSamples
            | E::DoesNotSupportRequestedAmountOfPublishers
            | E::DoesNotSupportRequestedAmountOfSubscribers
            | E::DoesNotSupportRequestedAmountOfNodes
    )
}

/// Whether the failure means "this machine holds state a killed process left".
///
/// The two variants are the ones describing state iceoryx2 can no longer
/// reconcile: resources missing or corrupted, and a creation that never finished
/// because its process died.
fn is_stale_state(error: &PublishSubscribeOpenError) -> bool {
    matches!(
        error,
        PublishSubscribeOpenError::ServiceInCorruptedState
            | PublishSubscribeOpenError::HangsInCreation
    )
}

/// Same question as [`is_stale_state`], for the creation side.
///
/// Creating a service never reports a configuration mismatch — the creator
/// defines the configuration — so only leftover state can fail it.
fn is_stale_creation(error: &PublishSubscribeCreateError) -> bool {
    matches!(
        error,
        PublishSubscribeCreateError::ServiceInCorruptedState
            | PublishSubscribeCreateError::HangsInCreation
    )
}

/// Reports a pub/sub open failure: a configuration mismatch or leftover state is
/// a protocol mismatch, the rest is a transport failure.
fn pub_sub_open_error(context: &str, error: PublishSubscribeOpenError) -> RpcError {
    if is_config_mismatch(&error) {
        RpcError::ProtocolMismatch(format!("{context}: {error:?}. {REMEDY_CONFIG}"))
    } else if is_stale_state(&error) {
        RpcError::ProtocolMismatch(format!("{context}: {error:?}. {REMEDY_STALE}"))
    } else {
        transport_error(context, error)
    }
}

/// Reports a pub/sub creation failure, with the same split.
fn pub_sub_create_error(context: &str, error: PublishSubscribeCreateError) -> RpcError {
    if is_stale_creation(&error) {
        RpcError::ProtocolMismatch(format!("{context}: {error:?}. {REMEDY_STALE}"))
    } else {
        transport_error(context, error)
    }
}

/// Reports an event-service failure, with the same split.
fn event_error(error: EventOpenOrCreateError) -> RpcError {
    match error {
        EventOpenOrCreateError::EventOpenError(inner) => event_open_error("open event", inner),
        EventOpenOrCreateError::EventCreateError(inner) => {
            event_create_error("create event", inner)
        }
        EventOpenOrCreateError::SystemInFlux => system_in_flux("open event service"),
    }
}

/// Message for iceoryx2's `SystemInFlux`, which has two very different causes.
///
/// It stays a [`RpcError::TransportError`], hence retryable, because one of the
/// causes is genuinely transient: another process is creating or removing that
/// exact service at this instant, and the next attempt succeeds.
///
/// The other cause is not: a process that died while it held the service leaves
/// an entry iceoryx2 can no longer reconcile — the same shape as
/// `ServiceInCorruptedState` and `HangsInCreation`, which are already reported as
/// a [`RpcError::ProtocolMismatch`] with the remedy. A bare `SystemInFlux` in a
/// log leaves the reader to guess which of the two they have, and the case it
/// hides is the one that never resolves itself, so the message names both and
/// carries the remedy.
fn system_in_flux(context: &str) -> RpcError {
    RpcError::TransportError(format!(
        "{context}: SystemInFlux. Either another process is creating or removing this service \
         right now, in which case retrying works, or the state is left over from a process that \
         died while it held it, in which case retrying cannot help and this persists: {REMEDY_STALE}"
    ))
}

/// Reports an event-service creation failure, with the same split.
fn event_create_error(context: &str, error: EventCreateError) -> RpcError {
    if matches!(error, EventCreateError::ServiceInCorruptedState) {
        RpcError::ProtocolMismatch(format!("{context}: {error:?}. {REMEDY_STALE}"))
    } else {
        transport_error(context, error)
    }
}

/// Reports an event-service open failure, with the same split.
fn event_open_error(context: &str, error: EventOpenError) -> RpcError {
    use EventOpenError as E;
    let config_mismatch = matches!(
        error,
        E::IncompatibleMessagingPattern
            | E::IncompatibleAttributes
            | E::IncompatibleDeadline
            | E::IncompatibleNotifierCreatedEvent
            | E::IncompatibleNotifierDroppedEvent
            | E::IncompatibleNotifierDeadEvent
            | E::DoesNotSupportRequestedAmountOfNotifiers
            | E::DoesNotSupportRequestedAmountOfListeners
            | E::DoesNotSupportRequestedMaxEventId
            | E::DoesNotSupportRequestedAmountOfNodes
    );

    if config_mismatch {
        RpcError::ProtocolMismatch(format!("{context}: {error:?}. {REMEDY_CONFIG}"))
    } else if matches!(error, E::ServiceInCorruptedState | E::HangsInCreation) {
        RpcError::ProtocolMismatch(format!("{context}: {error:?}. {REMEDY_STALE}"))
    } else {
        transport_error(context, error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceoryx2::service::builder::event::EventOpenError;
    use iceoryx2::service::builder::publish_subscribe::PublishSubscribeOpenError;

    /// A service whose recorded configuration is not the requested one is a
    /// protocol mismatch whose remedy is a shared configuration — not a purge.
    #[test]
    fn a_configuration_mismatch_is_reported_as_a_protocol_mismatch() {
        for error in [
            PublishSubscribeOpenError::IncompatibleTypes,
            PublishSubscribeOpenError::IncompatibleOverflowBehavior,
            PublishSubscribeOpenError::DoesNotSupportRequestedMinBufferSize,
            PublishSubscribeOpenError::DoesNotSupportRequestedAmountOfPublishers,
        ] {
            let mapped = pub_sub_open_error("open service", error);
            assert!(
                matches!(&mapped, RpcError::ProtocolMismatch(_)),
                "{mapped:?}"
            );
            assert!(
                !mapped.is_retryable(),
                "no retry fixes a configuration mismatch"
            );
            let text = mapped.to_string();
            assert!(text.contains("configuration"), "{text}");
            assert!(
                !text.contains("root path"),
                "a config mismatch is not fixed by a purge: {text}"
            );
        }
    }

    /// State left behind by a killed process is also a protocol mismatch, but its
    /// remedy is the purge of the iceoryx2 root path.
    #[test]
    fn stale_state_is_reported_with_the_purge_remedy() {
        for error in [
            PublishSubscribeOpenError::ServiceInCorruptedState,
            PublishSubscribeOpenError::HangsInCreation,
        ] {
            let mapped = pub_sub_open_error("open service", error);
            assert!(
                matches!(&mapped, RpcError::ProtocolMismatch(_)),
                "{mapped:?}"
            );
            assert!(!mapped.is_retryable(), "no retry fixes stale state");
            assert!(mapped.to_string().contains("root path"), "{mapped}");
        }
    }

    /// Everything else stays a transport failure, so the retry policy of the
    /// caller does not change for a genuinely transient error.
    #[test]
    fn another_open_failure_stays_a_transport_error() {
        let mapped = pub_sub_open_error("open service", PublishSubscribeOpenError::DoesNotExist);
        assert!(matches!(&mapped, RpcError::TransportError(_)), "{mapped:?}");
        assert!(mapped.is_retryable());
    }

    /// `SystemInFlux` covers both a concurrent create and left-over state: it
    /// must stay retryable for the first, and say what to do about the second.
    #[test]
    fn system_in_flux_names_both_of_its_causes() {
        let mapped = system_in_flux("open service");

        assert!(matches!(&mapped, RpcError::TransportError(_)), "{mapped:?}");
        assert!(
            mapped.is_retryable(),
            "a concurrent create is transient, so the retry policy must not change"
        );

        let text = mapped.to_string();
        assert!(text.contains("retrying works"), "{text}");
        assert!(
            text.contains("root path"),
            "the persistent case must carry the remedy: {text}"
        );
    }

    /// The event services (the wake-up channels) are classified the same way.
    #[test]
    fn the_event_side_is_classified_too() {
        let stale = event_open_error(
            "open event",
            EventOpenError::IncompatibleNotifierCreatedEvent,
        );
        assert!(matches!(&stale, RpcError::ProtocolMismatch(_)), "{stale:?}");

        let transient = event_open_error("open event", EventOpenError::DoesNotExist);
        assert!(
            matches!(&transient, RpcError::TransportError(_)),
            "{transient:?}"
        );
    }

    /// The open-or-create dispatch must route each cause to its own classifier,
    /// whichever half of the pair iceoryx2 reported.
    #[test]
    fn the_open_or_create_event_error_is_dispatched_by_cause() {
        let opened = event_error(EventOpenOrCreateError::EventOpenError(
            EventOpenError::DoesNotExist,
        ));
        assert!(matches!(&opened, RpcError::TransportError(_)), "{opened:?}");

        let created = event_error(EventOpenOrCreateError::EventCreateError(
            EventCreateError::ServiceInCorruptedState,
        ));
        assert!(
            matches!(&created, RpcError::ProtocolMismatch(_)),
            "{created:?}"
        );
        assert!(created.to_string().contains("root path"), "{created}");

        let flux = event_error(EventOpenOrCreateError::SystemInFlux);
        assert!(matches!(&flux, RpcError::TransportError(_)), "{flux:?}");
        assert!(flux.is_retryable(), "a concurrent create is transient");
    }

    /// Creating a service never reports a configuration mismatch — the creator
    /// defines the configuration — so only leftover state is a protocol mismatch
    /// and everything else stays a transport failure.
    #[test]
    fn a_creation_failure_only_blames_the_peers_for_stale_state() {
        let stale = pub_sub_create_error(
            "create service",
            PublishSubscribeCreateError::ServiceInCorruptedState,
        );
        assert!(matches!(&stale, RpcError::ProtocolMismatch(_)), "{stale:?}");
        assert!(stale.to_string().contains("root path"), "{stale}");

        let transient = pub_sub_create_error(
            "create service",
            PublishSubscribeCreateError::InsufficientPermissions,
        );
        assert!(
            matches!(&transient, RpcError::TransportError(_)),
            "{transient:?}"
        );

        // The event side has the same split.
        let event_stale =
            event_create_error("create event", EventCreateError::ServiceInCorruptedState);
        assert!(
            matches!(&event_stale, RpcError::ProtocolMismatch(_)),
            "{event_stale:?}"
        );
        assert!(
            event_stale.to_string().contains("root path"),
            "{event_stale}"
        );

        let event_transient =
            event_create_error("create event", EventCreateError::InsufficientPermissions);
        assert!(
            matches!(&event_transient, RpcError::TransportError(_)),
            "{event_transient:?}"
        );
    }

    /// A token nobody cancelled: the retries run their course.
    fn running() -> CancellationToken {
        CancellationToken::new()
    }

    /// The race `SystemInFlux` describes is transient: it must be retried, and
    /// the loop must return what the successful attempt produced.
    #[test]
    fn a_retryable_open_failure_is_retried_until_it_succeeds() {
        let mut attempts = 0;
        let opened = retry_open("chan", 5, &running(), || {
            attempts += 1;
            if attempts < 3 {
                Err(RpcError::TransportError("SystemInFlux".to_string()))
            } else {
                Ok(attempts)
            }
        });

        assert_eq!(opened.unwrap(), 3);
        assert_eq!(attempts, 3, "two failures then one success");
    }

    /// A service left behind by another build cannot be fixed by retrying: the
    /// caller must get the error — and the remedy it carries — immediately.
    #[test]
    fn a_stale_open_failure_is_not_retried() {
        let mut attempts = 0;
        let opened = retry_open::<()>("chan", 5, &running(), || {
            attempts += 1;
            Err(RpcError::ProtocolMismatch("stale service".to_string()))
        });

        assert!(opened.is_err());
        assert_eq!(attempts, 1, "not one wasted attempt on a stale service");
    }

    /// The budget is a budget: it is spent, then the error comes out.
    #[test]
    fn the_retry_budget_is_finite() {
        let mut attempts = 0;
        let opened = retry_open::<()>("chan", 2, &running(), || {
            attempts += 1;
            Err(RpcError::TransportError("SystemInFlux".to_string()))
        });

        assert!(matches!(opened, Err(RpcError::TransportError(_))));
        assert_eq!(attempts, 3, "the first attempt plus the two retries");
    }

    /// A shutdown request ends the wait at once: the worst case of a Ctrl+C is
    /// the sleep in progress, not the whole budget.
    #[test]
    fn a_cancelled_shutdown_stops_the_retries() {
        let stop = CancellationToken::new();
        stop.cancel();

        let mut attempts = 0;
        let opened = retry_open::<()>("chan", 5, &stop, || {
            attempts += 1;
            Err(RpcError::TransportError("SystemInFlux".to_string()))
        });

        assert!(opened.is_err());
        assert_eq!(attempts, 1, "a cancelled token stops before any retry");
    }

    /// A channel name unique to the test process and call.
    fn unique_channel(prefix: &str) -> String {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let index = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        format!("{prefix}{}x{index}", std::process::id())
    }

    /// A response service created without attributes is refused by both the
    /// provider and the consumer readiness probe.
    #[test]
    fn a_response_service_without_a_manifest_is_refused() {
        let node = crate::transport::shared_node().expect("shared node");
        let channel = unique_channel("UnitManifestMissing");
        let raw = pub_sub_builder(&node, &channel, RESPONSE_SUFFIX)
            .expect("builder")
            .create()
            .expect("create without attributes");

        let manifest = ChannelManifest::from_services([("Echo", 1)]).expect("valid manifest");
        let provider_error = open_or_create_response_service(&node, &channel, &manifest)
            .expect_err("the provider must refuse a service without a manifest");
        assert!(
            matches!(provider_error, RpcError::ProtocolMismatch(_)),
            "{provider_error:?}"
        );

        let consumer_error = crate::transport::probe_channel(&channel)
            .expect_err("the consumer must refuse a service without a manifest");
        assert!(
            matches!(consumer_error, RpcError::ProtocolMismatch(_)),
            "{consumer_error:?}"
        );
        drop(raw);
    }

    /// The provider creates the response service with its manifest, adopts it
    /// when the manifest matches, and refuses a different one.
    #[test]
    fn a_response_service_is_created_with_its_manifest_then_adopted() {
        let node = crate::transport::shared_node().expect("shared node");
        let channel = unique_channel("UnitManifestCreated");
        let manifest =
            ChannelManifest::from_services([("Echo", 1), ("Calc", 2)]).expect("valid manifest");

        let (service, adoption) = open_or_create_response_service(&node, &channel, &manifest)
            .expect("create with manifest");
        assert_eq!(adoption, ManifestAdoption::Created);
        verify_response_manifest(&node, &channel, &manifest).expect("manifest matches");

        let probe = crate::transport::probe_channel(&channel)
            .expect("probe answers")
            .expect("service exists");
        assert_eq!(probe.publishers, 0);
        assert!(probe.manifest.contains("Echo", 1));
        assert!(probe.manifest.contains("Calc", 2));
        assert!(!probe.manifest.contains("Echo", 2));

        let other = ChannelManifest::from_services([("Echo", 1)]).expect("valid manifest");
        let error = verify_response_manifest(&node, &channel, &other)
            .expect_err("a different manifest is refused");
        assert!(matches!(error, RpcError::ProtocolMismatch(_)), "{error:?}");
        let error = open_or_create_response_service(&node, &channel, &other)
            .expect_err("the provider refuses a different manifest");
        assert!(matches!(error, RpcError::ProtocolMismatch(_)), "{error:?}");

        let (second, adoption) = open_or_create_response_service(&node, &channel, &manifest)
            .expect("the same manifest is adopted");
        assert_eq!(adoption, ManifestAdoption::Adopted);
        drop(second);
        drop(service);
    }
}
