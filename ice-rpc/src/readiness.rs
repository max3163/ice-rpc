//! Service readiness: a typed, instantaneous view of how far a service is from
//! serving, plus an opt-in bounded wait.
//!
//! [`ServiceLocator::initialize_all`](crate::ServiceLocator::initialize_all)
//! remains the single initialization path. Readiness is the **observation** of
//! its outcome, never a second initialization: a caller can ask at any time
//! what the locator knows about a service, and can wait, with a deadline it
//! chooses, for a service that is provided by another process.
//!
//! # States
//!
//! | State | Meaning |
//! |---|---|
//! | `Unregistered` | no provider channel yet, or the service is absent from the channel manifest |
//! | `Registered` | known locally but not serving yet, or the manifest is present with no publisher yet |
//! | `Ready` | initialized **and** served: the manifest lists this service at this version, with a publisher |
//! | `Failed` | `init()` returned `false` |
//!
//! # Where the answer comes from
//!
//! - a **provider** proxy checks its own `init()` outcome and whether its
//!   channel is visible (`is_provider_connected`);
//! - a **consumer** proxy reads the **channel manifest** the provider writes as
//!   iceoryx2 service attributes on `{group}_resp` when it creates the response
//!   service. `Ready` means the response service exists, has a publisher, and
//!   lists this exact `(service name, version)`.
//!
//! A response service without a valid manifest is refused with
//! [`RpcError::ProtocolMismatch`] — there is no legacy fallback. A group is owned
//! by one provider process, so the manifest lists exactly the services that
//! provider registered. The manifest says nothing about the provider's business
//! state beyond a successful `init()`.

use std::fmt;
use std::time::Duration;

use crate::RpcError;
use crate::service_traits::ServiceNamed;

/// Delay before the first retry of [`ServiceLocator::wait_until_ready`](crate::ServiceLocator::wait_until_ready).
pub(crate) const READINESS_BACKOFF_START: Duration = Duration::from_millis(10);

/// Upper bound of the exponential backoff between two readiness probes.
pub(crate) const READINESS_BACKOFF_MAX: Duration = Duration::from_millis(100);

/// Point-in-time state of one service, as seen by this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceState {
    /// Nothing is known locally and no provider is visible on the channel.
    Unregistered,
    /// Known locally, but not serving yet: `init()` has not run, or the channel
    /// is not visible yet.
    Registered,
    /// Initialized and a provider is visible on the service's channel.
    Ready,
    /// `init()` returned `false`.
    Failed,
}

impl ServiceState {
    /// Returns `true` for [`Self::Ready`], the only state a caller can use.
    #[must_use]
    pub fn is_ready(self) -> bool {
        matches!(self, Self::Ready)
    }

    /// Encodes the state for the locator's per-entry `AtomicU8`.
    pub(crate) fn to_u8(self) -> u8 {
        match self {
            Self::Unregistered => 0,
            Self::Registered => 1,
            Self::Ready => 2,
            Self::Failed => 3,
        }
    }

    /// Decodes a state written by [`Self::to_u8`].
    ///
    /// An unknown discriminant can only come from a corrupted entry and is read
    /// as `Unregistered`, the most conservative answer.
    pub(crate) fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Registered,
            2 => Self::Ready,
            3 => Self::Failed,
            _ => Self::Unregistered,
        }
    }
}

impl fmt::Display for ServiceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Unregistered => "unregistered",
            Self::Registered => "registered",
            Self::Ready => "ready",
            Self::Failed => "failed",
        };
        f.write_str(label)
    }
}

/// Why [`ServiceLocator::wait_until_ready`](crate::ServiceLocator::wait_until_ready)
/// did not observe a ready service.
#[derive(Debug, Clone)]
pub enum ReadinessError {
    /// No view of the service is linked into this binary.
    UnknownService(&'static str),
    /// The local initialization failed: deterministic, so there is nothing to
    /// wait for.
    Failed {
        /// Logical name of the service.
        service: &'static str,
        /// Short explanation of the failure.
        reason: String,
    },
    /// The deadline elapsed; `last` is the last state observed.
    Timeout {
        /// Logical name of the service.
        service: &'static str,
        /// Last state the probe reported before the deadline.
        last: ServiceState,
    },
    /// The probe itself failed (the channel exists but cannot be opened).
    Probe(RpcError),
}

impl fmt::Display for ReadinessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownService(service) => {
                write!(f, "service '{service}' is not linked into this binary")
            }
            Self::Failed { service, reason } => {
                write!(f, "service '{service}' failed to initialize: {reason}")
            }
            Self::Timeout { service, last } => {
                write!(f, "service '{service}' is not ready (last state: {last})")
            }
            Self::Probe(error) => write!(f, "readiness probe failed: {error}"),
        }
    }
}

impl std::error::Error for ReadinessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Probe(error) => Some(error),
            _ => None,
        }
    }
}

/// Instantaneous readiness probe, generated by `#[service]` on each proxy.
///
/// The method **does not wait**: it reports what is observable right now. The
/// retry loop, the backoff and the deadline belong to
/// [`ServiceLocator::wait_until_ready`](crate::ServiceLocator::wait_until_ready),
/// so every service shares one policy and no implementation reimplements it.
///
/// The generated implementation delegates to [`provider_readiness`] or
/// [`consumer_readiness`]: the policy of what a channel observation means lives
/// here, not in the expansion.
///
/// # Errors
///
/// Returns the error of the underlying channel probe (see
/// [`is_provider_connected`](crate::is_provider_connected)) when the channel
/// exists but cannot be opened. That is a deployment problem, never folded into
/// `Unregistered`.
#[async_trait::async_trait]
pub trait ServiceReadiness: ServiceNamed + Send + Sync + 'static {
    /// Observes the service's state **without waiting**.
    async fn readiness(&self) -> Result<ServiceState, RpcError>;
}

/// Readiness of a **provider** proxy: `Registered` until `init()` succeeded,
/// then `Ready` once its channel is visible.
///
/// Called by the code generated by `#[service]`; not part of the public API.
#[doc(hidden)]
pub fn provider_readiness(initialized: bool, channel: &str) -> Result<ServiceState, RpcError> {
    if !initialized {
        return Ok(ServiceState::Registered);
    }
    if crate::transport::is_provider_connected(channel)? {
        Ok(ServiceState::Ready)
    } else {
        Ok(ServiceState::Registered)
    }
}

/// Readiness of a **consumer** proxy: the channel manifest names the services
/// the provider registered, so the verdict is per service and per version.
///
/// - no response service yet → `Unregistered` ;
/// - a response service without a valid manifest → [`RpcError::ProtocolMismatch`] ;
/// - a valid manifest with no publisher yet → `Registered` ;
/// - a publisher and `(service_name, service_version)` in the manifest → `Ready` ;
/// - a publisher and the service absent (or another version) → `Unregistered`.
///
/// Called by the code generated by `#[service]`; not part of the public API.
#[doc(hidden)]
pub fn consumer_readiness(
    channel: &str,
    service_name: &'static str,
    service_version: u16,
) -> Result<ServiceState, RpcError> {
    let Some(probe) = crate::transport::probe_channel(channel)? else {
        return Ok(ServiceState::Unregistered);
    };
    Ok(consumer_state(&probe, service_name, service_version))
}

/// Maps a channel probe to the consumer readiness state.
fn consumer_state(
    probe: &crate::transport::ChannelProbe,
    service_name: &str,
    service_version: u16,
) -> ServiceState {
    if probe.publishers == 0 {
        return ServiceState::Registered;
    }
    if probe.manifest.contains(service_name, service_version) {
        ServiceState::Ready
    } else {
        ServiceState::Unregistered
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_round_trips_through_its_wire_value() {
        let states = [
            ServiceState::Unregistered,
            ServiceState::Registered,
            ServiceState::Ready,
            ServiceState::Failed,
        ];
        for state in states {
            assert_eq!(ServiceState::from_u8(state.to_u8()), state);
        }
    }

    #[test]
    fn an_unknown_discriminant_reads_as_unregistered() {
        assert_eq!(ServiceState::from_u8(255), ServiceState::Unregistered);
    }

    #[test]
    fn only_ready_is_ready() {
        assert!(ServiceState::Ready.is_ready());
        assert!(!ServiceState::Unregistered.is_ready());
        assert!(!ServiceState::Registered.is_ready());
        assert!(!ServiceState::Failed.is_ready());
    }

    #[test]
    fn a_provider_that_is_not_initialized_is_only_registered() {
        let state = provider_readiness(false, "unused-channel").expect("no probe is made");
        assert_eq!(state, ServiceState::Registered);
    }

    #[test]
    fn errors_render_their_cause() {
        let error = ReadinessError::Timeout {
            service: "Database",
            last: ServiceState::Unregistered,
        };
        let message = error.to_string();
        assert!(message.contains("Database"), "{message}");
        assert!(message.contains("unregistered"), "{message}");
    }
}
