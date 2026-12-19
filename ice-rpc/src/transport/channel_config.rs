//! Per-channel publisher configuration declared by the generated code.
//!
//! [`ChannelConfig`] groups the three values a channel declares before its ports
//! are opened — initial slice length, publisher loan limit and allocation policy
//! — in one process-wide registry, so the generated provider and consumer cannot
//! drift apart.

use std::collections::HashMap;

use iceoryx2::prelude::AllocationStrategy;

use super::tuning::{DEFAULT_MAX_LOANED_SAMPLES, DEFAULT_MAX_SLICE_LEN};
use crate::global::Locked;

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

/// Publisher configuration of one **channel**.
///
/// Every service sharing a channel must declare the same values; the first
/// declaration wins and a later, different one is logged and ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChannelConfig {
    /// Initial slice length of the channel's publishers, in payload elements.
    pub max_slice_len: usize,
    /// Maximum number of samples a publisher may loan in parallel.
    pub max_loaned_samples: usize,
    /// How the publishers grow when a payload exceeds `max_slice_len`.
    pub allocation_policy: AllocationPolicy,
}

impl ChannelConfig {
    /// Builds a channel configuration.
    #[must_use]
    pub const fn new(
        max_slice_len: usize,
        max_loaned_samples: usize,
        allocation_policy: AllocationPolicy,
    ) -> Self {
        Self {
            max_slice_len,
            max_loaned_samples,
            allocation_policy,
        }
    }
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            max_slice_len: DEFAULT_MAX_SLICE_LEN,
            max_loaned_samples: DEFAULT_MAX_LOANED_SAMPLES,
            allocation_policy: AllocationPolicy::default(),
        }
    }
}

/// Declared publisher configurations of the channels this process opens, by channel.
fn channel_config_registry() -> &'static Locked<HashMap<String, ChannelConfig>> {
    static REGISTRY: Locked<HashMap<String, ChannelConfig>> = Locked::new();
    &REGISTRY
}

/// Declares the publisher configuration of `channel`.
///
/// The generated provider and consumer call this once, before the channel's
/// ports are opened — the values are properties of the **channel**, not of a
/// call, so they do not travel through the call path. The first declaration
/// wins; a later, different one is logged and ignored.
pub fn declare_channel(channel: &str, config: ChannelConfig) {
    channel_config_registry().with(|registry| {
        if let Some(&declared) = registry.get(channel) {
            if declared != config {
                log::warn!(
                    "[transport] channel '{channel}': configuration {config:?} ignored, \
                     already declared as {declared:?}"
                );
            }
            return;
        }
        registry.insert(channel.to_owned(), config);
    });
}

/// The declared configuration of `channel`, or the runtime default.
fn channel_config(channel: &str) -> ChannelConfig {
    channel_config_registry()
        .with(|registry| registry.get(channel).copied())
        .unwrap_or_default()
}

/// The initial slice length of `channel`'s publishers, read when its ports open.
pub(super) fn channel_max_slice_len(channel: &str) -> usize {
    channel_config(channel).max_slice_len
}

/// The publisher loan limit of `channel`'s publishers, read when its ports open.
pub(super) fn channel_max_loaned_samples(channel: &str) -> usize {
    channel_config(channel).max_loaned_samples
}

/// The iceoryx2 allocation strategy of `channel`'s publishers.
pub(super) fn channel_allocation_strategy(channel: &str) -> AllocationStrategy {
    channel_config(channel).allocation_policy.strategy()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_undeclared_channel_uses_the_defaults() {
        let config = channel_config("UnitTestNeverDeclared");
        assert_eq!(config.max_slice_len, DEFAULT_MAX_SLICE_LEN);
        assert_eq!(config.max_loaned_samples, DEFAULT_MAX_LOANED_SAMPLES);
        assert_eq!(config.allocation_policy, AllocationPolicy::Grow);
    }

    #[test]
    fn a_channel_declares_its_configuration_once() {
        // The registry is process-wide: the name is unique to this test.
        let declared = ChannelConfig::new(4096, 8, AllocationPolicy::Fixed);
        declare_channel("UnitTestDeclared", declared);
        assert_eq!(channel_config("UnitTestDeclared"), declared);

        // The first declaration wins: a different later one is ignored.
        declare_channel(
            "UnitTestDeclared",
            ChannelConfig::new(8192, 16, AllocationPolicy::Grow),
        );
        assert_eq!(channel_config("UnitTestDeclared"), declared);

        // Re-declaring the same value is not a conflict either.
        declare_channel("UnitTestDeclared", declared);
        assert_eq!(channel_config("UnitTestDeclared"), declared);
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
}
