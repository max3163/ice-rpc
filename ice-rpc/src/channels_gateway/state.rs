//! Per-connection state of the Phoenix Channels gateway.
//!
//! One [`ConnectionState`] per WebSocket connection holds the joined topics and,
//! per topic, the calls in flight with their cancellation token. The gateway
//! never shares it between connections: a join limit or a cancel applies to the
//! client that asked for it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use trillium_channels::ChannelConn;

use crate::CancellationToken;

/// Calls in flight on one joined service topic.
#[derive(Default)]
struct TopicState {
    calls: HashMap<String, CancellationToken>,
}

/// The service topics joined on one WebSocket connection.
pub(super) struct ConnectionState {
    topics: Mutex<HashMap<String, TopicState>>,
    max_calls: usize,
    max_channels: usize,
}

impl ConnectionState {
    pub(super) fn new(max_calls: usize, max_channels: usize) -> Self {
        Self {
            topics: Mutex::new(HashMap::new()),
            max_calls: max_calls.max(1),
            max_channels: max_channels.max(1),
        }
    }

    /// Marks `topic` as joined, cancelling calls left by a previous join.
    ///
    /// Returns [`JoinError::Limit`] when the connection already holds
    /// `max_channels` topics and `topic` is a new one; a re-join of a topic the
    /// connection already holds resets it without consuming a slot.
    pub(super) fn join(&self, topic: &str) -> Result<(), JoinError> {
        let mut topics = self.lock();
        if !topics.contains_key(topic) && topics.len() >= self.max_channels {
            return Err(JoinError::Limit);
        }
        if let Some(previous) = topics.insert(topic.to_string(), TopicState::default()) {
            for (_, token) in previous.calls {
                token.cancel();
            }
        }
        Ok(())
    }

    /// Leaves `topic`, cancelling every call in flight on it.
    pub(super) fn leave(&self, topic: &str) {
        let removed = self.lock().remove(topic);
        if let Some(previous) = removed {
            for (_, token) in previous.calls {
                token.cancel();
            }
        }
    }

    pub(super) fn is_joined(&self, topic: &str) -> bool {
        self.lock().contains_key(topic)
    }

    pub(super) fn admit(
        &self,
        topic: &str,
        reference: &str,
    ) -> Result<CancellationToken, AdmissionError> {
        let mut topics = self.lock();
        let Some(state) = topics.get_mut(topic) else {
            return Err(AdmissionError::NotJoined);
        };
        if state.calls.len() >= self.max_calls {
            return Err(AdmissionError::Limit);
        }
        if state.calls.contains_key(reference) {
            return Err(AdmissionError::Duplicate);
        }
        let token = CancellationToken::new();
        state.calls.insert(reference.to_string(), token.clone());
        Ok(token)
    }

    pub(super) fn finish(&self, topic: &str, reference: &str) {
        let mut topics = self.lock();
        if let Some(state) = topics.get_mut(topic) {
            state.calls.remove(reference);
        }
    }

    pub(super) fn cancel(&self, topic: &str, reference: &str) {
        let mut topics = self.lock();
        let token = topics
            .get_mut(topic)
            .and_then(|state| state.calls.remove(reference));
        drop(topics);
        if let Some(token) = token {
            token.cancel();
        }
    }

    pub(super) fn shutdown(&self) {
        let mut topics = self.lock();
        for (_, state) in topics.drain() {
            for (_, token) in state.calls {
                token.cancel();
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, TopicState>> {
        self.topics
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Why a topic could not be joined on a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JoinError {
    Limit,
}

/// Why a call could not be admitted to a topic's call table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdmissionError {
    NotJoined,
    Limit,
    Duplicate,
}

/// Returns the per-connection call table stored by `ChannelHandler::connect`.
pub(super) fn connection_state(conn: &ChannelConn<'_>) -> Option<Arc<ConnectionState>> {
    conn.state::<Arc<ConnectionState>>().cloned()
}

#[cfg(test)]
mod tests;
