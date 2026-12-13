//! Wire vocabulary of the Phoenix Channels gateway.
//!
//! Everything the client sees is rendered or parsed here: the `call`/`stream`
//! payload, the topic and `ref` grammar, the fallback envelope and the stable
//! `E_*` codes. Routing and the per-connection state live in the parent module.

use serde_json::{Value, json};
use trillium_channels::{ChannelClient, ChannelEvent};

use crate::json::{JsonCallError, JsonResult, json_reply};

use super::ChannelsFallback;

/// Phoenix reserves this topic for its heartbeat.
pub(super) const RESERVED_TOPIC: &str = "phoenix";

pub(super) const E_UNAUTHORIZED: &str = "E_UNAUTHORIZED";
pub(super) const E_UNKNOWN_TOPIC: &str = "E_UNKNOWN_TOPIC";
pub(super) const E_UNKNOWN_SERVICE: &str = "E_UNKNOWN_SERVICE";
pub(super) const E_UNKNOWN_METHOD: &str = "E_UNKNOWN_METHOD";
pub(super) const E_INVALID_TOPIC: &str = "E_INVALID_TOPIC";
pub(super) const E_INVALID_ARGS: &str = "E_INVALID_ARGS";
pub(super) const E_INVALID_REF: &str = "E_INVALID_REF";
pub(super) const E_DUPLICATE_REF: &str = "E_DUPLICATE_REF";
pub(super) const E_NOT_JOINED: &str = "E_NOT_JOINED";
pub(super) const E_LIMIT: &str = "E_LIMIT";
pub(super) const E_CANCELLED: &str = "E_CANCELLED";
pub(super) const E_FALLBACK_UNAVAILABLE: &str = "E_FALLBACK_UNAVAILABLE";

/// A `call` or `stream` push, deserialized by borrowing the payload.
///
/// The service is named by the topic and the correlation id by the Phoenix
/// `ref`, so the payload only carries the method and its arguments. Deserializing
/// from `&Value` borrows the method and lets serde copy only `args`, which is
/// what the call has to own; the alternative — `from_value(payload.clone())` —
/// cloned the whole payload, unknown fields included.
#[derive(serde::Deserialize)]
struct CallRequestRef<'a> {
    #[serde(borrow)]
    method: &'a str,
    /// Optional W3C `traceparent` of the push, interpreted by the gateway.
    #[serde(default, borrow)]
    traceparent: Option<&'a str>,
    #[serde(default)]
    args: Value,
}

/// The owned form of a `call` or `stream` push.
pub(super) struct CallRequest {
    pub(super) method: String,
    pub(super) args: Value,
    /// Optional W3C `traceparent` of the push.
    ///
    /// The gateway interprets it before spawning the call, to parent the span of
    /// the push. It is owned because the payload borrow does not outlive the
    /// event moved into the spawned task.
    ///
    /// Without the `tracing` feature no span exists to adopt it, but the field is
    /// still parsed: the payload contract must not depend on a build feature.
    #[cfg_attr(not(feature = "tracing"), allow(dead_code))]
    pub(super) traceparent: Option<String>,
}

impl CallRequest {
    /// Parses and validates the payload of a `call` or `stream` push.
    pub(super) fn parse(payload: &Value) -> Result<Self, String> {
        // `&Value` is itself a `Deserializer`: the borrow reaches the method
        // string, and `args` is the only value copied out of the payload.
        let request: CallRequestRef<'_> = serde::Deserialize::deserialize(payload)
            .map_err(|error| format!("invalid call payload: {error}"))?;
        if request.method.is_empty() {
            return Err("method is required".to_string());
        }
        Ok(Self {
            method: request.method.to_owned(),
            args: request.args,
            traceparent: request.traceparent.map(str::to_owned),
        })
    }
}

/// Checks the topic accepted at join.
pub(super) fn valid_topic(topic: &str, max_len: usize) -> bool {
    !topic.is_empty() && topic.len() <= max_len
}

/// Checks the Phoenix reference accepted on the wire.
pub(super) fn valid_ref(reference: &str) -> bool {
    !reference.is_empty()
        && reference.len() <= 64
        && reference
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

/// Checks an origin against the exact-match allowlist.
pub(super) fn origin_allowed(origin: &str, allowed: &[String]) -> bool {
    allowed.iter().any(|candidate| candidate == origin)
}

/// Serializes the raw Phoenix envelope handed to a fallback service.
///
/// The fallback method takes a single `String`, so the gateway renders the
/// routing-relevant fields once: the topic and event that matched nothing, the
/// Phoenix ref that correlates the answer, and the payload it could not route.
pub(super) fn fallback_envelope(
    topic: &str,
    event: &str,
    reference: &str,
    payload: &Value,
) -> String {
    json!({
        "topic": topic,
        "event": event,
        "ref": reference,
        "payload": payload,
    })
    .to_string()
}

/// Builds the client-facing reason of an unusable fallback target.
pub(super) fn fallback_unavailable_message(fallback: &ChannelsFallback) -> String {
    format!(
        "the fallback service '{}' cannot answer with method '{}'",
        fallback.service(),
        fallback.method()
    )
}

/// Maps the JSON contract error onto the gateway's stable code.
///
/// The code comes from [`JsonCallError::code()`], the single table the JSON
/// contract owns. Only the message is borrowed here, so a Phoenix rejection
/// still renders the service text without formatting it into a new `String`.
pub(super) fn map_call_error(error: &JsonCallError) -> (&'static str, &str) {
    let message = match error {
        JsonCallError::InvalidArgs(message)
        | JsonCallError::Business(message)
        | JsonCallError::Transport(message) => message.as_str(),
    };
    (error.code(), message)
}

/// Answers a unary call with the shapes the JSON contract already publishes.
pub(super) async fn reply_unary(client: &ChannelClient, event: &ChannelEvent, result: JsonResult) {
    match result {
        Ok(outcome) => client.reply_ok(event, &json_reply(Some(Ok(outcome)))).await,
        Err(error) => {
            let (kind, message) = map_call_error(&error);
            client
                .reject(event, &json!({ "kind": kind, "message": message }))
                .await;
        }
    }
}

/// Sends the error of a `call` as a `phx_reply`.
pub(super) async fn reject_call(
    client: &ChannelClient,
    event: &ChannelEvent,
    kind: &str,
    message: &str,
) {
    client
        .reject(event, &json!({ "kind": kind, "message": message }))
        .await;
}

/// Sends the terminal error event of an acknowledged `stream`.
pub(super) async fn reject_stream(
    client: &ChannelClient,
    event: &ChannelEvent,
    reference: &str,
    kind: &str,
    message: &str,
) {
    let _ = client
        .send_event(event.build_reply(
            "error",
            &json!({ "ref": reference, "kind": kind, "message": message }),
        ))
        .await;
}

/// Pushes the best-effort `complete` that closes a cancelled stream.
pub(super) async fn complete_stream(client: &ChannelClient, event: &ChannelEvent, reference: &str) {
    let _ = client
        .send_event(event.build_reply("complete", &json!({ "ref": reference })))
        .await;
}

/// Builds the `next` payload `{ "ref": reference, "data": … }`, moving `data`
/// instead of letting `json!` deep-clone the event value.
pub(super) fn next_event(reference: &str, data: Value) -> Value {
    let mut payload = serde_json::Map::with_capacity(2);
    payload.insert("ref".to_owned(), Value::String(reference.to_owned()));
    payload.insert("data".to_owned(), data);
    Value::Object(payload)
}

#[cfg(test)]
mod tests;
