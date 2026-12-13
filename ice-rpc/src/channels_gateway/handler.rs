//! Routing of one Phoenix channel: join, `call`, `stream`, `cancel`.
//!
//! The handler owns no per-connection state: it reads the configuration and the
//! invoker registry it was built with, and takes the connection's
//! [`ConnectionState`] from the `trillium-channels` connection state on every
//! event.

use std::sync::Arc;

use serde_json::{Value, json};
use trillium_channels::{ChannelClient, ChannelConn, ChannelEvent, ChannelHandler};

use crate::CancellationToken;
use crate::gateway_registry::JsonInvokerRegistry;
use crate::json::{JsonEventSink, JsonInvoker, JsonStreamEvent, first_json};
#[cfg(feature = "tracing")]
use tracing::Instrument as _;

use super::protocol::{
    CallRequest, E_CANCELLED, E_DUPLICATE_REF, E_FALLBACK_UNAVAILABLE, E_INVALID_ARGS,
    E_INVALID_REF, E_INVALID_TOPIC, E_LIMIT, E_NOT_JOINED, E_UNAUTHORIZED, E_UNKNOWN_METHOD,
    E_UNKNOWN_SERVICE, E_UNKNOWN_TOPIC, RESERVED_TOPIC, complete_stream, fallback_envelope,
    fallback_unavailable_message, map_call_error, next_event, origin_allowed, reject_call,
    reject_stream, reply_unary, valid_ref, valid_topic,
};
use super::state::{AdmissionError, ConnectionState, connection_state};
use super::{ChannelsGatewayConfig, JoinContext};

/// One Phoenix channel handler, shared by every connection.
pub(super) struct ChannelsHandler {
    config: ChannelsGatewayConfig,
    registry: JsonInvokerRegistry,
}

impl ChannelsHandler {
    pub(super) fn new(config: ChannelsGatewayConfig, registry: JsonInvokerRegistry) -> Self {
        Self { config, registry }
    }

    /// Resolves the JSON view of the configured fallback service.
    ///
    /// `None` means no fallback is configured, or the service is absent from
    /// the factory mapping; the caller reports the second case as
    /// `E_FALLBACK_UNAVAILABLE`.
    async fn fallback_invoker(&self) -> Option<Arc<dyn JsonInvoker>> {
        let fallback = self.config.fallback.as_ref()?;
        self.registry.get_or_create(fallback.service()).await
    }

    async fn join(&self, conn: ChannelConn<'_>, event: ChannelEvent) {
        let topic = event.topic();

        if topic == RESERVED_TOPIC {
            reject(
                &conn,
                &event,
                E_UNKNOWN_TOPIC,
                "the `phoenix` topic is reserved",
            )
            .await;
            return;
        }

        if !valid_topic(topic, self.config.max_topic_len) {
            let message = format!("topic must be 1..={} bytes", self.config.max_topic_len);
            reject(&conn, &event, E_INVALID_TOPIC, &message).await;
            return;
        }

        let known_service = self.registry.has_service(topic);
        if !known_service && self.config.fallback.is_none() {
            let message = format!("unknown service '{topic}'");
            reject(&conn, &event, E_UNKNOWN_SERVICE, &message).await;
            return;
        }

        if !self.config.allow_any_origin
            && !self.config.allowed_origins.is_empty()
            && let Some(origin) = conn.headers().get_str("origin")
            && !origin_allowed(origin, &self.config.allowed_origins)
        {
            reject(&conn, &event, E_UNAUTHORIZED, "origin not allowed").await;
            return;
        }

        if let Some(authorizer) = &self.config.authorizer {
            let authorization = {
                let context = JoinContext {
                    headers: conn.headers(),
                    params: event.payload(),
                    peer_addr: conn.peer_ip(),
                    service: topic,
                    known_service,
                };
                authorizer.authorize_join(&context)
            };
            if let Err(reason) = authorization {
                reject(&conn, &event, E_UNAUTHORIZED, &reason).await;
                return;
            }
        }

        let Some(state) = connection_state(&conn) else {
            log::error!("Phoenix Channels: connection has no call table");
            return;
        };
        if state.join(topic).is_err() {
            let message = format!(
                "{} channels already joined on this connection",
                self.config.max_channels_per_connection
            );
            reject(&conn, &event, E_LIMIT, &message).await;
            return;
        }
        conn.allow_join(&event, &json!({ "protocol": 1, "service": topic }))
            .await;
    }

    async fn handle_call(
        &self,
        conn: ChannelConn<'_>,
        state: Arc<ConnectionState>,
        event: ChannelEvent,
    ) {
        let topic = event.topic().to_string();
        let request = match CallRequest::parse(event.payload()) {
            Ok(request) => request,
            Err(message) => {
                reject(&conn, &event, E_INVALID_ARGS, &message).await;
                return;
            }
        };
        let Some(reference) = event.reference().map(str::to_owned) else {
            reject(
                &conn,
                &event,
                E_INVALID_REF,
                "the push must carry a Phoenix ref",
            )
            .await;
            return;
        };
        if !valid_ref(&reference) {
            reject(
                &conn,
                &event,
                E_INVALID_REF,
                "ref must be 1..=64 bytes of [A-Za-z0-9._:-]",
            )
            .await;
            return;
        }
        let service_invoker = self.registry.get_or_create(&topic).await;
        let primary_is_fallback = service_invoker.is_none();
        let (invoker, method) = match service_invoker {
            Some(invoker) => (invoker, request.method),
            None => {
                let Some(fallback) = self.config.fallback.as_ref() else {
                    let message = format!("unknown service '{topic}'");
                    reject(&conn, &event, E_UNKNOWN_SERVICE, &message).await;
                    return;
                };
                let Some(invoker) = self.fallback_invoker().await else {
                    let message = fallback_unavailable_message(fallback);
                    reject(&conn, &event, E_FALLBACK_UNAVAILABLE, &message).await;
                    return;
                };
                (invoker, fallback.method().to_string())
            }
        };
        // The fallback also answers an unknown method, so resolve it once when
        // configured; the registry caches the invoker.
        let fallback = self.config.fallback.clone();
        let fallback_invoker = if fallback.is_some() {
            self.fallback_invoker().await
        } else {
            None
        };
        let fallback_error = self
            .config
            .fallback
            .as_ref()
            .map(fallback_unavailable_message);
        let raw_envelope = fallback_envelope(&topic, "call", &reference, event.payload());
        let token = match state.admit(&topic, &reference) {
            Ok(token) => token,
            Err(AdmissionError::NotJoined) => {
                reject(&conn, &event, E_NOT_JOINED, "join the service topic first").await;
                return;
            }
            Err(AdmissionError::Limit) => {
                let message = format!(
                    "{} calls already await an answer on this connection",
                    self.config.max_calls_per_channel
                );
                reject(&conn, &event, E_LIMIT, &message).await;
                return;
            }
            Err(AdmissionError::Duplicate) => {
                reject(&conn, &event, E_DUPLICATE_REF, "ref is already in flight").await;
                return;
            }
        };
        let Some(client) = conn.client().cloned() else {
            log::error!("Phoenix Channels: connection has no channel client");
            return;
        };

        #[cfg(feature = "tracing")]
        let span = push_span(request.traceparent.as_deref(), &topic, &method);
        let args = request.args;
        let future = async move {
            // The fallback method takes the raw envelope, not the service
            // arguments the dispatch could not keep.
            let primary_args = if primary_is_fallback {
                Value::String(raw_envelope.clone())
            } else {
                args
            };
            let outcome = race_cancel(
                first_json(invoker.as_ref(), &method, primary_args),
                token.clone(),
            )
            .await;
            match outcome {
                Some(result) => reply_unary(&client, &event, result).await,
                None if token.is_cancelled() => {
                    reject_call(&client, &event, E_CANCELLED, "the call was cancelled").await;
                }
                None if primary_is_fallback => {
                    let message = fallback_error
                        .as_deref()
                        .unwrap_or("the fallback did not answer");
                    reject_call(&client, &event, E_FALLBACK_UNAVAILABLE, message).await;
                }
                None => match (fallback.as_ref(), fallback_invoker) {
                    (Some(fallback), Some(fallback_invoker)) => {
                        let call = first_json(
                            fallback_invoker.as_ref(),
                            fallback.method(),
                            Value::String(raw_envelope),
                        );
                        match race_cancel(call, token.clone()).await {
                            Some(result) => reply_unary(&client, &event, result).await,
                            None if token.is_cancelled() => {
                                reject_call(&client, &event, E_CANCELLED, "the call was cancelled")
                                    .await;
                            }
                            None => {
                                let message = fallback_error
                                    .as_deref()
                                    .unwrap_or("the fallback did not answer");
                                reject_call(&client, &event, E_FALLBACK_UNAVAILABLE, message).await;
                            }
                        }
                    }
                    (Some(_), None) => {
                        let message = fallback_error
                            .as_deref()
                            .unwrap_or("the fallback did not answer");
                        reject_call(&client, &event, E_FALLBACK_UNAVAILABLE, message).await;
                    }
                    (None, _) => {
                        reject_call(
                            &client,
                            &event,
                            E_UNKNOWN_METHOD,
                            "the service has no such method",
                        )
                        .await;
                    }
                },
            }
            state.finish(&topic, &reference);
        };
        #[cfg(feature = "tracing")]
        let future = future.instrument(span);
        crate::rt::spawn(future);
    }

    async fn handle_stream(
        &self,
        conn: ChannelConn<'_>,
        state: Arc<ConnectionState>,
        event: ChannelEvent,
    ) {
        let topic = event.topic().to_string();
        let request = match CallRequest::parse(event.payload()) {
            Ok(request) => request,
            Err(message) => {
                reject(&conn, &event, E_INVALID_ARGS, &message).await;
                return;
            }
        };
        let Some(reference) = event.reference().map(str::to_owned) else {
            reject(
                &conn,
                &event,
                E_INVALID_REF,
                "the push must carry a Phoenix ref",
            )
            .await;
            return;
        };
        if !valid_ref(&reference) {
            reject(
                &conn,
                &event,
                E_INVALID_REF,
                "ref must be 1..=64 bytes of [A-Za-z0-9._:-]",
            )
            .await;
            return;
        }
        let service_invoker = self.registry.get_or_create(&topic).await;
        let primary_is_fallback = service_invoker.is_none();
        let (invoker, method) = match service_invoker {
            Some(invoker) => (invoker, request.method),
            None => {
                let Some(fallback) = self.config.fallback.as_ref() else {
                    let message = format!("unknown service '{topic}'");
                    reject(&conn, &event, E_UNKNOWN_SERVICE, &message).await;
                    return;
                };
                let Some(invoker) = self.fallback_invoker().await else {
                    let message = fallback_unavailable_message(fallback);
                    reject(&conn, &event, E_FALLBACK_UNAVAILABLE, &message).await;
                    return;
                };
                (invoker, fallback.method().to_string())
            }
        };
        // The fallback also answers an unknown method, so resolve it once when
        // configured; the registry caches the invoker.
        let fallback = self.config.fallback.clone();
        let fallback_invoker = if fallback.is_some() {
            self.fallback_invoker().await
        } else {
            None
        };
        let fallback_error = self
            .config
            .fallback
            .as_ref()
            .map(fallback_unavailable_message);
        let raw_envelope = fallback_envelope(&topic, "stream", &reference, event.payload());
        let token = match state.admit(&topic, &reference) {
            Ok(token) => token,
            Err(AdmissionError::NotJoined) => {
                reject(&conn, &event, E_NOT_JOINED, "join the service topic first").await;
                return;
            }
            Err(AdmissionError::Limit) => {
                let message = format!(
                    "{} calls already await an answer on this connection",
                    self.config.max_calls_per_channel
                );
                reject(&conn, &event, E_LIMIT, &message).await;
                return;
            }
            Err(AdmissionError::Duplicate) => {
                reject(&conn, &event, E_DUPLICATE_REF, "ref is already in flight").await;
                return;
            }
        };
        let Some(client) = conn.client().cloned() else {
            log::error!("Phoenix Channels: connection has no channel client");
            return;
        };

        // Acknowledge before the first event so a long stream does not trip the
        // Phoenix push timeout.
        conn.reply_ok(&event, &json!({ "ref": &reference })).await;

        let buffer = self.config.stream_buffer;
        #[cfg(feature = "tracing")]
        let span = push_span(request.traceparent.as_deref(), &topic, &method);
        let args = request.args;
        let future = async move {
            // The fallback method takes the raw envelope, not the service
            // arguments the dispatch could not keep.
            let primary_args = if primary_is_fallback {
                Value::String(raw_envelope.clone())
            } else {
                args
            };
            let target = StreamTarget {
                client: &client,
                event: &event,
                reference: &reference,
                cancel: token.clone(),
                buffer,
            };
            let answered = forward_stream(invoker.as_ref(), &method, primary_args, &target).await;
            if answered.is_some() {
                state.finish(&topic, &reference);
                return;
            }
            if token.is_cancelled() {
                complete_stream(&client, &event, &reference).await;
                state.finish(&topic, &reference);
                return;
            }
            if primary_is_fallback {
                let message = fallback_error
                    .as_deref()
                    .unwrap_or("the fallback did not answer");
                reject_stream(&client, &event, &reference, E_FALLBACK_UNAVAILABLE, message).await;
                state.finish(&topic, &reference);
                return;
            }
            match (fallback.as_ref(), fallback_invoker) {
                (Some(fallback), Some(fallback_invoker)) => {
                    let answered = forward_stream(
                        fallback_invoker.as_ref(),
                        fallback.method(),
                        Value::String(raw_envelope),
                        &target,
                    )
                    .await;
                    if answered.is_none() {
                        if token.is_cancelled() {
                            complete_stream(&client, &event, &reference).await;
                        } else {
                            let message = fallback_error
                                .as_deref()
                                .unwrap_or("the fallback did not answer");
                            reject_stream(
                                &client,
                                &event,
                                &reference,
                                E_FALLBACK_UNAVAILABLE,
                                message,
                            )
                            .await;
                        }
                    }
                }
                (Some(_), None) => {
                    let message = fallback_error
                        .as_deref()
                        .unwrap_or("the fallback did not answer");
                    reject_stream(&client, &event, &reference, E_FALLBACK_UNAVAILABLE, message)
                        .await;
                }
                (None, _) => {
                    reject_stream(
                        &client,
                        &event,
                        &reference,
                        E_UNKNOWN_METHOD,
                        "the service has no such method",
                    )
                    .await;
                }
            }
            state.finish(&topic, &reference);
        };
        #[cfg(feature = "tracing")]
        let future = future.instrument(span);
        crate::rt::spawn(future);
    }

    async fn handle_cancel(
        &self,
        conn: ChannelConn<'_>,
        state: Arc<ConnectionState>,
        event: ChannelEvent,
    ) {
        let Some(reference) = event.payload().get("ref").and_then(Value::as_str) else {
            reject(&conn, &event, E_INVALID_ARGS, "cancel requires a ref").await;
            return;
        };
        if !valid_ref(reference) {
            reject(
                &conn,
                &event,
                E_INVALID_REF,
                "ref must be 1..=64 bytes of [A-Za-z0-9._:-]",
            )
            .await;
            return;
        }
        state.cancel(event.topic(), reference);
        conn.reply_ok(&event, &json!({})).await;
    }
}

impl ChannelHandler for ChannelsHandler {
    async fn connect(&self, mut conn: ChannelConn<'_>) {
        conn.insert_state(Arc::new(ConnectionState::new(
            self.config.max_calls_per_channel,
            self.config.max_channels_per_connection,
        )));
    }

    async fn join_channel(&self, conn: ChannelConn<'_>, event: ChannelEvent) {
        self.join(conn, event).await;
    }

    async fn leave_channel(&self, conn: ChannelConn<'_>, event: ChannelEvent) {
        if let Some(state) = connection_state(&conn) {
            state.leave(event.topic());
        }
        conn.allow_leave(&event, &()).await;
    }

    async fn incoming_message(&self, conn: ChannelConn<'_>, event: ChannelEvent) {
        let Some(state) = connection_state(&conn) else {
            log::error!("Phoenix Channels: connection has no call table");
            return;
        };
        let topic = event.topic().to_string();
        if !state.is_joined(&topic) {
            reject(&conn, &event, E_NOT_JOINED, "join the service topic first").await;
            return;
        }
        let event_name = event.event().to_string();
        match event_name.as_str() {
            "call" => self.handle_call(conn, state, event).await,
            "stream" => self.handle_stream(conn, state, event).await,
            "cancel" => self.handle_cancel(conn, state, event).await,
            _ => {
                let message = format!("unexpected event '{event_name}' on topic '{topic}'");
                reject(&conn, &event, E_INVALID_ARGS, &message).await;
            }
        }
    }

    async fn disconnect(&self, conn: ChannelConn<'_>) {
        if let Some(state) = connection_state(&conn) {
            state.shutdown();
        }
    }
}

/// Creates the span of one push, adopting an incoming `traceparent`.
///
/// The span is created only when the collector's filter accepts it: the adoption
/// is one-shot, and handing it over for a span that will not exist would decorate
/// the next span of the thread (the same rule as the HTTP gateway).
#[cfg(feature = "tracing")]
fn push_span(raw_traceparent: Option<&str>, topic: &str, method: &str) -> tracing::Span {
    if !tracing::span_enabled!(
        target: module_path!(),
        tracing::Level::DEBUG,
        kind,
        topic,
        method,
    ) {
        return tracing::Span::none();
    }
    crate::trace::adopt_edge(raw_traceparent);
    tracing::debug_span!(
        target: module_path!(),
        "gateway",
        kind = "channels",
        topic = topic,
        method = method,
    )
}

/// Sends a `phx_reply` error without changing the topic subscription.
async fn reject(conn: &ChannelConn<'_>, event: &ChannelEvent, kind: &str, message: &str) {
    conn.reject(event, &json!({ "kind": kind, "message": message }))
        .await;
}

/// Races a JSON call against cancellation, mapping the losing branch to `None`.
async fn race_cancel<T>(
    call: impl std::future::Future<Output = Option<T>>,
    cancel: CancellationToken,
) -> Option<T> {
    futures_lite::future::or(call, async move {
        cancel.cancelled().await;
        None
    })
    .await
}

/// The Phoenix side of one acknowledged stream.
struct StreamTarget<'a> {
    /// Client the events are pushed to.
    client: &'a ChannelClient,
    /// Event whose topic and join ref the pushes reuse.
    event: &'a ChannelEvent,
    /// Correlation id echoed in every push.
    reference: &'a str,
    /// Token that cuts the stream short.
    cancel: CancellationToken,
    /// Capacity of the service-to-forwarder channel.
    buffer: usize,
}

/// Drives one JSON stream into the Phoenix client.
///
/// Returns `None` when the invoker has no such method, so a known service with
/// an unknown method can delegate to the fallback. A cancelled call also
/// returns `None`; the caller tells them apart with the token.
async fn forward_stream(
    invoker: &dyn JsonInvoker,
    method: &str,
    args: Value,
    target: &StreamTarget<'_>,
) -> Option<()> {
    let (sink, receiver) = JsonEventSink::bounded(target.buffer);
    let call = invoker.invoke_json_stream(method, args, sink);
    let cancel = target.cancel.clone();
    let cancelled = async move {
        cancel.cancelled().await;
        None
    };
    let (result, ()) = futures_lite::future::zip(
        futures_lite::future::or(call, cancelled),
        forward_events(receiver, target.client, target.event, target.reference),
    )
    .await;
    result
}

/// Forwards the events of one stream until its terminal event.
async fn forward_events(
    receiver: async_channel::Receiver<JsonStreamEvent>,
    client: &ChannelClient,
    event: &ChannelEvent,
    reference: &str,
) {
    while let Ok(stream_event) = receiver.recv().await {
        let terminal = match stream_event {
            JsonStreamEvent::Next(data) => {
                client
                    .send_event(event.build_reply("next", &next_event(reference, data)))
                    .await;
                false
            }
            JsonStreamEvent::Complete => {
                client
                    .send_event(event.build_reply("complete", &json!({ "ref": reference })))
                    .await;
                true
            }
            JsonStreamEvent::Accepted { delivered } => {
                client
                    .send_event(event.build_reply(
                        "accepted",
                        &json!({ "ref": reference, "delivered": delivered }),
                    ))
                    .await;
                true
            }
            JsonStreamEvent::Failed(error) => {
                let (kind, message) = map_call_error(&error);
                client
                    .send_event(event.build_reply(
                        "error",
                        &json!({ "ref": reference, "kind": kind, "message": message }),
                    ))
                    .await;
                true
            }
        };
        if terminal {
            break;
        }
    }
}
