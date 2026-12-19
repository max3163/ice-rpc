//! Unit tests of the JSON contract.

use super::*;

#[test]
fn call_errors_render_their_message_and_stable_code() {
    // The codes are the contract a JavaScript client switches on, so they are
    // asserted literally rather than against the same helper.
    for (error, message, code) in [
        (
            JsonCallError::InvalidArgs(String::from("bad argument")),
            "bad argument",
            "E_INVALID_ARGS",
        ),
        (
            JsonCallError::Business(String::from("denied")),
            "denied",
            "E_BUSINESS",
        ),
        (
            JsonCallError::Transport(String::from("link down")),
            "link down",
            "E_TRANSPORT",
        ),
    ] {
        assert_eq!(error.to_string(), message);
        assert_eq!(error.code(), code);
    }
}

#[test]
fn a_unary_reply_becomes_the_documented_envelope() {
    assert_eq!(
        json_reply(Some(Ok(JsonOutcome::Value(serde_json::json!(7))))),
        serde_json::json!({ "kind": "value", "data": 7 })
    );
    assert_eq!(
        json_reply(Some(Ok(JsonOutcome::Nothing))),
        serde_json::json!({ "kind": "nothing" })
    );
    assert_eq!(
        json_reply(Some(Ok(JsonOutcome::Accepted { delivered: true }))),
        serde_json::json!({ "kind": "accepted", "delivered": true })
    );
    assert_eq!(
        json_reply(Some(Err(JsonCallError::Business(String::from("denied"))))),
        serde_json::json!({
            "kind": "error",
            "code": "E_BUSINESS",
            "message": "denied",
        })
    );
    assert_eq!(
        json_reply(None),
        serde_json::json!({
            "kind": "error",
            "code": "E_UNKNOWN_METHOD",
            "message": "the requested method does not exist",
        })
    );
}

#[test]
fn a_stream_event_becomes_the_documented_envelope() {
    assert_eq!(
        stream_reply(JsonStreamEvent::Next(serde_json::json!(1))),
        serde_json::json!({ "kind": "next", "data": 1 })
    );
    assert_eq!(
        stream_reply(JsonStreamEvent::Complete),
        serde_json::json!({ "kind": "complete" })
    );
    assert_eq!(
        stream_reply(JsonStreamEvent::Accepted { delivered: false }),
        serde_json::json!({ "kind": "accepted", "delivered": false })
    );
    assert_eq!(
        stream_reply(JsonStreamEvent::Failed(JsonCallError::Transport(
            String::from("link down")
        ))),
        serde_json::json!({
            "kind": "error",
            "code": "E_TRANSPORT",
            "message": "link down",
        })
    );
}

#[test]
fn the_reply_envelopes_hold_the_same_value_as_the_previous_json_macro_form() {
    // `json!` is the reference: it is what the helpers used before the
    // payload was moved. JSON object member order is not significant, so the
    // assertion is on the value and never on the serialized text.
    let value = serde_json::json!({
        "name": "Alice",
        "tags": [true, null, "x"],
        "nested": { "n": 42, "f": -0.0 },
    });

    assert_eq!(
        json_reply(Some(Ok(JsonOutcome::Value(value.clone())))),
        serde_json::json!({ "kind": "value", "data": value }),
        "a moved payload must produce the same value as the copying form"
    );

    let value = serde_json::json!({
        "name": "Alice",
        "tags": [true, null, "x"],
        "nested": { "n": 42, "f": -0.0 },
    });
    assert_eq!(
        stream_reply(JsonStreamEvent::Next(value.clone())),
        serde_json::json!({ "kind": "next", "data": value }),
        "a moved event payload must produce the same value as the copying form"
    );
}

#[test]
fn a_serialized_stream_event_matches_the_reply_envelope() {
    let value = serde_json::json!({ "name": "Alice", "tags": [true, null] });
    for event in [
        JsonStreamEvent::Next(value.clone()),
        JsonStreamEvent::Complete,
        JsonStreamEvent::Accepted { delivered: true },
        JsonStreamEvent::Failed(JsonCallError::Business(String::from("denied"))),
        JsonStreamEvent::Failed(JsonCallError::Transport(String::from("link down"))),
    ] {
        assert_eq!(
            serde_json::to_value(&event).expect("a JSON event is always serializable"),
            stream_reply(event),
            "`Serialize` and `stream_reply` must agree on the envelope"
        );
    }
}

/// A minimal host: echoes the arguments as one event.
struct EchoHost;

impl JsonDispatcher for EchoHost {
    fn dispatch_json(
        &self,
        _cid: [u8; CORRELATION_ID_LEN],
        service: &str,
        method: &str,
        args: Value,
    ) -> Result<JsonCallStream, String> {
        // Answered before returning: a spawned answer would need an executor
        // outliving the call, which is not what this test covers.
        let (stream, sender) = JsonCallStream::channel();
        let _ = sender.try_send(serde_json::json!({
            "service": service,
            "method": method,
            "args": args,
        }));
        // Dropping the sender is what closes the call.
        drop(sender);
        Ok(stream)
    }
}

#[test]
fn a_registered_host_receives_the_call_and_its_events_are_read() {
    set_json_dispatcher(Arc::new(EchoHost));

    // `test_block_on`: the armed deadline needs a runtime for the whole poll.
    let events = crate::rt::test_block_on(async {
        let mut stream = dispatch_json(
            [7u8; CORRELATION_ID_LEN],
            "DatabaseService",
            "get_user_age",
            serde_json::json!({ "name": "Alice" }),
        )
        .expect("a registered host accepts the call");

        let mut collected = Vec::new();
        while let Some(event) = stream.next().await {
            match event {
                JsonCallEvent::Event(value) => collected.push(value),
                JsonCallEvent::Failed(message) => panic!("unexpected failure: {message}"),
            }
        }
        collected
    });

    assert_eq!(
        events,
        vec![serde_json::json!({
            "service": "DatabaseService",
            "method": "get_user_age",
            "args": { "name": "Alice" },
        })]
    );

    // The registry is process-wide: only this test asserts which host it holds.
    let registered = json_dispatcher().expect("a registered host stays reachable");
    assert_eq!(
        Arc::strong_count(registered),
        1,
        "the framework holds the single reference to the host"
    );

    // A second registration is ignored, so `init` cannot swap the host.
    set_json_dispatcher(Arc::new(EchoHost));
    assert_eq!(
        Arc::strong_count(json_dispatcher().expect("the first host is still there")),
        1,
        "the second host is dropped, the first one is kept"
    );
}

#[test]
fn a_stream_whose_sender_is_dropped_ends_without_an_event() {
    let (mut stream, sender) = JsonCallStream::channel();
    drop(sender);
    assert!(
        crate::rt::test_block_on(stream.next()).is_none(),
        "a dropped sender ends the stream"
    );
}

/// A stream of `i32` values, ending as the given events say.
fn values(
    events: impl IntoIterator<Item = crate::Event<i32, String>>,
) -> crate::Observable<i32, String> {
    crate::Observable::from_events(events)
}

/// Drains every event a sink receiver holds, then stops at the close.
fn drain(receiver: async_channel::Receiver<JsonStreamEvent>) -> Vec<JsonStreamEvent> {
    crate::rt::test_block_on(async move {
        let mut events = Vec::new();
        while let Ok(event) = receiver.recv().await {
            events.push(event);
        }
        events
    })
}

/// An invoker whose stream view replays a fixed script.
struct ScriptedInvoker {
    events: Vec<JsonStreamEvent>,
}

#[async_trait::async_trait]
impl JsonInvoker for ScriptedInvoker {
    fn service_name(&self) -> &'static str {
        "ScriptedService"
    }

    async fn invoke_json_stream(
        &self,
        _method: &str,
        _args: Value,
        sink: JsonEventSink,
    ) -> Option<()> {
        for event in &self.events {
            if !sink.send(event.clone()).await {
                return Some(());
            }
        }
        Some(())
    }
}

/// Runs `first_json` against a scripted invoker and returns its answer.
fn first_json_from(events: Vec<JsonStreamEvent>) -> Option<JsonResult> {
    let invoker = ScriptedInvoker { events };
    crate::rt::test_block_on(first_json(&invoker, "watch", Value::Null))
}

/// An invoker whose stream never completes: it keeps sending after the first
/// value, so a caller that returns would leave its future parked forever.
struct EndlessInvoker;

#[async_trait::async_trait]
impl JsonInvoker for EndlessInvoker {
    fn service_name(&self) -> &'static str {
        "EndlessService"
    }

    async fn invoke_json_stream(
        &self,
        _method: &str,
        _args: Value,
        sink: JsonEventSink,
    ) -> Option<()> {
        if !sink.send(JsonStreamEvent::Next(serde_json::json!(1))).await {
            return Some(());
        }
        loop {
            if !sink.send(JsonStreamEvent::Next(serde_json::json!(2))).await {
                return Some(());
            }
        }
    }
}

/// An invoker with no such method.
struct NoMethod;

#[async_trait::async_trait]
impl JsonInvoker for NoMethod {
    fn service_name(&self) -> &'static str {
        "NoMethodService"
    }

    async fn invoke_json_stream(
        &self,
        _method: &str,
        _args: Value,
        _sink: JsonEventSink,
    ) -> Option<()> {
        None
    }
}

#[test]
fn first_json_takes_the_first_value_and_stops_the_stream() {
    // The second value is never consumed: the call is dropped after the first
    // event, which is what cancels the rest of the stream.
    assert_eq!(
        first_json_from(vec![
            JsonStreamEvent::Next(serde_json::json!(1)),
            JsonStreamEvent::Next(serde_json::json!(2)),
            JsonStreamEvent::Complete,
        ]),
        Some(Ok(JsonOutcome::Value(serde_json::json!(1))))
    );
}

#[test]
fn first_json_returns_from_an_endless_stream() {
    assert_eq!(
        crate::rt::test_block_on(first_json(&EndlessInvoker, "watch", Value::Null)),
        Some(Ok(JsonOutcome::Value(serde_json::json!(1)))),
        "the first event must answer without waiting for the stream to end"
    );
}

#[test]
fn first_json_reports_a_completion_without_a_value() {
    assert_eq!(
        first_json_from(vec![JsonStreamEvent::Complete]),
        Some(Ok(JsonOutcome::Nothing))
    );
}

#[test]
fn first_json_reports_an_accepted_notification() {
    assert_eq!(
        first_json_from(vec![JsonStreamEvent::Accepted { delivered: true }]),
        Some(Ok(JsonOutcome::Accepted { delivered: true }))
    );
}

#[test]
fn first_json_reports_a_failure() {
    assert_eq!(
        first_json_from(vec![JsonStreamEvent::Failed(JsonCallError::Business(
            String::from("denied"),
        ))]),
        Some(Err(JsonCallError::Business(String::from("denied"))))
    );
}

#[test]
fn first_json_returns_none_for_an_unknown_method() {
    assert_eq!(
        crate::rt::test_block_on(first_json(&NoMethod, "nope", Value::Null)),
        None
    );
}

#[test]
fn stream_json_emits_each_value_then_complete() {
    let (sink, receiver) = JsonEventSink::bounded(4);
    let stream = values([
        crate::Event::Next(1),
        crate::Event::Next(2),
        crate::Event::Complete,
    ]);

    crate::rt::test_block_on(stream_json(stream, sink)).expect("the stream completes");

    assert_eq!(
        drain(receiver),
        vec![
            JsonStreamEvent::Next(serde_json::json!(1)),
            JsonStreamEvent::Next(serde_json::json!(2)),
            JsonStreamEvent::Complete,
        ]
    );
}

#[test]
fn stream_json_maps_business_and_technical_errors() {
    let (business_sink, _business_receiver) = JsonEventSink::bounded(1);
    let business = values([crate::Event::Error(crate::ObservableError::Business(
        String::from("denied"),
    ))]);
    assert_eq!(
        crate::rt::test_block_on(stream_json(business, business_sink)),
        Err(JsonCallError::Business(String::from("denied")))
    );

    let (technical_sink, _technical_receiver) = JsonEventSink::bounded(1);
    let technical = values([crate::Event::Error(crate::ObservableError::Technical(
        crate::RpcError::TransportError(String::from("link down")),
    ))]);
    assert!(
        matches!(
            crate::rt::test_block_on(stream_json(technical, technical_sink)),
            Err(JsonCallError::Transport(message)) if message.contains("link down")
        ),
        "a technical error is a transport failure"
    );
}

#[test]
fn stream_json_stops_when_the_receiver_is_dropped() {
    let (sink, receiver) = JsonEventSink::bounded(1);
    drop(receiver);

    let stream = values([
        crate::Event::Next(1),
        crate::Event::Next(2),
        crate::Event::Complete,
    ]);

    assert_eq!(
        crate::rt::test_block_on(stream_json(stream, sink)),
        Ok(()),
        "a dropped receiver ends the stream without an error"
    );
}

#[test]
fn stream_json_reports_an_unserializable_value() {
    use std::collections::HashMap;

    let (sink, _receiver) = JsonEventSink::bounded(1);
    let failing = crate::Observable::<HashMap<Vec<u8>, i32>, String>::from_events([
        crate::Event::Next(HashMap::from([(vec![1, 2, 3], 2)])),
        crate::Event::Complete,
    ]);

    assert!(
        matches!(
            crate::rt::test_block_on(stream_json(failing, sink)),
            Err(JsonCallError::Transport(message))
                if message.contains("failed to serialize the response")
        ),
        "a value JSON cannot represent is a transport failure"
    );
}
