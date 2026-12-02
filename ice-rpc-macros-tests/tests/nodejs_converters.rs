//! The generated rkyv ↔ `serde_json::Value` converters, exercised without a
//! Node.js host.
//!
//! These two functions are the whole contract between a service and the
//! `gateway_nodejs` bridge: the bridge calls them with the payload it received
//! and hands the result to JavaScript, then does the reverse with what JavaScript
//! returns. Nothing in this workspace executed them until now — they were only
//! type-checked, because the gateway itself is excluded from CI (it needs the
//! N-API toolchain).
//!
//! No JavaScript is needed to test them: they are pure functions over rkyv bytes
//! and `serde_json::Value`. The gateway's half of the contract — that it calls
//! them with the right method name — is covered by its own tests.

#![allow(missing_docs)] // test/example target: documented by Readme.md, not part of a published API
#![allow(clippy::unwrap_used)] // tests/examples/benches may panic

use ice_rpc::codegen::{
    EventKind, JsonCallError, JsonInvoker, ServiceConsumer, WireEvent, decode_aligned, first_json,
    serde_json,
};
use ice_rpc::{Observable, ServiceInit};
use ice_rpc_macros::service;

/// A service with one argument of each shape the converter special-cases: an
/// owned `String` and a scalar.
#[service("ConverterDemo")]
#[async_trait::async_trait]
pub trait ConverterApi: Send + Sync + 'static {
    async fn echo(&self, text: String, count: i32) -> Observable<String, String>;
    async fn echo_text(&self, text: String) -> Observable<String, String>;
    async fn upload(&self, blob: Vec<u8>) -> Observable<(), String>;
    async fn notify(&self, text: String);
}

/// A second service, used to prove the locator answers a **local** provider
/// in-process instead of building a consumer that crosses the bus.
#[service("LocalJsonDemo")]
#[async_trait::async_trait]
pub trait LocalJsonApi: Send + Sync + 'static {
    async fn ping(&self, value: i32) -> Observable<i32, String>;
}

/// The implementation behind [`LocalJsonApiProxy::provide`].
struct LocalPing {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl LocalJsonApi for LocalPing {
    async fn ping(&self, value: i32) -> Observable<i32, String> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Observable::from_events([ice_rpc::Event::Next(value + 1), ice_rpc::Event::Complete])
    }
}

/// A request built as the client would build it, then read back as JSON.
#[test]
fn a_request_decodes_to_a_json_object() {
    let request = ConverterApiRequest::Echo {
        text: "hello".to_owned(),
        count: 3,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request).unwrap();

    let value = ConverterApiProxy::deserialize_request_to_value("echo", &bytes)
        .expect("the request must convert");
    assert_eq!(value["text"], "hello");
    assert_eq!(value["count"], 3);
}

/// A single `String` argument is moved into the `Value`, not copied through
/// `serde_json::to_value`; the JS shape is the string itself, as before.
#[test]
fn a_single_string_argument_is_moved_into_the_value() {
    let request = ConverterApiRequest::EchoText {
        text: "hello".to_owned(),
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request).unwrap();

    let value = ConverterApiProxy::deserialize_request_to_value("echo_text", &bytes)
        .expect("the request must convert");
    assert_eq!(value, "hello");
}

/// A `Vec<u8>` argument is transported as base64, not as a JSON array of
/// numbers: that is the one shape whose converter differs from the generic path.
///
/// It is also the shape of a **single-argument** method: the bridge receives the
/// value itself, not an object with one field. Two arguments or more become an
/// object, which is what the test above pins.
#[test]
fn a_vec_u8_argument_is_transported_as_base64() {
    let request = ConverterApiRequest::Upload {
        blob: vec![1, 2, 3, 4],
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request).unwrap();

    let value = ConverterApiProxy::deserialize_request_to_value("upload", &bytes)
        .expect("the request must convert");
    assert_eq!(
        value, "AQIDBA==",
        "4 bytes 1..4 are base64 'AQIDBA==', and a one-argument method sends the value itself"
    );
}

/// The unknown-method case must report `None` rather than panic: the bridge
/// ignores the call, it does not bring the process down.
#[test]
fn an_unknown_method_does_not_convert() {
    let request = ConverterApiRequest::Echo {
        text: "x".to_owned(),
        count: 0,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&request).unwrap();

    assert!(ConverterApiProxy::deserialize_request_to_value("nope", &bytes).is_none());
    // Nor is a payload that is not a valid encoding of the service's request.
    assert!(ConverterApiProxy::deserialize_request_to_value("echo", &[0, 1, 2]).is_none());
}

/// Every terminal shape of a response, back to the wire variant the transport
/// expects — including the single-value `complete` form the bridge may send.
///
/// A **missing** `type` means `next`: the bridge may send a bare value, and the
/// converter reads it as an intermediate event rather than refusing it. That
/// default was in the generator but is pinned here for the first time.
#[test]
fn a_response_becomes_the_wire_event_it_announces() {
    let cases: [(&str, &str, WireEvent<String, String>); 5] = [
        (
            "next",
            r#"{"type":"next","data":"value"}"#,
            WireEvent::Next("value".to_owned()),
        ),
        (
            "complete",
            r#"{"type":"complete","data":"last"}"#,
            WireEvent::CompleteWith("last".to_owned()),
        ),
        // A `complete` without a payload closes the stream without a value.
        ("complete", r#"{"type":"complete"}"#, WireEvent::Complete),
        (
            "error",
            r#"{"type":"error","data":"boom"}"#,
            WireEvent::Error("boom".to_owned()),
        ),
        // No `type` at all: an intermediate value.
        (
            "untyped",
            r#"{"data":"bare"}"#,
            WireEvent::Next("bare".to_owned()),
        ),
    ];

    let expected_kinds = [
        EventKind::Next,
        EventKind::Complete,
        EventKind::Complete,
        EventKind::Error,
        EventKind::Next,
    ];

    for ((label, json, expected), expected_kind) in cases.into_iter().zip(expected_kinds) {
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        let (kind, bytes) = ConverterApiProxy::serialize_response_from_value("echo", value)
            .unwrap_or_else(|| panic!("{label} must convert"));

        assert_eq!(
            kind, expected_kind,
            "{json} must be labelled {expected_kind:?}"
        );
        let decoded = decode_aligned::<WireEvent<String, String>>(&bytes)
            .unwrap_or_else(|e| panic!("{label} must decode back: {e:?}"));
        assert_eq!(decoded, expected, "{json} must round-trip unchanged");
    }
}

/// A payload the bridge cannot interpret must be reported, not guessed: the
/// converter answers `None` and the caller decides what to do.
#[test]
fn an_unusable_response_does_not_convert() {
    for json in [
        r#"{"type":"unknown","data":1}"#,
        r#"{"type":"next"}"#,
        r#"{"type":"error"}"#,
        // No `type` and no `data`: nothing to read.
        r#"{}"#,
        // A bare value is not an envelope at all.
        r#""bare""#,
    ] {
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        assert!(
            ConverterApiProxy::serialize_response_from_value("echo", value).is_none(),
            "{json} must not convert"
        );
    }

    // An unknown method, whatever the payload.
    let value: serde_json::Value = serde_json::from_str(r#"{"type":"next","data":"v"}"#).unwrap();
    assert!(ConverterApiProxy::serialize_response_from_value("nope", value).is_none());
}

/// The proxy of the JSON provider mode is the entry point the gateway registers;
/// it must exist and expose the service name, without a Node.js runtime.
#[test]
fn the_json_provider_mode_proxy_is_registrable() {
    let proxy = ConverterApiProxy::provide_json();
    assert_eq!(ConverterApiProxy::SERVICE_NAME, "ConverterDemo");
    let _: &dyn ServiceInit = &*proxy;
}

/// The single JSON view `gateway_nodejs` drives, exercised with no Node.js host
/// and no provider.
///
/// Built on a `ProviderJson` proxy on purpose: that mode answers without
/// touching the bus, so the contract can be checked in isolation.
///
/// What this pins is exactly what the hand-written table used to get wrong: the
/// served surface is the **declaration**, so a method that exists is served and a
/// name that is not declared is not. Every transport consumes the same stream
/// view; a unary caller goes through `first_json`.
#[test]
fn the_generated_json_view_follows_the_declaration() {
    let proxy = ConverterApiProxy::provide_json();

    // A name that is not declared is reported as "no such method" (`None`), not
    // as a failure: the gateway turns that into `E_UNKNOWN_METHOD`.
    let unknown =
        ice_rpc::rt::test_block_on(first_json(proxy.as_ref(), "nope", serde_json::json!({})));
    assert!(unknown.is_none(), "an undeclared method must map to None");

    // Arguments that do not fit the declaration are refused as `InvalidArgs`,
    // and the message names the offending parameter. Decoding happens before the
    // call, so this never reaches the bus.
    let bad = ice_rpc::rt::test_block_on(first_json(
        proxy.as_ref(),
        "echo",
        serde_json::json!({"text": "hello", "count": "not-a-number"}),
    ));
    match bad.expect("a declared method must answer Some") {
        Err(JsonCallError::InvalidArgs(message)) => {
            assert!(
                message.contains("count"),
                "the message must name the field: {message}"
            );
        }
        other => panic!("invalid arguments must be reported as InvalidArgs: {other:?}"),
    }

    // A declared method is served even when the call itself cannot succeed here:
    // that is the difference the old table could not express, since an
    // undeclared-but-real method was indistinguishable from a typo.
    let declared = ice_rpc::rt::test_block_on(first_json(
        proxy.as_ref(),
        "upload",
        serde_json::json!("AQIDBA=="),
    ));
    assert!(
        declared.is_some(),
        "'upload' is declared and must be served"
    );
}

/// The generated `JsonInvoker::methods` describes the declaration, so the HTTP
/// introspection routes and any other consumer see exactly what is exposed.
#[test]
fn the_generated_json_view_describes_its_declared_surface() {
    let proxy = ConverterApiProxy::provide_json();
    let methods = proxy.methods();

    let echo = methods
        .iter()
        .find(|method| method.name == "echo")
        .expect("echo is declared");
    assert_eq!(
        echo.args
            .iter()
            .map(|arg| (arg.name, arg.type_name))
            .collect::<Vec<_>>(),
        vec![("text", "String"), ("count", "i32")]
    );
    assert_eq!(echo.ok_type, "String");
    assert_eq!(echo.err_type, "String");
    assert!(!echo.oneway);

    let upload = methods
        .iter()
        .find(|method| method.name == "upload")
        .expect("upload is declared");
    assert_eq!(upload.args[0].type_name, "Vec<u8>");

    // A one-way method has no success or error payload: both are `()`.
    let notify = methods
        .iter()
        .find(|method| method.name == "notify")
        .expect("notify is declared");
    assert!(notify.oneway);
    assert_eq!(notify.ok_type, "()");
    assert_eq!(notify.err_type, "()");
}

/// The JSON view is submitted at link time, so the locator resolves it by name —
/// without any gateway-maintained `name → factory` list.
#[test]
fn the_json_view_is_resolvable_by_name_through_the_locator() {
    let locator = ice_rpc::ServiceLocator::global();

    // The declaration alone answers "what does this service expect?", which is
    // the name → type mapping a generic consumer needs before calling anything.
    let methods = locator
        .json_methods("ConverterDemo")
        .expect("the linked service must describe itself by name");
    let echo = methods
        .iter()
        .find(|method| method.name == "echo")
        .expect("echo is declared");
    assert_eq!(
        echo.args
            .iter()
            .map(|arg| (arg.name, arg.type_name))
            .collect::<Vec<_>>(),
        vec![("text", "String"), ("count", "i32")]
    );

    // The view itself is built through the generated `consume()` factory, so it
    // needs no provider, exactly as a gateway exposes it from startup.
    let view = ice_rpc::rt::test_block_on(locator.json_view("ConverterDemo"))
        .expect("the linked view must build by name");
    assert_eq!(view.service_name(), "ConverterDemo");

    // The blocking twin shares the same cache entry.
    let again = locator
        .json_view_blocking("ConverterDemo")
        .expect("the cached view must be returned");
    assert!(
        std::sync::Arc::ptr_eq(&view, &again),
        "a second lookup must reuse the cached view"
    );

    assert!(
        locator.json_view_blocking("NotLinked").is_none(),
        "an unknown name must not build a view"
    );
}

/// The `(service, method)` lookup names the exact declaration, and the locator
/// routes an unknown call to the configured fallback envelope.
#[test]
fn the_locator_resolves_one_method_and_routes_unknown_calls_to_the_fallback() {
    let locator = ice_rpc::ServiceLocator::global();

    let echo = locator
        .json_method("ConverterDemo", "echo")
        .expect("the declared method must be found by name");
    assert_eq!(
        echo.args
            .iter()
            .map(|arg| (arg.name, arg.type_name))
            .collect::<Vec<_>>(),
        vec![("text", "String"), ("count", "i32")]
    );
    assert!(locator.json_method("ConverterDemo", "nope").is_none());
    assert!(locator.json_method("NotLinked", "echo").is_none());

    // The envelope handed to the fallback is one JSON string with the three
    // documented fields, like the Phoenix Channels fallback.
    let envelope =
        ice_rpc::json::JsonFallback::envelope("Missing", "do_it", serde_json::json!({ "id": 7 }));
    let parsed: serde_json::Value =
        serde_json::from_str(&envelope).expect("the envelope must be a JSON document");
    assert_eq!(parsed["service"], "Missing");
    assert_eq!(parsed["method"], "do_it");
    assert_eq!(parsed["args"], serde_json::json!({ "id": 7 }));

    // Without a fallback, an unknown call is "not routable", not a failure.
    let unknown =
        ice_rpc::rt::test_block_on(locator.invoke_json("NotLinked", "nope", serde_json::json!({})));
    assert!(unknown.is_none());

    // A configured fallback that is not linked is a configuration failure, not
    // an unknown method — and it fails before touching the bus.
    let fallback = ice_rpc::json::JsonFallback::new("NotLinkedFallback", "handle");
    ice_rpc::rt::test_block_on(locator.set_json_fallback(Some(fallback)));
    assert_eq!(
        ice_rpc::rt::test_block_on(locator.json_fallback()),
        Some(fallback)
    );
    let routed =
        ice_rpc::rt::test_block_on(locator.invoke_json("NotLinked", "nope", serde_json::json!({})));
    match routed.expect("a configured fallback must answer") {
        Err(ice_rpc::json::JsonCallError::Transport(message)) => {
            assert!(message.contains("NotLinkedFallback"), "{message}");
        }
        other => panic!("a missing fallback service is a transport failure: {other:?}"),
    }

    // The streaming entry point reports the same failure through its sink.
    let (sink, receiver) = ice_rpc::json::JsonEventSink::bounded(1);
    ice_rpc::rt::test_block_on(locator.invoke_json_stream(
        "NotLinked",
        "nope",
        serde_json::json!({}),
        sink,
    ))
    .expect("the unknown call reached the fallback");
    match ice_rpc::rt::test_block_on(receiver.recv()) {
        Ok(ice_rpc::json::JsonStreamEvent::Failed(ice_rpc::json::JsonCallError::Transport(
            message,
        ))) => assert!(message.contains("NotLinkedFallback"), "{message}"),
        other => panic!("the sink must carry the fallback failure: {other:?}"),
    }

    ice_rpc::rt::test_block_on(locator.set_json_fallback(None));
}

/// A provider registered in this process is returned by `json_view`, so its
/// JSON calls run in-process through `local_call_scoped` — no bus round-trip.
#[test]
fn a_local_provider_answers_json_calls_in_process() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    let locator = ice_rpc::ServiceLocator::global();
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = LocalJsonApiProxy::provide(LocalPing {
        calls: Arc::clone(&calls),
    });

    // `local_json_view` is `Some` only for a native Provider; a ProviderJson
    // host refuses direct calls and must stay on the IPC path.
    assert!(
        Arc::clone(&provider).local_json_view().is_some(),
        "a native provider must expose its local view"
    );
    assert!(
        ConverterApiProxy::provide_json()
            .local_json_view()
            .is_none(),
        "a ProviderJson host must not be served in-process"
    );

    ice_rpc::rt::test_block_on(locator.register(provider.clone()));
    ice_rpc::rt::test_block_on(locator.cache_json_view(provider.clone()));

    let view = ice_rpc::rt::test_block_on(locator.json_view("LocalJsonDemo"))
        .expect("the registered provider must be cached");
    assert_eq!(
        Arc::as_ptr(&provider).cast::<()>(),
        Arc::as_ptr(&view).cast::<()>(),
        "json_view must return the registered provider, not a consumer"
    );

    let outcome = ice_rpc::rt::test_block_on(locator.invoke_json(
        "LocalJsonDemo",
        "ping",
        serde_json::json!(41),
    ))
    .expect("the method must route")
    .expect("a local call must succeed");
    assert_eq!(
        outcome,
        ice_rpc::json::JsonOutcome::Value(serde_json::json!(42))
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the implementation must have been called directly"
    );
}
