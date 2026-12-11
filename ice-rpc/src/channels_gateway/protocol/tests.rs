//! Tests of the Phoenix wire vocabulary: parsing, bounds and stable codes.

use super::*;
use crate::json::JsonOutcome;

#[test]
fn valid_ref_accepts_the_documented_alphabet() {
    assert!(valid_ref("1"));
    assert!(valid_ref("call-1"));
    assert!(valid_ref("a.b_c:d"));
    assert!(valid_ref(&"a".repeat(64)));
}

#[test]
fn valid_ref_rejects_empty_long_and_special_refs() {
    assert!(!valid_ref(""));
    assert!(!valid_ref(&"a".repeat(65)));
    assert!(!valid_ref("a/b"));
    assert!(!valid_ref("a b"));
    assert!(!valid_ref("a\n"));
}

#[test]
fn call_request_requires_the_method() {
    assert!(CallRequest::parse(&json!({ "method": "m" })).is_ok());
    assert!(CallRequest::parse(&json!({ "method": "" })).is_err());
    assert!(CallRequest::parse(&json!({})).is_err());
}

#[test]
fn call_request_defaults_args_to_null() {
    let request = CallRequest::parse(&json!({ "method": "m" })).expect("valid request");
    assert_eq!(request.args, Value::Null);
}

#[test]
fn call_request_ignores_fields_the_envelope_already_carries() {
    // The topic names the service and the Phoenix `ref` the call, so a
    // payload that repeats them must still parse, and only `args` is copied.
    let payload = json!({
        "method": "get_user_age",
        "args": { "name": "Alice" },
        "service": "DatabaseService",
        "ref": "1",
    });
    let request = CallRequest::parse(&payload).expect("valid request");
    assert_eq!(request.method, "get_user_age");
    assert_eq!(request.args, json!({ "name": "Alice" }));
}

#[test]
fn fallback_envelope_carries_the_routing_fields() {
    let payload = json!({ "method": "pay", "args": { "amount": 42 } });
    let raw = fallback_envelope("Billing", "call", "3", &payload);
    let envelope: Value = serde_json::from_str(&raw).expect("the envelope is JSON");

    assert_eq!(
        envelope,
        json!({
            "topic": "Billing",
            "event": "call",
            "ref": "3",
            "payload": { "method": "pay", "args": { "amount": 42 } },
        })
    );
}

#[test]
fn valid_topic_bounds_empty_and_over_long_names() {
    assert!(valid_topic("Database", 255));
    assert!(valid_topic("x", 1));
    assert!(!valid_topic("", 255));
    assert!(!valid_topic("xx", 1));
}

#[test]
fn call_outcomes_map_to_the_documented_payloads() {
    for (outcome, expected) in [
        (
            JsonOutcome::Value(json!(7)),
            json!({ "kind": "value", "data": 7 }),
        ),
        (JsonOutcome::Nothing, json!({ "kind": "nothing" })),
        (
            JsonOutcome::Accepted { delivered: true },
            json!({ "kind": "accepted", "delivered": true }),
        ),
    ] {
        assert_eq!(json_reply(Some(Ok(outcome))), expected);
    }
}

#[test]
fn origin_allowlist_is_exact() {
    let allowed = vec!["https://app.example.com".to_string()];
    assert!(origin_allowed("https://app.example.com", &allowed));
    assert!(!origin_allowed("https://evil.example.com", &allowed));
}

#[test]
fn call_errors_map_to_the_stable_codes() {
    for (error, code) in [
        (
            JsonCallError::InvalidArgs("x".to_string()),
            "E_INVALID_ARGS",
        ),
        (JsonCallError::Business("x".to_string()), "E_BUSINESS"),
        (JsonCallError::Transport("x".to_string()), "E_TRANSPORT"),
    ] {
        // The gateway code and the contract code are one and the same.
        assert_eq!(error.code(), code);
        assert_eq!(map_call_error(&error), (code, "x"));
    }
}
