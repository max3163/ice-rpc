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
fn call_request_carries_an_optional_traceparent() {
    let payload = json!({
        "method": "m",
        "traceparent": "00-abababababababababababababababab-0123456789abcdef-01",
    });
    let request = CallRequest::parse(&payload).expect("valid request");
    assert_eq!(
        request.traceparent.as_deref(),
        Some("00-abababababababababababababababab-0123456789abcdef-01")
    );

    let request = CallRequest::parse(&json!({ "method": "m" })).expect("valid request");
    assert_eq!(request.traceparent, None);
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

/// Property-based tests of the Phoenix grammar the gateway enforces on the
/// wire. See `docs/adr-proptest.md`.
#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    /// The characters the Phoenix `ref` grammar admits.
    const ALLOWED: &str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ._:-";

    fn allowed_char() -> impl Strategy<Value = char> {
        proptest::sample::select(ALLOWED.chars().collect::<Vec<_>>())
    }

    fn allowed_string(min: usize, max: usize) -> impl Strategy<Value = String> {
        proptest::collection::vec(allowed_char(), min..=max)
            .prop_map(|chars| chars.into_iter().collect())
    }

    /// A JSON value, recursive but bounded, used as arbitrary call arguments.
    fn arb_json() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(|n| Value::Number(n.into())),
            any::<String>().prop_map(Value::String),
        ];
        leaf.prop_recursive(4, 64, 8, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
                proptest::collection::vec((any::<String>(), inner), 0..4).prop_map(|pairs| {
                    let mut map = serde_json::Map::new();
                    for (key, value) in pairs {
                        map.insert(key, value);
                    }
                    Value::Object(map)
                }),
            ]
        })
    }

    proptest! {
        /// Any non-empty string over the documented alphabet, up to 64 bytes,
        /// is a valid `ref`.
        #[test]
        fn valid_ref_accepts_the_alphabet(reference in allowed_string(1, 64)) {
            prop_assert!(valid_ref(&reference));
        }

        /// Beyond 64 bytes, an otherwise-valid alphabet is rejected.
        #[test]
        fn valid_ref_rejects_over_long(reference in allowed_string(65, 200)) {
            prop_assert!(!valid_ref(&reference));
        }

        /// A single disallowed byte anywhere makes the whole `ref` invalid,
        /// whatever surrounds it.
        #[test]
        fn valid_ref_rejects_a_disallowed_character(
            prefix in allowed_string(0, 20),
            bad in proptest::sample::select(vec!['/', ' ', '\n', '\t', '#', '"']),
            suffix in allowed_string(0, 20),
        ) {
            let mut reference = prefix;
            reference.push(bad);
            reference.push_str(&suffix);
            prop_assert!(!valid_ref(&reference));
        }

        /// `valid_topic` is exactly "non-empty and within the byte bound", for
        /// every input and every bound.
        #[test]
        fn valid_topic_matches_its_definition(topic in any::<String>(), max in 0usize..400) {
            let expected = !topic.is_empty() && topic.len() <= max;
            prop_assert_eq!(valid_topic(&topic, max), expected);
        }

        /// A `call` payload with a non-empty method and any JSON arguments
        /// parses back to exactly that method and those arguments.
        #[test]
        fn call_request_roundtrips_method_and_args(
            method in ".{1,32}",
            args in arb_json(),
        ) {
            let payload = json!({ "method": method, "args": args });
            let request = CallRequest::parse(&payload).expect("a well-formed payload parses");
            prop_assert_eq!(request.method, method);
            prop_assert_eq!(request.args, args);
        }

        /// A payload whose method is empty (or absent) is always refused.
        #[test]
        fn call_request_refuses_an_empty_method(args in arb_json()) {
            let payload = json!({ "method": "", "args": args });
            prop_assert!(CallRequest::parse(&payload).is_err());
        }
    }
}
