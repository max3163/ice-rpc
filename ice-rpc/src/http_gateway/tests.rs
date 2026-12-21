//! Unit tests of the HTTP gateway.

use super::cors::is_origin_allowed;
use super::introspection::{
    IntrospectionFilter, IntrospectionRoute, introspection_filter, introspection_route,
    introspection_schema, introspection_services,
};
use super::query::{
    is_json_content_type, params_to_json, parse_json_body, parse_query_string, parse_scalar,
    percent_decode, split_path,
};
use super::*;
use crate::json::{JsonArgInfo, JsonEventSink, JsonInvoker, JsonMethodInfo};

/// The declared surface of the fake service used by the introspection tests.
static DEMO_METHODS: &[JsonMethodInfo] = &[JsonMethodInfo::new(
    "ping",
    &[JsonArgInfo::new("name", "String")],
    "bool",
    "String",
    false,
)];

/// A JSON view that only carries metadata.
struct DemoInvoker;

#[async_trait::async_trait]
impl JsonInvoker for DemoInvoker {
    fn service_name(&self) -> &'static str {
        "Demo"
    }

    fn methods(&self) -> &'static [JsonMethodInfo] {
        DEMO_METHODS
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

fn demo_factory() -> std::sync::Arc<dyn JsonInvoker> {
    std::sync::Arc::new(DemoInvoker)
}

fn demo_registry() -> JsonInvokerRegistry {
    JsonInvokerRegistry::new(HashMap::from([(
        "Demo",
        demo_factory as JsonInvokerFactory,
    )]))
}

fn gateway_with(config: HttpGatewayConfig) -> HttpGateway {
    HttpGateway {
        registry: demo_registry(),
        config,
    }
}

#[test]
fn parse_scalar_handles_the_documented_literals() {
    assert_eq!(parse_scalar("true"), Value::Bool(true));
    assert_eq!(parse_scalar("TRUE"), Value::Bool(true));
    assert_eq!(parse_scalar("false"), Value::Bool(false));
    assert_eq!(parse_scalar("null"), Value::Null);
    assert_eq!(parse_scalar("none"), Value::Null);
    assert_eq!(parse_scalar("42"), Value::Number(42.into()));
    assert_eq!(parse_scalar("-1"), Value::Number((-1).into()));
    assert_eq!(parse_scalar("Alice"), Value::String("Alice".into()));
    assert_eq!(parse_scalar(""), Value::String(String::new()));
}

#[test]
fn params_to_json_handles_empty_single_and_multiple_params() {
    assert_eq!(params_to_json(&HashMap::new()), Value::Null);

    let single = HashMap::from([("name".to_string(), "Alice".to_string())]);
    assert_eq!(params_to_json(&single), Value::String("Alice".into()));

    let multiple = HashMap::from([
        ("name".to_string(), "Alice".to_string()),
        ("age".to_string(), "30".to_string()),
    ]);
    let result = params_to_json(&multiple);
    let obj = result.as_object().expect("several params become an object");
    assert_eq!(obj["name"], Value::String("Alice".into()));
    assert_eq!(obj["age"], Value::Number(30.into()));
}

#[test]
fn split_path_two_segments() {
    assert_eq!(
        split_path("/DatabaseService/get_user_age"),
        Some(("DatabaseService".into(), "get_user_age".into()))
    );
}

#[test]
fn split_path_invalid() {
    assert_eq!(split_path("/"), None);
    assert_eq!(split_path("/onlyone"), None);
    assert_eq!(split_path("/a/b/c"), None);
    assert_eq!(split_path("/a//b"), None);
}

#[test]
fn parse_query_string_decodes_pairs_and_escapes() {
    let params = parse_query_string("name=Alice&age=30&msg=hello+world%21");
    assert_eq!(params.get("name").map(String::as_str), Some("Alice"));
    assert_eq!(params.get("age").map(String::as_str), Some("30"));
    assert_eq!(params.get("msg").map(String::as_str), Some("hello world!"));
}

#[test]
fn percent_decode_plain() {
    assert_eq!(percent_decode("hello"), "hello");
    assert_eq!(percent_decode("hello+world"), "hello world");
    assert_eq!(percent_decode("a%21b"), "a!b");
    assert_eq!(percent_decode("%C3%A9"), "é");
}

#[test]
fn error_body_carries_the_stable_code() {
    let body = error_body("E_BUSINESS", "denied");
    assert_eq!(body["status"], "error");
    assert_eq!(body["code"], "E_BUSINESS");
    assert_eq!(body["error"], "denied");
}

#[test]
fn parse_json_body_handles_empty_valid_and_invalid_bodies() {
    assert_eq!(
        parse_json_body("").expect("empty body is valid"),
        Value::Null
    );
    assert_eq!(
        parse_json_body("  \n").expect("blank body is valid"),
        Value::Null
    );
    assert_eq!(
        parse_json_body(r#"{"name":"Alice"}"#).expect("valid JSON"),
        serde_json::json!({ "name": "Alice" })
    );
    let message = parse_json_body("{not json}").expect_err("invalid JSON must be refused");
    assert!(message.contains("not valid JSON"), "{message}");
}

#[test]
fn only_the_json_media_type_is_accepted_for_a_post() {
    assert!(is_json_content_type("application/json"));
    assert!(is_json_content_type("application/json; charset=utf-8"));
    assert!(is_json_content_type(" Application/JSON ; charset=utf-8"));
    assert!(!is_json_content_type("text/plain"));
    assert!(!is_json_content_type("application/x-www-form-urlencoded"));
    assert!(!is_json_content_type("application/json-patch+json"));
    assert!(!is_json_content_type(""));
}

#[test]
fn introspection_route_recognizes_both_paths_and_a_trailing_slash() {
    assert!(matches!(
        introspection_route("/_rpc/services"),
        Some(IntrospectionRoute::Services)
    ));
    assert!(matches!(
        introspection_route("_rpc/services/"),
        Some(IntrospectionRoute::Services)
    ));
    assert!(matches!(
        introspection_route("/_rpc/schema"),
        Some(IntrospectionRoute::Schema)
    ));
    assert!(introspection_route("/_rpc/other").is_none());
    assert!(introspection_route("/Demo/ping").is_none());
}

#[test]
fn service_names_are_sorted_without_building_an_invoker() {
    fn unreachable_factory() -> std::sync::Arc<dyn JsonInvoker> {
        unreachable!("listing names must not build an invoker")
    }

    let registry = JsonInvokerRegistry::new(HashMap::from([
        ("Beta", unreachable_factory as JsonInvokerFactory),
        ("Alpha", unreachable_factory as JsonInvokerFactory),
    ]));

    assert_eq!(registry.service_names(), vec!["Alpha", "Beta"]);
}

#[test]
fn introspection_filter_validates_service_and_method() {
    let filter = introspection_filter("service=Demo&method=ping").expect("valid filter");
    assert_eq!(filter.service.as_deref(), Some("Demo"));
    assert_eq!(filter.method.as_deref(), Some("ping"));
    assert!(!filter.is_empty());

    let message = introspection_filter("method=ping").expect_err("method alone is ambiguous");
    assert!(message.contains("requires 'service'"), "{message}");
    assert!(introspection_filter("service=").is_err());
    assert!(introspection_filter("service=Demo&method=").is_err());
}

#[test]
fn introspection_services_lists_the_method_names() {
    let registry = demo_registry();
    let body = crate::rt::test_block_on(introspection_services(
        &registry,
        &IntrospectionFilter::default(),
    ))
    .expect("the full surface is readable");

    assert_eq!(body["protocol"], crate::codegen::PROTOCOL_VERSION);
    assert_eq!(body["services"][0]["name"], "Demo");
    assert_eq!(body["services"][0]["methods"][0], "ping");
}

#[test]
fn introspection_schema_describes_arguments_and_flags() {
    let registry = demo_registry();
    let body = crate::rt::test_block_on(introspection_schema(
        &registry,
        &IntrospectionFilter::default(),
    ))
    .expect("the full surface is readable");
    let method = &body["services"][0]["methods"][0];

    assert_eq!(method["name"], "ping");
    assert_eq!(method["args"][0]["name"], "name");
    assert_eq!(method["args"][0]["type"], "String");
    assert_eq!(method["returns"]["ok"], "bool");
    assert_eq!(method["returns"]["error"], "String");
    assert_eq!(method["oneway"], false);
    assert_eq!(method["streaming"], true);
}

#[test]
fn a_filtered_services_query_returns_the_schema_shape() {
    let registry = demo_registry();
    let filter = introspection_filter("service=Demo&method=ping").expect("valid filter");
    let body = crate::rt::test_block_on(introspection_services(&registry, &filter))
        .expect("known service and method");

    assert_eq!(body["services"][0]["name"], "Demo");
    assert_eq!(body["services"][0]["methods"][0]["name"], "ping");
    assert_eq!(
        body["services"][0]["methods"][0]["args"][0]["type"],
        "String"
    );
}

#[test]
fn an_unknown_service_is_reported() {
    let registry = demo_registry();
    let filter = introspection_filter("service=Missing").expect("valid filter");
    let failure = crate::rt::test_block_on(introspection_schema(&registry, &filter))
        .expect_err("unknown service");

    assert_eq!(failure.status, 404);
    assert_eq!(failure.code, "E_UNKNOWN_SERVICE");
    assert!(failure.message.contains("Missing"), "{}", failure.message);
}

#[test]
fn an_unknown_method_is_reported() {
    let registry = demo_registry();
    let filter = introspection_filter("service=Demo&method=missing").expect("valid filter");
    let failure = crate::rt::test_block_on(introspection_schema(&registry, &filter))
        .expect_err("unknown method");

    assert_eq!(failure.status, 404);
    assert_eq!(failure.code, "E_UNKNOWN_METHOD");
    assert!(failure.message.contains("missing"), "{}", failure.message);
}

#[test]
fn the_configuration_defaults_and_builder_are_stable() {
    let config = HttpGatewayConfig::new();
    assert_eq!(config.bind_address(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(
        config.origin,
        OriginPolicy::AllowDomains(vec![allowed_origin_domain()])
    );
    assert_eq!(config.introspection, Introspection::Enabled);
    assert_eq!(config.unmatched, Unmatched::NotFound);
    assert_eq!(config.max_body_bytes, DEFAULT_MAX_BODY_BYTES);
    assert_eq!(DEFAULT_MAX_BODY_BYTES, 10 * 1024 * 1024);
    assert_eq!(HttpGatewayConfig::default(), config);

    let config = config
        .with_bind_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
        .with_origin_policy(OriginPolicy::AllowAny)
        .with_introspection(Introspection::Disabled)
        .with_unmatched(Unmatched::Decline)
        .with_max_body_bytes(4096);
    assert_eq!(config.bind_address(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    assert_eq!(config.origin, OriginPolicy::AllowAny);
    assert_eq!(config.introspection, Introspection::Disabled);
    assert_eq!(config.unmatched, Unmatched::Decline);
    assert_eq!(config.max_body_bytes, 4096);
}

#[test]
fn an_origin_allowlist_matches_domains_and_subdomains_only() {
    let domains = vec!["example.com".to_string()];

    assert!(is_origin_allowed("https://example.com", &domains));
    assert!(is_origin_allowed("http://app.example.com:8080", &domains));
    assert!(is_origin_allowed("example.com", &domains));
    assert!(!is_origin_allowed("https://evil-example.com", &domains));
    assert!(!is_origin_allowed(
        "https://example.com.evil.test",
        &domains
    ));
    assert!(!is_origin_allowed("https://example.com", &[]));
}

#[test]
fn the_origin_rejection_follows_the_configured_policy() {
    let allowlist = HttpGatewayConfig::new()
        .with_origin_policy(OriginPolicy::AllowDomains(vec!["example.com".to_string()]));
    let gateway = gateway_with(allowlist);
    let message = gateway
        .origin_rejection("https://evil.test")
        .expect("a foreign origin is refused");
    assert!(message.contains("example.com"), "{message}");

    let any = gateway_with(HttpGatewayConfig::new().with_origin_policy(OriginPolicy::AllowAny));
    assert!(any.origin_rejection("https://evil.test").is_none());

    let disabled =
        gateway_with(HttpGatewayConfig::new().with_origin_policy(OriginPolicy::Disabled));
    assert!(disabled.origin_rejection("https://evil.test").is_none());
}

#[test]
fn declining_claims_only_the_served_paths() {
    let gateway = gateway_with(HttpGatewayConfig::new().with_unmatched(Unmatched::Decline));
    let is_claimed = |path: &str| crate::rt::test_block_on(gateway.is_claimed(path));

    assert!(is_claimed("/_rpc/services"));
    assert!(is_claimed("/Demo/ping"));
    assert!(!is_claimed("/Demo/missing"));
    assert!(!is_claimed("/Missing/ping"));
    assert!(!is_claimed("/health"));
}

#[test]
fn disabling_introspection_makes_its_routes_unclaimed() {
    let gateway =
        gateway_with(HttpGatewayConfig::new().with_introspection(Introspection::Disabled));

    assert!(!crate::rt::test_block_on(
        gateway.is_claimed("/_rpc/services")
    ));
    assert!(crate::rt::test_block_on(gateway.is_claimed("/Demo/ping")));
}
