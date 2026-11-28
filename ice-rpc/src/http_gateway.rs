//! HTTP REST gateway — Automatic exposure of ice-rpc services.
//!
//! This module provides a [trillium]-based HTTP server that exposes the ice-rpc
//! services through a REST API. Each service method is accessible at the
//! URL `/{service}/{method}` with the parameters passed as a query string
//! (GET) or as a JSON body (POST).
//!
//! The server itself is runtime-agnostic; the trillium adapter that drives it is
//! chosen by the `http-*` features, one per execution mode:
//!
//! | Feature | Adapter | Mode |
//! |---|---|---|
//! | `http-threads` | `trillium-smol` | `rt-async` (the default) |
//! | `http-smol` | `trillium-smol` | `smol` |
//! | `http-tokio` | `trillium-tokio` | `tokio` |
//!
//! Enabling `http` without one of them is a compile error, and a mismatch
//! between an adapter and the mode is not expressible: each adapter enables the
//! mode it belongs to. `http-tokio` runs the server on the application's tokio
//! runtime; the two `trillium-smol` adapters run it on the executor
//! `trillium-smol` embeds (`async-global-executor`), which is a pool of its own
//! — the ice-rpc tasks themselves stay on the executor of the selected mode.
//!
//! # Quick start
//!
//! ```rust,ignore
//! fn main() {
//!     // Initializes the framework (without a global service registry). The
//!     // returned guard must stay alive for the whole process lifetime.
//!     let _guard = ice_rpc::codegen::init();
//!
//!     smol::block_on(async {
//!         // Starts the HTTP gateway exposing the chosen services.
//!         ice_rpc::start_http_gateway!(8080, DatabaseServiceProxy, ConfigServiceProxy).await;
//!
//!         // The server runs until Ctrl+C
//!         ice_rpc::codegen::wait_for_shutdown().await;
//!     });
//! }
//! ```
//!
//! # URL format
//!
//! | HTTP method | URL | Parameters |
//! |---|---|---|
//! | GET | `/{service}/{method}?arg1=val1&arg2=val2` | Query string |
//! | POST | `/{service}/{method}` | JSON body |
//!
//! # Response format
//!
//! ```json
//! {"status":"ok","data":{...}}
//! {"status":"ok"}                       // the service emitted no value
//! {"status":"accepted","delivered":true} // one-way method: no answer exists
//! {"status":"error","code":"E_BUSINESS","error":"message"}
//! ```
//!
//! The `code` of a failure is the same vocabulary the Node.js gateway and the
//! Phoenix Channels gateway expose (`E_INVALID_ARGS`, `E_BUSINESS`,
//! `E_TRANSPORT`, `E_INVALID_JSON`, …), so a Web client can switch on it instead
//! of parsing the human-readable `error`.
//!
//! | Case | HTTP status |
//! |---|---|
//! | the call succeeded | `200` |
//! | the service emitted no value | `200`, without `data` |
//! | **one-way method** | **`202`**, with `delivered` |
//! | invalid arguments, or a business error | `400` |
//! | the transport failed | `502` |
//! | unknown service, or unknown method | `404` |
//! | another HTTP verb | `405` |
//!
//! `202 Accepted` is the honest answer for a one-way method: the gateway
//! published the request, and **no answer will ever exist**. `delivered` says
//! whether a subscriber took the sample; it is not an acknowledgement that the
//! service processed it, so `delivered: false` is still a `202`, not an error.
//!
//! Only the reading of **one** value is exposed: a browser cannot consume an
//! endless stream, and waiting for every value would buffer it in memory.
//!
//! # CORS
//!
//! The gateway answers a browser preflight (`OPTIONS`) for an origin accepted by
//! [`allowed_origin_domain()`], and echoes that origin in
//! `Access-Control-Allow-Origin` on every response. The allowlist is still the
//! `Origin` check below, so widening it remains a deployment decision. A page
//! served from a custom scheme (`app://`, `file://`) must therefore either use a
//! matching `ICE_HTTP_ALLOWED_ORIGIN` or go through the Phoenix Channels gateway,
//! which has its own explicit origin policy.

// Each `http-*` feature brings its own trillium runtime adapter; the module is
// compiled only when one of them is on.
use crate::gateway_registry::JsonInvokerRegistry;
use crate::json::{JsonCallError, JsonInvokerFactory, JsonOutcome, first_json};
use serde_json::Value;
use std::collections::HashMap;
use trillium::{Conn, Handler, Method};

/// Trillium handler implementing the `/{service}/{method}` REST routes.
struct HttpGateway {
    registry: JsonInvokerRegistry,
}

impl Handler for HttpGateway {
    async fn run(&self, mut conn: Conn) -> Conn {
        // Origin check. The header is the only browser-originated input here, so
        // it is validated once and reused for the CORS response headers.
        let origin = conn.request_headers().get_str("origin").map(str::to_string);
        if let Some(origin) = origin.as_deref()
            && !is_origin_allowed(origin)
        {
            log::warn!(
                "Origin rejected: '{}' (allowed domain: *.{})",
                origin,
                allowed_origin_domain()
            );
            return json_response(
                conn,
                403,
                error_body(
                    "E_UNAUTHORIZED",
                    format!(
                        "Origin '{origin}' is not allowed. Only the domain '{}' is accepted.",
                        allowed_origin_domain()
                    ),
                ),
            );
        }

        // A browser sends a preflight before a cross-origin POST with a JSON
        // body. Answering it is what makes the gateway usable from a Web page;
        // without an Origin the request is not a browser preflight, so the
        // historical 405 is preserved.
        if matches!(conn.method(), Method::Options) {
            return match origin.as_deref() {
                Some(_) => cors_preflight(conn, origin.as_deref()),
                None => json_response(
                    conn,
                    405,
                    error_body(
                        "E_METHOD_NOT_ALLOWED",
                        "Method not allowed. Use GET or POST.",
                    ),
                ),
            };
        }

        let Some((service, method)) = split_path(conn.path()) else {
            return with_cors(
                json_response(
                    conn,
                    404,
                    error_body(
                        "E_UNKNOWN_ROUTE",
                        "Invalid route. Expected URL format: /{service}/{method}",
                    ),
                ),
                origin.as_deref(),
            );
        };

        let response = match conn.method() {
            Method::Get => {
                // Converts the query params into a JSON object.
                let params = parse_query_string(conn.querystring());
                let json_params = params_to_json(&params);
                invoke_service(&self.registry, &service, &method, json_params, conn).await
            }
            Method::Post => {
                let body = conn.request_body_string().await.unwrap_or_default();
                let json_params = match parse_json_body(&body) {
                    Ok(value) => value,
                    Err(message) => {
                        return with_cors(
                            json_response(conn, 400, error_body("E_INVALID_JSON", message)),
                            origin.as_deref(),
                        );
                    }
                };
                invoke_service(&self.registry, &service, &method, json_params, conn).await
            }
            _ => json_response(
                conn,
                405,
                error_body(
                    "E_METHOD_NOT_ALLOWED",
                    "Method not allowed. Use GET or POST.",
                ),
            ),
        };
        with_cors(response, origin.as_deref())
    }
}

/// Splits the request path into `(service, method)`.
///
/// Expects exactly two non-empty segments: `/{service}/{method}`.
fn split_path(path: &str) -> Option<(String, String)> {
    let trimmed = path.trim_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let mut segments = trimmed.split('/');
    let service = segments.next()?.to_string();
    let method = segments.next()?.to_string();
    if segments.next().is_some() {
        // More than two segments.
        return None;
    }
    if service.is_empty() || method.is_empty() {
        return None;
    }
    Some((service, method))
}

/// Parses a raw query string (`a=b&c=d`) into a map of decoded strings.
///
/// Trillium does not ship a query-string parser; this minimal implementation
/// covers the subset used by the gateway: scalar values, `+` as space, and
/// percent-encoding.
fn parse_query_string(querystring: &str) -> HashMap<String, String> {
    let mut params = HashMap::new();
    if querystring.is_empty() {
        return params;
    }
    for pair in querystring.split('&') {
        let (key, value) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        params.insert(percent_decode(key), percent_decode(value));
    }
    params
}

/// Minimal percent-decoder supporting `%XX` escapes and `+` as space.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                match (hex_value(bytes[i + 1]), hex_value(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi << 4) | lo);
                    }
                    _ => out.extend_from_slice(&bytes[i..i + 3]),
                }
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Returns the numeric value of a hexadecimal digit.
fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Builds the JSON body of a failure, with the stable code every JSON transport
/// exposes.
///
/// `code` is additive: `error` stays the human-readable message a client already
/// reads, while a Web client can switch on the code without parsing prose.
fn error_body(code: &str, error: impl Into<String>) -> Value {
    serde_json::json!({
        "status": "error",
        "code": code,
        "error": error.into(),
    })
}

/// Parses the body of a `POST`.
///
/// An empty body keeps its historical meaning — "no argument" — so a zero-argument
/// method called with `curl -X POST` still works. A non-empty body that is not
/// valid JSON is reported as `E_INVALID_JSON` instead of being silently passed as
/// `null`, which used to surface as a misleading invalid-parameter error.
fn parse_json_body(body: &str) -> Result<Value, String> {
    if body.trim().is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(body)
        .map_err(|error| format!("the request body is not valid JSON: {error}"))
}

/// Adds the CORS response headers for an origin accepted by the gateway.
///
/// The origin is echoed rather than replaced by `*`, so a credentialed request
/// keeps working and an unauthorized origin never receives a permissive header.
fn with_cors(conn: Conn, origin: Option<&str>) -> Conn {
    match origin {
        // `with_response_header` requires a value that lives as long as the
        // response, so the accepted origin is owned here. A preflight or a JSON
        // answer is one allocation; reading a rejected origin never allocates.
        Some(origin) => conn
            .with_response_header("access-control-allow-origin", origin.to_owned())
            .with_response_header("vary", "origin"),
        None => conn,
    }
}

/// Answers a browser preflight (`OPTIONS`) for an accepted origin.
fn cors_preflight(conn: Conn, origin: Option<&str>) -> Conn {
    let conn = conn
        .with_status(204)
        .with_response_header("access-control-allow-methods", "GET, POST, OPTIONS")
        .with_response_header(
            "access-control-allow-headers",
            "content-type, authorization",
        )
        .with_response_header("access-control-max-age", "600");
    with_cors(conn, origin).halt()
}

/// Builds a JSON response with the given status code.
fn json_response(conn: Conn, status: u16, value: Value) -> Conn {
    conn.with_response_header("content-type", "application/json")
        .with_status(status)
        .with_body(value.to_string())
        .halt()
}

/// Converts the HTTP query params into a JSON object.
///
/// Scalar values are interpreted as JSON:
/// - `"true"` / `"false"` → boolean
/// - integers → integer number
/// - otherwise → string
fn params_to_json(params: &HashMap<String, String>) -> Value {
    match params.len() {
        0 => Value::Null,
        // Single parameter: pass the value directly, without the key.
        1 => match params.values().next() {
            Some(val) => parse_scalar(val),
            // Defensive: never abort the process here.
            None => Value::Null,
        },
        _ => Value::Object(
            params
                .iter()
                .map(|(k, v)| (k.clone(), parse_scalar(v)))
                .collect(),
        ),
    }
}

/// Tries to interpret a string as a JSON scalar.
fn parse_scalar(s: &str) -> Value {
    if s.is_empty() {
        return Value::String(String::new());
    }
    if s.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if s.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if s.eq_ignore_ascii_case("null") || s.eq_ignore_ascii_case("none") {
        return Value::Null;
    }
    if let Ok(n) = s.parse::<i64>() {
        return Value::Number(n.into());
    }
    if let Ok(n) = s.parse::<f64>()
        && n.is_finite()
        && let Some(num) = serde_json::Number::from_f64(n)
    {
        return Value::Number(num);
    }
    Value::String(s.to_string())
}

/// Calls the service through its JSON view and formats the HTTP response.
///
/// **One** value is read ([`first_json`]): a browser cannot consume an endless
/// stream, and the call is cancelled after that first event.
async fn invoke_service(
    registry: &JsonInvokerRegistry,
    service: &str,
    method: &str,
    params: Value,
    conn: Conn,
) -> Conn {
    // Validates the service and method names.
    if service.is_empty() || method.is_empty() {
        return json_response(
            conn,
            400,
            error_body(
                "E_INVALID_ARGS",
                "Service and method names are required in the URL: /{service}/{method}",
            ),
        );
    }

    // Resolves the JSON view of the service.
    let Some(invoker) = registry.get_or_create(service).await else {
        return json_response(
            conn,
            404,
            error_body(
                "E_UNKNOWN_SERVICE",
                format!(
                    "Unknown service '{}'. Make sure this service is exposed via start_http_gateway!.",
                    service
                ),
            ),
        );
    };

    // No such method: the route is wrong, answered without touching the bus.
    let Some(result) = first_json(invoker.as_ref(), method, params).await else {
        return json_response(
            conn,
            404,
            error_body(
                "E_UNKNOWN_METHOD",
                format!("Unknown method '{}' for service '{}'", method, service),
            ),
        );
    };

    match result {
        Ok(JsonOutcome::Value(data)) => json_response(
            conn,
            200,
            serde_json::json!({ "status": "ok", "data": data }),
        ),
        // A completion without a value is legitimate: no `data`, not a failure.
        Ok(JsonOutcome::Nothing) => json_response(conn, 200, serde_json::json!({ "status": "ok" })),
        // One-way methods never answer: `202 Accepted`, `delivered: false` included.
        Ok(JsonOutcome::Accepted { delivered }) => json_response(
            conn,
            202,
            serde_json::json!({ "status": "accepted", "delivered": delivered }),
        ),
        Err(error) => {
            // A transport failure is not the caller's mistake: not a bad request.
            let (status, code, message) = match error {
                JsonCallError::InvalidArgs(message) => (400, "E_INVALID_ARGS", message),
                JsonCallError::Business(message) => (400, "E_BUSINESS", message),
                JsonCallError::Transport(message) => (502, "E_TRANSPORT", message),
            };
            json_response(conn, status, error_body(code, message))
        }
    }
}

/// Allowed domain for the HTTP `Origin` header.
///
/// If the `Origin` header is present, its value must match
/// `*.{domain}` or `{domain}` exactly. Default: `"my-domain.com"`.
/// Overridable via the `ICE_HTTP_ALLOWED_ORIGIN` environment variable.
fn allowed_origin_domain() -> String {
    std::env::var("ICE_HTTP_ALLOWED_ORIGIN")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "my-domain.com".to_string())
}

/// Checks whether an `Origin` header value matches the allowed domain.
///
///
/// Extracts the host from the URL and checks that it ends with `.domain` or
/// matches the domain exactly.
fn is_origin_allowed(origin: &str) -> bool {
    let allowed = allowed_origin_domain();

    // Host of the origin URL ("https://sub.my-domain.com:8080" → "sub.my-domain.com").
    let host = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
        .unwrap_or(origin)
        .split(':')
        .next()
        .unwrap_or("")
        .split('/')
        .next()
        .unwrap_or("");

    if host.is_empty() {
        return false;
    }

    host == allowed || host.ends_with(&format!(".{}", allowed))
}

/// Builds the REST handler over an existing invoker registry.
///
/// The registry is shared with the Phoenix Channels gateway when both are
/// mounted on the same server, so a service is instantiated once.
pub(crate) fn http_handler(registry: JsonInvokerRegistry) -> impl Handler {
    HttpGateway { registry }
}

/// Serves a trillium handler on `127.0.0.1:{port}` until the global token fires.
///
/// Both gateways use this function: REST alone, or REST composed with Phoenix
/// Channels on the same listener.
pub(crate) async fn serve_trillium(port: u16, handler: impl Handler) {
    // Shutdown driven by the global token; Trillium's own signal handling is off.
    let swansong = trillium::Swansong::new();
    let signal_swansong = swansong.clone();
    let cancel = crate::global_cancel_token().clone();
    crate::rt::spawn(async move {
        cancel.cancelled().await;
        signal_swansong.shut_down().await;
    });

    // One runtime adapter per mode: `http-tokio`, or `http-smol` / `http-threads`
    // on `trillium-smol`.
    #[cfg(feature = "http-tokio")]
    {
        trillium_tokio::config()
            .with_port(port)
            .with_host("127.0.0.1")
            .without_signals()
            .with_swansong(swansong)
            .run_async(handler)
            .await;
    }

    #[cfg(all(
        not(feature = "http-tokio"),
        any(feature = "http-smol", feature = "http-threads")
    ))]
    {
        trillium_smol::config()
            .with_port(port)
            .with_host("127.0.0.1")
            .without_signals()
            .with_swansong(swansong)
            .run_async(handler)
            .await;
    }
}

/// Starts the HTTP REST gateway server on the specified port.
///
/// Receives the mapping of the services to expose (`logical name → proxy factory`).
/// Prefer the [`start_http_gateway!`] macro which builds this mapping
/// automatically from the list of proxies.
///
/// This function is async and **blocks** until the server stops
/// (Ctrl+C or [`global_cancel_token`](crate::global_cancel_token)).
pub async fn start_http_server(port: u16, factories: HashMap<&'static str, JsonInvokerFactory>) {
    let registry = JsonInvokerRegistry::new(factories);

    log::info!(
        "🌐 ice-rpc HTTP REST gateway started on http://localhost:{}",
        port
    );
    log::info!(
        "   URL format : http://localhost:{}/{{service}}/{{method}}",
        port
    );
    log::info!(
        "   Example GET  : curl http://localhost:{}/DatabaseService/get_user_age?name=Alice",
        port
    );
    log::info!(
        "   Example POST : curl -X POST http://localhost:{}/DatabaseService/get_person -H 'Content-Type: application/json' -d '{{\"nom\":\"Dupont\",\"prenom\":\"Jean\"}}'",
        port
    );

    serve_trillium(port, http_handler(registry)).await;

    log::info!("HTTP server stopped.");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_scalar_bool_true() {
        assert_eq!(parse_scalar("true"), Value::Bool(true));
        assert_eq!(parse_scalar("TRUE"), Value::Bool(true));
    }

    #[test]
    fn parse_scalar_bool_false() {
        assert_eq!(parse_scalar("false"), Value::Bool(false));
    }

    #[test]
    fn parse_scalar_null() {
        assert_eq!(parse_scalar("null"), Value::Null);
        assert_eq!(parse_scalar("none"), Value::Null);
    }

    #[test]
    fn parse_scalar_integer() {
        assert_eq!(parse_scalar("42"), Value::Number(42.into()));
        assert_eq!(parse_scalar("-1"), Value::Number((-1).into()));
    }

    #[test]
    fn parse_scalar_string() {
        assert_eq!(parse_scalar("Alice"), Value::String("Alice".into()));
    }

    #[test]
    fn parse_scalar_empty() {
        assert_eq!(parse_scalar(""), Value::String(String::new()));
    }

    #[test]
    fn params_to_json_empty() {
        let params = HashMap::new();
        assert_eq!(params_to_json(&params), Value::Null);
    }

    #[test]
    fn params_to_json_single() {
        let mut params = HashMap::new();
        params.insert("name".into(), "Alice".into());
        assert_eq!(params_to_json(&params), Value::String("Alice".into()));
    }

    #[test]
    fn params_to_json_multiple() {
        let mut params = HashMap::new();
        params.insert("name".into(), "Alice".into());
        params.insert("age".into(), "30".into());
        let result = params_to_json(&params);
        assert!(result.is_object());
        let obj = result.as_object().unwrap();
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
    fn parse_query_string_basic() {
        let params = parse_query_string("name=Alice&age=30");
        assert_eq!(params.get("name").map(String::as_str), Some("Alice"));
        assert_eq!(params.get("age").map(String::as_str), Some("30"));
    }

    #[test]
    fn parse_query_string_percent_decoding() {
        let params = parse_query_string("msg=hello+world%21");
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
    fn parse_json_body_keeps_an_empty_body_as_no_argument() {
        assert_eq!(
            parse_json_body("").expect("empty body is valid"),
            Value::Null
        );
        assert_eq!(
            parse_json_body("  \n").expect("blank body is valid"),
            Value::Null
        );
    }

    #[test]
    fn parse_json_body_accepts_a_json_value() {
        assert_eq!(
            parse_json_body(r#"{"name":"Alice"}"#).expect("valid JSON"),
            serde_json::json!({ "name": "Alice" })
        );
    }

    #[test]
    fn parse_json_body_reports_invalid_json() {
        let message = parse_json_body("{not json}").expect_err("invalid JSON must be refused");
        assert!(message.contains("not valid JSON"), "{message}");
    }
}
