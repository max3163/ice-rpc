//! End-to-end test of the HTTP gateway composition surface.
//!
//! The gateway is mounted with `ice_rpc::http::handler_with_config` and
//! [`Unmatched::Decline`], next to two custom trillium handlers: one answering
//! `/health` before the gateway, and one final fallback. The test asserts that
//! the generated routes, the introspection routes and the custom ones coexist on
//! one listener, and that a second server honours the CORS, introspection and
//! bind-address configuration.
//!
//! The requests are written over a raw TCP socket, so the test needs no HTTP
//! client dependency and observes the response headers directly.

#![cfg(feature = "http-tokio")]
#![allow(clippy::unwrap_used)] // tests may panic

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use ice_rpc::codegen::serde_json::{Value, json};
use ice_rpc::http::trillium::{Conn, Handler};
use ice_rpc::http::{self, HttpGatewayConfig, Introspection, OriginPolicy, Unmatched};
use ice_rpc::json::{
    JsonCallError, JsonEventSink, JsonInvoker, JsonInvokerFactory, JsonMethodInfo, JsonStreamEvent,
};

/// The declared surface of [`MockInvoker`], which [`Unmatched::Decline`] reads to
/// tell a known method from an unknown one.
static MOCK_METHODS: &[JsonMethodInfo] = &[
    JsonMethodInfo::new("echo", &[], "bool", "String", false),
    JsonMethodInfo::new("fail", &[], "bool", "String", false),
    JsonMethodInfo::new("broken", &[], "bool", "String", false),
];

/// The JSON view of the single service the gateways expose.
struct MockInvoker;

#[ice_rpc::codegen::async_trait::async_trait]
impl JsonInvoker for MockInvoker {
    fn service_name(&self) -> &'static str {
        "MockService"
    }

    fn methods(&self) -> &'static [JsonMethodInfo] {
        MOCK_METHODS
    }

    async fn invoke_json_stream(
        &self,
        method: &str,
        _args: Value,
        sink: JsonEventSink,
    ) -> Option<()> {
        match method {
            "echo" => {
                if !sink
                    .send(JsonStreamEvent::Next(json!({ "ok": true })))
                    .await
                {
                    return Some(());
                }
                let _ = sink.send(JsonStreamEvent::Complete).await;
                Some(())
            }
            "fail" => {
                let _ = sink.fail(JsonCallError::Business("no".to_string())).await;
                Some(())
            }
            "broken" => {
                let _ = sink
                    .fail(JsonCallError::Transport(
                        "ProtocolMismatch: remove /tmp/iceoryx2 and rebuild".to_string(),
                    ))
                    .await;
                Some(())
            }
            _ => None,
        }
    }
}

fn factory() -> Arc<dyn JsonInvoker> {
    Arc::new(MockInvoker)
}

fn factories() -> HashMap<&'static str, JsonInvokerFactory> {
    HashMap::from([("MockService", factory as JsonInvokerFactory)])
}

/// A custom handler answering one endpoint and declining every other path.
#[derive(Clone)]
struct Health;

impl Handler for Health {
    async fn run(&self, conn: Conn) -> Conn {
        if conn.path() == "/health" {
            conn.ok("healthy")
        } else {
            // Not ours: the next handler in the tuple runs.
            conn
        }
    }
}

/// The last handler of the list: what a declined request ends on.
#[derive(Clone)]
struct NoRoute;

impl Handler for NoRoute {
    async fn run(&self, conn: Conn) -> Conn {
        conn.with_status(404).with_body("no route").halt()
    }
}

/// The parsed answer of one raw HTTP/1.1 exchange.
struct Response {
    /// The numeric status code.
    status: u16,
    /// The header block, lowercased for case-insensitive assertions.
    head: String,
    /// The body, read to EOF because the request asked for `Connection: close`.
    body: String,
}

/// Sends one raw HTTP/1.1 request over a fresh TCP connection and parses the answer.
async fn exchange(port: u16, raw_request: String) -> Response {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("the gateway accepts the connection");
    stream
        .write_all(raw_request.as_bytes())
        .await
        .expect("the gateway reads the request");
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .await
        .expect("the gateway answers");

    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((raw.as_str(), ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .expect("an HTTP status line");
    Response {
        status,
        head: head.to_ascii_lowercase(),
        body: body.to_string(),
    }
}

/// Performs one body-less request over a fresh TCP connection.
async fn request(port: u16, method: &str, path: &str, origin: Option<&str>) -> Response {
    let origin_header = origin
        .map(|origin| format!("Origin: {origin}\r\n"))
        .unwrap_or_default();
    exchange(
        port,
        format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{origin_header}Connection: close\r\nContent-Length: 0\r\n\r\n"
        ),
    )
    .await
}

/// Performs one `POST` with a body and an optional `Content-Type`.
async fn post(port: u16, path: &str, content_type: Option<&str>, body: &str) -> Response {
    let content_type_header = content_type
        .map(|value| format!("Content-Type: {value}\r\n"))
        .unwrap_or_default();
    exchange(
        port,
        format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{content_type_header}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    )
    .await
}

/// Returns a port that was free a moment ago.
fn free_port() -> u16 {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
    probe.local_addr().expect("the probe address").port()
}

/// Waits until the server on `port` accepts a connection.
async fn wait_for(port: u16) {
    for _ in 0..100 {
        if tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the gateway did not start on port {port}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_handlers_and_the_configuration_compose_with_the_rest_routes() {
    // Server 1: custom routes on both sides of the gateway, decline mode, and a
    // small POST body limit so the oversize tests stay cheap.
    let compose_port = free_port();
    let compose_config = HttpGatewayConfig::new()
        .with_unmatched(Unmatched::Decline)
        .with_bind_address(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .with_max_body_bytes(64);
    let compose_server = {
        let config = compose_config.clone();
        tokio::spawn(async move {
            let gateway = http::handler_with_config(config.clone(), factories());
            http::serve_with_config(&config, compose_port, (Health, gateway, NoRoute)).await;
        })
    };

    // Server 2: introspection off, any origin, decline mode, and the loopback
    // address spelled as a parsed value instead of the constant.
    let policy_port = free_port();
    let policy_config = HttpGatewayConfig::new()
        .with_introspection(Introspection::Disabled)
        .with_origin_policy(OriginPolicy::AllowAny)
        .with_unmatched(Unmatched::Decline)
        .with_bind_address("127.0.0.1".parse().expect("a valid address"));
    let policy_server = {
        let config = policy_config.clone();
        tokio::spawn(async move {
            let gateway = http::handler_with_config(config.clone(), factories());
            http::serve_with_config(&config, policy_port, (gateway, NoRoute)).await;
        })
    };

    let result = tokio::time::timeout(Duration::from_secs(10), async {
        wait_for(compose_port).await;
        wait_for(policy_port).await;

        // A custom route mounted before the gateway wins.
        let health = request(compose_port, "GET", "/health", None).await;
        assert_eq!(health.status, 200);
        assert_eq!(health.body, "healthy");

        // The generated route still works.
        let call = request(compose_port, "GET", "/MockService/echo", None).await;
        assert_eq!(call.status, 200);
        assert!(call.body.contains("\"status\":\"ok\""), "{}", call.body);

        // A POST must declare the JSON media type: anything else is refused
        // before the body is parsed, so a browser "simple request" (text/plain,
        // form encoding) never reaches a served route.
        let wrong_type = post(
            compose_port,
            "/MockService/echo",
            Some("text/plain"),
            r#"{"x":1}"#,
        )
        .await;
        assert_eq!(wrong_type.status, 415);
        assert!(
            wrong_type.body.contains("E_UNSUPPORTED_MEDIA_TYPE"),
            "{}",
            wrong_type.body
        );

        // A missing Content-Type is refused too: a body-less simple request is
        // never preflighted, so the absent header must not fall through.
        let no_type = post(compose_port, "/MockService/echo", None, "").await;
        assert_eq!(no_type.status, 415);

        // With the JSON media type (parameters included) the POST reaches the service.
        let json_post = post(
            compose_port,
            "/MockService/echo",
            Some("application/json; charset=utf-8"),
            r#"{"x":1}"#,
        )
        .await;
        assert_eq!(json_post.status, 200);
        assert!(
            json_post.body.contains("\"status\":\"ok\""),
            "{}",
            json_post.body
        );

        // A body over the configured limit is reported as 413 instead of being
        // read as "no argument"; a body exactly at the limit still goes through.
        let oversized_body = format!("{{\"x\":\"{}\"}}", "a".repeat(64));
        let oversized = post(
            compose_port,
            "/MockService/echo",
            Some("application/json"),
            &oversized_body,
        )
        .await;
        assert_eq!(oversized.status, 413);
        assert!(
            oversized.body.contains("E_PAYLOAD_TOO_LARGE"),
            "{}",
            oversized.body
        );

        // The media-type check runs first: an oversized body of the wrong type
        // is still a 415.
        let oversized_wrong_type = post(
            compose_port,
            "/MockService/echo",
            Some("text/plain"),
            &oversized_body,
        )
        .await;
        assert_eq!(oversized_wrong_type.status, 415);

        // Exactly at the limit is accepted: the limit is inclusive.
        let at_limit = format!("{{\"x\":\"{}\"}}", "a".repeat(56));
        assert_eq!(at_limit.len(), 64);
        let accepted = post(
            compose_port,
            "/MockService/echo",
            Some("application/json"),
            &at_limit,
        )
        .await;
        assert_eq!(accepted.status, 200);
        assert!(
            accepted.body.contains("\"status\":\"ok\""),
            "{}",
            accepted.body
        );

        // The limit applies to a chunked body as well, not only to one framed
        // by Content-Length.
        let chunked = format!(
            "POST /MockService/echo HTTP/1.1\r\nHost: 127.0.0.1:{compose_port}\r\n\
             Content-Type: application/json\r\nTransfer-Encoding: chunked\r\n\
             Connection: close\r\n\r\n{:x}\r\n{oversized_body}\r\n0\r\n\r\n",
            oversized_body.len()
        );
        let chunked_too_large = exchange(compose_port, chunked).await;
        assert_eq!(chunked_too_large.status, 413);
        assert!(
            chunked_too_large.body.contains("E_PAYLOAD_TOO_LARGE"),
            "{}",
            chunked_too_large.body
        );

        // Introspection is claimed by the gateway...
        let services = request(compose_port, "GET", "/_rpc/services", None).await;
        assert_eq!(services.status, 200);
        assert!(services.body.contains("MockService"), "{}", services.body);

        // ...while a path it does not serve reaches the fallback after it.
        let unknown_route = request(compose_port, "GET", "/nope", None).await;
        assert_eq!(unknown_route.status, 404);
        assert_eq!(unknown_route.body, "no route");

        // An unknown service and an unknown method are declined too: the
        // gateway claims only what it can actually serve.
        let unknown_service = request(compose_port, "GET", "/Missing/echo", None).await;
        assert_eq!(unknown_service.status, 404);
        assert_eq!(unknown_service.body, "no route");
        let unknown_method = request(compose_port, "GET", "/MockService/nope", None).await;
        assert_eq!(unknown_method.status, 404);
        assert_eq!(unknown_method.body, "no route");

        // The default allowlist refuses a foreign origin on a served path.
        let refused = request(
            compose_port,
            "GET",
            "/MockService/echo",
            Some("https://evil.example.com"),
        )
        .await;
        assert_eq!(refused.status, 403);
        assert!(refused.body.contains("E_UNAUTHORIZED"), "{}", refused.body);

        // A declined path is never checked: the custom handler owns its policy.
        let custom_foreign = request(
            compose_port,
            "GET",
            "/health",
            Some("https://evil.example.com"),
        )
        .await;
        assert_eq!(custom_foreign.status, 200);

        // A business error keeps its stable 400 code.
        let business = request(compose_port, "GET", "/MockService/fail", None).await;
        assert_eq!(business.status, 400);
        assert!(business.body.contains("E_BUSINESS"), "{}", business.body);

        // A transport failure keeps its stable 502/E_TRANSPORT but hides the
        // internal detail, which belongs to the log.
        let broken = request(compose_port, "GET", "/MockService/broken", None).await;
        assert_eq!(broken.status, 502);
        assert!(broken.body.contains("E_TRANSPORT"), "{}", broken.body);
        assert!(
            broken.body.contains("The call could not be completed."),
            "{}",
            broken.body
        );
        assert!(
            !broken.body.contains("/tmp/iceoryx2"),
            "the transport detail must stay in the log: {}",
            broken.body
        );

        // Introspection disabled: the routes fall through to the fallback.
        let hidden = request(policy_port, "GET", "/_rpc/services", None).await;
        assert_eq!(hidden.status, 404);
        assert_eq!(hidden.body, "no route");

        // Any origin is echoed on a served path.
        let any_origin = request(
            policy_port,
            "GET",
            "/MockService/echo",
            Some("https://evil.example.com"),
        )
        .await;
        assert_eq!(any_origin.status, 200);
        assert!(
            any_origin
                .head
                .contains("access-control-allow-origin: https://evil.example.com"),
            "{}",
            any_origin.head
        );

        // Widening the origin policy does not relax the media-type check: a
        // foreign page still cannot send a simple non-JSON POST.
        let any_origin_form = post(
            policy_port,
            "/MockService/echo",
            Some("application/x-www-form-urlencoded"),
            "x=1",
        )
        .await;
        assert_eq!(any_origin_form.status, 415);
    })
    .await;

    ice_rpc::global_cancel_token().cancel();
    let _ = compose_server.await;
    let _ = policy_server.await;
    result.expect("the composition test completes before the timeout");
}
