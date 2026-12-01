//! End-to-end test of the composed REST + Phoenix Channels gateway.
//!
//! The gateway is built with `ice_rpc::gateway_handler` and
//! [`Unmatched::Decline`], mounted next to a custom route and a final fallback,
//! and served with `ice_rpc::http::serve_on` on the address
//! `ChannelsGatewayConfig` names. The test asserts that the socket path reaches
//! the Phoenix handler, that a WebSocket handshake on any other path does not
//! upgrade, and that REST and custom routes share the listener.

#![cfg(feature = "channels-tokio")]
#![allow(clippy::unwrap_used)] // tests may panic

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_tungstenite::tungstenite::Error;
use async_tungstenite::tungstenite::Message;
use async_tungstenite::tungstenite::client::IntoClientRequest;
use futures_util::StreamExt;
use ice_rpc::ChannelsGatewayConfig;
use ice_rpc::codegen::serde_json::{Value, json};
use ice_rpc::http::trillium::{Conn, Handler};
use ice_rpc::http::{self, HttpGatewayConfig, Unmatched};
use ice_rpc::json::{
    JsonEventSink, JsonInvoker, JsonInvokerFactory, JsonMethodInfo, JsonStreamEvent,
};

type Socket = async_tungstenite::WebSocketStream<async_tungstenite::tokio::ConnectStream>;

/// The declared surface of [`MockInvoker`], used by the REST part of the gateway.
static MOCK_METHODS: &[JsonMethodInfo] =
    &[JsonMethodInfo::new("echo", &[], "bool", "String", false)];

/// The JSON view of the single service both transports expose.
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

/// A custom route mounted before the gateway.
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

/// Performs one plain HTTP request and returns `(status, body)`.
async fn request(port: u16, method: &str, path: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("the gateway accepts the connection");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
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
    (status, body.to_string())
}

/// Attempts a Phoenix WebSocket handshake on `path`.
async fn connect(port: u16, path: &str) -> Result<Socket, Error> {
    let url = format!("ws://127.0.0.1:{port}{path}?vsn=2.0.0");
    let request = url
        .into_client_request()
        .expect("a valid handshake request");
    async_tungstenite::tokio::connect_async(request)
        .await
        .map(|(socket, _response)| socket)
}

/// Sends one Phoenix frame.
async fn send(socket: &mut Socket, message: Value) {
    socket
        .send(Message::text(message.to_string()))
        .await
        .expect("the socket accepts the frame");
}

/// Reads frames until one matches `predicate`.
async fn recv_until(socket: &mut Socket, mut predicate: impl FnMut(&Value) -> bool) -> Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
            .await
            .expect("a frame arrives before the test timeout")
            .expect("the socket stays open")
            .expect("a valid frame");
        if let Message::Text(_) = message {
            let value: Value =
                serde_json::from_str(message.to_text().expect("text frame")).expect("valid JSON");
            if predicate(&value) {
                return value;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_channels_gateway_routes_the_socket_path_and_composes_with_rest() {
    let port = free_port();
    // A non-default address, so the configured bind is actually used.
    let ws_config =
        ChannelsGatewayConfig::new().with_bind_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    let http_config = HttpGatewayConfig::new().with_unmatched(Unmatched::Decline);

    let server = {
        let ws_config = ws_config.clone();
        tokio::spawn(async move {
            let gateway = ice_rpc::gateway_handler(http_config, ws_config.clone(), factories());
            let address = ws_config.bind_address();
            http::serve_on(address, port, (Health, gateway, NoRoute)).await;
        })
    };

    let result = tokio::time::timeout(Duration::from_secs(10), async {
        wait_for(port).await;

        // REST and the custom route share the listener with the socket.
        let (call_status, call_body) = request(port, "GET", "/MockService/echo").await;
        assert_eq!(call_status, 200);
        assert!(call_body.contains("\"status\":\"ok\""), "{call_body}");
        assert_eq!(request(port, "GET", "/health").await.1, "healthy");
        assert_eq!(
            request(port, "GET", "/nope").await,
            (404, "no route".to_string())
        );

        // The socket path reaches the Phoenix handler.
        let mut socket = connect(port, "/socket/websocket")
            .await
            .expect("the socket path upgrades");
        send(
            &mut socket,
            json!(["1", "1", "MockService", "phx_join", {}]),
        )
        .await;
        let join = recv_until(&mut socket, |value| value[3] == "phx_reply").await;
        assert_eq!(join[4]["status"].as_str(), Some("ok"));
        assert_eq!(join[4]["response"]["service"].as_str(), Some("MockService"));

        // A WebSocket handshake on a path the router does not route is refused.
        // `trillium-channels` upgrades whatever path it is run on, so the
        // path-first routing is what keeps a foreign path from opening a socket.
        match connect(port, "/nope").await {
            Err(Error::Http(response)) => assert_eq!(response.status(), 404),
            Err(other) => panic!("expected a 404 response, got {other}"),
            Ok(_) => panic!("a handshake outside the socket path must not upgrade"),
        }
    })
    .await;

    ice_rpc::global_cancel_token().cancel();
    let _ = server.await;
    result.expect("the composition test completes before the timeout");
}
