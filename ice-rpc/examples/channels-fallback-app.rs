//! Fallback service demo: a provider, the Channels gateway and a test page in
//! one process.
//!
//! ```bash
//! cargo run -p ice-rpc --example channels-fallback-app \
//!     --features tokio,channels-tokio
//! ```
//!
//! Open <http://127.0.0.1:8080/>, connect the socket, join a topic that names no
//! service (`GhostService` by default), then send a `call` or a `stream`. The
//! gateway cannot route the push, serializes the raw envelope
//! `{"topic": …, "event": …, "ref": …, "payload": …}` and invokes
//! `FallbackService::handle`. The service prints that envelope in the terminal
//! and echoes it back, so the page shows it in the `phx_reply`.
//!
//! The page speaks the Phoenix V2 array framing directly, so it needs no npm
//! package and no network access beyond the gateway itself.

#![allow(missing_docs)] // example target: documented by Readme.md, not part of a published API
#![allow(clippy::unwrap_used)] // tests/examples/benches may panic

use std::collections::HashMap;
use std::sync::Arc;

use ice_rpc::codegen::JsonInvoker;
use ice_rpc::http::trillium::{Conn, Handler};
use ice_rpc::http::{HttpGatewayConfig, Unmatched};
use ice_rpc::json::JsonInvokerFactory;
use ice_rpc::{ChannelsFallback, ChannelsGatewayConfig, Observable, service};

/// Error type of the fallback service.
#[ice_rpc::payload(display)]
#[derive(Debug, Clone)]
pub enum FallbackError {
    /// Never raised: the example service cannot fail.
    Unreachable,
}

/// The catch-all service: one method, one `String`, the raw envelope.
///
/// Its name and method are the two values
/// [`ChannelsFallback::new`] receives below.
#[service("FallbackService")]
pub trait FallbackService {
    /// Prints the envelope received from the gateway and echoes it back.
    async fn handle(&self, message: String) -> Observable<String, FallbackError>;
}

struct Fallback;

#[ice_rpc::async_trait]
impl FallbackService for Fallback {
    async fn handle(&self, message: String) -> Observable<String, FallbackError> {
        println!("[fallback] enveloppe brute reçue : {message}");
        ice_rpc::of(message)
    }
}

/// Serves the self-contained test page.
struct FallbackPage;

impl Handler for FallbackPage {
    async fn run(&self, conn: Conn) -> Conn {
        if conn.path() == "/" || conn.path() == "/fallback-test.html" {
            conn.ok(include_str!("fallback-test.html"))
                .with_response_header("content-type", "text/html; charset=utf-8")
        } else {
            // Not ours: the gateway mounted after this handler answers.
            conn
        }
    }
}

/// The JSON view of the fallback service.
fn factory() -> Arc<dyn JsonInvoker> {
    FallbackServiceProxy::consume()
}

/// Builds the `name -> factory` map the gateway exposes.
///
/// Only the fallback service is needed: the page joins unknown topics, so the
/// catch-all is the only route that must be reachable. A real deployment would
/// list its declared services here too.
fn factories() -> HashMap<&'static str, JsonInvokerFactory> {
    HashMap::from([(
        FallbackServiceProxy::SERVICE_NAME,
        factory as JsonInvokerFactory,
    )])
}

#[ice_rpc::main(tokio)]
async fn main() {
    // `run_provider!` never returns before shutdown, so it runs on its own task
    // while the gateway owns the main task.
    ice_rpc::rt::spawn(async {
        if let Err(error) = ice_rpc::run_provider!(FallbackServiceProxy::provide(Fallback)).await {
            log::error!("provider stopped: {error}");
        }
    });

    // The catch-all: any unknown service or method goes to
    // `FallbackService::handle`. The service and method names are the only
    // linkage between the gateway and the service; both must match the
    // `#[service]` declaration above. The name comes from the generated proxy,
    // so renaming the service cannot desynchronize it. The method name stays a
    // string: it is the one value the gateway cannot derive without a macro.
    let channels_config = ChannelsGatewayConfig::new().with_fallback(ChannelsFallback::new(
        FallbackServiceProxy::SERVICE_NAME,
        "handle",
    ));
    // Decline unmatched paths so the REST gateway leaves `/` to `FallbackPage`.
    let http_config = HttpGatewayConfig::new().with_unmatched(Unmatched::Decline);
    let gateway = ice_rpc::gateway_handler(http_config, channels_config.clone(), factories());

    println!("Page de test : http://127.0.0.1:8080/");
    println!("Socket       : ws://127.0.0.1:8080/socket/websocket?vsn=2.0.0");

    ice_rpc::http::serve_on(
        channels_config.bind_address(),
        8080,
        (FallbackPage, gateway),
    )
    .await;
}
