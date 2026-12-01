//! Public composition surface of the HTTP REST gateway.
//!
//! The gateway is a trillium [`trillium::Handler`]: [`handler_with_config`] builds
//! one and [`serve_with_config`] runs it on the address its [`HttpGatewayConfig`]
//! names. An application mounts its own handlers around it:
//!
//! ```rust,ignore
//! use ice_rpc::http::{self, HttpGatewayConfig, Unmatched};
//! use ice_rpc::http::trillium::{Conn, Handler};
//!
//! #[derive(Clone)]
//! struct Health;
//!
//! impl Handler for Health {
//!     async fn run(&self, conn: Conn) -> Conn {
//!         if conn.path() == "/health" {
//!             conn.ok("healthy")
//!         } else {
//!             // Not ours: the next handler in the list runs.
//!             conn
//!         }
//!     }
//! }
//!
//! # async fn example(factories: std::collections::HashMap<
//! #     &'static str,
//! #     ice_rpc::json::JsonInvokerFactory,
//! # >) {
//! let config = HttpGatewayConfig::new().with_unmatched(Unmatched::Decline);
//! let gateway = http::handler_with_config(config.clone(), factories);
//! http::serve_with_config(&config, 8080, (Health, gateway)).await;
//! # }
//! ```
//!
//! # Ordering
//!
//! A handler placed **before** the gateway runs first: authentication, logging
//! and rate limiting belong there. A handler placed **after** it only runs for a
//! path the gateway declined, which is why [`Unmatched::Decline`] is what makes
//! custom routes possible on the same listener.
//!
//! A declined request is never claimed: the gateway applies neither its origin
//! policy nor its CORS headers to it, so the handler that answers owns them. The
//! paths the gateway does serve always go through its policy, wherever it sits in
//! the handler list.
//!
//! [`serve_on`] runs any handler on an explicit address, which is the entry point
//! of a server that composes REST with another transport — the Phoenix Channels
//! gateway is served that way from `ice_rpc::gateway_handler`.
//!
//! `trillium` is re-exported as [`trillium`] so a custom handler names the very
//! version the gateway is built against, instead of adding a dependency of its
//! own that could drift from it.

pub use trillium;

pub use crate::http_gateway::{
    HttpGatewayConfig, Introspection, OriginPolicy, Unmatched, handler, handler_with_config, serve,
    serve_on, serve_with_config,
};
