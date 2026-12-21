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
//! | POST | `/{service}/{method}` | JSON body, `Content-Type: application/json` |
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
//! A transport failure answers `502 E_TRANSPORT` with a **generic** message: the
//! underlying detail (an iceoryx2 error, the root-path, the purge procedure) is
//! logged and never returned to the caller. `E_INVALID_ARGS` and `E_BUSINESS`
//! messages come from the service and are returned as-is.
//!
//! | Case | HTTP status |
//! |---|---|
//! | the call succeeded | `200` |
//! | the service emitted no value | `200`, without `data` |
//! | **one-way method** | **`202`**, with `delivered` |
//! | invalid arguments, or a business error | `400` |
//! | an unreadable `POST` body | `400` |
//! | the transport failed | `502` |
//! | unknown service, or unknown method | `404` |
//! | another HTTP verb | `405` |
//! | a `POST` whose `Content-Type` is not `application/json` | `415` |
//! | a `POST` body over the configured limit | `413` |
//!
//! `202 Accepted` is the honest answer for a one-way method: the gateway
//! published the request, and **no answer will ever exist**. `delivered` says
//! whether a subscriber took the sample; it is not an acknowledgement that the
//! service processed it, so `delivered: false` is still a `202`, not an error.
//!
//! # POST body
//!
//! A `POST` must declare `Content-Type: application/json` (a parameter such as
//! `charset=utf-8` is accepted); any other media type — including an absent
//! header — is refused with `415` before the body is read. A browser cannot send
//! a cross-origin request with a JSON content type without a CORS preflight, so
//! this check closes the "simple request" path (`text/plain`, form encoding) a
//! foreign page could otherwise use, even when the origin policy is widened or
//! disabled.
//!
//! The body is read up to `max_body_bytes` (10 MiB by default, see
//! [`HttpGatewayConfig::with_max_body_bytes`]); a larger body is refused with
//! `413 E_PAYLOAD_TOO_LARGE`, and a body that cannot be read — a dropped
//! connection or malformed framing — with `400 E_INVALID_BODY`. Neither is
//! silently treated as an empty body, and the read failure is logged rather than
//! returned to the caller.
//!
//! `GET` carries its arguments in the URL, and a cross-origin navigation does not
//! always send an `Origin` header; expose read-only methods through it and use
//! `POST` for the others.
//!
//! Only the reading of **one** value is exposed: a browser cannot consume an
//! endless stream, and waiting for every value would buffer it in memory.
//!
//! # Introspection
//!
//! `GET /_rpc/services` lists the exposed services and their method names.
//! `GET /_rpc/schema` adds the declared arguments (`name`, Rust `type`), the
//! success and error types, and the `oneway`/`streaming` flags. Both routes are
//! read-only, use the same CORS policy as the call routes, and answer `405` on
//! any other verb.
//!
//! Both routes accept optional `service` and `method` query parameters:
//! `?service=DatabaseService`, `?service=DatabaseService&method=get_user_age`.
//! A filtered `/services` returns the detailed `/schema` shape, because a list
//! of names cannot answer what a method expects. `method` requires `service`,
//! since a method name is only unique within one service.
//!
//! The metadata comes from the [`JsonInvoker`](crate::json::JsonInvoker) view
//! generated by `#[service]`, so it cannot drift from the trait declaration. It
//! describes the Rust surface; it is not a JSON Schema validator.
//!
//! # Tracing
//!
//! With the `tracing` feature on, the gateway opens one `gateway` span per
//! request (`kind = "http"`, `path`) at `DEBUG`, and adopts an incoming W3C
//! `traceparent` header when it carries one: the span is parented on it, and the
//! call the gateway emits continues the trace. A malformed or absent header is
//! ignored, never treated as an error. An application that uses another
//! single-value format installs its own parser with
//! `ice_rpc::trace::install_parser`.
//!
//! # CORS
//!
//! The gateway answers a browser preflight (`OPTIONS`) for an origin accepted by
//! its [`OriginPolicy`], and echoes that origin in `Access-Control-Allow-Origin`
//! on every response. The default policy is the historical domain allowlist, read
//! from `ICE_HTTP_ALLOWED_ORIGIN`, so widening it remains a deployment decision.
//! A page served from a custom scheme (`app://`, `file://`) must therefore either
//! use a matching allowlist entry or go through the Phoenix Channels gateway,
//! which has its own explicit origin policy.
//!
//! [`OriginPolicy::AllowAny`] and [`OriginPolicy::Disabled`] widen or disable the
//! origin check; neither authenticates a caller. A gateway exposing mutating
//! methods still belongs behind an authenticating handler or reverse proxy. The
//! JSON content-type requirement on `POST` stays in force under every policy, so a
//! foreign page still cannot send a body-less or `text/plain` simple request.
//!
//! # Composition and configuration
//!
//! The gateway is also a trillium [`Handler`]: [`handler()`] builds it, so an
//! application can mount its own routes next to the generated ones. The public
//! surface lives in [`crate::http`], which re-exports `trillium` so a custom
//! handler names the very same version.
//!
//! A handler mounted **before** the gateway runs first (authentication, logging,
//! rate limiting). A handler mounted **after** it only runs when the gateway
//! declines the request: [`Unmatched::Decline`] leaves an unmatched path
//! untouched instead of answering `404`. That is what lets an application add
//! `GET /health`, a static file route or a bespoke endpoint. The historical `404`
//! remains the default, and [`HttpGatewayConfig`] also sets the bind address, the
//! CORS policy ([`OriginPolicy`]) and whether the `/_rpc/...` routes are exposed
//! ([`Introspection`]).
//!
//! A declined request is not claimed at all: the gateway applies neither its
//! origin policy nor its CORS headers to it, so the handler that answers owns
//! them. A path the gateway *does* serve is always checked against the origin
//! policy, wherever the gateway sits in the handler list.

// Each `http-*` feature brings its own trillium runtime adapter; the module is
// compiled only when one of them is on.
use crate::gateway_registry::JsonInvokerRegistry;
use crate::json::{JsonCallError, JsonInvokerFactory, JsonOutcome, first_json};
use serde_json::Value;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use trillium::{Conn, Handler, Method};

mod cors;
mod introspection;
mod query;

#[cfg(test)]
mod tests;

pub use cors::OriginPolicy;
use cors::{allowed_origin_domain, is_origin_allowed};
use introspection::{
    IntrospectionRoute, introspection_filter, introspection_route, introspection_schema,
    introspection_services,
};
use query::{
    is_json_content_type, params_to_json, parse_json_body, parse_query_string, split_path,
};

/// Whether the gateway serves the read-only `/_rpc/...` routes.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Introspection {
    /// `GET /_rpc/services` and `GET /_rpc/schema` describe the exposed surface.
    Enabled,
    /// The routes are not claimed; they follow the configured [`Unmatched`]
    /// behavior. Use it when the surface must not be disclosed.
    Disabled,
}

/// What the gateway answers for a request that matches none of its routes.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unmatched {
    /// `404` with the JSON `E_UNKNOWN_ROUTE` body (the historical behavior).
    NotFound,
    /// Leave the connection untouched, so a handler mounted after the gateway
    /// answers it.
    ///
    /// The gateway then claims only the paths it actually serves — including an
    /// unknown service or an unknown method — and its origin policy does not
    /// apply to the declined ones.
    Decline,
}

/// Default maximum `POST` body size, in bytes (10 MiB).
///
/// This is the limit `trillium-http` applies to a received body by default; the
/// gateway now sets it explicitly so a `POST` over the limit is reported as
/// `413 E_PAYLOAD_TOO_LARGE` instead of being read as an empty body.
const DEFAULT_MAX_BODY_BYTES: u64 = 10 * 1024 * 1024;

/// Configuration of the HTTP REST gateway.
///
/// [`HttpGatewayConfig::new()`] reproduces the historical gateway: loopback
/// binding, the `ICE_HTTP_ALLOWED_ORIGIN` domain allowlist (default
/// `my-domain.com`), introspection enabled, a JSON `404` for an unknown route
/// and a 10 MiB `POST` body limit. The fields are private, so every value is set
/// with a consuming builder method; a new field is therefore additive, not a
/// breaking change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpGatewayConfig {
    /// Address the server binds to.
    bind: IpAddr,
    /// How the `Origin` header is validated and echoed.
    origin: OriginPolicy,
    /// Whether the `/_rpc/...` routes are served.
    introspection: Introspection,
    /// What a request matching no route is answered with.
    unmatched: Unmatched,
    /// Maximum `POST` body size, in bytes, read before a `413`.
    max_body_bytes: u64,
}

impl HttpGatewayConfig {
    /// Builds the default configuration.
    ///
    /// The origin allowlist is read here, once: `ICE_HTTP_ALLOWED_ORIGIN` when it
    /// names a domain, `my-domain.com` otherwise. Set an explicit
    /// [`OriginPolicy`] to stop depending on the environment.
    #[must_use]
    pub fn new() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            origin: OriginPolicy::AllowDomains(vec![allowed_origin_domain()]),
            introspection: Introspection::Enabled,
            unmatched: Unmatched::NotFound,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
        }
    }

    /// Sets the address the server binds to. Default: `127.0.0.1`.
    ///
    /// Keep the loopback default when the gateway fronts a local process; bind
    /// a public address only behind a reverse proxy or a firewall.
    #[must_use]
    pub fn with_bind_address(mut self, address: IpAddr) -> Self {
        self.bind = address;
        self
    }

    /// Sets the CORS policy. See [`OriginPolicy`].
    #[must_use]
    pub fn with_origin_policy(mut self, policy: OriginPolicy) -> Self {
        self.origin = policy;
        self
    }

    /// Enables or disables the `/_rpc/...` introspection routes.
    #[must_use]
    pub fn with_introspection(mut self, introspection: Introspection) -> Self {
        self.introspection = introspection;
        self
    }

    /// Sets what a request matching no route is answered with.
    ///
    /// [`Unmatched::Decline`] is what makes composition possible; see the module
    /// documentation.
    #[must_use]
    pub fn with_unmatched(mut self, unmatched: Unmatched) -> Self {
        self.unmatched = unmatched;
        self
    }

    /// Sets the maximum `POST` body size, in bytes. Default: 10 MiB.
    ///
    /// A larger body is refused with `413 E_PAYLOAD_TOO_LARGE` before it is
    /// parsed. The value applies to the requests the gateway serves and
    /// overrides `trillium-http`'s per-body default, so a composed server that
    /// sets a stricter `HttpConfig::received_body_max_len` must also set it
    /// here. Keep the value as small as the exposed methods need: every
    /// concurrent request may hold up to this many bytes while its JSON is
    /// parsed.
    #[must_use]
    pub fn with_max_body_bytes(mut self, max_body_bytes: u64) -> Self {
        self.max_body_bytes = max_body_bytes;
        self
    }

    /// Returns the address the server binds to.
    #[must_use]
    pub fn bind_address(&self) -> IpAddr {
        self.bind
    }
}

impl Default for HttpGatewayConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Trillium handler implementing the `/{service}/{method}` REST routes.
#[derive(Clone)]
struct HttpGateway {
    registry: JsonInvokerRegistry,
    config: HttpGatewayConfig,
}

impl HttpGateway {
    /// Returns whether the gateway serves `path`, without calling the service.
    ///
    /// Only [`Unmatched::Decline`] asks: the answer decides whether a request is
    /// left to the next handler. A manual invoker that declares no methods cannot
    /// be checked ahead of time, so it counts as claimed and the dispatch below
    /// reports the unknown method.
    async fn is_claimed(&self, path: &str) -> bool {
        if self.config.introspection == Introspection::Enabled
            && introspection_route(path).is_some()
        {
            return true;
        }
        let Some((service, method)) = split_path(path) else {
            return false;
        };
        let Some(invoker) = self.registry.get_or_create(&service).await else {
            return false;
        };
        let methods = invoker.methods();
        methods.is_empty() || methods.iter().any(|info| info.name == method.as_str())
    }

    /// Returns the refusal message for `origin`, or `None` when it is accepted.
    fn origin_rejection(&self, origin: &str) -> Option<String> {
        match &self.config.origin {
            OriginPolicy::AllowAny | OriginPolicy::Disabled => None,
            OriginPolicy::AllowDomains(domains) => {
                if is_origin_allowed(origin, domains) {
                    return None;
                }
                let accepted = if domains.is_empty() {
                    "no origin is accepted".to_string()
                } else {
                    format!("accepted domains: {}", domains.join(", "))
                };
                Some(format!("Origin '{origin}' is not allowed ({accepted})."))
            }
        }
    }

    /// Adds the CORS response headers the configured policy asks for.
    fn cors(&self, conn: Conn, origin: Option<&str>) -> Conn {
        match &self.config.origin {
            OriginPolicy::Disabled => conn,
            OriginPolicy::AllowAny | OriginPolicy::AllowDomains(_) => match origin {
                // `with_response_header` requires a value that lives as long as
                // the response, so the accepted origin is owned here. The origin
                // is echoed rather than replaced by `*`, so a credentialed
                // request keeps working and a rejected origin never receives a
                // permissive header.
                Some(origin) => conn
                    .with_response_header("access-control-allow-origin", origin.to_owned())
                    .with_response_header("vary", "origin"),
                None => conn,
            },
        }
    }

    /// Answers a browser preflight (`OPTIONS`) for the configured policy.
    fn cors_preflight(&self, conn: Conn, origin: Option<&str>) -> Conn {
        let conn = conn
            .with_status(204)
            .with_response_header("access-control-allow-methods", "GET, POST, OPTIONS")
            .with_response_header(
                "access-control-allow-headers",
                "content-type, authorization",
            )
            .with_response_header("access-control-max-age", "600");
        self.cors(conn, origin).halt()
    }

    /// Builds a JSON error response with the CORS headers of `origin`.
    fn cors_error(
        &self,
        conn: Conn,
        origin: Option<&str>,
        status: u16,
        code: &str,
        message: impl Into<String>,
    ) -> Conn {
        self.cors(
            json_response(conn, status, error_body(code, message)),
            origin,
        )
    }

    /// Answers a request whose verb the route does not support.
    fn method_not_allowed(&self, conn: Conn, origin: Option<&str>, message: &str) -> Conn {
        self.cors_error(conn, origin, 405, "E_METHOD_NOT_ALLOWED", message)
    }

    /// Answers a `POST` whose `Content-Type` is not `application/json`.
    ///
    /// Refused before the body is read, with the CORS headers of `origin` so a
    /// browser client can read the failure.
    fn unsupported_media_type(&self, conn: Conn, origin: Option<&str>) -> Conn {
        self.cors_error(
            conn,
            origin,
            415,
            "E_UNSUPPORTED_MEDIA_TYPE",
            "POST requires Content-Type: application/json.",
        )
    }

    /// Answers a `POST` whose body could not be read.
    ///
    /// A body over the configured limit is `413 E_PAYLOAD_TOO_LARGE`; any other
    /// read failure is `400 E_INVALID_BODY`. The failure detail is logged, never
    /// returned to the caller.
    fn body_error(&self, conn: Conn, origin: Option<&str>, error: trillium::Error) -> Conn {
        // A `Content-Length` body reports the limit as `ReceivedBodyTooLong`; the
        // chunked reader reports it as an io error of kind `Unsupported`
        // ("content too long"). Both mean the same thing for the caller.
        let over_limit = match &error {
            trillium::Error::ReceivedBodyTooLong(_) => true,
            trillium::Error::Io(io) => io.kind() == std::io::ErrorKind::Unsupported,
            _ => false,
        };
        if over_limit {
            return self.cors_error(
                conn,
                origin,
                413,
                "E_PAYLOAD_TOO_LARGE",
                format!(
                    "The request body exceeds the gateway's {} byte limit.",
                    self.config.max_body_bytes
                ),
            );
        }
        log::warn!("[http-gateway] the request body could not be read: {error}");
        self.cors_error(
            conn,
            origin,
            400,
            "E_INVALID_BODY",
            "The request body could not be read.",
        )
    }

    /// Answers `404 E_UNKNOWN_ROUTE`, the historical answer for a path the
    /// gateway does not serve.
    fn unknown_route(&self, conn: Conn, origin: Option<&str>) -> Conn {
        self.cors_error(
            conn,
            origin,
            404,
            "E_UNKNOWN_ROUTE",
            "Invalid route. Expected URL format: /{service}/{method}",
        )
    }

    /// Serves one request: routing, origin policy, CORS and dispatch.
    ///
    /// The tracing span of the request is entered around this future by `run`,
    /// so every event the call emits is attached to it.
    async fn dispatch(&self, mut conn: Conn) -> Conn {
        // A path the gateway does not serve is left untouched when the
        // application asked for it, so the next handler in the list answers it—
        // and owns its CORS headers. The check comes first so that a declined
        // request never consumes its body nor receives a CORS header.
        if self.config.unmatched == Unmatched::Decline && !self.is_claimed(conn.path()).await {
            return conn;
        }

        // Origin check. The header is the only browser-originated input here, so
        // it is validated once and reused for the CORS response headers.
        let origin_header = conn.request_headers().get_str("origin").map(str::to_string);
        let origin = origin_header.as_deref();
        if let Some(origin) = origin
            && let Some(message) = self.origin_rejection(origin)
        {
            log::warn!("Origin rejected: '{origin}' ({message})");
            return json_response(conn, 403, error_body("E_UNAUTHORIZED", message));
        }

        // A browser sends a preflight before a cross-origin POST with a JSON
        // body. Answering it is what makes the gateway usable from a Web page;
        // without an Origin, or with CORS disabled, the historical 405 is kept.
        if matches!(conn.method(), Method::Options) {
            return match (&self.config.origin, origin) {
                (OriginPolicy::Disabled, _) | (_, None) => {
                    self.method_not_allowed(conn, origin, "Method not allowed. Use GET or POST.")
                }
                (_, Some(_)) => self.cors_preflight(conn, origin),
            };
        }

        // Introspection routes are read-only and named by the service table, not
        // by `/{service}/{method}`; they are matched before the split so `_rpc`
        // never looks like a service name.
        if self.config.introspection == Introspection::Enabled
            && let Some(route) = introspection_route(conn.path())
        {
            if !matches!(conn.method(), Method::Get) {
                return self.method_not_allowed(
                    conn,
                    origin,
                    "Introspection routes are read-only: use GET.",
                );
            }
            let filter = match introspection_filter(conn.querystring()) {
                Ok(filter) => filter,
                Err(message) => {
                    return self.cors_error(conn, origin, 400, "E_INVALID_ARGS", message);
                }
            };
            let body = match route {
                IntrospectionRoute::Services => {
                    introspection_services(&self.registry, &filter).await
                }
                IntrospectionRoute::Schema => introspection_schema(&self.registry, &filter).await,
            };
            return match body {
                Ok(body) => self.cors(json_response(conn, 200, body), origin),
                Err(failure) => {
                    self.cors_error(conn, origin, failure.status, failure.code, failure.message)
                }
            };
        }

        // With introspection disabled the `/_rpc/...` paths are not routes at
        // all: reporting them as an unknown service named `_rpc` would be
        // misleading. `Unmatched::Decline` returned before this point, so only
        // `Unmatched::NotFound` reaches the answer below.
        if introspection_route(conn.path()).is_some() {
            return self.unknown_route(conn, origin);
        }

        let Some((service, method)) = split_path(conn.path()) else {
            return self.unknown_route(conn, origin);
        };

        let response = match conn.method() {
            Method::Get => {
                // Converts the query params into a JSON object.
                let params = parse_query_string(conn.querystring());
                let json_params = params_to_json(&params);
                invoke_service(&self.registry, &service, &method, json_params, conn).await
            }
            Method::Post => {
                // A browser cannot send a cross-origin request with a JSON
                // content type without a CORS preflight; requiring it closes the
                // "simple request" path (text/plain, form encoding) even when
                // the origin check is disabled. Runs before the body is read.
                let content_type = conn.request_headers().get_str("content-type");
                if !content_type.is_some_and(is_json_content_type) {
                    return self.unsupported_media_type(conn, origin);
                }
                // Bound the read to the configured limit and report a failed
                // read instead of letting it pass for an empty body: `""` used
                // to become `null`, which looked like a call with no argument.
                let body_result = conn
                    .request_body()
                    .with_max_len(self.config.max_body_bytes)
                    .read_string()
                    .await;
                let body = match body_result {
                    Ok(body) => body,
                    Err(error) => return self.body_error(conn, origin, error),
                };
                let json_params = match parse_json_body(&body) {
                    Ok(value) => value,
                    Err(message) => {
                        return self.cors_error(conn, origin, 400, "E_INVALID_JSON", message);
                    }
                };
                invoke_service(&self.registry, &service, &method, json_params, conn).await
            }
            // The route exists and the verb is wrong; the answer still carries
            // the CORS headers of the policy.
            _ => {
                return self.method_not_allowed(
                    conn,
                    origin,
                    "Method not allowed. Use GET or POST.",
                );
            }
        };
        self.cors(response, origin)
    }
}

/// Creates the span of one HTTP request, adopting an incoming `traceparent`.
///
/// The span is created only when the collector's filter accepts it: the adoption
/// is one-shot, and handing it over for a span that will not exist would decorate
/// the next span of the thread (the same rule as `rpc_span_enabled!`).
#[cfg(feature = "tracing")]
fn request_span(raw_traceparent: Option<&str>, path: &str) -> tracing::Span {
    crate::trace::gateway_span!(module_path!(), raw_traceparent, "http", path = path)
}

impl Handler for HttpGateway {
    /// Serves one request inside the span of the request.
    ///
    /// The span is created here, once per request, and the future is instrumented
    /// rather than entered: the gateway runs on an executor that polls several
    /// connections on one thread, so a span held across an `await` would attribute
    /// another connection's work to this request.
    async fn run(&self, conn: Conn) -> Conn {
        #[cfg(feature = "tracing")]
        {
            use tracing::Instrument as _;

            let raw_traceparent = conn.request_headers().get_str("traceparent");
            let span = request_span(raw_traceparent, conn.path());
            self.dispatch(conn).instrument(span).await
        }
        #[cfg(not(feature = "tracing"))]
        {
            self.dispatch(conn).await
        }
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

/// Builds a JSON response with the given status code.
///
/// The body is serialized straight into the byte buffer the response takes
/// ownership of, instead of formatting a `String` first and recopying it.
fn json_response(conn: Conn, status: u16, value: Value) -> Conn {
    // A `serde_json::Value` has no unserializable representation — no
    // non-finite float, no non-string map key — so this fallback is
    // unreachable; it keeps the request path panic-free without an `unwrap`.
    let body = serde_json::to_vec(&value).unwrap_or_else(|error| {
        log::error!("a JSON response could not be serialized: {error}");
        br#"{"status":"error","code":"E_TRANSPORT","error":"the response could not be serialized"}"#
            .to_vec()
    });
    conn.with_response_header("content-type", "application/json")
        .with_status(status)
        .with_body(body)
        .halt()
}

/// Builds the `200` body `{ "status": "ok", "data": … }`, moving `data` in.
///
/// `serde_json::json!` would route the decoded payload through `to_value` and
/// deep-clone it; this builder moves the value the dispatcher already owns.
fn ok_body(data: Value) -> Value {
    let mut body = serde_json::Map::with_capacity(2);
    body.insert("status".to_owned(), Value::String("ok".to_owned()));
    body.insert("data".to_owned(), data);
    Value::Object(body)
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
        Ok(JsonOutcome::Value(data)) => json_response(conn, 200, ok_body(data)),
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
            let status = match &error {
                JsonCallError::InvalidArgs(_) | JsonCallError::Business(_) => 400,
                JsonCallError::Transport(_) => 502,
            };
            // The code belongs to the JSON contract, the HTTP status to the
            // transport; neither table is duplicated here.
            let code = error.code();
            // The service's own messages (bad arguments, a business refusal) go to
            // the caller. A transport message names the underlying failure — an
            // iceoryx2 variant, the root-path, the purge procedure — which is
            // operator information: log it and answer a stable generic message.
            let message = match error {
                JsonCallError::InvalidArgs(message) | JsonCallError::Business(message) => message,
                JsonCallError::Transport(detail) => {
                    log::warn!(
                        "[http-gateway] transport failure on '{service}.{method}': {detail}"
                    );
                    "The call could not be completed.".to_string()
                }
            };
            json_response(conn, status, error_body(code, message))
        }
    }
}

/// Builds the REST handler over an existing invoker registry.
///
/// The registry is shared with the Phoenix Channels gateway when both are
/// mounted on the same server, so a service is instantiated once.
pub(crate) fn http_handler(
    registry: JsonInvokerRegistry,
    config: HttpGatewayConfig,
) -> impl Handler {
    HttpGateway { registry, config }
}

/// Builds the REST gateway handler with the default configuration.
///
/// The handler answers `/{service}/{method}` and the introspection routes, and it
/// halts every response, so a handler mounted after it is never reached. Use
/// [`HttpGatewayConfig::with_unmatched`] with [`Unmatched::Decline`] to compose it
/// with other handlers on the same listener.
///
/// The public path is [`crate::http::handler`], which also re-exports `trillium`
/// so a custom [`Handler`] names the same version.
#[must_use]
pub fn handler(factories: HashMap<&'static str, JsonInvokerFactory>) -> impl Handler {
    handler_with_config(HttpGatewayConfig::new(), factories)
}

/// Builds the REST gateway handler with an explicit configuration.
///
/// See [`HttpGatewayConfig`] for the bind address, the CORS policy, the
/// introspection routes and the unmatched-request behavior. The public path is
/// [`crate::http::handler_with_config`].
#[must_use]
pub fn handler_with_config(
    config: HttpGatewayConfig,
    factories: HashMap<&'static str, JsonInvokerFactory>,
) -> impl Handler {
    http_handler(JsonInvokerRegistry::new(factories), config)
}

/// Serves a trillium handler on `{address}:{port}` until the global token fires.
///
/// Both gateways use this function: REST alone, or REST composed with Phoenix
/// Channels on the same listener.
pub(crate) async fn serve_trillium(address: IpAddr, port: u16, handler: impl Handler) {
    // Shutdown driven by the global token; Trillium's own signal handling is off.
    let swansong = trillium::Swansong::new();
    let signal_swansong = swansong.clone();
    let cancel = crate::global_cancel_token().clone();
    crate::rt::spawn(async move {
        cancel.cancelled().await;
        signal_swansong.shut_down().await;
    });

    let host = address.to_string();

    // One runtime adapter per mode: `http-tokio`, or `http-smol` / `http-threads`
    // on `trillium-smol`.
    #[cfg(feature = "http-tokio")]
    {
        trillium_tokio::config()
            .with_port(port)
            .with_host(&host)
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
            .with_host(&host)
            .without_signals()
            .with_swansong(swansong)
            .run_async(handler)
            .await;
    }
}

/// Serves a trillium handler on `127.0.0.1:{port}` until shutdown.
///
/// The public path is [`crate::http::serve`]. Use [`serve_on`] to bind another
/// address, or [`serve_with_config`] to take it from an [`HttpGatewayConfig`].
pub async fn serve(port: u16, handler: impl Handler) {
    serve_on(IpAddr::V4(Ipv4Addr::LOCALHOST), port, handler).await;
}

/// Serves a trillium handler on `{address}:{port}` until shutdown.
///
/// The public path is [`crate::http::serve_on`]. This is the entry point of a
/// server that composes REST with another transport, such as the Phoenix
/// Channels gateway: pass the bind address that transport's configuration
/// names.
pub async fn serve_on(address: IpAddr, port: u16, handler: impl Handler) {
    serve_trillium(address, port, handler).await;
}

/// Serves a trillium handler on the address configured by `config`, until
/// shutdown.
///
/// The public path is [`crate::http::serve_with_config`]. The server stops when
/// [`global_cancel_token`](crate::global_cancel_token) is cancelled, exactly as
/// `start_http_server` does.
pub async fn serve_with_config(config: &HttpGatewayConfig, port: u16, handler: impl Handler) {
    serve_on(config.bind_address(), port, handler).await;
}

/// Starts the HTTP REST gateway server on the specified port.
///
/// Receives the mapping of the services to expose (`logical name → proxy factory`).
/// Prefer the [`start_http_gateway!`] macro which builds this mapping
/// automatically from the list of proxies.
///
/// This function is async and **blocks** until the server stops
/// (Ctrl+C or [`global_cancel_token`](crate::global_cancel_token)). Its
/// configuration is the default [`HttpGatewayConfig`]; an application that also
/// mounts its own routes uses [`crate::http::serve_with_config`].
pub async fn start_http_server(port: u16, factories: HashMap<&'static str, JsonInvokerFactory>) {
    let config = HttpGatewayConfig::new();
    let address = config.bind_address();
    let registry = JsonInvokerRegistry::new(factories);

    log::info!("🌐 ice-rpc HTTP REST gateway started on http://{address}:{port}");
    log::info!("   URL format : http://{address}:{port}/{{service}}/{{method}}");
    log::info!("   Introspection : GET /_rpc/services and GET /_rpc/schema");
    log::info!(
        "   Example GET  : curl http://{address}:{port}/DatabaseService/get_user_age?name=Alice"
    );
    log::info!(
        "   Example POST : curl -X POST http://{address}:{port}/DatabaseService/get_person -H 'Content-Type: application/json' -d '{{\"nom\":\"Dupont\",\"prenom\":\"Jean\"}}'"
    );

    serve_trillium(address, port, http_handler(registry, config)).await;

    log::info!("HTTP server stopped.");
}
