//! ice-rpc — High-performance RPC framework over iceoryx2 shared memory.
//!
//! # Overview
//!
//! ice-rpc is a client/server RPC framework using iceoryx2 shared memory
//! as transport. From a simple Rust trait annotated with `#[service]`,
//! the procedural macro automatically generates the entire IPC code:
//! client, server, proxy and lifecycle.
//!
//! ## Quick start
//!
//! A complete, runnable example lives in `examples/quickstart.rs`: one file
//! holding the service, its provider and its consumer — the two roles picked by
//! a command-line argument. The steps below are that file.
//!
//! ### 1. Define a service
//!
//! ```rust,ignore
//! use ice_rpc::{Observable, service};
//!
//! /// The business error of the service.
//! ///
//! /// `#[ice_rpc::payload]` supplies the rkyv derives (and `Debug`) — no `rkyv`
//! /// dependency of your own. The `serde` derives are the ones the optional `json`
//! /// and `http` features require on every service type.
//! #[ice_rpc::payload]
//! #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
//! pub enum GreeterError {
//!     /// The name was empty.
//!     EmptyName,
//! }
//!
//! #[service("GreeterService")]
//! pub trait GreeterService {
//!     /// Returns a greeting for `name`.
//!     async fn hello(&self, name: String) -> Observable<String, GreeterError>;
//! }
//! ```
//!
//! The `#[service("GreeterService")]` macro automatically generates:
//! - `GreeterServiceRequest` — rkyv enum for serialization
//! - `GreeterServiceClient` — IPC client (publish/subscribe, one call per request id)
//! - `GreeterServiceServer` — IPC server exposing the method dispatcher
//! - `GreeterServiceProxy` — unified entry point (3 modes)
//!
//! ### 2. Start a Provider
//!
//! ```rust,ignore
//! struct Greeter;
//!
//! #[ice_rpc::async_trait]
//! impl GreeterService for Greeter {
//!     async fn hello(&self, name: String) -> Observable<String, GreeterError> {
//!         if name.is_empty() {
//!             // A business error is an observable too: it travels inside the flux.
//!             return ice_rpc::throw_error(GreeterError::EmptyName);
//!         }
//!         // One value, then completion. A handler streaming several values uses
//!         // `Observable::create(capacity, |subscriber| async move { … })`, the
//!         // `new Observable(subscriber => …)` shape: `subscriber.next(value)`
//!         // pushes each block and `subscriber.complete()` closes the stream.
//!         ice_rpc::of(format!("Hello {name}!"))
//!     }
//! }
//!
//! #[ice_rpc::main(tokio)]
//! async fn main() {
//!     // `#[ice_rpc::main]` owns the bootstrap (init + runtime) and the clean
//!     // shutdown; `run_provider!` starts the services and waits for Ctrl+C.
//!     if let Err(error) = ice_rpc::run_provider!(GreeterServiceProxy::provide(Greeter)).await {
//!         log::error!("provider stopped: {error}");
//!     }
//! }
//! ```
//!
//! If an implementation calls `locator().get()` on a service of the **same**
//! process, declare it in `dependencies()`: the topological sort then initializes
//! the dependency first.
//!
//! ```rust,ignore
//! #[ice_rpc::main(tokio)]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // ServiceBImpl calls ServiceA via locator().get(); both are local, so
//!     // `ServiceBImpl::dependencies()` lists "ServiceA" and the sort runs
//!     // ServiceA first.
//!     ice_rpc::run_provider!(
//!         ServiceAProxy::provide_with_init(ServiceAImpl::new()),
//!         ServiceBProxy::provide_with_init(ServiceBImpl::new()),
//!     ).await
//! }
//! ```
//!
//! A dependency provided by **another process** is external and never blocks the
//! startup: no discovery, no connection, no wait — see
//! [`ServiceInit::dependencies`].
//!
//! ### 3. Call from a Consumer
//!
//! ```rust,ignore
//! #[ice_rpc::main(tokio)]
//! async fn main() {
//!     // Proxy instantiated lazily, IPC connection on the first RPC call.
//!     let proxy = ice_rpc::locator()
//!         .get::<GreeterServiceProxy>().await
//!         .expect("GreeterService unknown");
//!
//!     match proxy.hello("Alice".into()).await.first_value().await {
//!         Ok(greeting) => log::info!("{greeting}"),
//!         Err(error) => log::error!("call failed: {error}"),
//!     }
//! }
//! ```
//!
//! ### 4. Provider *and* consumer in the same process
//!
//! `run_provider!` **never returns before shutdown**: it awaits
//! `wait_for_shutdown()` and therefore blocks the task that calls it. Code
//! written *after* its `.await`, in the same task, runs only once the process is
//! stopping. To serve a provider and drive a Consumer (or any other work) in the
//! same `main`, **spawn** the provider and keep the caller free:
//!
//! ```rust,ignore
//! #[ice_rpc::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // `rt::spawn` works in every execution mode (rt-async / tokio / smol);
//!     // under `#[ice_rpc::main(tokio)]`, `tokio::spawn` is the equivalent.
//!     ice_rpc::rt::spawn(async {
//!         if let Err(error) = ice_rpc::run_provider!(
//!             CoreServiceProxy::provide(Core),
//!         ).await {
//!             log::error!("provider stopped: {error}");
//!         }
//!     });
//!
//!     // Consumer side, on the main task.
//!     let print = ice_rpc::locator().get::<PrintServiceProxy>().await.unwrap();
//!     print.print().await.first_value().await?;
//!     Ok(())
//! }
//! ```
//!
//! A `rt::block_on(run_provider!(..))` does **not** start the provider in the
//! background: `block_on` runs a future to completion on the calling thread, and
//! this future completes only on shutdown — such a call blocks until Ctrl+C.
//!
//! ### 5. A blocking consumer, with no runtime at all
//!
//! A small consumer that only issues a call needs neither an executor nor an
//! async `main`: `#[ice_rpc::main(rt-none)]` bootstraps ice-rpc around a plain
//! **synchronous** `fn main` and shuts it down with `shutdown_blocking` on exit.
//! The additive blocking surface — [`ServiceLocator::get_blocking`],
//! [`Observable::first_value_blocking`] and the `{method}_blocking` twins a
//! `#[service(..., blocking)]` generates — needs neither `.await` nor
//! [`rt::block_on`]. The only auxiliary thread is the transport's own response
//! dispatcher.
//!
//! ```rust,ignore
//! #[ice_rpc::main(rt-none)] // init + shutdown_blocking around a sync main
//! fn main() {
//!     let proxy = ice_rpc::locator()
//!         .get_blocking::<MyServiceProxy>()
//!         .expect("the locator builds the proxy");
//!
//!     match proxy.hello_blocking("Alice".into()).first_value_blocking() {
//!         Ok(value) => log::info!("Response: {value}"),
//!         Err(e) => log::error!("call failed: {e}"),
//!     }
//! }
//! ```
//!
//! A complete program lives in `examples/blocking-consumer-app.rs`.
//!
//! ### 6. Knowing whether a provider is connected
//!
//! `{Proxy}::is_provider_connected()` answers, **synchronously**, whether a
//! provider is serving the service's channel right now. The probe is read-only —
//! it opens the response direction of the channel without ever creating it — so
//! asking the question cannot make a service appear on the bus, and an unknown
//! channel answers `Ok(false)` instead of failing.
//!
//! ```rust,ignore
//! // A readiness check, or the decision to take a degraded path, without
//! // sending a request and waiting for the bounded provider wait.
//! if GreeterServiceProxy::is_provider_connected()? {
//!     // A provider is on the channel: this call will not wait for one.
//!     let greeting = proxy.hello("Alice".into()).await.first_value().await?;
//! } else {
//!     log::warn!("GreeterService is not running");
//! }
//! ```
//!
//! The answer is per **channel** (the `group` of `#[service]`): every service
//! that shares a group shares it, so it says whether *some* provider serves the
//! channel, not which service of it is answering. For a per-service verdict, use
//! the channel manifest through [`ServiceReadiness`] (section 6.1).
//!
//! ### 6.1 Readiness: the channel manifest gives a verdict per service
//!
//! The provider creates the response service `{group}_resp` once all of its
//! services passed `init()`, and writes the actual list of available services
//! (`name:version`) into the iceoryx2 **service attributes** (`_services`). A
//! consumer never creates a channel service: it waits for the response service
//! to exist, reads the manifest, and only reports `Ready` when the manifest lists
//! its exact service name and version. A response service without a valid
//! manifest is refused with [`RpcError::ProtocolMismatch`]; one group is owned by
//! one provider process.
//!
//! [`ServiceState`] and the [`ServiceReadiness`] probe that `#[service]`
//! generates on every proxy report where a service stands: `Unregistered`,
//! `Registered`, `Ready` or `Failed`. [`ServiceLocator::state_of`] answers what
//! this process recorded during initialization, and
//! [`ServiceLocator::wait_until_ready`] waits — with a deadline the caller
//! chooses, an exponential backoff and no implicit wait at startup — for a
//! service that may be served by another process.
//!
//! ```rust,ignore
//! // In an `on_init` hook that needs an external dependency:
//! if let Err(error) = ice_rpc::locator()
//!     .wait_until_ready::<ConfigServiceProxy>(Duration::from_secs(5))
//!     .await
//! {
//!     log::error!("ConfigService is not available at startup: {error}");
//!     return false;
//! }
//! ```
//!
//! For a **consumer** proxy, `Ready` means the provider's response channel
//! exists, carries a publisher and its manifest lists this service at this
//! version. It still says nothing about the provider's business state beyond a
//! successful `init()`.
//!
//! ### 7. Fire-and-forget methods
//!
//! A method declared **without a return type** is a notification: one sample
//! published, no answer, no terminal event. The generated caller is synchronous
//! and reports only what the emitter can know — whether a subscriber took the
//! sample:
//!
//! ```rust,ignore
//! #[service("LogSink", group = "logs")]
//! pub trait LogSink: Send + Sync + 'static {
//!     /// One-way: no return type, so nothing is answered.
//!     async fn push(&self, batch: Vec<LogRecord>);
//!     /// Request/response: a stream of values comes back.
//!     async fn tail(&self, count: u32) -> Observable<Vec<LogRecord>, LogError>;
//! }
//!
//! let sink = ice_rpc::locator().get_blocking::<LogSinkProxy>()?;
//! match sink.push(batch) {      // no `.await`: there is nothing to wait for
//!     Ok(true) => {}            // a subscriber took the sample
//!     Ok(false) => drops += 1,  // nobody was there, or the buffer was full
//!     Err(e) => errors += 1,    // the emission itself failed
//! }
//! ```
//!
//! The two vocabularies cannot be confused: a method meant to answer produces a
//! value, so it cannot compile without its return type, and an explicit `-> ()`
//! is refused with both alternatives named. `Ok(false)` is an ordinary outcome
//! (best effort), `Err` is a real failure of the emission. On the provider side
//! the handler still reads its [`CallContext`] — so it inherits the caller's
//! trace — but it cannot be cancelled: there is no call left to cancel.
//!
//! Over the JSON transports a one-way method answers **`202 Accepted`**, with
//! `delivered` reporting the same flag; no reply body is ever expected.
//!
//! # Architecture
//!
//! ## Workspace crates
//!
//! | Crate             | Role                                               |
//! |-------------------|----------------------------------------------------|
//! | `ice-rpc-rx`      | Reactive layer: `Observable`, operators, `Subject`, execution facade |
//! | `ice-rpc`         | Core framework (protocol, transport, ServiceLocator) |
//! | `ice-rpc-macros`  | Procedural macros (`#[service]`)                   |
//! | `common`          | Example services (not shipped)                     |
//! | `gateway_nodejs`  | Node.js bridge (N-API) for the services            |
//!
//! ## Key concepts
//!
//! - **Service** : Rust trait annotated with `#[service("Name")]` defining RPC methods
//! - **Node** : process hosting one or more services, identified by its PID
//! - **Observable** : the composable stream returned by services; emits
//!   `Next` / `Complete` / `Error(ObservableError)` where the error is either
//!   business (`E`) or technical (`RpcError`)
//! - **ServiceLocator** : registry of the services the process provides, plus a
//!   lazy cache of the consumer proxies
//! - **transport** : iceoryx2 publish/subscribe, one channel per group of
//!   services, correlated by an 8-byte request id (`ice_rpc::transport`)
//! - **dispatch** : one thread per channel receives the requests and polls each
//!   handler **once**, on that thread. A handler that answers without yielding
//!   completes there, exactly as if the transport had called it inline; one that
//!   `await`s is detached at its first `Pending` and runs as a task on the
//!   execution facade, so a slow call never holds back the next request of the
//!   same channel
//! - **Proxy** : unified entry point supporting 3 modes (Provider / Consumer / ProviderJson)
//!
//! ## Main modules
//!
//! | Module | Role |
//! |--------|------|
//! | `rx` | The reactive layer, re-exported from `ice-rpc-rx`: operators, constructors and multicast primitives, all reachable from the `Observable` stream |
//! | `rt` | Execution facade, re-exported from `ice-rpc-rx`: `spawn`, `Spawner`, `sleep`, `block_on`, cancellation |
//! | `types` | Protocol types (`RpcHeader`, `EventKind`, `WireEvent`) and the reactive vocabulary re-exported from `ice-rpc-rx` |
//! | `transport` | Publish/subscribe transport: one channel per service, correlation by id, streaming bridge |
//! | `http` | HTTP REST gateway: its handler, its configuration and the `trillium` re-export, for composing custom routes |
//! | `channels_gateway` | Phoenix Channels gateway over WebSocket, mounted with the HTTP gateway |
//! | `locator` | `ServiceLocator` : registration, lazy consumer proxies, lifecycle |
//! | `codegen` | Internal contract for the generated code: wire types, provider primitives, constants, plumbing, dependency re-exports (doc-hidden) |

#![cfg_attr(test, allow(clippy::unwrap_used))]
// test code may panic
// `expect` stays legal, but only where an invariant justifies it: every
// production site carries an `#[expect(..., reason = "…")]`, so the lint turns a
// new one into a warning instead of letting the policy rot. The crate has none
// today; `bridge.rs` and the transport modules only assert inside their tests.
#![cfg_attr(not(test), warn(clippy::expect_used))]
pub use ice_rpc_macros::{main, payload, service};

// The macro is re-exported so an implementation can write
// `#[ice_rpc::async_trait]` without declaring the crate; `ice_rpc::codegen`
// re-exports the crate instead, since generated code names it as a path segment.
pub use async_trait::async_trait;

// Dependency re-exports (`rkyv`, `serde_json`, `base64`, …) live in `ice_rpc::codegen`.

mod config;
mod global;
mod hash;
mod labels;
mod locator;
mod service_traits;
mod shutdown;
mod sync;
mod types;

pub mod interceptor;

use crate::global::Global;

/// Internal facade for the code generated by `#[service]`.
#[doc(hidden)]
pub mod codegen;

/// Propagation seam between a call collector and the wire.
///
/// A call emitted outside a provider handler takes its trace from the collector
/// installed here ([`crate::trace::install`]), and a served call hands its
/// incoming context to that collector before the span of the hop is created. The
/// wire format does not change: the header still carries the same W3C fields.
///
/// Gated behind the `tracing` feature, because the hook exists for a
/// `tracing`-based collector. Without it the transport keeps minting a root trace
/// per call, which is the behaviour every build had before the hook existed.
#[cfg(feature = "tracing")]
pub mod trace;

/// The JSON contract of a service, in both directions.
///
/// One [`JsonInvoker`](json::JsonInvoker) per service (the caller side, generated
/// by `#[service]`) and one [`JsonDispatcher`](json::JsonDispatcher) per process
/// (the host side, registered by the gateway).
///
/// Gated behind the `json` feature, which turns on the whole view at once: the
/// [`JsonInvoker`](json::JsonInvoker) a JSON *transport* dispatches to (the HTTP
/// gateway, the Phoenix Channels gateway, the Node.js consumer), the streaming
/// view ([`JsonInvoker::invoke_json_stream`](json::JsonInvoker::invoke_json_stream)),
/// the rkyv ↔ `serde_json::Value` converters, and the `ProviderJson` mode a JSON
/// host serves a non-Rust implementation with.
///
/// One switch, because the two halves are not two deployments: what decides
/// whether a **binary** carries the host half is whether it ever builds a
/// `ProviderJson` proxy (`Proxy::provide_json()`), and the link step answers that
/// without help. A service crate has no way to know which process will call it, so
/// asking it to choose per direction was the wrong place for the decision — and a
/// Rust-to-Rust deployment still enables nothing, so the converters and their
/// `serde` cost stay out of its build entirely.
#[cfg(feature = "json")]
pub mod json;

/// Publish/subscribe transport (one channel per service, correlated by id).
#[doc(hidden)]
pub mod transport;

#[cfg(any(
    feature = "http-threads",
    feature = "http-smol",
    feature = "http-tokio",
    feature = "channels-threads",
    feature = "channels-smol",
    feature = "channels-tokio"
))]
mod gateway_registry;

#[cfg(any(
    feature = "http-threads",
    feature = "http-smol",
    feature = "http-tokio"
))]
mod http_gateway;

#[cfg(any(
    feature = "http-threads",
    feature = "http-smol",
    feature = "http-tokio"
))]
pub mod http;

#[cfg(any(
    feature = "channels-threads",
    feature = "channels-smol",
    feature = "channels-tokio"
))]
mod channels_gateway;

// ── Public API: service traits ─────────────────────────────────────
// Only `ServiceInit` is implemented by the developer.
pub use service_traits::ServiceInit;

// ── Public API: readiness ──────────────────────────────────────────
// The typed state machine and its probe, generated by `#[service]` and
// driven by the locator's bounded wait.
mod readiness;
pub use readiness::{ReadinessError, ServiceReadiness, ServiceState};

// ── Public API: the reactive vocabulary ─────────────────────────────
// Defined by `ice-rpc-rx` and re-exported unchanged: one single stream type.
pub use ice_rpc_rx::{
    CancellationToken, Event, Observable, ObservableError, RpcError, Subscriber, defer, from,
    from_future, of, throw_error,
};
#[cfg(feature = "operators")]
pub use ice_rpc_rx::{RetryPolicy, Subject, Subscription, retry_with};

// Wire-level items live in `ice_rpc::codegen`; the protocol types come from `types`.
pub use types::{CallContext, TraceContext};

/// Reactive layer, re-exported under its historical path.
///
/// The items live in [`ice_rpc_rx`]; this module keeps the paths a consumer of
/// `ice-rpc` may already use (`ice_rpc::rx::from`, `ice_rpc::rx::Subject`, …).
pub mod rx {
    pub use ice_rpc_rx::*;
}

/// Execution facade, re-exported under its historical path.
///
/// `spawn`, `sleep`, `block_on` and the cancellation token live in
/// [`ice_rpc_rx::rt`]; the transport and the examples keep using them here. The
/// facade has one full mode per host runtime — `rt-async` (the default),
/// `tokio`, `smol` — and the modes are exclusive.
pub mod rt {
    pub use ice_rpc_rx::rt::*;
}

// ── Public API: locator ─────────────────────────────────────────────
pub use locator::ServiceLocator;

// ── Public API: provider liveness ───────────────────────────────────
// The probe behind `{Proxy}::is_provider_connected()`, exported for hosts that
// only know the channel name (gateway, readiness endpoint, test).
pub use transport::is_provider_connected;

// ── Public API: out-of-band monitoring ──────────────────────────────
pub mod monitor;

/// Global cancellation token for the background IPC threads.
///
/// Triggered on shutdown (see [`ShutdownGuard`]) and by
/// [`shutdown_and_release`].
#[doc(hidden)]
pub fn global_cancel_token() -> &'static CancellationToken {
    static TOKEN: Global<CancellationToken> = Global::new();
    TOKEN.get_or_init(CancellationToken::new)
}

/// Secondary cancellation token, kept distinct from [`global_cancel_token`].
///
/// Reserved for background helpers that must survive a global cancellation;
/// both are cancelled by [`shutdown_and_release`] and by [`ShutdownGuard`].
#[doc(hidden)]
pub fn registry_cancel_token() -> &'static CancellationToken {
    static TOKEN: Global<CancellationToken> = Global::new();
    TOKEN.get_or_init(CancellationToken::new)
}

/// Cancels both tokens to propagate a termination signal to the IPC threads.
///
/// Called by the transport loops when iceoryx2 reports a termination through
/// its `WaitSet`, or when they observe the termination flag while polling.
pub(crate) fn request_shutdown() {
    log::info!("Termination signal received, shutting down...");
    global_cancel_token().cancel();
    registry_cancel_token().cancel();
}

/// Cancels the IPC threads and waits for their termination in a single call.
///
/// # Example
/// ```rust,ignore
/// // Prefer the guard returned by `init()` (RAII):
/// let guard = ice_rpc::codegen::init();
/// // ... usage ...
/// guard.shutdown().await; // clean shutdown waiting for the IPC threads
/// ```
#[doc(hidden)]
pub async fn shutdown_and_release() {
    global_cancel_token().cancel();
    registry_cancel_token().cancel();
    ServiceLocator::global().release_node().await;

    // `release_node` joins the threads that own the ports, which is what lets
    // iceoryx2 unlink its services; the `static` port cache is released after.
    let released = crate::transport::release_process_ports();
    if released > 0 {
        log::info!("[ice-rpc] released {released} cached channel port(s)");
    }

    // Then the node: dropping it removes `nodes/<id>/` and its monitors, so it
    // must come after the ports.
    if crate::transport::release_shared_node() {
        log::info!("[ice-rpc] released the iceoryx2 node");
    }
}

/// RAII guard for the automatic shutdown of an ice-rpc process.
///
/// On `Drop` (process end or panic), cancels the cancellation tokens.
/// For a clean shutdown (waiting for the IPC threads), call
/// [`ShutdownGuard::shutdown`] before the end of `main`.
///
/// # Example
/// ```rust,ignore
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let guard = ice_rpc::codegen::init(); // configures iceoryx2 + enables signal handling
///     // ... use ice-rpc ...
///     guard.shutdown().await;
///     Ok(())
/// }
/// ```
#[doc(hidden)]
pub struct ShutdownGuard {
    done: std::sync::atomic::AtomicBool,
}

impl ShutdownGuard {
    /// Creates a new shutdown guard.
    pub fn new() -> Self {
        Self {
            done: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Clean shutdown: cancels the tokens, waits for the IPC threads, releases the node.
    ///
    /// Idempotent. After the first call, the subsequent ones have no effect.
    pub async fn shutdown(&self) {
        if self.done.swap(true, std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        shutdown_and_release().await;
    }

    /// Clean shutdown, **blocking the current thread**.
    ///
    /// Synchronous twin of [`ShutdownGuard::shutdown`], for a `fn main` that runs
    /// no async runtime: it drives the same idempotent shutdown without an
    /// `.await`, so a blocking program keeps one single shape from the call to
    /// the exit.
    ///
    /// # Example
    /// ```rust,ignore
    /// let guard = ice_rpc::codegen::init_without_ctrl_c();
    /// // ... use ice-rpc ...
    /// guard.shutdown_blocking();
    /// ```
    pub fn shutdown_blocking(&self) {
        crate::rt::block_on(self.shutdown());
    }
}

impl Default for ShutdownGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ShutdownGuard {
    fn drop(&mut self) {
        if !self.done.load(std::sync::atomic::Ordering::Relaxed) {
            // Fallback: cancel the tokens without waiting (the process is ending).
            global_cancel_token().cancel();
            registry_cancel_token().cancel();
        }
    }
}

/// The `ice-rpc` version this build was compiled from.
///
/// Sourced from the crate's own `CARGO_PKG_VERSION`, so a diagnostics surface
/// can never drift from the manifest the way a hand-written literal does.
/// `iceoryx2` exposes no equivalent symbol, which is why the gateway reports
/// this version plus the protocol version instead of inventing a bus version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Returns the global [`ServiceLocator`].
///
/// Short alias of [`ServiceLocator::global()`] to reduce verbosity
/// in applications.
#[inline]
pub fn locator() -> &'static ServiceLocator {
    ServiceLocator::global()
}

/// Waits for the stop signal (SIGINT/SIGTERM or programmatic cancellation).
///
/// Syntactic sugar over `global_cancel_token().cancelled().await`.
#[doc(hidden)]
pub async fn wait_for_shutdown() {
    global_cancel_token().cancelled().await;
}

// ────────────────────────────────────────────────────────────────────
// Initialization functions
// ────────────────────────────────────────────────────────────────────

/// Whether the framework handles the process signals through iceoryx2.
///
/// Set by [`init`] (the default) and cleared by [`init_without_ctrl_c`].
static SIGNAL_HANDLING_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

/// Maps the signal-handling flag to the iceoryx2 `WaitSet` mode.
fn resolve_signal_handling_mode(enabled: bool) -> iceoryx2::prelude::SignalHandlingMode {
    if enabled {
        iceoryx2::prelude::SignalHandlingMode::HandleTerminationRequests
    } else {
        iceoryx2::prelude::SignalHandlingMode::Disabled
    }
}

/// Returns the signal-handling mode the transport must give to its `WaitSet`s.
pub(crate) fn waitset_signal_handling_mode() -> iceoryx2::prelude::SignalHandlingMode {
    resolve_signal_handling_mode(SIGNAL_HANDLING_ENABLED.load(std::sync::atomic::Ordering::Relaxed))
}

/// Initializes the framework and returns the RAII shutdown guard.
///
/// Configures iceoryx2 and enables the native signal handling of the `WaitSet`
/// loops (SIGINT/SIGTERM). The returned guard **must be kept alive**: dropping
/// it cancels the global tokens. Call [`ShutdownGuard::shutdown`] for a clean
/// stop.
///
/// # Example
/// ```rust,ignore
/// let guard = ice_rpc::codegen::init();
/// let proxy = ice_rpc::locator().get::<MyServiceProxy>().await.unwrap();
/// // ... use ice-rpc ...
/// guard.shutdown().await;
/// ```
#[doc(hidden)]
#[must_use = "the guard cancels the ice-rpc tokens when dropped; bind it for the process lifetime"]
pub fn init() -> ShutdownGuard {
    SIGNAL_HANDLING_ENABLED.store(true, std::sync::atomic::Ordering::Relaxed);
    ShutdownGuard::new()
}

/// Initializes the framework **without** signal handling and returns the RAII
/// shutdown guard (Node.js gateway, tests…).
///
/// Variant of [`init`] for contexts that must manage shutdown manually. The
/// returned guard should be **stored** for the host lifetime.
///
/// # Example
/// ```rust,ignore
/// let _guard = ice_rpc::codegen::init_without_ctrl_c();
/// ```
#[doc(hidden)]
#[must_use = "the guard cancels the ice-rpc tokens when dropped; bind it for the host lifetime"]
pub fn init_without_ctrl_c() -> ShutdownGuard {
    SIGNAL_HANDLING_ENABLED.store(false, std::sync::atomic::Ordering::Relaxed);
    ShutdownGuard::new()
}

/// Starts the HTTP REST gateway with the given service mapping.
///
/// Requires the `http` feature and one runtime adapter in `Cargo.toml`:
/// ```toml
/// ice-rpc = { features = ["http", "http-tokio"] }
/// ```
///
/// Prefer the [`start_http_gateway!`] macro which builds the mapping
/// automatically from the list of exposed proxies.
#[cfg(any(
    feature = "http-threads",
    feature = "http-smol",
    feature = "http-tokio"
))]
#[doc(hidden)]
pub async fn start_http_server(
    port: u16,
    factories: std::collections::HashMap<&'static str, json::JsonInvokerFactory>,
) {
    http_gateway::start_http_server(port, factories).await;
}

/// The Phoenix Channels gateway, mounted on the same trillium server as REST.
///
/// See [`ChannelsGatewayConfig`] for the endpoint, per-service topics, limits,
/// the join authorizer and the optional [`ChannelsFallback`] catch-all service.
/// The client is the standard `phoenix` JavaScript package, using its WebSocket
/// transport.
#[cfg(any(
    feature = "channels-threads",
    feature = "channels-smol",
    feature = "channels-tokio"
))]
pub use channels_gateway::{
    ChannelsAuthorizer, ChannelsFallback, ChannelsGatewayConfig, JoinContext, channels_handler,
    gateway_handler, start_channels_server, start_channels_server_with_config,
};

/// Starts the HTTP REST gateway exposing the listed services.
///
/// Builds locally the `name → factory` mapping from the provided proxy
/// types, then starts the HTTP server. No build.rs nor global
/// registry is needed: only the services exposed by this process
/// are listed here.
///
/// # Example
/// ```rust,ignore
/// #[ice_rpc::main(tokio)]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     ice_rpc::start_http_gateway!(8080, DatabaseServiceProxy, ConfigServiceProxy).await;
///     Ok(())
/// }
/// ```
#[cfg(any(
    feature = "http-threads",
    feature = "http-smol",
    feature = "http-tokio"
))]
#[macro_export]
macro_rules! start_http_gateway {
    ($port:expr, $($proxy:ty),+ $(,)?) => {{
        let mut __map: std::collections::HashMap<
            &'static str,
            ice_rpc::json::JsonInvokerFactory,
        > = std::collections::HashMap::new();
        $(
            __map.insert(
                <$proxy>::SERVICE_NAME,
                || <$proxy>::consume() as std::sync::Arc<dyn ice_rpc::codegen::JsonInvoker>,
            );
        )+
        ice_rpc::start_http_server($port, __map)
    }};
}

/// Starts the REST and Phoenix Channels gateways on the same trillium server.
///
/// Builds the `name → factory` mapping from the listed proxies, then starts the
/// HTTP gateway and the Phoenix Channels handler on one listener. The browser
/// connects with the standard `phoenix` JavaScript package; the long-poll
/// fallback is not supported, so the client must use its WebSocket transport.
///
/// The macro uses the default configuration. A deployment that needs a join
/// authorizer, a widened origin policy or a catch-all [`ChannelsFallback`]
/// calls [`start_channels_server_with_config`] directly.
///
/// # Example
/// ```rust,ignore
/// #[ice_rpc::main(tokio)]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     ice_rpc::start_channels_gateway!(8080, DatabaseServiceProxy, ReportServiceProxy).await;
///     Ok(())
/// }
/// ```
#[cfg(any(
    feature = "channels-threads",
    feature = "channels-smol",
    feature = "channels-tokio"
))]
#[macro_export]
macro_rules! start_channels_gateway {
    ($port:expr, $($proxy:ty),+ $(,)?) => {{
        let mut __map: std::collections::HashMap<
            &'static str,
            ice_rpc::json::JsonInvokerFactory,
        > = std::collections::HashMap::new();
        $(
            __map.insert(
                <$proxy>::SERVICE_NAME,
                || <$proxy>::consume() as std::sync::Arc<dyn ice_rpc::codegen::JsonInvoker>,
            );
        )+
        ice_rpc::start_channels_server($port, __map)
    }};
}

/// Object trait allowing [`run_provider!`] to accept heterogeneous
/// proxies in a `Vec` without knowing their concrete type.
///
/// Implemented automatically for any type satisfying the constraints
/// of [`ServiceLocator::register`]. **Do not implement manually.**
#[doc(hidden)]
#[async_trait::async_trait]
pub trait _ProviderService: Send + Sync + 'static {
    async fn register_into(&self, locator: &'static ServiceLocator);
}

#[async_trait::async_trait]
impl<T> _ProviderService for std::sync::Arc<T>
where
    T: crate::service_traits::ServiceLifecycle
        + crate::service_traits::ServiceNamed
        + crate::service_traits::ServiceInit
        + crate::service_traits::ServiceConsumer
        + std::any::Any
        + Send
        + Sync
        + 'static,
{
    async fn register_into(&self, locator: &'static ServiceLocator) {
        locator.register(self.clone()).await;
        // A native provider answers its JSON view in-process; a `ProviderJson`
        // host and a consumer have no local view, and are ignored by the cache.
        #[cfg(feature = "json")]
        locator.cache_json_view(self.clone()).await;
    }
}

/// Registers and initializes a list of Provider services, then blocks until the
/// process shutdown is requested (Ctrl+C).
///
/// Internal function called by the [`run_provider!`] macro.
/// Prefer the macro for direct usage.
///
/// The process lifecycle (iceoryx2 bootstrap, signal handling, runtime and
/// clean shutdown) is owned by `#[ice_rpc::main]`. This function only starts the
/// services and keeps the process alive until cancellation, so it **must** be
/// awaited from within an `#[ice_rpc::main]` body.
///
/// # This future does not complete before shutdown
///
/// It awaits [`wait_for_shutdown`], so it stays pending for the whole process
/// lifetime and returns only once the process is asked to stop. Any work placed
/// **after** its `.await` in the same task therefore runs at shutdown, not while
/// the services are serving. To also drive a Consumer (or anything else) in the
/// same process, **spawn** the provider instead of awaiting it on the caller's
/// task — see the third example of [`run_provider!`].
#[doc(hidden)]
pub async fn run_provider_inner(
    services: Vec<Box<dyn _ProviderService>>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Idempotent: the `WaitSet`s below report signals even if the macro was
    // bypassed (e.g. after `init_without_ctrl_c()`).
    SIGNAL_HANDLING_ENABLED.store(true, std::sync::atomic::Ordering::Relaxed);

    // Reap what killed providers left on the bus, before creating any service
    // (see `transport::cleanup_dead_nodes`).
    let reaped = crate::transport::cleanup_dead_nodes();
    if reaped > 0 {
        log::info!("[ice-rpc] reaped {reaped} dead node(s) left by previous runs");
    }

    crate::transport::sweep_orphan_shm_markers();

    let loc = ServiceLocator::global();
    for svc in services {
        svc.register_into(loc).await;
    }
    loc.initialize_all().await?;
    log::info!("All services are ready. Press Ctrl+C to stop.");
    wait_for_shutdown().await;
    log::info!("Stopping services...");
    Ok(())
}

/// Starts the provider with the given services.
///
/// Registers each service, initializes everything in topological order, then
/// blocks until the process shutdown is requested (Ctrl+C). The clean shutdown
/// itself is owned by `#[ice_rpc::main]`: this macro only starts the services.
///
/// Returns a `Future` — must be `.await`ed from an `#[ice_rpc::main]` body.
///
/// # It does not return before shutdown
///
/// The returned future awaits [`wait_for_shutdown`] and stays pending for the
/// whole process lifetime. Awaiting it **blocks the calling task** until Ctrl+C:
/// any statement placed after the `.await` in that same task runs at shutdown,
/// not while the services are serving. To run a provider *and* other work (a
/// Consumer, for instance) in the same process, **spawn** it — see the third
/// example.
///
/// # Dependencies are only ordered locally
///
/// `provide_with_init` declares [`ServiceInit::dependencies`],
/// used **only** to order the services registered in this process. A dependency
/// provided by another process is external and never blocks the startup — there
/// is no discovery check.
///
/// # Example — Pure provider
/// ```rust,ignore
/// #[ice_rpc::main(tokio)]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     env_logger::init();
///     // `#[ice_rpc::main]` owns init + shutdown; `run_provider!` starts them.
///     ice_rpc::run_provider!(
///         ConfigServiceProxy::provide_with_init(ConfigServiceImpl::new("config.json")),
///         DatabaseServiceProxy::provide_with_init(DatabaseServiceImpl::new()),
///     ).await
/// }
/// ```
///
/// # Example — Provider that consumes a service of its own process
/// ```rust,ignore
/// #[ice_rpc::main(tokio)]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     env_logger::init();
///     // DatabaseServiceImpl calls ConfigService via locator().get(); both are
///     // local, so the topological sort initializes ConfigService first.
///     ice_rpc::run_provider!(
///         ConfigServiceProxy::provide_with_init(ConfigServiceImpl::new("config.json")),
///         DatabaseServiceProxy::provide_with_init(DatabaseServiceImpl::new()),
///     ).await
/// }
/// ```
///
/// # Example — Provider *and* consumer in the same process
/// ```rust,ignore
/// #[ice_rpc::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     env_logger::init();
///     // `run_provider!` never returns before shutdown, so it must be spawned,
///     // not awaited here. `rt::spawn` works in every execution mode; under
///     // `#[ice_rpc::main(tokio)]`, `tokio::spawn` is the equivalent.
///     ice_rpc::rt::spawn(async {
///         if let Err(error) = ice_rpc::run_provider!(
///             CoreServiceProxy::provide(Core),
///         ).await {
///             log::error!("provider stopped: {error}");
///         }
///     });
///
///     // Consumer side, on the main task.
///     let print = ice_rpc::locator().get::<PrintServiceProxy>().await.unwrap();
///     print.print().await.first_value().await?;
///     Ok(())
/// }
/// ```
#[macro_export]
macro_rules! run_provider {
    ($($proxy:expr),+ $(,)?) => {{
        ice_rpc::run_provider_inner(vec![
            $(Box::new($proxy) as Box<dyn ice_rpc::_ProviderService>),+
        ])
    }};
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── global_cancel_token / registry_cancel_token ──────────────────

    #[test]
    fn global_cancel_token_is_singleton() {
        let t1 = global_cancel_token();
        let t2 = global_cancel_token();
        assert!(std::ptr::eq(t1, t2), "must return the same instance");
    }

    #[test]
    fn registry_cancel_token_is_singleton() {
        let t1 = registry_cancel_token();
        let t2 = registry_cancel_token();
        assert!(std::ptr::eq(t1, t2), "must return the same instance");
    }

    #[test]
    fn cancel_tokens_are_distinct() {
        let t1 = global_cancel_token();
        let t2 = registry_cancel_token();
        assert!(!std::ptr::eq(t1, t2), "must be different instances");
    }

    #[test]
    fn shutdown_guard_drop_cancels_tokens() {
        let t1 = global_cancel_token().clone();
        let t2 = registry_cancel_token().clone();
        {
            let _guard = ShutdownGuard::new();
            // `shutdown()` was not called: `Drop` cancels the tokens.
        }
        assert!(t1.is_cancelled());
        assert!(t2.is_cancelled());
    }

    // ── locator ──────────────────────────────────────────────────────

    #[test]
    fn locator_returns_global_instance() {
        let l1 = locator();
        let l2 = ServiceLocator::global();
        assert!(
            std::ptr::eq(l1, l2),
            "locator() must be the global instance"
        );
    }

    // ── wait_for_shutdown / shutdown_and_release ─────────────────────

    #[test]
    fn wait_for_shutdown_returns_when_cancelled() {
        let token = global_cancel_token().clone();
        // Cancels in 10ms
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            token.cancel();
        });
        // Must not block indefinitely.
        crate::rt::test_block_on(crate::rt::timeout(
            std::time::Duration::from_secs(2),
            wait_for_shutdown(),
        ))
        .expect("wait_for_shutdown did not return in time");
    }

    #[test]
    fn shutdown_and_release_does_not_panic_when_no_node() {
        // No node created: shutdown must still terminate cleanly.
        crate::rt::test_block_on(shutdown_and_release());
    }

    // ── ShutdownGuard::shutdown ──────────────────────────────────────

    #[test]
    fn the_guard_shuts_down_once() {
        let guard = ShutdownGuard::new();
        // First call shuts down...
        crate::rt::test_block_on(guard.shutdown());
        // ...the second is a no-op, as is `Drop`: the node is released once.
        crate::rt::test_block_on(guard.shutdown());
        drop(guard);
    }

    /// The blocking twin drives the same idempotent shutdown, and needs no
    /// runtime: it is the entry point a plain `fn main` uses.
    #[test]
    fn the_guard_shuts_down_once_blocking() {
        let guard = ShutdownGuard::new();
        guard.shutdown_blocking();
        guard.shutdown_blocking();
        drop(guard);
    }

    // ── signal handling ──────────────────────────────────────────────

    #[test]
    fn signal_handling_flag_selects_the_waitset_mode() {
        use iceoryx2::prelude::SignalHandlingMode;

        // Enabled: iceoryx2 captures SIGINT/SIGTERM.
        assert_eq!(
            resolve_signal_handling_mode(true),
            SignalHandlingMode::HandleTerminationRequests
        );
        // Disabled: the host keeps the default disposition.
        assert_eq!(
            resolve_signal_handling_mode(false),
            SignalHandlingMode::Disabled
        );
    }

    /// Serialises the tests that read or write the process-wide signal flag.
    fn signal_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        &LOCK
    }

    #[test]
    fn the_process_handles_signals_by_default() {
        use iceoryx2::prelude::SignalHandlingMode;

        let _guard = signal_lock().lock().unwrap_or_else(|e| e.into_inner());
        // Enabled unless `init_without_ctrl_c` was called.
        assert_eq!(
            waitset_signal_handling_mode(),
            SignalHandlingMode::HandleTerminationRequests
        );
    }

    #[test]
    fn the_initializers_choose_who_handles_the_signals() {
        use iceoryx2::prelude::SignalHandlingMode;
        use std::sync::atomic::Ordering;

        let _guard = signal_lock().lock().unwrap_or_else(|e| e.into_inner());

        // `init` gives the signals back to iceoryx2, so running it twice is safe.
        SIGNAL_HANDLING_ENABLED.store(false, Ordering::Relaxed);
        let guard = init();
        assert_eq!(
            waitset_signal_handling_mode(),
            SignalHandlingMode::HandleTerminationRequests
        );
        drop(guard);

        // `init_without_ctrl_c` leaves the disposition to the host.
        let guard = init_without_ctrl_c();
        assert_eq!(waitset_signal_handling_mode(), SignalHandlingMode::Disabled);
        drop(guard);

        // Restore the state this process started with, for the other tests.
        SIGNAL_HANDLING_ENABLED.store(true, Ordering::Relaxed);
    }
}
