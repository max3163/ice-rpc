# ice-rpc

High-performance RPC framework over [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2) shared memory: **zero-copy header**, **rkyv payload**, **in-place decoding** when the payload is aligned.

From a single `#[service]`-annotated trait, the procedural macro generates the entire IPC code: client, server, proxy and lifecycle. Automatic reconnection after a provider crash (including `SIGKILL`) is provided by iceoryx2's **native node monitoring**: the OS releases the node's monitoring file lock when the process dies, and `Node::list` reports it as `NodeState::Dead`.

## Features

- **Zero-copy IPC transport** through iceoryx2 shared memory.
- **Code generation** with `#[service]`: Request enum, Proxy (Provider / Consumer / ProviderJson), native dispatcher and lifecycle.
- **Lazy consumer proxies** (discovery and connection handled by iceoryx2 on the
  first call) and **dependency-aware topological initialization** of the local
  services — a dependency provided by another process never blocks the startup.
- **Crash detection & reconnection** without heartbeat (native iceoryx2 node monitoring).
- **Three proxy modes**: `Provider`, `Consumer`, `ProviderJson` — the last one
  only when the `json` feature is on.
- **Optional HTTP gateway**, one feature per runtime adapter and nothing else to
  pick: `http-tokio` runs the server on the application's tokio runtime,
  `http-smol` and `http-threads` use the `trillium-smol` adapters while the
  ice-rpc tasks stay on the executor of the selected mode. There is no standalone
  `http` feature — a gateway without an adapter cannot compile, so each name
  carries both instead of diagnosing the missing half.
- **Optional Phoenix Channels gateway** (`channels-tokio`, `channels-smol`,
  `channels-threads`): the standard `phoenix` JavaScript client reaches the same
  services over a WebSocket mounted on the **same trillium server** as the REST
  gateway. `call` answers once, `stream` pushes `next` events, and `cancel` stops
  a stream. The long-poll transport is not implemented, so the browser uses its
  WebSocket transport. The details are in
  [`docs/phoenix-channels-gateway.md`](../docs/phoenix-channels-gateway.md).
- **JSON in one feature, split by the linker.** `json` generates the whole JSON
  view of a service: the `impl JsonInvoker` a JSON transport dispatches to (the
  HTTP gateway, the Node.js consumer side), the rkyv ↔ `serde_json::Value`
  converters, and the `ProviderJson` mode that serves a service whose
  implementation is **not Rust** (the `ice-rpc-nodejs` bridge). One switch,
  because **only the program that opens an entry point knows how it will be
  called**: a service crate enables `json` when a binary of the build serves or
  hosts it, and the link step drops the half that binary never reaches. The host
  block is reachable only from `Proxy::provide_json()`, so a gateway that never
  constructs such a proxy carries none of it. Each service also submits its view
  into the link-time `JSON_VIEWS` registry, so `ServiceLocator::json_view(name)`,
  `json_method(service, method)` and `invoke_json(service, method, args)` resolve
  the surface and dispatch the call by name without a gateway-maintained list;
  an unknown pair is optionally handed to a `JsonFallback` as a `{ service,
method, args }` envelope. Measured on the demo services
  (7 services, 13 methods): with the same `json` feature, the binary is **129 KB
  smaller** than before the split, and a build with no JSON at all carries none
  of it. The `Value` is an in-memory, transport-neutral representation: the
  Node.js bridge converts it to V8 objects without JSON text. Its measured cost
  is documented in
  [`docs/nodejs-json-bridge-adr.md`](../docs/nodejs-json-bridge-adr.md).
- **A generated method costs a call, not a copy of the handler.** Everything a
  method does _identically_ to its siblings lives in `ice-rpc` and is named by the
  expansion: `json_host_handler` (the `ProviderJson` dispatch loop),
  `event_from_json` (one host answer → one wire sample), `arg_from_json` /
  `arg_from_base64` / `take_field` (argument decoding), and the `#[cold]`
  `reject_*` reporters of every failure path. The macro passes the two
  per-method converters as function pointers. On the demo services the full
  expansion (`json` + `monitoring`) went from **1488 to 1048 lines** (−30 %), and
  the binary built with `json` is **129 KB smaller** than before this rework. What
  remains per method is the typed part — `serde_json::from_value<T>`, the rkyv
  encoding — which no helper can share.
- **Optional out-of-band monitoring** (`monitoring` feature): `#[service]` also
  generates a `{Service}Decoder` (and `Display` on the request enum) so an
  external observer renders the observed payloads in clear text — with each
  type's `Display` implementation when it has one, with its `Debug` one
  otherwise. Off by default: a plain provider/consumer never calls that code.
- **Optional call tracing** (`tracing` feature): the provider handler enters one
  `tracing` span per call, carrying the ids the caller propagated (correlation,
  trace, span, parent) plus the service **name** and the method. The implementation's own
  `tracing` / `log` events land in that span without it writing a line — and the
  ids are the framework's own, so no OpenTelemetry stack is needed to obtain
  them. A provider that delegates to another service of its **own process** is
  traced as well: the delegation gets a span of its own, marked `kind = "local"`,
  and the callee reads its own identity instead of the caller's — while with the
  feature off that hop stays the plain in-process call it was, with no context
  and no allocation. Off by default: a deployment that collects no spans pays
  neither the dependency nor the span. `examples/tracing-demo.rs` shows both
  halves across two hops, one transported and one direct.

## Installation

```toml
[dependencies]
ice-rpc = "0.3"
```

That is the whole list. The framework hides its own dependencies behind its
facade:

- a service payload is declared with `#[ice_rpc::payload]`, which supplies the
  `rkyv` derives — **and `Debug`**, unless the item derives it already or is
  annotated `no_debug` for a hand-written `impl Debug` — and points their
  expansion at the re-exported `rkyv`: no `rkyv` dependency of your own. `Debug`
  is what the `monitoring` feature needs to render a payload, so leaving it to the
  macro keeps a service observable without asking for the trait. When the `json`
  block is compiled in, the macro also derives `Serialize` and `Deserialize`,
  through `ice_rpc::codegen::serde`: the converters read every argument and
  response through them, so the two cannot drift apart — and the crate declaring
  the service needs no `serde` dependency (`no_serde` opts out for a
  hand-written implementation, and a `#[derive(serde::…)]` already present is left
  alone). An **error** payload propagated with `?` into a
  `Box<dyn std::error::Error>` also needs `Display`, which `std::error::Error`
  requires and no derive can produce: `#[ice_rpc::payload(display)]` generates
  one, delegating to the `Debug` form, for the payloads whose author does not
  write a better rendering by hand;
- a recursive payload — a tree whose field contains the type itself — asks for
  `#[ice_rpc::payload(recursive)]`: the macro supplies the rkyv bounds and
  marks the recursive fields, so the contract writes no `omit_bounds` or
  `*_bounds`. A field the macro cannot see (a type alias, a qualified path, one
  edge of a mutual recursion) is marked `#[ice_rpc(recursive)]`. Generic
  recursive types, the wrapper restriction and the depth warning are documented
  on the macro;
- a service implementation is annotated with `#[ice_rpc::async_trait]`, the
  re-exported `async-trait` attribute — no `async-trait` dependency of your own;
- everything `#[service]` generates names `log` (and the rest) through
  `ice_rpc::codegen`, so no `log` dependency of your own either.

**Backward compatible.** A crate that already depends on `rkyv` may keep
`#[derive(rkyv::Archive, rkyv::Deserialize, rkyv::Serialize)]`, and one that
already depends on `async-trait` may keep `#[async_trait::async_trait]`: both
spellings are recognized and produce the same code. A service type is
`Serialize` + `Deserialize` whenever the `json` feature (or one of the `http-*`
ones, which imply it) is on, because `#[ice_rpc::payload]` derives both — no
`serde` dependency, no attribute to keep in sync with the feature.

## Execution modes

The core names **no runtime** outside one façade (`ice_rpc::rt`). A façade
cannot be runtime-_neutral_: a detached task has to be polled by someone, and
"who polls" is the only thing a runtime is asked for here. So instead of one
lowest-common-denominator executor, there is one **full mode per host runtime**,
plus a fallback for a deployment that has none. "Full" means the process then
runs **one** pool, not three.

```toml
ice-rpc = { version = "0.3" }                              # rt-async (default)
ice-rpc = { version = "0.3", features = ["tokio"] }        # tokio only
ice-rpc = { version = "0.3", features = ["smol"] }         # smol only
```

| Mode                 | Task spawning, timers, blocking pool                                                                                                                                                                                                                                        |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `rt-async` (default) | an `async-executor` instance owned by the crate, run by `available_parallelism()` OS threads (`ICE_RPC_THREADS` overrides the count), `futures-timer` for `sleep`, `blocking` for the pool. No third-party runtime, and **no I/O reactor**: the core performs no async I/O. |
| `tokio`              | `tokio::spawn`, `tokio::time::sleep`, tokio's blocking pool                                                                                                                                                                                                                 |
| `smol`               | `smol::spawn` on smol's global executor — so the tasks share the pool of an application that already runs smol — `smol::Timer`, `smol::unblock`. Set `SMOL_THREADS`: that executor runs **one** thread by default.                                                          |

The modes are exclusive: `tokio` + `smol` is a compile error. Enabling a mode
does _not_ remove the fallback from the dependency graph, because Cargo features
are additive; a build that carries one runtime and nothing else says so:

```toml
ice-rpc = { version = "0.3", default-features = false, features = ["tokio"] }
```

The two long-lived IPC loops own a `std::thread` and block on an iceoryx2
`WaitSet`: they never go through a runtime. `#[ice_rpc::main]` drives `main`
with `ice_rpc::rt::block_on`, which polls the body on the calling thread and
therefore executes on the mode selected above — `rt-async` (the default), or
whichever one the features pick. The macro bundles no runtime of its own, so
this is not a runtime-free mode; `#[ice_rpc::main(tokio)]` builds a multi-thread
tokio runtime, and any `fn(Future) -> T` can be given instead, e.g.
`#[ice_rpc::main(pollster::block_on)]`. Only `#[ice_rpc::main(rt-none)]` — the
`rt-none` mode behind the `client` feature — drops the runtime entirely, which
is why it is the sole mode that can truthfully be called _runtime-free_.

- Service methods return `ice_rpc::Observable<T, E>`. Build one with the
  stream constructors of the Rx layer (`of`, `from`, `throw_error`, `Subject`,
  `from_future`); an advanced provider may use the raw channel via
  `ice_rpc::codegen::channel::<T, E>(capacity)`. A handler that awaits a
  fallible operation hands its `Result` to `from_future`, which maps `Ok` to one
  value and `Err` to a business error — a hand-written `into_observable` adapter
  is no longer needed (see _Fallible handlers_ below).
- `ice_rpc::rt` exposes `spawn`, `spawn_blocking`, `blocking_call`, `sleep`,
  `block_on`, `oneshot` and `CancellationToken`. A **response deadline** is not
  one of them: it is the `timeout` operator on the stream a call returns.

## Quick start

A complete, runnable example lives in
[`examples/quickstart.rs`](examples/quickstart.rs): one file holding the service,
its provider and its consumer — the two roles picked by a command-line argument.
The steps below are that file, and step 5 runs it.

### 1. Define the service

```rust,ignore
use ice_rpc::{Observable, service};

/// The business error of the service.
///
/// `#[ice_rpc::payload]` supplies the rkyv derives (and `Debug`) — no `rkyv`
/// dependency of your own — and, when the `json` block is compiled in, the
/// `serde` ones the generated converters read. Nothing to keep in sync here.
#[ice_rpc::payload]
#[derive(Debug, Clone)]
pub enum GreeterError {
    /// The name was empty.
    EmptyName,
}

#[service("GreeterService")]
pub trait GreeterService {
    /// Returns a greeting for `name`.
    async fn hello(&self, name: String) -> Observable<String, GreeterError>;
}
```

The macro generates `GreeterServiceRequest`, `GreeterServiceProxy` and
`GreeterServiceMode`, plus a `native_dispatcher` constructor on the proxy for the
provider side. A service method returns `Observable<T, E>` — never a `Result`: the
error travels inside the flux.

`#[service]` also accepts optional parameters:

- `version` (integer, default `1`) — service interface version carried in the RPC header. An incompatible peer is rejected with `RpcError::IncompatibleVersion`;
- `group` (string or `&'static str` constant path, default: the service name) — the **channel** shared with the other services of the same group: one request channel, one response channel and one dispatch thread, with the samples routed by the service id. The declared name is also generated as `<Proxy>::GROUP`, next to `SERVICE_NAME`, so a caller can name the channel without repeating the literal. Writing `group = common::SHARED_CHANNEL` lets several crates share one channel from a single constant; a literal is validated at expansion time, a constant during constant evaluation;
- `max_slice_len`, `max_loaned_samples`, `allocation`, `blocking`, `no_tracing` and `no_monitoring` — see _Configuration_ below.

```rust,ignore
#[service("MyService", version = 1, group = "db")]
pub trait MyService {
    async fn hello(&self, name: String) -> Observable<String, GreeterError>;
}
```

A method is keyed by its Rust name. A `#[name("…")]` attribute on the method
overrides that exposed key on the wire and in the JSON and monitoring surfaces,
without renaming the Rust method:

```rust,ignore
#[service("ConfigService")]
pub trait ConfigService {
    #[name("GetName")]
    async fn get(&self, key: String) -> Observable<String, ConfigError>;
}
```

JSON callers then use `callService("ConfigService", "GetName", …)` while the Rust
method stays `get`. Both `#[name("…")]` and `#[name = "…"]` are accepted, and two
methods of one service must not expose the same name.

### 2. The provider

`#[ice_rpc::main(tokio)]` owns the bootstrap (init + runtime) and the clean
shutdown; `run_provider!` starts the services and blocks until Ctrl+C.

```rust,ignore
struct Greeter;

#[ice_rpc::async_trait]
impl GreeterService for Greeter {
    async fn hello(&self, name: String) -> Observable<String, GreeterError> {
        if name.is_empty() {
            // A business error is an observable too: it travels inside the flux.
            return ice_rpc::throw_error(GreeterError::EmptyName);
        }
        // One value, then completion — no channel, no task. A long-lived push
        // stream would use `ice_rpc::codegen::channel`.
        ice_rpc::of(format!("Hello {name}!"))
    }
}

/// Hosts the service and blocks until Ctrl+C.
async fn run_provider() {
    ice_rpc::run_provider!(GreeterServiceProxy::provide(Greeter)).await
}
```

#### Fallible handlers: `from_future` and `?`

The provider above builds its answer from its arguments alone. When the body
awaits a fallible call, it produces a `Result`, and `?` is how it propagates a
failure. `from_future` takes the future yielding that `Result` and maps it onto
the stream vocabulary: `Ok(value)` emits the value then completes, `Err(error)`
terminates on the business channel. The service signature keeps
`Observable<T, E>` — a service never declares `Result` (step 1) — so only the
body changes.

```rust,ignore
// Same service, this time holding the dependency its handler calls.
struct Greeter {
    directory: std::sync::Arc<NameDirectory>,
}

#[ice_rpc::async_trait]
impl GreeterService for Greeter {
    async fn hello(&self, name: String) -> Observable<String, GreeterError> {
        // `from_future` requires a `'static` future: clone the shared handle
        // into the block instead of borrowing `self`.
        let directory = std::sync::Arc::clone(&self.directory);
        ice_rpc::from_future(async move {
            // `?` propagates a business failure out of the async block.
            let display = directory.display_for(&name).await?;
            Ok(format!("Hello {display}!"))
        })
    }
}
```

`from_future` is lazy, like `of`: the block runs at the first poll of the
returned `Observable`, never while the handler builds it. The same constructor
lives in `ice_rpc_rx::from_future`, for a consumer that depends on `ice-rpc-rx`
alone.

### 3. The consumer

The proxy is built lazily from its type — no registry, no explicit connection;
the IPC link opens on the first call. A call never fails at the call site: a
transport failure becomes an in-stream error that `first_value()` returns.

```rust,ignore
async fn run_consumer() {
    let proxy = ice_rpc::locator()
        .get::<GreeterServiceProxy>()
        .await
        .expect("GreeterService unknown");

    match proxy.hello("Alice".into()).await.first_value().await {
        Ok(greeting) => println!("{greeting}"),
        Err(error) => eprintln!("call failed: {error}"),
    }
}
```

### 4. Two roles, one binary

The example dispatches on its first argument, so the provider and the consumer
are the two runs of the same program:

```rust,ignore
#[ice_rpc::main(tokio)]
async fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("provider") | None => run_provider().await,
        Some("consumer") => run_consumer().await,
        Some(other) => eprintln!("usage: quickstart [provider|consumer] (got {other})"),
    }
}
```

### 5. Run it

Start the provider in one terminal and the consumer in another; both must run
from the same directory, so they resolve the same iceoryx2 configuration.

```bash
# terminal 1 — the provider (blocks until Ctrl+C)
cargo run -p ice-rpc --example quickstart --features tokio -- provider

# terminal 2 — the consumer (prints the greeting and exits)
cargo run -p ice-rpc --example quickstart --features tokio -- consumer
```

The consumer prints `Hello Alice!`. Stop the provider with Ctrl+C.

## Core concepts

| Concept              | Description                                                                                                                              |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `Observable<T, E>`   | The composable stream, and the return type of service methods (no `Result`).                                                             |
| `Event<T, E>`        | Consumer-facing: `Next(T)` / `Complete` / `Error(ObservableError<E>)` where `ObservableError` is `Business(E)` or `Technical(RpcError)`. |
| `ObservableError<E>` | Terminal error of `first_value()`: `Business(E)` / `Technical(RpcError)` / `Empty`.                                                      |
| `ServiceLocator`     | Global registry, reached through `locator()`: `locator().get::<MyProxy>()`.                                                              |
| `ServiceInit`        | The only trait a developer implements: `dependencies()` + the `on_init` hook.                                                            |
| `Proxy`              | Single entry point with 3 modes (`Provider` / `Consumer` / `ProviderJson`).                                                              |

Internal concepts (`NodeId`, `WireEvent`, the transport entry points, …) are
exposed through the doc-hidden `ice_rpc::codegen` module and used by
`ice-rpc-macros`. The transport itself is one publish/subscribe pair of channels
per group of services (the `group` of `#[service]`), correlated by an 8-byte
id: see `ice_rpc::transport`.

## Consumption

Consuming a stream is done natively on `ice_rpc::Observable`, whose operators are
inherent methods (nothing to import); a call never fails at the call site — a
connection/transport failure becomes an in-stream technical error:

```rust,ignore
let value = proxy.hello("Alice".into()).await.first_value().await?;
let all   = proxy.list().await.collect().await?; // Vec<T>
```

- `first_value() -> Result<T, ObservableError<E>>` (`Empty` when the stream completes
  without a value);
- `collect() -> Result<Vec<T>, ObservableError<E>>`;
- `last_value() -> Result<T, ObservableError<E>>` (the counterpart of `first_value`, with
  the same `Empty` shape and one slot held instead of the whole sequence);
- the `timeout` and `take_until` operators bound the response wait and cancel a stream;
- the operators documented on `Observable` are all available as inherent
  methods: transforming (`map`, `map_err`, `scan`, `switch_map`), filtering
  (`filter`, `take`, `distinct_until_changed`, `skip`, `first`, `first_with`),
  combining (`merge`, `start_with`), conditional (`take_until`), error handling
  (`catch_error`) and utility (`tap`, `finalize`, `delay`, `timeout`). Each
  method documents its semantics and ships a runnable example — see the
  `Observable` API documentation;
- `switch_map`'s projection accepts either an `Observable` or a `Future`
  producing one (`ObservableInput`), so an `async fn` call composes directly:
  `.switch_map(move |x| async move { proxy.get_other(x).await })`;
- dropping a response stream whose call is still in flight **cancels the call on
  the provider**: the handler's future is dropped, so the work stops instead of
  running on for a caller that no longer listens. A call whose terminal event was
  read is released silently — nothing is sent. The implementation honours the
  signal by reading `CallContext::cancellation()`;
  [`examples/remote_cancel.rs`](examples/remote_cancel.rs) shows both halves.

### Blocking consumer (no runtime)

A small consumer that only issues calls needs neither an executor nor an async
`main`: `#[ice_rpc::main(rt-none)]` bootstraps ice-rpc around a plain
**synchronous** `fn main` and shuts it down on exit. The blocking surface mirrors
the async one.

```rust,ignore
#[ice_rpc::main(rt-none)] // init + shutdown_blocking around a sync main
fn main() {
    let proxy = ice_rpc::locator().get_blocking::<MyServiceProxy>().unwrap();

    // `#[service(..., blocking)]` generated a synchronous twin of the method:
    // no `.await`, and no `block_on` at the call site.
    let value = proxy
        .hello_blocking("Alice".into())
        .first_value_blocking()
        .unwrap();
}
```

- `#[ice_rpc::main(rt-none)]` wraps a **synchronous** `fn main` (no `async`):
  `init()` before the body, `shutdown_blocking()` after — the same guarantees as
  `#[ice_rpc::main]`, without a runtime;
- `ServiceLocator::get_blocking` and
  `Observable::{recv,next,first_value,last_value,collect}_blocking` are the
  synchronous twins of the awaited ones;
- `#[service(..., blocking)]` also generates a synchronous twin
  `{method}_blocking` on both the client and the proxy, so the call itself needs
  neither `.await` nor `block_on`;
- `ShutdownGuard::shutdown_blocking()` is the synchronous twin of `shutdown()`,
  so the program keeps one shape from the call to the exit;
- `first_value_blocking` pulls the response with no executor;
- the only auxiliary thread is the transport's own response dispatcher;
- a full program lives in
  [`examples/blocking-consumer-app.rs`](examples/blocking-consumer-app.rs).

## Error semantics

Errors travel **inside** the flux. `Event::Error(ObservableError<E>)` carries
either a business error (`Business(E)`) or a technical one
(`Technical(RpcError)`), so a single `match` detects a failure and the caller
refines with the two variants.

`RpcError` classifies technical failures so callers can choose a policy
(`retry` / `fallback` / `log` / `fatal`) via
[`RpcError::is_retryable()`](../ice-rpc-rx/src/error.rs:49).

Every variant the enum declares, in declaration order:

| Variant               | Meaning                                                                                                                                                                                                                                                                                                                             | Retryable |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- |
| `SerializationError`  | rkyv serialization/deserialization failure                                                                                                                                                                                                                                                                                          | no        |
| `TransportError`      | iceoryx2 I/O failure (loan, send, receive, port creation), including publisher loan-limit saturation                                                                                                                                                                                                                                | yes       |
| `Timeout`             | deadline exceeded                                                                                                                                                                                                                                                                                                                   | yes       |
| `Cancelled`           | cancelled by a global shutdown (SIGINT/SIGTERM or programmatic), a `take_until` token or a `timeout`; a remote Cancel published by a consumer that abandoned the call is handled by the provider and stays silent                                                                                                                   | no        |
| `Internal`            | unexpected internal error / invariant violation                                                                                                                                                                                                                                                                                     | no        |
| `ProtocolMismatch`    | the service on the bus was recorded with a different configuration — another build with different compiled-in service floors, a peer resolving another `iceoryx2.toml` — or its state was left behind by a process killed while it held it; no amount of retrying resolves it — see [`docs/wire-compat.md`](../docs/wire-compat.md) | no        |
| `UnknownMethod`       | the provider has no method of that name on the requested service; answered at once, so a typo or a stale client is diagnosable instead of ending in a transport timeout                                                                                                                                                             | no        |
| `UnknownService`      | no service is registered under the requested id on that channel; answered at once too, and it names the id in hexadecimal because a hash cannot be inverted                                                                                                                                                                         | no        |
| `IncompatibleVersion` | the provider was built with another `#[service(version = N)]`; emitted before the payload is decoded, and no amount of retrying resolves it — both peers must be rebuilt with the same declared version                                                                                                                             | no        |

Four names that appeared in an earlier version of this table — `DiscoveryError`,
`ProviderUnavailable`, `ServiceNotFound`, `PayloadTooLarge` — have **no** variant.
`ServiceNotFound` is not `UnknownService` above: the latter is real, and it names an
id with no dispatcher on the channel, not a service the locator failed to find.
Addressing is static: a provider that is not running is not a distinct error, it
surfaces as a `TransportError` reading `no subscriber connected` once the provider
wait (`ICE_RPC_PROVIDER_WAIT_MS`, 30 s) elapses, and an oversized payload as an
iceoryx2 failure. To know _before_ a call, without waiting, use
`{Service}Proxy::is_provider_connected()` — see
[Provider liveness](#provider-liveness). A `match` on `RpcError` is exhaustive, so
the compiler settles the question rather than this table.

## Service initialization

Implement `ServiceInit` on your service type to declare dependencies and run an
initialization hook:

```rust,ignore
#[ice_rpc::async_trait]
impl ice_rpc::ServiceInit for MyServiceImpl {
    fn dependencies(&self) -> Vec<&'static str> {
        vec!["ConfigService"]
    }

    async fn on_init(&self) -> bool {
        // Return false to abort the provider startup with an error naming this
        // service. There is no automatic retry.
        true
    }
}
```

`dependencies()` feeds **only** the topological sort of the services registered
in the **same** process: a service is initialized after the local services it
lists. A dependency provided by **another process** is _external_ and never
blocks the startup — it is ignored by the sort, with no discovery, no connection
and no wait. There is **no iceoryx2 discovery check** at initialization, so a
provider reports itself ready even when a declared external dependency is not
running. The coupling is resolved lazily, **at call time**: the first RPC opens
the channel (creating it if no provider exists yet) and waits a **bounded**
provider wait (30 s by default, `ICE_RPC_PROVIDER_WAIT_MS` overrides it) for a
subscriber, then fails with a `TransportError` reading `no subscriber connected`.
To require an external dependency at startup, run the check yourself in
`on_init()` and return `false` when it is unreachable: either a typed `ping` with
a bounded retry, or the [provider liveness](#provider-liveness) probe.

For services that consume other services, register with `provide_with_init`.
`#[ice_rpc::main]` bootstraps ice-rpc (init + runtime) and owns the clean
shutdown, while `run_provider!` starts the services and waits for Ctrl+C:

```rust,ignore
ice_rpc::run_provider!(
    MyServiceProxy::provide_with_init(MyServiceImpl),
).await
```

### Provider and consumer in the same process

`run_provider!` **never returns before shutdown**: it awaits
`wait_for_shutdown()` and blocks the task that calls it, so code placed after its
`.await` runs only when the process stops. To serve a provider and drive a
consumer in the same `main`, **spawn** the provider and keep the caller free:

```rust,ignore
#[ice_rpc::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `rt::spawn` works in every execution mode; under
    // `#[ice_rpc::main(tokio)]`, `tokio::spawn` is the equivalent.
    ice_rpc::rt::spawn(async {
        if let Err(error) = ice_rpc::run_provider!(
            CoreServiceProxy::provide(Core),
        ).await {
            log::error!("provider stopped: {error}");
        }
    });

    // Consumer side, on the main task.
    let print = ice_rpc::locator().get::<PrintServiceProxy>().await.unwrap();
    print.print().await.first_value().await?;
    Ok(())
}
```

A `rt::block_on(run_provider!(..))` does **not** start the provider in the
background: `block_on` runs a future to completion on the calling thread, and
this future completes only on shutdown — such a call blocks until Ctrl+C.

## Provider liveness

Every generated proxy exposes `{Service}Proxy::is_provider_connected()`, and the
same probe is reachable as `ice_rpc::is_provider_connected(channel)` for a host
that only knows the channel name:

```rust,ignore
#[ice_rpc::async_trait]
impl ice_rpc::ServiceInit for MyServiceImpl {
    async fn on_init(&self) -> bool {
        // No request, no wait: `false` when no provider serves the channel.
        ConfigServiceProxy::is_provider_connected().unwrap_or(false)
    }
}
```

It is **synchronous** and **read-only**: it opens the response direction of the
channel _without_ creating it, and reports whether a provider-side publisher is
attached — the publisher its channel thread creates when it opens its ports and
drops when it stops. So:

- an unknown channel answers `Ok(false)`, exactly like a channel whose provider
  has stopped, which is what a readiness check wants _before_ the provider runs;
- a consumer cannot make it `true`: a consumer only subscribes to the response
  direction;
- a channel that exists but cannot be opened (configuration mismatch with its
  creator, leftover state from a killed process) is reported as an error rather
  than folded into `false`, because "not connected" would hide a deployment
  problem no retry resolves.

The answer is per **channel** (the `group` of `#[service]`): every service that
shares a group shares it, so `true` is a lower bound — _some_ provider serves the
channel, not necessarily the exact service asked about. It is meant for a
readiness probe or a guard before an optional call; it is not a hot-path check
and it does not retry.

Its cost has two regimes. Once the process has consumed the channel, the probe
reads the response port it already keeps: **40 ns** measured in release (the
publisher count alone is a 7 ns atomic load; the rest is the cached-port lookup).
The first probe on a channel it never consumed has to open the service — name
lookup, static-config open, deserialization — which measured **131 µs** in
release and **1.06 ms** in a debug build on the development machine. That is
cheap for a readiness endpoint polled every second, and too much for a guard
before every RPC: make one call first (or poll once), and the cheap path takes
over.

## One-way methods

A method declared **without a return type** is a notification: one sample
published, nothing answered, no terminal event. The signature _is_ the marker —
there is no attribute to add, and a value-producing body cannot compile without
its return type, so the two vocabularies cannot be confused by mistake:

```rust,ignore
#[ice_rpc::service("LogSink", group = "logs")]
#[ice_rpc::async_trait]
pub trait LogSink: Send + Sync + 'static {
    /// One-way: no return type, so no answer exists.
    async fn push(&self, batch: Vec<LogRecord>);

    /// Request/response: a stream comes back.
    async fn tail(&self, count: u32) -> Observable<Vec<LogRecord>, LogError>;
}
```

The generated caller is **synchronous** — there is nothing to await — and returns
what only the emitter can know:

```rust,ignore
let sink = ice_rpc::locator().get_blocking::<LogSinkProxy>()?;
match sink.push(batch) {
    Ok(true) => {}            // at least one subscriber took the sample
    Ok(false) => drops += 1,  // nobody subscribed, or the buffer was full
    Err(e) => errors += 1,    // the emission itself failed
}
```

- `Ok(false)` is an ordinary **best-effort** outcome, not an error: the sample was
  not copied (no subscriber) or could not be accepted (full buffer).
- Cost, measured in release with a 64-byte message: **115 ns** per call when
  nobody is subscribed (the payload is not even copied), **609 ns** when a
  provider is (encode + loan + copy + send). A normal call pays that _plus_ the
  entire response path.
- The provider handler still receives its `CallContext`, so it inherits the
  caller's trace, but the call is not registered as in flight and cannot be
  cancelled — there is no call left to cancel.
- The wire is unchanged: a one-way call is a `Request` sample whose handler emits
  nothing, so no new `EventKind` and no protocol version bump.
- An explicit `-> ()` is refused with both alternatives named (drop the return
  type, or answer `Observable<(), E>`). The `blocking` parameter adds no
  `{method}_blocking` twin: a one-way method is already synchronous.
- Over the JSON transports the method answers **`202 Accepted`** with
  `{"status":"accepted","delivered":…}`; over the Node.js bridge a call that asks
  for a result fails with `E_ONE_WAY`, because no result can ever exist.

## Interceptors (optional)

A single, small seam for **authentication, authorization, rate limiting, logging
and metrics**, without touching the generated code or the wire:

```rust,ignore
use std::sync::Arc;
use ice_rpc::interceptor::{Interceptor, CallInfo, CallOutcome, set_server_interceptor};

struct Authz;

impl Interceptor for Authz {
    fn before(&self, call: &CallInfo) -> Result<(), ice_rpc::RpcError> {
        if call.method == "drop_table" {
            return Err(ice_rpc::RpcError::Unauthorized("admin only".into()));
        }
        Ok(())
    }

    fn after(&self, call: &CallInfo, outcome: &CallOutcome) {
        log::info!("{}::{} ok={}", call.service, call.method, outcome.ok);
    }
}

// Once per process, like the other registries.
let _ = set_server_interceptor(Arc::new(Authz));
```

- **One trait, two default no-op methods.** An authenticator only implements
  `before`; a metrics recorder only `after`. Installed once per process for the
  **server** (`set_server_interceptor`) and for the **client**
  (`set_client_interceptor`).
- **`before` runs before the payload is decoded** (server) or published
  (client). Returning an `Err` rejects the call with that `RpcError` — on the
  server the provider answers **without decoding and without invoking the
  method**, which is the cheap path for authn/authz and rate limiting; on the
  client nothing reaches the bus and the caller gets the error directly.
- **`after` runs exactly once per call**, with `outcome.ok == true` for a
  successful completion and `false` for an error or an abandoned call (a dropped
  stream, a timeout, a cancelled task).
- **What the hook sees** — `CallInfo`: `side`, `service`/`method` names (always
  on the server, where the generated handler carries them as constants; empty on
  the low-level client entry point that only has ids), `service_id`,
  `method_id`, `correlation_id`, and the request emission timestamp.
- **What it cannot do.** The zero-copy header has no free-form metadata, so the
  hook sees **no user tokens**. Authentication that needs an identity beyond the
  local process belongs at the network boundary (the Node.js / HTTP gateway).
  Each hook is local to its process.
- **Threading.** The server hooks run on the channel's dispatch thread (the
  synchronous part of the handler): they must be **cheap and non-blocking** — an
  in-memory check, an atomic counter, a read-lock lookup. A blocking
  authentication (a database, a network call) would serialize the whole channel.
- **Direct (in-process) calls are not intercepted.** A `Local` proxy and the
  direct-call mode bypass the transport entirely, so they never reach the hooks;
  the seam guards what crosses a process boundary.
- **Cost when unused.** With no interceptor installed (the default) the whole
  mechanism is a single `OnceLock` load and a predictable branch per call: no
  allocation, no dynamic dispatch. With one installed it is one virtual call in
  `before` and one in `after` — never one per sample.

The refusal travels like any other terminal: the caller observes
`ObservableError::Technical(RpcError::Unauthorized(reason))` for a request/response
call. `RpcError::Unauthorized` is **not retryable** — retrying changes nothing
until the policy changes.

## Clean shutdown

`#[ice_rpc::main]` shuts ice-rpc down for you, including on an early `return` or
`?`:

```rust,ignore
#[ice_rpc::main(tokio)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proxy = ice_rpc::locator().get::<MyServiceProxy>().await?;
    // ...
    Ok(())
}
```

For a hand-written `main` (one calling `std::process::exit`, the N-API gateway,
tests), the lifecycle lives in `ice_rpc::codegen`: `let guard = ice_rpc::codegen::init();`
… `guard.shutdown().await;`.

## HTTP gateway (optional)

Enable the `http` feature **and one adapter**, `http-<mode>`: trillium needs one,
and letting the bare feature pick would contradict the mode chosen above.

```toml
ice-rpc = { version = "0.3", features = ["tokio", "http-tokio"] }
ice-rpc = { version = "0.3", features = ["smol", "http-smol"] }
ice-rpc = { version = "0.3", features = ["http-threads"] }   # the default mode
```

```rust,ignore
#[ice_rpc::main(tokio)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ice_rpc::start_http_gateway!(8080, MyServiceProxy).await;
    Ok(())
}
```

Services are then reachable through `/{service}/{method}`.

`GET /_rpc/services` and `GET /_rpc/schema` describe the exposed surface
(service names, methods, arguments, types, one-way and streaming flags) without
calling a service. Both accept `service` and `method` query parameters; a
filtered `/services` returns the detailed `/schema` shape. The metadata is
generated by `#[service]` from the trait declaration.

### Custom routes and configuration

The gateway is a trillium handler, so an application can mount its own routes on
the same listener. `ice_rpc::http` exposes the handler (`handler`,
`handler_with_config`), the server (`serve`, `serve_with_config`), the
configuration (`HttpGatewayConfig`) and a re-export of `trillium`, so both sides
name the same version instead of two that could drift.

```rust,ignore
use ice_rpc::http::{self, HttpGatewayConfig, Unmatched};
use ice_rpc::http::trillium::{Conn, Handler};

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

let config = HttpGatewayConfig::new().with_unmatched(Unmatched::Decline);
let gateway = http::handler_with_config(config.clone(), factories);
http::serve_with_config(&config, 8080, (Health, gateway)).await;
```

A handler placed **before** the gateway runs first (authentication, logging,
rate limiting). One placed **after** it only runs for a path the gateway declined,
which is what `Unmatched::Decline` enables. A declined path bypasses the
gateway's origin policy, so the handler that answers owns its CORS headers; a
path the gateway serves always goes through that policy.

`HttpGatewayConfig` also controls the requested settings:

| Setting            | Default                                                                     | Builder                                                       |
| ------------------ | --------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Bind address       | `127.0.0.1`                                                                 | `with_bind_address`                                           |
| CORS policy        | the `ICE_HTTP_ALLOWED_ORIGIN` domain allowlist (`my-domain.com` when unset) | `with_origin_policy` (`AllowDomains`, `AllowAny`, `Disabled`) |
| `/_rpc/...` routes | enabled                                                                     | `with_introspection`                                          |
| Unmatched request  | JSON `404` (`E_UNKNOWN_ROUTE`)                                              | `with_unmatched` (`NotFound`, `Decline`)                      |

## Phoenix Channels gateway (optional)

The `channels-*` features mount a Phoenix Channels handler on the same trillium
server as REST. Each name implies the matching `http-*` feature, because the
HTTP feature supplies the server adapter:

```toml
ice-rpc = { version = "0.4", features = ["channels-tokio"] }
ice-rpc = { version = "0.4", features = ["channels-smol"] }
ice-rpc = { version = "0.4", features = ["channels-threads"] }
```

```rust,ignore
#[ice_rpc::main(tokio)]
async fn main() {
    ice_rpc::start_channels_gateway!(8080, MyServiceProxy).await;
}
```

The browser uses the standard `phoenix` package. Each service is its own topic:
the client joins the service name. Force its WebSocket transport, because the
long-poll fallback is not implemented.

```js
import { Socket } from "phoenix";

const socket = new Socket("/socket", { transport: WebSocket });
const channel = socket.channel("MyService", {});
channel.join();

channel
  .push("call", {
    method: "hello",
    args: "Alice",
  })
  .receive("ok", (reply) => console.log(reply));

channel.on("next", (event) => console.log(event.ref, event.data));
channel
  .push("stream", { method: "tail" })
  .receive("ok", (reply) => console.log("started", reply.ref));
```

The Phoenix push `ref` is the correlation id: a `call` reply echoes it, and a
`stream` ack and every `next`/`complete`/`error` event carry it. `cancel` takes
`{ ref }`. Another service is another channel on the same socket:
`socket.channel("OtherService", {})`.

`call` answers with one `phx_reply`; `stream` is acknowledged immediately and
pushes `next` events, then `complete` or `error`; `cancel` stops a stream. The
protocol, error codes, authorization hook and limits are documented in
[`docs/phoenix-channels-gateway.md`](../docs/phoenix-channels-gateway.md).

### Composing the two transports

`ice_rpc::gateway_handler` builds both transports as a single trillium handler —
Phoenix Channels on `{path}/websocket`, REST everywhere else — and
`ice_rpc::http::serve_on` serves it on the address `ChannelsGatewayConfig` names:

```rust,ignore
use ice_rpc::http::{HttpGatewayConfig, Unmatched};

let config = ice_rpc::ChannelsGatewayConfig::new();
let gateway = ice_rpc::gateway_handler(
    HttpGatewayConfig::new().with_unmatched(Unmatched::Decline),
    config.clone(),
    factories,
);
ice_rpc::http::serve_on(config.bind_address(), 8080, (my_routes, gateway, not_found)).await;
```

The socket path is routed **before** the REST handler runs, so a WebSocket
handshake on any other path cannot open a Phoenix socket. With
`Unmatched::Decline`, a REST path the gateway does not serve reaches the handlers
mounted after it. `ChannelsGatewayConfig` sets the bind address
(`with_bind_address`), the endpoint path, the handshake origin policy and the
join authorizer.

## Configuration

`ice-rpc` does not own the iceoryx2 configuration and never writes a config
file: the effective configuration is the one iceoryx2 resolves itself. iceoryx2
looks for `./config/iceoryx2.toml` first, then the user config directory, then
the global config directory, and falls back to its compiled-in defaults when none
exists.

**No configuration file is required.** On top of the effective configuration,
`ice-rpc` raises iceoryx2's conservative compiled-in **port counts** to the
capacity its channels need: 16 publishers, 16 subscribers and 32 nodes. The
subscriber buffer and the publisher loan limit keep iceoryx2's defaults: with
safe overflow disabled, a full buffer is backpressure rather than loss, and
raising `max_loaned_samples` is an explicit throughput/memory trade-off. A value
a deployment chose differently is left untouched, so a config file is only needed
to request more capacity or a custom root path.

Two processes communicate only if they agree on the root path (the shared-memory
domain). When the default is not what you want, provide a
`./config/iceoryx2.toml` — or a user/global one; every peer that discovers the
same file shares the domain. A partial file is enough: iceoryx2 merges it over
its defaults.

### Every participant must share the same configuration

The effective service limits combine the iceoryx2 configuration with the floors
above. As iceoryx2 records a service's static configuration when it is created,
**all participants of a channel must resolve the same effective configuration.**
When they do not, `ice-rpc` reports a protocol mismatch that names the two cases
— a divergent configuration, or leftover state from a killed process — each with
its own remedy.

The same **protocol version** is required; the same **build** is not. A consumer
and a provider built from different revisions interoperate as long as they speak
the same protocol version and resolve the same configuration, which is what lets
one side be upgraded before the other.

### Slice length and allocation

The one publisher setting iceoryx2 does not expose in its configuration is the
initial slice length, and its builder default is `1`. `ice-rpc` declares it per
channel with `max_slice_len`; an omitted value falls back to
`DEFAULT_MAX_SLICE_LEN` (256).

What happens when a payload exceeds that size is the channel's **allocation
policy**, also declared per channel:

```rust,ignore
#[service("DatabaseService", group = "db", max_slice_len = 4096, allocation = "fixed")]
```

- `allocation = "grow"` (the default) lets the publisher grow past the initial
  slice: `max_slice_len` is a performance hint that limits reallocations, not a
  cap. A request or response larger than it still travels, without any
  configuration file.
- `allocation = "fixed"` makes `max_slice_len` a hard cap: a larger payload is
  refused with an `RpcError`. Choose it when memory must be deterministic, or
  when an executable cannot afford a dynamic data segment.

Every service of a group must declare the same `max_slice_len` and `allocation`;
the first declaration wins, and a different later one is logged and ignored.

The allocation policy is controlled by the channel, not by
`publisher-allocation-strategy` in an iceoryx2 config file. That setting remains
the fallback for publishers `ice-rpc` does not create.

### Publisher loan limit

`max_loaned_samples` caps how many samples a publisher may loan in parallel. It
defaults to iceoryx2's value, 2. A normal call retries a transient exhaustion
with backoff until its deadline; if the limit stays exhausted, it fails with a
`TransportError` that names it. The retry waits for a slot instead of adding one,
so memory stays bounded. One-way calls report the limit immediately because they
must not block. Raising the limit remains an explicit choice:

```rust,ignore
#[service("BenchService", max_loaned_samples = 64)]
```

A larger value lets more calls be in flight, but multiplies the size of a grown
data segment: `rounded_payload_size x (max_subscribers x (buffer + borrowed) +
max_loaned_samples)`. Size it to the channel's concurrency and message size.

### Per-service tracing

With the `tracing` feature on, every served call opens one `rpc` span carrying
the ids of the call. A service can opt out of that span while the rest of the
process keeps collecting:

```rust,ignore
#[service("AuditLog", group = "db", no_tracing)]
```

The call context is still installed: `CallContext::current()` keeps the service
name, the correlation id and the incoming W3C trace, and a call the service emits
continues that trace. Only the span of the hop disappears — and with it the
adoption signal handed to the collector, since a context no span consumes would
decorate the next one. A provider that delegates in-process to that service, and
the JSON host serving it, follow the same flag.

### Gateway edges

With the same feature on, the HTTP gateway opens one `gateway` span per request
and the Phoenix Channels gateway one per `call` / `stream` push. Each is parented
on the incoming W3C `traceparent` when the client sends one — the HTTP header, or
a `traceparent` field of the push payload — so a browser's trace continues
through the call. A malformed or absent value is ignored. The value is
interpreted by `TraceContext::parse_traceparent` by default; an application whose
edge uses another single-value format installs its own parser with
`ice_rpc::trace::install_parser`.

### Per-service monitoring

With the `monitoring` feature on, every `#[service]` submits a decoder into the
link-time registry an observer reads back, and its channel appears in automatic
discovery. A service can opt out of that **automatic** path while the rest of the
process stays observable:

```rust,ignore
#[service("AuditLog", group = "audit", no_monitoring)]
```

Its decoder is no longer submitted to `DECODERS`, and its channel is submitted to
`HIDDEN_CHANNELS`, which `discover_channels` skips. The decoder itself is still
generated, so a deployment that truly wants the payloads can register it
explicitly (`AuditLogDecoder::register(&mut decoders)` or `Decoders::register`)
and name the channel in the observer configuration.

The opt-out is at **channel** granularity: every service sharing a `group`
shares one transport, so one opted-out service hides the channel for all of them.
Give the services that must stay observable their own group.

### Process allocator

A request that carries a **struct the service takes by value** (`async fn
search(&self, query: WorkloadQuery)`) is deserialized, and rkyv pays **one
allocation per variable field** to do it — the same for a `String` argument, or
for the list a caller builds before the call. On a request with ~130 variable
fields that is 130 `malloc`/`free` pairs per call, and the process allocator
becomes the dominant cost:

| one process, one line changed                     | system allocator | `mimalloc`        |
| ------------------------------------------------- | ---------------- | ----------------- |
| provider serving a struct of ~130 variable fields | 62 481 req/s     | **138 032 req/s** |
| caller building 256 string fields                 | 83 717 req/s     | **141 618 req/s** |

A **response** pays it twice — once by the provider that builds the value, once by
the caller that decodes it — and no signature can avoid that, since a stream hands
out owned values. The same 64-field structure runs at 19 434 req/s as a _return_
value, against 139 854 as a _request_ and 283 668 for a scalar call (40 733 /
211 429 / 341 074 with `mimalloc`). A large structured response is therefore a
**design choice**: splitting it into several small ones costs a fraction of that.

ice-rpc never picks an allocator; the binary does:

```rust,ignore
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

Both demo binaries carry it for that reason, and the three-way measurement
(provider only, caller only, both) is what the two rows above come from: the
allocator is a property each side decides for itself.

The allocations themselves cannot be avoided from the outside: an archive holds the
**archived** form of a value, so the provider rebuilds every owned field, and a
stream hands the caller owned values. What the numbers above price _is_ that, and the
levers left are the allocator (above) and the **shape** of the exchange — a response
split into several small ones, or a request that carries fewer variable fields.

## License

Apache-2.0
