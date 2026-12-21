# ice-rpc

High-performance RPC framework over [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2)
shared memory: **zero-copy header**, **rkyv payload**, **in-place decoding**
when the payload is aligned.

From a single `#[service]`-annotated trait, the procedural macro generates the
entire IPC code: request enum, proxy, dispatcher and lifecycle. Crash recovery
comes from iceoryx2's native node monitoring — the OS releases the node's
monitoring lock when the process dies, and `Node::list` reports it as
`NodeState::Dead`.

> Design details (transport, header layout, payload steps, lifecycle) live in
> [`docs/architecture.md`](../docs/architecture.md). Valid feature combinations
> are listed in [`docs/features.md`](../docs/features.md).

## Installation

```toml
[dependencies]
ice-rpc = "0.5"
```

The framework hides its own dependencies behind its facade:

- `#[ice_rpc::payload]` supplies the `rkyv` derives — and `Debug`, unless the
  item derives it already or is annotated `no_debug` — pointing their expansion
  at the re-exported `rkyv`: no `rkyv` dependency of your own. With the `json`
  block compiled in, it also derives `Serialize` and `Deserialize` (no `serde`
  dependency; `no_serde` opts out); `#[ice_rpc::payload(display)]` generates a
  `Display` delegating to `Debug`;
- `#[ice_rpc::payload(recursive)]` supplies the rkyv bounds for a recursive
  payload, so the contract writes no `omit_bounds` or `*_bounds`;
- `#[ice_rpc::async_trait]` is the re-exported `async-trait` attribute;
- everything `#[service]` generates names `log` and the rest through
  `ice_rpc::codegen`, so no `log` dependency of your own.

**Backward compatible.** A crate that already depends on `rkyv` or `async-trait`
may keep its own derivations and attributes: both spellings produce the same
code.

## Execution modes

The core names **no runtime** outside one facade (`ice_rpc::rt`). Each host
runtime has a **full mode**, plus a fallback (`rt-async`) for a deployment that
has none.

```toml
ice-rpc = { version = "0.5" }                              # rt-async (default)
ice-rpc = { version = "0.5", features = ["tokio"] }        # tokio only
ice-rpc = { version = "0.5", features = ["smol"] }         # smol only
```

| Mode                 | Task spawning, timers, blocking pool                                                                                     |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `rt-async` (default) | an `async-executor` owned by the crate, on `available_parallelism()` OS threads (`ICE_RPC_THREADS` overrides), `futures-timer`, `blocking`. No third-party runtime and no I/O reactor |
| `tokio`              | `tokio::spawn`, `tokio::time::sleep`, tokio's blocking pool                                                               |
| `smol`               | `smol::spawn` on smol's global executor (`SMOL_THREADS` — it runs one thread by default), `smol::Timer`, `smol::unblock`  |
| `rt-none` (`client`) | no executor and no timer; keeps `block_on`, a dedicated-thread `spawn_blocking`, cancellation and the oneshot channel     |

The modes are exclusive (`tokio` + `smol` is a compile error). Cargo features
being additive, enabling one leaves the fallback in the dependency graph; a
build carrying one runtime only uses `--no-default-features`:

```toml
ice-rpc = { version = "0.5", default-features = false, features = ["tokio"] }
```

The two long-lived IPC loops own a `std::thread` and block on an iceoryx2
`WaitSet`: they never go through a runtime. `#[ice_rpc::main]` drives `main`
with `ice_rpc::rt::block_on`, so the body runs on the mode selected above.
`#[ice_rpc::main(tokio)]` builds a multi-thread tokio runtime, and any
`fn(Future) -> T` can be given instead, e.g. `#[ice_rpc::main(pollster::block_on)]`.

- Service methods return `ice_rpc::Observable<T, E>`. Build one with `of`, `from`,
  `throw_error`, `Subject`, `from_future`, or the raw
  `ice_rpc::codegen::channel::<T, E>(capacity)`.
- `ice_rpc::rt` exposes `spawn`, `spawn_blocking`, `blocking_call`, `sleep`,
  `block_on`, `oneshot` and `CancellationToken`. A **response deadline** is the
  `timeout` operator on the returned stream.

## Quick start

A complete, runnable example lives in
[`examples/quickstart.rs`](examples/quickstart.rs): one file holding the service,
its provider and its consumer — the two roles picked by a command-line argument.

### 1. Define the service

```rust,ignore
use ice_rpc::{Observable, service};

/// The business error of the service.
///
/// `#[ice_rpc::payload]` supplies the rkyv derives (and `Debug`), and with
/// `json` on, the `serde` ones the generated converters read.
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
provider side. A service method returns `Observable<T, E>` — never a `Result`:
the error travels inside the flux.

`#[service]` also accepts optional parameters:

- `version` (integer, default `1`) — carried in the RPC header; an incompatible
  peer is rejected with `RpcError::IncompatibleVersion`;
- `group` (string or `&'static str` constant path, default: the service name) —
  the **channel** shared with the other services of the group: one request
  channel, one response channel and one dispatch thread, routed by service id.
  The value is also generated as `<Proxy>::GROUP`;
- `max_slice_len`, `max_loaned_samples`, `allocation`, `blocking`, `no_tracing`
  and `no_monitoring` — see [Configuration](#configuration).

```rust,ignore
#[service("MyService", version = 1, group = "db")]
pub trait MyService {
    async fn hello(&self, name: String) -> Observable<String, GreeterError>;
}
```

A method is keyed by its Rust name. A `#[name("…")]` attribute overrides that
exposed key on the wire and in the JSON and monitoring surfaces, without renaming
the Rust method:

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
        // One value, then completion — no channel, no task.
        ice_rpc::of(format!("Hello {name}!"))
    }
}

/// Hosts the service and blocks until Ctrl+C.
async fn run_provider() {
    ice_rpc::run_provider!(GreeterServiceProxy::provide(Greeter)).await
}
```

#### Fallible handlers: `from_future` and `?`

When the body awaits a fallible call, `from_future` maps the resulting `Result`
onto the stream vocabulary: `Ok(value)` emits the value then completes,
`Err(error)` terminates on the business channel. The service signature keeps
`Observable<T, E>`; only the body changes.

```rust,ignore
// Same service, holding the dependency its handler calls.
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
returned `Observable`. The same constructor lives in `ice_rpc_rx::from_future`.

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

The consumer prints `Hello Alice!`.

## Core concepts

| Concept              | Description                                                                                                                              |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `Observable<T, E>`   | The composable stream, and the return type of service methods (no `Result`).                                                             |
| `Event<T, E>`        | Consumer-facing: `Next(T)` / `Complete` / `Error(ObservableError<E>)` where `ObservableError` is `Business(E)` or `Technical(RpcError)`. |
| `ObservableError<E>` | Terminal error of `first_value()`: `Business(E)` / `Technical(RpcError)` / `Empty`.                                                      |
| `ServiceLocator`     | Global registry, reached through `locator()`: `locator().get::<MyProxy>()`.                                                              |
| `ServiceInit`        | The only trait a developer implements: `dependencies()` + the `on_init` hook.                                                            |
| `Proxy`              | Single entry point with 3 modes (`Provider` / `Consumer` / `ProviderJson`).                                                              |

Internal items (`NodeId`, `WireEvent`, the transport entry points) are exposed
through the doc-hidden `ice_rpc::codegen` module. The transport itself is one
publish/subscribe pair of channels per group of services, correlated by an
8-byte id: see [`docs/architecture.md`](../docs/architecture.md#1-transport).

## Consumption

Terminals and operators are inherent methods on `ice_rpc::Observable` (nothing
to import). A call never fails at the call site — a transport failure becomes an
in-stream technical error:

```rust,ignore
let value = proxy.hello("Alice".into()).await.first_value().await?;
let all   = proxy.list().await.collect().await?; // Vec<T>
```

- `first_value() -> Result<T, ObservableError<E>>` (`Empty` when the stream
  completes without a value);
- `collect() -> Result<Vec<T>, ObservableError<E>>`;
- `last_value() -> Result<T, ObservableError<E>>` (same `Empty` shape, one slot
  held instead of the whole sequence);
- the operators documented on `Observable` are all inherent methods:
  transforming (`map`, `map_err`, `scan`, `switch_map`), filtering (`filter`,
  `take`, `distinct_until_changed`, `skip`, `first`, `first_with`), combining
  (`merge`, `start_with`), conditional (`take_until`, `take_until_token`),
  error handling (`catch_error`, `retry_with`) and utility (`tap`, `finalize`,
  `delay`, `timeout`);
- `switch_map`'s projection, the right operand of `merge` and the `notifier` of
  `take_until` accept an `Observable` or a `Future` producing one
  (`ObservableInput`), so an `async fn` call composes directly:
  `.switch_map(move |x| async move { proxy.get_other(x).await })`;
- the full operator table is in [`ice-rpc-rx/Readme.md`](../ice-rpc-rx/Readme.md#operators).

Dropping a response stream whose call is still in flight **cancels the call on
the provider**: the consumer publishes an `EventKind::Cancel` carrying the
correlation id on the request channel, and the provider drops the handler's
future. A call whose terminal event was read is released silently. The
implementation honours the signal by reading `CallContext::cancellation()`:

```rust,ignore
async fn generate_report(&self, id: String) -> Observable<Report, DbError> {
    let cancel = CallContext::cancellation().expect("a served call always has one");
    self.build_report(id).take_until(&cancel)
}
```

Cancellation is **cooperative** (it takes effect at an `await` point). A handler
that never yields — and a Node.js handler, synchronous by construction — is not
interrupted mid-poll, and a blocking library called through `spawn_blocking`
only stops if it watches the token. On the provider side the transport drops the
handler's future, so a producer task the handler offloaded its work to has to
watch the token itself.

[`examples/remote_cancel.rs`](examples/remote_cancel.rs) runs both halves:

```bash
cargo run -p ice-rpc --example remote_cancel --features tokio
cargo run -p ice-rpc --example remote_cancel --features tokio -- provider
cargo run -p ice-rpc --example remote_cancel --features tokio -- consumer
```

### Blocking consumer (no runtime)

A consumer that only issues calls needs neither an executor nor an async `main`:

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

- `#[ice_rpc::main(rt-none)]` wraps a synchronous `fn main`: `init()` before the
  body, `shutdown_blocking()` after;
- `ServiceLocator::get_blocking` and
  `Observable::{recv,next,first_value,last_value,collect}_blocking` are the
  synchronous twins;
- `#[service(..., blocking)]` generates a `{method}_blocking` twin on the proxy;
- `ShutdownGuard::shutdown_blocking()` is the synchronous twin of `shutdown()`;
- the only auxiliary thread is the transport's own response dispatcher;
- a full program lives in
  [`examples/blocking-consumer-app.rs`](examples/blocking-consumer-app.rs).

## Error semantics

Errors travel **inside** the flux. `Event::Error(ObservableError<E>)` carries
either a business error (`Business(E)`) or a technical one (`Technical(RpcError)`).
`RpcError::is_retryable()` classifies the technical failures so callers can pick
a policy (`retry` / `fallback` / `log` / `fatal`).

| Variant               | Meaning                                                                                                                                          | Retryable |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ | --------- |
| `SerializationError`  | rkyv serialization/deserialization failure                                                                                                       | no        |
| `TransportError`      | iceoryx2 I/O failure (loan, send, receive, port creation), including publisher loan-limit saturation                                             | yes       |
| `Timeout`             | deadline exceeded                                                                                                                                | yes       |
| `Cancelled`           | global shutdown, a `take_until` token or a `timeout`                                                                                             | no        |
| `Internal`            | unexpected internal error / invariant violation                                                                                                  | no        |
| `ProtocolMismatch`    | the service on the bus was recorded with a different configuration, or its state was left by a killed process — see [`wire-compat.md`](../docs/wire-compat.md) | no        |
| `UnknownMethod`       | the provider has no method of that name; answered at once                                                                                        | no        |
| `UnknownService`      | no service is registered under that id on the channel; answered at once, naming the id in hexadecimal                                            | no        |
| `IncompatibleVersion` | the provider was built with another `#[service(version = N)]`; emitted before the payload is decoded                                             | no        |
| `Unauthorized`        | rejected by an interceptor's `before` hook                                                                                                       | no        |

There is no `ProviderUnavailable` or `ServiceNotFound` variant: addressing is
static, a stopped provider surfaces as a `TransportError` reading
`no subscriber connected` once the provider wait (`ICE_RPC_PROVIDER_WAIT_MS`,
30 s) elapses, and an oversized payload as an iceoryx2 failure. To know _before_
a call, without waiting, use `{Service}Proxy::is_provider_connected()`.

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
in the **same** process. A dependency provided by **another process** is
external: it is ignored by the sort, with no discovery, no connection and no
wait. There is **no iceoryx2 discovery check** at initialization, so a provider
reports itself ready even when a declared external dependency is not running.
The coupling is resolved lazily at call time: the first RPC opens the channel
and waits a bounded provider wait (30 s, `ICE_RPC_PROVIDER_WAIT_MS` overrides)
for a subscriber, then fails with `TransportError` (`no subscriber connected`).
To require an external dependency at startup, run the check yourself in
`on_init()` and return `false` when it is unreachable.

For services that consume other services, register with `provide_with_init`:

```rust,ignore
ice_rpc::run_provider!(
    MyServiceProxy::provide_with_init(MyServiceImpl),
).await
```

### Provider and consumer in the same process

`run_provider!` **never returns before shutdown**: it awaits
`wait_for_shutdown()`. To serve a provider and drive a consumer in the same
`main`, **spawn** the provider:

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

    let print = ice_rpc::locator().get::<PrintServiceProxy>().await.unwrap();
    print.print().await.first_value().await?;
    Ok(())
}
```

A `rt::block_on(run_provider!(..))` does **not** start the provider in the
background: `block_on` runs the future to completion on the calling thread, and
this future completes only on shutdown.

## Provider liveness

Every generated proxy exposes `{Service}Proxy::is_provider_connected()`, and the
same probe is reachable as `ice_rpc::is_provider_connected(channel)`:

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
attached.

- an unknown channel answers `Ok(false)`, like a channel whose provider stopped;
- a consumer cannot make it `true`;
- a channel that exists but cannot be opened (configuration mismatch, leftover
  state) is reported as an error rather than folded into `false`.

The answer is per **channel** (the `group`), so `true` is a lower bound: _some_
provider serves the channel, not necessarily the exact service asked about. It is
meant for a readiness probe, not as a hot-path check. Cost: **40 ns** once the
channel's ports are cached, **~131 µs** (release) on the first probe of a channel
it never consumed — make one call first and the cheap path takes over.

## Readiness

The provider creates the response service `{group}_resp` once all its services
passed `init()`, and writes the actual service list (`name:version`) into the
iceoryx2 **service attributes** (`_services`). A consumer never creates a channel
service: it waits for `{group}_resp`, reads the manifest, and gets a verdict per
service and per version. A response service without a valid manifest is refused
with `ProtocolMismatch`; one group is owned by one provider process.

`ServiceState` and the `ServiceReadiness` probe generated on every proxy give a
typed answer without waiting:

| State | Meaning |
|---|---|
| `Unregistered` | no provider channel yet, or the service is absent from the manifest |
| `Registered` | known locally but not serving yet, or the manifest exists with no publisher yet |
| `Ready` | initialized and served: the manifest lists this service and version, with a publisher |
| `Failed` | `init()` returned `false` |

- `{Proxy}::readiness().await` is the instantaneous probe;
- `locator().state_of("Name").await` returns what the locator recorded
  (`Registered`, `Ready` or `Failed`);
- `locator().wait_until_ready::<ConfigServiceProxy>(Duration::from_secs(5)).await`
  is an opt-in bounded wait for a dependency served by another process (or the
  `wait_until_ready_blocking` twin for a synchronous entry point). It fails fast
  when the local `init()` failed or when the response service has no valid
  manifest.

`initialize_all` keeps its semantics: no implicit wait, deterministic failure,
topological order for local dependencies.

## One-way methods

A method declared **without a return type** is a notification: one sample
published, nothing answered, no terminal event. The signature _is_ the marker:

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

The generated caller is **synchronous** and returns what only the emitter can
know:

```rust,ignore
let sink = ice_rpc::locator().get_blocking::<LogSinkProxy>()?;
match sink.push(batch) {
    Ok(true) => {}            // at least one subscriber took the sample
    Ok(false) => drops += 1,  // nobody subscribed, or the buffer was full
    Err(e) => errors += 1,    // the emission itself failed
}
```

- `Ok(false)` is an ordinary **best-effort** outcome, not an error.
- Cost in release with a 64-byte message: **115 ns** per call when nobody is
  subscribed, **609 ns** when a provider is.
- The provider handler still receives its `CallContext`, so it inherits the
  caller's trace, but the call is not in flight and cannot be cancelled.
- The wire is unchanged: a one-way call is a `Request` sample whose handler emits
  nothing.
- An explicit `-> ()` is refused with both alternatives named. `blocking` adds no
  `{method}_blocking` twin: a one-way method is already synchronous.
- Over the JSON transports the method answers **`202 Accepted`** with
  `{"status":"accepted","delivered":…}`; over the Node.js bridge a call asking
  for a result fails with `E_ONE_WAY`.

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

- **One trait, two default no-op methods.** Installed once per process for the
  **server** (`set_server_interceptor`) and for the **client**
  (`set_client_interceptor`).
- **`before` runs before the payload is decoded** (server) or published
  (client). An `Err` rejects the call at once with that `RpcError`.
- **`after` runs exactly once per call**, with `outcome.ok == true` for a
  successful completion and `false` for an error or an abandoned call.
- **What the hook sees** — `CallInfo`: `side`, `service`/`method` names (always
  on the server, empty on the low-level client entry point), `service_id`,
  `method_id`, `correlation_id` and the request emission timestamp.
- **What it cannot do.** The zero-copy header has no free-form metadata, so the
  hook sees **no user tokens**. Cross-process identity belongs at the network
  boundary (the Node.js / HTTP gateway).
- **Threading.** Server hooks run on the channel's dispatch thread and must be
  **cheap and non-blocking**: a blocking authentication would serialize the whole
  channel.
- **Direct (in-process) calls are not intercepted.**
- **Cost when unused.** A single `OnceLock` load and a predictable branch per
  call; with an interceptor, one virtual call in `before` and one in `after`.

The refusal travels as `ObservableError::Technical(RpcError::Unauthorized(reason))`.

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
tests), the lifecycle lives in `ice_rpc::codegen`:
`let guard = ice_rpc::codegen::init();` … `guard.shutdown().await;`.

## HTTP gateway (optional)

Enable a gateway feature and its adapter — there is no standalone `http`
feature, because a gateway without an adapter cannot compile:

```toml
ice-rpc = { version = "0.5", features = ["tokio", "http-tokio"] }
ice-rpc = { version = "0.5", features = ["smol", "http-smol"] }
ice-rpc = { version = "0.5", features = ["http-threads"] }   # the default mode
```

```rust,ignore
#[ice_rpc::main(tokio)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ice_rpc::start_http_gateway!(8080, MyServiceProxy).await;
    Ok(())
}
```

Services are then reachable through `/{service}/{method}`:

| HTTP method | URL                                       | Parameters                                   |
| ----------- | ----------------------------------------- | -------------------------------------------- |
| `GET`       | `/{service}/{method}?arg1=val1&arg2=val2` | Query string                                 |
| `POST`      | `/{service}/{method}`                     | JSON body (`Content-Type: application/json`) |

Query values are typed by inference: `"true"`/`"false"` → boolean,
`"null"`/`"none"` → null, `"42"` → integer, `"3.14"` → float, otherwise a
string. A single parameter is passed directly; several are grouped into an
object.

Responses use `{"status":"ok","data":…}` on success and
`{"status":"error","code":"E_…","error":"…"}` on failure, with stable codes
(`E_BUSINESS`, `E_INVALID_JSON`, `E_UNKNOWN_SERVICE`, `E_UNKNOWN_METHOD`, …).
A transport failure answers `502 E_TRANSPORT` with a generic message; the
underlying detail is logged, not returned. `E_INVALID_ARGS` and `E_BUSINESS`
messages come from the service and pass through.

The handler checks the `Origin` header: absent → the request passes (non-browser
clients); present → it must match `*.{domain}` or `{domain}`; otherwise `403`.
The domain comes from `ICE_HTTP_ALLOWED_ORIGIN` (default `my-domain.com`) or
`HttpGatewayConfig::with_origin_policy`. The gateway also answers the browser
preflight (`OPTIONS`) and echoes the accepted origin.

A `POST` must carry `Content-Type: application/json` (a `; charset=…` parameter
is accepted); any other media type — or a missing header — is refused with
`415 E_UNSUPPORTED_MEDIA_TYPE` before the body is read. Requiring the JSON media
type forces a browser CORS preflight, so a foreign page cannot reach a served
route with a "simple request" (`text/plain`, form encoding) even when the origin
policy is widened (`AllowAny`) or disabled (`Disabled`). Widening the origin
policy is not authentication: keep an authenticating handler or reverse proxy in
front of a gateway that exposes mutating methods.

The body is read up to `max_body_bytes` (10 MiB by default,
`HttpGatewayConfig::with_max_body_bytes`): a larger body gets
`413 E_PAYLOAD_TOO_LARGE`, and a body that cannot be read gets
`400 E_INVALID_BODY` — neither is silently treated as an empty body.

`GET` carries its arguments in the URL, and a cross-origin navigation does not
always send an `Origin` header: expose read-only methods through it and use
`POST` for the others.

`GET /_rpc/services` and `GET /_rpc/schema` describe the exposed surface
(service names, methods, arguments, types, one-way and streaming flags) without
calling a service; both accept `service` and `method` filters. The metadata is
generated by `#[service]` from the trait declaration. A client example lives in
[`examples/consumer-http-app.rs`](examples/consumer-http-app.rs).

### Custom routes and configuration

The gateway is a trillium handler, so an application can mount its own routes on
the same listener. `ice_rpc::http` exposes the handler (`handler`,
`handler_with_config`), the server (`serve`, `serve_with_config`), the
configuration (`HttpGatewayConfig`) and a re-export of `trillium`.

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
rate limiting). One placed **after** it only runs for a path the gateway declined
(`Unmatched::Decline`); a declined path bypasses the gateway's origin policy.

| Setting            | Default                                                                     | Builder                                                       |
| ------------------ | --------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Bind address       | `127.0.0.1`                                                                 | `with_bind_address`                                           |
| CORS policy        | the `ICE_HTTP_ALLOWED_ORIGIN` domain allowlist (`my-domain.com` when unset) | `with_origin_policy` (`AllowDomains`, `AllowAny`, `Disabled`) |
| `/_rpc/...` routes | enabled                                                                     | `with_introspection`                                          |
| Unmatched request  | JSON `404` (`E_UNKNOWN_ROUTE`)                                              | `with_unmatched` (`NotFound`, `Decline`)                      |
| `POST` body limit  | 10 MiB                                                                      | `with_max_body_bytes`                                         |

## Phoenix Channels gateway (optional)

The `channels-*` features mount a Phoenix Channels handler on the same trillium
server as REST. Each name implies the matching `http-*` feature.

```toml
ice-rpc = { version = "0.5", features = ["channels-tokio"] }
ice-rpc = { version = "0.5", features = ["channels-smol"] }
ice-rpc = { version = "0.5", features = ["channels-threads"] }
```

```rust,ignore
#[ice_rpc::main(tokio)]
async fn main() {
    ice_rpc::start_channels_gateway!(8080, MyServiceProxy).await;
}
```

The browser uses the standard `phoenix` package, with its WebSocket transport
forced (the long-poll fallback is not implemented). Each service is its own
topic: the client joins the service name.

```js
import { Socket } from "phoenix";

const socket = new Socket("/socket", { transport: WebSocket });
const channel = socket.channel("MyService", {});
channel.join();

channel
  .push("call", { method: "hello", args: "Alice" })
  .receive("ok", (reply) => console.log(reply));

channel.on("next", (event) => console.log(event.ref, event.data));
channel
  .push("stream", { method: "tail" })
  .receive("ok", (reply) => console.log("started", reply.ref));
```

The Phoenix push `ref` is the correlation id. `call` answers with one
`phx_reply`; `stream` is acknowledged immediately and pushes `next` events, then
`complete` or `error`; `cancel` takes `{ ref }`. The protocol, error codes,
authorization hook and limits are documented in
[`docs/phoenix-channels-gateway.md`](../docs/phoenix-channels-gateway.md).

### Composing the two transports

`ice_rpc::gateway_handler` builds both transports as a single trillium handler —
Phoenix Channels on `{path}/websocket`, REST everywhere else:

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
handshake on any other path cannot open a Phoenix socket.
`ChannelsGatewayConfig` sets the bind address (`with_bind_address`), the endpoint
path, the handshake origin policy and the join authorizer.

## Configuration

`ice-rpc` does not own the iceoryx2 configuration and never writes a config
file: the effective configuration is the one iceoryx2 resolves itself
(`./config/iceoryx2.toml` first, then the user config directory, then the global
one, then the compiled-in defaults).

**No configuration file is required.** On top of the effective configuration,
`ice-rpc` raises iceoryx2's conservative compiled-in **port counts** to the
capacity its channels need: 16 publishers, 16 subscribers and 32 nodes. The
subscriber buffer and the publisher loan limit keep iceoryx2's defaults: with
safe overflow disabled, a full buffer is backpressure rather than loss. A value
a deployment chose differently is left untouched.

Two processes communicate only if they agree on the root path (the shared-memory
domain). A partial file is enough: iceoryx2 merges it over its defaults.

### Every participant must share the same configuration

As iceoryx2 records a service's static configuration when it is created,
**all participants of a channel must resolve the same effective configuration.**
When they do not, `ice-rpc` reports a protocol mismatch that names the two cases
— a divergent configuration, or leftover state from a killed process — each with
its own remedy.

The same **protocol version** is required; the same **build** is not. A consumer
and a provider built from different revisions interoperate as long as they speak
the same protocol version and resolve the same configuration.

### Slice length and allocation

The one publisher setting iceoryx2 does not expose in its configuration is the
initial slice length. `ice-rpc` declares it per channel with `max_slice_len`; an
omitted value falls back to `DEFAULT_MAX_SLICE_LEN` (256).

```rust,ignore
#[service("DatabaseService", group = "db", max_slice_len = 4096, allocation = "fixed")]
```

- `allocation = "grow"` (the default) lets the publisher grow past the initial
  slice: `max_slice_len` is a performance hint, not a cap.
- `allocation = "fixed"` makes `max_slice_len` a hard cap: a larger payload is
  refused with an `RpcError`.

Every service of a group must declare the same `max_slice_len` and `allocation`;
the first declaration wins, and a different later one is logged and ignored.

### Publisher loan limit

`max_loaned_samples` caps how many samples a publisher may loan in parallel. It
defaults to iceoryx2's value, 2. A normal call retries a transient exhaustion
with backoff until its deadline, then fails with a `TransportError` that names
it. A one-way call reports the limit immediately because it must not block.

```rust,ignore
#[service("BenchService", max_loaned_samples = 64)]
```

A larger value lets more calls be in flight, but multiplies the size of a grown
data segment:
`rounded_payload_size × (max_subscribers × (buffer + borrowed) + max_loaned_samples)`.

### Per-service tracing

With the `tracing` feature on, every served call opens one `rpc` span carrying
the ids of the call. A service can opt out while the rest of the process keeps
collecting:

```rust,ignore
#[service("AuditLog", group = "db", no_tracing)]
```

The call context is still installed (`CallContext::current()` keeps the service
name, the correlation id and the incoming W3C trace), only the span of the hop
disappears.

### Gateway edges

With the same feature on, the HTTP gateway opens one `gateway` span per request
and the Phoenix Channels gateway one per `call` / `stream` push. Each is
parented on the incoming W3C `traceparent` (the HTTP header, or a `traceparent`
field of the push payload), so a browser's trace continues through the call. A
malformed or absent value is ignored. An application whose edge uses another
single-value format installs its own parser with
`ice_rpc::trace::install_parser`.

### Per-service monitoring

With the `monitoring` feature on, every `#[service]` submits a decoder into the
link-time registry an observer reads back, and its channel appears in automatic
discovery. A service can opt out of that **automatic** path:

```rust,ignore
#[service("AuditLog", group = "audit", no_monitoring)]
```

Its decoder is not submitted to `DECODERS`, and its channel goes to
`HIDDEN_CHANNELS`, which `discover_channels` skips. The decoder itself is still
generated, so a deployment that wants the payloads can register it explicitly
(`AuditLogDecoder::register(&mut decoders)`) and name the channel in the observer
configuration. The opt-out is at **channel** granularity: every service sharing
a `group` shares one transport, so one opted-out service hides the channel for
all of them.

### Process allocator

A request carrying a struct the service takes by value is deserialized, and rkyv
pays **one allocation per variable field** to do it — on a request with ~130
variable fields that is 130 `malloc`/`free` pairs per call:

| one process, one line changed                     | system allocator | `mimalloc`        |
| ------------------------------------------------- | ---------------- | ----------------- |
| provider serving a struct of ~130 variable fields | 62 481 req/s     | **138 032 req/s** |
| caller building 256 string fields                 | 83 717 req/s     | **141 618 req/s** |

A **response** pays it twice — once by the provider that builds the value, once
by the caller that decodes it. A large structured response is therefore a
**design choice**: splitting it into several small ones costs a fraction of that.

ice-rpc never picks an allocator; the binary does:

```rust,ignore
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

## License

Apache-2.0
