# ice-rpc — Inter-Process Communication via iceoryx2

[![CI](https://github.com/max3163/ice-rpc/actions/workflows/ci.yml/badge.svg)](https://github.com/max3163/ice-rpc/actions/workflows/ci.yml)
[![Security](https://github.com/max3163/ice-rpc/actions/workflows/security.yml/badge.svg)](https://github.com/max3163/ice-rpc/actions/workflows/security.yml)
[![codecov](https://codecov.io/gh/max3163/ice-rpc/branch/main/graph/badge.svg)](https://codecov.io/gh/max3163/ice-rpc)
[![REUSE](https://api.reuse.software/badge/github.com/max3163/ice-rpc)](https://api.reuse.software/info/github.com/max3163/ice-rpc)
[![crates.io](https://img.shields.io/crates/v/ice-rpc.svg)](https://crates.io/crates/ice-rpc)
[![docs.rs](https://docs.rs/ice-rpc/badge.svg)](https://docs.rs/ice-rpc)

`ice-rpc` is a Rust RPC (Remote Procedure Call) library built on [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2) for inter-process communication (IPC) through shared memory.

The **header is zero-copy** — written and read in place — while the **payload is rkyv-serialized**, copied once into the shared-memory sample, and read in place on the receiving side. [§5](#5-payload-encoding) gives the per-step detail.

From a simple Rust trait annotated with `#[service]`, the procedural macro automatically generates the entire IPC code: client, server, proxy and lifecycle. The transport is iceoryx2's **publish/subscribe**: one request channel and one response channel per group of services (the `group` of `#[service]`, defaulting to the service name), correlated by an 8-byte request id (`u32` process id ++ `u32` counter), which keeps the throughput close to the raw bus (see [§4](#4-transport--publishsubscribe-with-correlation-ids)).

**Requirements.** Rust **1.98** or newer — declared as `rust-version` in the workspace manifest. The floor is imposed by `trillium-http` 1.8.x, reached only through the optional `http` feature family: it calls `Option::map_or_default`, stable since 1.98, and declares **no** `rust-version`, so cargo's MSRV-aware resolution cannot see it — only a build run on the floor can. The other candidates sit below it: the optional `process-metrics` feature of `ice-rpc-monitor` (`sysinfo` 0.39) needs **1.95**, `iceoryx2` 0.10 needs **1.89**, and the N-API bindings **1.88**. The declared value is not a claim: a dedicated CI job reads it from this manifest, installs exactly that toolchain and compiles the workspace _and_ every optional feature with it, since an optional feature no job builds is where the floor silently drifts — and it did, twice. The workspace also enforces a shared lint baseline, adopted by every member through `[workspace.lints]`: `unsafe_op_in_unsafe_fn`, `missing_docs`, `undocumented_unsafe_blocks` (every `unsafe` block carries a `// SAFETY:` justification) and `unwrap_used` (`unwrap` is banned in library code, since it would turn a recoverable error into a process abort under the release profile's `panic = "abort"`). Test, example and benchmark targets opt out of `unwrap_used` explicitly, at the top of the file.

---

## Sequence diagrams

### RPC call Consumer → Provider

```mermaid
sequenceDiagram
    actor App as Application
    participant Proxy as DatabaseServiceProxy
    participant SHM as iceoryx2 shared memory
    participant Dispatcher as native dispatcher
    participant Impl as DatabaseServiceImpl

    App->>Proxy: get_user_age("Alice")
    Proxy->>Proxy: Consumer mode → rkyv(req) → cid ++ [service][method][payload]
    Proxy->>SHM: serialize_and_call() publishes on "DatabaseService_req"
    Proxy->>SHM: notify("DatabaseService_req_notify")
    SHM-->>Dispatcher: WaitSet woken up
    Dispatcher->>Dispatcher: decode cid, method, payload
    Dispatcher->>Impl: get_user_age("Alice")
    Impl-->>Dispatcher: Observable { Next(30), Complete }
    Dispatcher->>SHM: publish on "DatabaseService_resp" (cid ++ rkyv(WireEvent))
    Dispatcher->>SHM: notify("DatabaseService_resp_notify")
    SHM-->>Proxy: WaitSet woken up, route by cid
    Proxy-->>App: Ok(30)
```

### Crash detection and restart

There is no in-process crash poller. Liveness is a **pull**: iceoryx2's native
node monitoring exposes each node as `Alive`/`Dead`, and a peer (the
`ice-rpc-monitor` health view, a diagnostic probe, or any caller of
`is_pid_alive`) asks `Node::list` when it wants to know. Recovery never depends
on it — a call re-opens its service by name.

```mermaid
sequenceDiagram
    participant P as Provider (PID=2000)
    participant Kernel as OS Kernel
    participant Obs as Observer (Node::list / is_pid_alive)

    P->>Kernel: Node creation → monitoring lock held
    Note over P: Hard crash (SIGKILL)
    Kernel->>Kernel: automatic release of the monitoring lock
    Obs->>Kernel: Node::list → the pid is no longer listed
    Note over Obs: no shared poller is started by the library
    Note over P: the next call re-opens the service, so calls resume as soon
    Note over P: as the provider restarts — there is no cache to invalidate
```

---

## 1. Overview of the communication workflow

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                           ICE-RPC GLOBAL WORKFLOW                             │
│                                                                              │
│  ┌──────────────┐                                    ┌──────────────┐        │
│  │  PROCESS 1   │                                    │  PROCESS 2   │        │
│  │  (Consumer)  │                                    │  (Provider)  │        │
│  │              │                                    │              │        │
│  │  App         │                                    │  App         │        │
│  │   │          │                                    │   │          │        │
│  │   ▼          │                                    │   ▼          │        │
│  │  Proxy       │                                    │  Proxy       │        │
│  │  (Consumer)  │                                    │  (Provider)  │        │
│  │   │          │                                    │   │          │        │
│  │   ▼          │   {channel}_req   (pub/sub)        │   ▼          │        │
│  │  Transport   │────────────────────────────────►   │  Transport   │        │
│  │  publisher   │   {channel}_resp  (pub/sub)        │  subscriber  │        │
│  │  + responder │◄────────────────────────────────   │  + dispatcher│        │
│  │              │                                    │              │        │
│  │  one thread  │   {channel}_{req,resp}_notify      │  one thread  │        │
│  │  per channel │◄─────────────(event)─────────────► │  per channel │        │
│  └──────────────┘                                    └──────────────┘        │
│                                                                              │
│   iceoryx2 services per channel (a group of services):                       │
│     • {channel}_req         consumer → provider requests                     │
│     • {channel}_resp        provider → consumer responses                    │
│     • {channel}_req_notify  wake-up signal for the provider                  │
│     • {channel}_resp_notify wake-up signal for the consumer                  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Code architecture

```
ice-rpc-rx/                     ← Reactive layer (foundation crate, no iceoryx2)
├── src/
│   ├── lib.rs                  ← Public exports, crate-level vocabulary
│   ├── event.rs                ← Event, ObservableError, Sender / Subscriber
│   ├── stream.rs               ← Observable (recv/next/collect), channel()
│   ├── error.rs                ← RpcError (technical error of the stack)
│   ├── creation.rs             ← from(), of(), throw_error(), defer(), from_future()
│   ├── subject.rs              ← Subject (multicast, with replay)
│   ├── subscribe.rs            ← Subscription, push-based consumption
│   ├── transform/              ← Operators: map, filter, scan, delay, timeout, …
│   ├── rt/                     ← Execution facade (spawn/sleep/block_on) + CancellationToken
│   └── tests.rs                ← Tests of the stream vocabulary and the terminals
│
ice-rpc/                        ← Main crate (library + runtime)
├── src/
│   ├── lib.rs                  ← Public exports, cancellation tokens, shutdown()
│   ├── transport/              ← Publish/subscribe transport: one request and one
│   │   │                          response channel per channel (group of services),
│   │   │                          correlated by the 8-byte id of the zero-copy header
│   │   ├── mod.rs              ← aliases, shared node, rkyv decode, orphan sweep
│   │   ├── tuning.rs           ← protocol invariants + runtime tuning constants
│   │   ├── open.rs             ← service opening + mismatch / stale-state diagnosis
│   │   ├── notify.rs           ← coalesced wake-up notifications
│   │   ├── waitset.rs          ← blocking wait (Notifier / Listener / WaitSet)
│   │   ├── pump.rs             ← receive loop shared by both dispatch threads
│   │   ├── publish.rs          ← retrying publication (publish_until_delivered)
│   │   ├── bridge.rs           ← Observable → wire samples, ServiceDispatcher
│   │   ├── native_host.rs      ← the native handler shared by every service
│   │   ├── json_host.rs        ← the JSON host handler shared by every service
│   │   ├── monitor.rs          ← read-only observation surface (Emitter, monitor ports)
│   │   ├── client/             ← consumer side: request publication + response routing
│   │   │   ├── call.rs         ← blocking / async / one-way call entry points
│   │   │   ├── ports.rs        ← per-channel ports and their process-wide cache
│   │   │   └── dispatch.rs     ← response routing + remote Cancel of abandoned calls
│   │   └── server/             ← provider side: channel creation and dispatch
│   │       ├── dispatch.rs     ← routes one request to its service dispatcher
│   │       ├── response.rs     ← response publication + in-flight calls a Cancel fires
│   │       └── registry.rs     ← deferred channel start during service initialization
│   ├── types/                  ← Protocol types + the stream vocabulary re-exported
│   │   │                          from ice-rpc-rx (Event, Observable, Sender, …):
│   │   ├── mod.rs              ← sub-module facade + the ice-rpc-rx re-exports
│   │   ├── node.rs             ← NodeId (PID) + raw_pid_to_u32
│   │   ├── wire.rs             ← WireEvent (serializable event), normalize_wire_event
│   │   ├── header.rs           ← RpcHeader (zero-copy) + EventKind
│   │   ├── context.rs          ← CallContext (the call being served, read-only)
│   │   └── consts.rs           ← name-length limits shared with the macros
│   ├── monitor.rs              ← Read-only observation surface for ice-rpc-monitor
│   │   │                          (ServiceDecoder, Decoders::linked)
│   │   ├── decode.rs           ← payload rendering + the link-time decoder registry
│   │   └── inventory.rs        ← nodes / services / file-layout inventory
│   ├── http_gateway.rs         ← HTTP REST gateway (trillium) : exposes the services
│   │                              via GET/POST on /{service}/{method}
│   ├── http.rs                 ← public composition surface of the gateway: its
│   │                              handler, its configuration, the trillium re-export
│   ├── channels_gateway/       ← Phoenix Channels gateway (trillium-channels):
│   │   │                          call/stream/cancel over one WebSocket
│   │   ├── mod.rs              ← ChannelHandler + ChannelsGatewayConfig
│   │   ├── handler.rs          ← routing of one joined service topic
│   │   ├── protocol.rs         ← wire vocabulary and the stable E_* codes
│   │   └── state.rs            ← per-connection topics and in-flight calls
│   ├── gateway_registry.rs     ← lazy name → JSON view, shared by both gateways
│   ├── locator.rs              ← ServiceLocator (register/get + Kahn topological
│   │                              initialization order)
│   ├── service_traits.rs       ← ServiceLifecycle / ServiceConsumer / ServiceNamed /
│   │                              ServiceInit
│   ├── global.rs               ← Process-wide state: one declaration + locking policy
│   ├── hash.rs                 ← fast deterministic hashers for the hot-path maps
│   ├── labels.rs               ← stable labels of the enums crossing a process bound
│   ├── shutdown.rs             ← Registry of the blocking IPC threads (clean stop)
│   ├── sync.rs                 ← Poisoning-tolerant lock helper
│   ├── config.rs               ← iceoryx2 effective configuration (inherits the
│   │                              global one resolved by iceoryx2)
│   ├── interceptor.rs          ← optional before/after call hook (server + client)
│   ├── trace.rs                ← propagation seam between a collector and the wire
│   ├── codegen.rs              ← Internal facade for the generated code (doc-hidden)
│   └── json.rs                 ← the JSON contract: caller side + host side
│
ice-rpc-macros/                 ← Procedural macros crate
├── src/
│   ├── lib.rs                  ← Entry point : the #[service], #[ice_rpc::main] and
│   │                              #[ice_rpc::payload] attribute macros
│   ├── entry.rs                ← Expansion of the #[ice_rpc::main] attribute
│   ├── features.rs             ← Features::from_cfg : which optional blocks to emit
│   ├── model.rs                ← The single reading of a #[service] trait
│   ├── hash.rs                 ← FNV-1a method ids, kept in sync with ice-rpc
│   ├── golden_tests.rs         ← Golden comparison of the whole expansion
│   └── codegen/
│       ├── mod.rs              ← sub-modules specialized by role
│       ├── helpers.rs          ← g_variant_name(), extract_rpc_result_types()
│       ├── server.rs           ← native_dispatcher : per-method registration
│       ├── proxy.rs            ← {Trait}Proxy : Provider/Consumer/ProviderJson modes
│       ├── lifecycle.rs        ← ServiceLifecycle/ServiceInit/ServiceNamed
│       │                          (+ spawn_native_service for the provider)
│       ├── decoder.rs          ← monitoring: Display for the request + {Trait}Decoder
│       └── json.rs             ← The JSON view: rkyv↔Value converters and JsonInvoker
│
ice-rpc-monitor/                ← Out-of-band observer (library + CLI), read-only on the bus
├── src/
│   ├── lib.rs                  ← Monitor, module list, re-exported decoders
│   ├── main.rs                 ← Command-line entry point
│   ├── config.rs               ← command-line configuration
│   ├── collector.rs            ← channel discovery, read-only draining, aggregation
│   ├── correlate.rs            ← request/response correlation by correlation_id
│   ├── liveness.rs             ← node liveness through native node monitoring
│   ├── loss.rs                 ← sample-loss detection from the header sequence
│   ├── health.rs               ← nodes / services / channels / resources inventory
│   ├── traces.rs               ← NDJSON trace stream
│   ├── metrics.rs              ← metrics registry (console + Prometheus renderings)
│   ├── metrics/                ← console.rs, prometheus.rs and their shared render.rs
│   ├── console.rs              ← `top`-like live rendering on a terminal
│   ├── prometheus.rs           ← minimal /metrics HTTP endpoint
│   ├── cleanup.rs              ← opt-in reaping of dead-node and orphan state
│   └── shutdown.rs             ← one termination flag set by the signal callback
│
examples/common/                ← Example service definitions (not shipped)
│   └── src/
│       ├── mod.rs              ← pub mod config/context/database/http/notification/workload
│       ├── config.rs           ← ConfigService
│       ├── context.rs          ← ContextService
│       ├── database.rs         ← DatabaseService
│       ├── http.rs             ← HttpService
│       ├── notification.rs     ← NotificationService (push/stream demo)
│       └── workload.rs         ← WorkloadService (benchmark payload shapes)

ice-rpc-nodejs/                 ← Reusable Node.js engine (NAPI-RS): the bridge, the lifecycle, the codes
├── src/
│   ├── lib.rs                  ← Public API, module list, re-exports
│   ├── macros.rs               ← The gateway! macro : service table + the eight N-API functions
│   ├── bridge.rs               ← The JS dispatcher : ThreadsafeFunction + pending-calls table
│   ├── napi_api.rs             ← The N-API implementations the gateway! macro wraps
│   ├── services.rs             ← The GatewayService table + provider registration
│   ├── consumer.rs             ← Consumer dispatch over the table (JsonInvoker)
│   ├── state.rs                ← Lifecycle (Idle/Configured/Running), replayable
│   └── error.rs                ← GatewayError and the stable codes

gateway_nodejs/                 ← Reference addon : it names the services it serves, and carries no logic
├── build.rs                    ← N-API build script
├── src/
│   └── lib.rs                  ← The whole addon : one `gateway! { … }` invocation
├── types/
│   └── gateway.d.ts            ← Typed TypeScript binding (template)
├── examples/                   ← Provider examples: context propagation and notifications
└── test/                       ← Surface checks, two-process round-trips, benchmarks
```

### 2.1. Code generation modules (codegen/)

| Module         | Responsibility                                                                                                                                                                                                                                                                                                                                                           |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `helpers.rs`   | `g_variant_name` (snake→Pascal), `extract_rpc_result_types`                                                                                                                                                                                                                                                                                                              |
| `server.rs`    | Generates `{Trait}Proxy::native_dispatcher` : one `ServiceDispatcher` registration per RPC method; each handler is built by the shared generic runtime (`transport::native_host`), decodes the rkyv request and streams `observable_to_responses(observable)`                                                                                                            |
| `proxy.rs`     | Generates `{Trait}Proxy` (RwLock<Mode>), `provide`/`provide_with_init`/`consume`/`provide_json` constructors, Provider/Consumer/ProviderJson delegation                                                                                                                                                                                                                  |
| `lifecycle.rs` | Generates `impl ServiceLifecycle` (starts the provider's transport service), `impl ServiceNamed`, `impl ServiceInit` and the ProviderJson bridge                                                                                                                                                                                                                         |
| `decoder.rs`   | Generates `impl Display for {Trait}Request` (each argument rendered with its own `Display`, or its `Debug` when it has none) and a `{Trait}Decoder` implementing `ice_rpc::monitor::ServiceDecoder`, registered at link time into `DECODERS`; a `no_monitoring` service keeps its decoder but submits its channel to `HIDDEN_CHANNELS`, so automatic discovery skips it. |
| `json.rs`      | Generates the JSON view of a service: the per-method rkyv ↔ `serde_json::Value` converters the host side needs, plus `impl JsonInvoker` — one match table for every method over `invoke_json_stream`. A unary transport calls `first_json`, which reads the first event and cancels the rest. Both the HTTP gateway and the Node.js bridge dispatch to that same view.   |

---

## 3. The `#[service("Name")]` macro

### 3.1. How it works

From an annotated trait, the macro automatically generates all the IPC code:

```rust
#[service("DatabaseService")]
pub trait DatabaseService: Send + Sync + 'static {
    async fn get_user_age(&self, name: String) -> Observable<i32, DatabaseError>;
}
```

#### Generated types

```
┌──────────────────────────────────────────────────────────────────┐
│              CODE GENERATION BY THE #[service] MACRO             │
│                                                                  │
│  Annotated trait                                                  │
│  ═══════════                                                      │
│  #[service("DatabaseService")]                                    │
│  pub trait DatabaseService { ... }                                │
│         │                                                        │
│         ▼                                                        │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ Automatically generated types                               │ │
│  │                                                             │ │
│  │  DatabaseServiceRequest   ← rkyv enum (1 variant/method)    │ │
│  │  DatabaseServiceProxy     ← Smart Proxy (3 modes)           │ │
│  │  DatabaseServiceMode      ← Provider | Consumer |           │ │
│  │                                ProviderJson               │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ Generated implementations                                   │ │
│  │                                                             │ │
│  │  ServiceLifecycle  → init() starts the provider service     │ │
│  │  ServiceNamed      → const SERVICE_NAME + service_name()    │ │
│  │  ServiceInit       → on_init() + dependencies()             │ │
│  │  {Trait} for Proxy → 3-mode delegation                      │ │
│  │  Proxy::native_dispatcher → provider-side registration      │ │
│  │  deserialize_request_to_value  (static)                     │ │
│  │  serialize_response_from_value (static)                     │ │
│  └─────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────┘
```

| Type                       | Role                                                      |
| -------------------------- | --------------------------------------------------------- |
| `DatabaseServiceRequest`   | Serializable enum (rkyv) with one variant per method      |
| `DatabaseServiceProxy`     | Single entry point (Smart Proxy Node, 3 modes)            |
| `DatabaseServiceMode`      | `Provider` / `Consumer` / `ProviderJson` enum             |
| `Proxy::native_dispatcher` | Provider-side `ServiceDispatcher`: one handler per method |

The macro no longer generates a `{Trait}Client` or a `{Trait}Server` type: the
consumer half is a mode of the proxy, and the provider half is the
`native_dispatcher` constructor, whose per-method handlers all share the same
generic implementation.

### 3.2. Optional parameters

```rust
#[service]                                             // logical name = trait name in lowercase
#[service("MyService")]                                // explicit logical name
#[service("MyService", version = 2, group = "db")]      // version + channel
#[service("MyService", group = common::SHARED_CHANNEL)] // channel shared through a constant
```

| Parameter | Type              | Default      | Description                                                                                                                                       |
| --------- | ----------------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `version` | integer           | `1`          | Service interface version (part of the request frame).                                                                                            |
| `group`   | string or `const` | service name | Channel shared with the other services of the group: one request channel, one response channel and one dispatch thread, routed by the service id. |

### 3.3. Method names

A method is keyed by its Rust name. A `#[name("…")]` attribute on the trait method
overrides that **exposed** key — the `method_id` hashes it, and the JSON and
monitoring surfaces dispatch on it — while the Rust method keeps its own name:

```rust
#[service("ConfigService")]
pub trait ConfigService {
    #[name("GetName")]
    async fn get(&self, key: String) -> Observable<String, ConfigError>;
}
```

The Rust method stays `get`; a JSON caller uses
`callService("ConfigService", "GetName", …)`. Both `#[name("…")]` and
`#[name = "…"]` are accepted, and two methods of one service must not expose the
same name.

---

## 4. Transport — publish/subscribe with correlation ids

### 4.1. One channel per group of services

A **channel** is the unit of transport: one request channel, one response channel
and one dispatch thread. Every service of the same group
(`#[service("GetPerson", group = "db")]`) shares them; `group` defaults to the
service name, i.e. one channel per service — the historical layout.

`group` also accepts a path to a `&'static str` constant
(`#[service("GetPerson", group = common::SHARED_CHANNEL)]`), which is how several
crates share a channel without repeating the literal: `common` declares the name
once, and every declaration reads it back from `GetPersonProxy::GROUP`.

Each channel maps to four iceoryx2 services:

| iceoryx2 service        | Direction           | Contents                                               |
| ----------------------- | ------------------- | ------------------------------------------------------ |
| `{channel}_req`         | consumer → provider | `RpcHeader` in `user_header` + `rkyv(args)`            |
| `{channel}_resp`        | provider → consumer | `RpcHeader` in `user_header` + `rkyv(WireEvent<T, E>)` |
| `{channel}_req_notify`  | event               | wake-up signal for the provider                        |
| `{channel}_resp_notify` | event               | wake-up signal for the consumer                        |

Grouping is what makes the transport cost independent of the number of services:

|                                | 50 services, `G = N` | 50 services, `G = 7` | `G = 1` |
| ------------------------------ | -------------------- | -------------------- | ------- |
| iceoryx2 services              | 200                  | 28                   | 4       |
| Data segments                  | 100                  | 14                   | 2       |
| Dispatch threads (per process) | 50                   | 7                    | 1       |

A channel is also the unit of **dispatch**, and its thread is a **router**: it
receives the requests and polls each handler once, on that very thread. A handler
that answers without yielding — a cache lookup, in-process state — completes
there, exactly as it did when the transport called it inline. One that `await`s is
detached at its first `Pending` and becomes an independent task on the execution
facade, so a `query_db` awaiting 100 ms does not hold back the next request of the
same group — which matters most for a `group`, since the group is exactly what
owns that thread.

The thread is also the channel's **publisher** — and the only one to publish _in
place_: a handler that answers during its inline poll publishes from it, one that
yielded publishes from whatever thread of the executor it resumed on. Measured on
this transport, `loan`+`send` convoy when several threads call them at once
(2.75 µs of mean on one thread against 10.9 µs with eight); handing the responses
to a single publisher thread was tried, measured, and removed, because it costs
more than the convoy it avoids on a channel whose handlers answer in place. Both
properties below are measured, and both are the subject of a test:

- `ice-rpc-macros-tests/tests/dispatch_serialization.rs` — a fast call issued while
  a 400 ms call is in flight answers in ~300 µs, against 292 ms when the thread ran
  the handler;
- `ice-rpc-macros-tests/tests/dispatch_load.rs` — `N` concurrent calls that await
  30 ms each keep a latency of `1.01 × 30 ms` from `N = 1` to `N = 8`, where a
  channel-wide dispatcher gives `N × 30 ms` (32 req/s whatever the load, against
  ~250 req/s at 8 clients).

What the single thread still bounds is the routing and publication throughput: a
service needing more than ~50k req/s belongs alone in its group (measured ceiling:
~350k req/s per channel _and_ thread).

**Why not iceoryx2's `request_response`?** It allocates one channel (and one data
segment) per request in flight, which caps the throughput far below what the
shared-memory bus can do. With pub/sub the ports are created once and every call
is a single loaned sample; correlating the responses by request id gives the same
call/response semantics for a fraction of the cost.

### 4.2. Zero-copy header

Every sample carries an `RpcHeader` ([`ice_rpc::types::header`](ice-rpc/src/types/header.rs))
in iceoryx2's `user_header`: a plain `#[repr(C)] ZeroCopySend` struct copied in
place by the bus, so it costs no serialization and no allocation.

| Field                 | Type       | Contents                                                                                                                       |
| --------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `correlation_id`      | `[u8; 8]`  | 32-bit process id ++ 32-bit counter; identifies one in-flight call                                                             |
| `timestamp_ns`        | `u64`      | emission time (ns since the Unix epoch), stamped by the emitter                                                                |
| `seq`                 | `u64`      | per-publisher, per-channel monotonic sample counter, read by the observer to count the samples **it** missed                   |
| `trace_id`            | `[u8; 16]` | W3C trace id, shared by every hop of a call tree; zero when no trace is propagated                                             |
| `parent_span_id`      | `u64`      | W3C `parent-id`: the span of the caller, onto which the receiver parents its own span (never zero for a traced call)           |
| `span_id`             | `u64`      | W3C `span-id` of the hop that emitted the sample; unique per span and never zero                                               |
| `service_id`          | `u32`      | FNV-1a of the service name; selects the dispatcher inside a shared channel                                                     |
| `method_id`           | `u32`      | FNV-1a of the exposed method name (the Rust name unless `#[name]` overrides it); selects the handler before any payload decode |
| `traceparent_version` | `u8`       | W3C `traceparent` version byte (always `0`)                                                                                    |
| `event_kind`          | `u8`       | `Request` / `Next` / `Complete` / `Error` / `RpcError`                                                                         |
| `protocol_version`    | `u16`      | framing version, validated by the provider                                                                                     |
| `service_version`     | `u16`      | service API version, validated by the provider and echoed on the responses                                                     |
| `flags`               | `u8`       | W3C trace flags (bit 0: sampled)                                                                                               |

The header is **72 bytes**: it shrank from 120 when `method_name` — a 32-byte
`StaticString`, 48 bytes once laid out — became a 4-byte `method_id`, and from 80
when the correlation id became a compact eight-byte `pid ++ counter` token. The
`trace_id` / `parent_span_id` / `span_id` / `flags` / `traceparent_version`
fields are the W3C `traceparent` contents, so an exporter can be wired without
another wire field.

`Error` labels a **business** error, whose payload is the service's
`WireEvent<T, E>`; `RpcError` labels a **transport-level** rejection — unknown
method, unknown service, protocol or interface-version mismatch — whose payload
is a bare `RpcError`. The distinction is deliberate: a rejection must be
decodable **without** the service types, since the provider cannot name them for
a method it does not have. That is what lets it answer such a call immediately
instead of leaving the client to time out.

The header carries **no emitter identity**: iceoryx2's native sample header
already exposes the source `node_id` (hence the PID) and the unique
`publisher_id`, which the transport re-exports as
[`Emitter`](ice-rpc/src/transport/monitor.rs:62). Duplicating it in the wire
header would only risk a divergence, and the native `publisher_id` is a more
robust key than a PID for scoping `seq` — it survives a PID reuse.

`event_kind` is stored as a `u8` because `ZeroCopySend` is only derivable on
structs, not on enums: the enum lives in [`EventKind`](ice-rpc/src/types/header.rs:45)
and is converted with `as_u8()` / `from_u8()`. A response carries the **real**
kind of its sample (derived from the `WireEvent` before serialization), so an
observer counts completion and errors without decoding the payload.

The field carries one **request-direction** kind as well: `EventKind::Cancel`,
which asks the provider to abandon the call named by the correlation id. The
consumer publishes it on `{channel}_req` when it drops a call that is still in
flight — see the consumption section below — so a cancellation needs neither an
extra service nor an extra port. It is **not** terminal: it ends the tail of a
call, it does not close the call as answered. `from_u8` being fail-closed, a
provider from an older build reads it as `EventKind::Error`, logs an unexpected
sample and ignores it — see [`docs/wire-compat.md`](docs/wire-compat.md).

`service_id` is a `const fn` of the name
([`service_id_of`](ice-rpc/src/types/header.rs:360)), so the provider and the
consumer derive the **same** value with no coordination and no discovery; a
collision between two services of a channel is detected when the channel is
registered.

The monitoring fields make the header **self-describing for an out-of-band
observer** (`ice-rpc-monitor`): it subscribes to the same services, reads the
header without touching the rkyv payload, and derives an exact latency
(`response.timestamp_ns - request.timestamp_ns`) plus its **own** sample loss
(`seq` holes, scoped by the native `publisher_id`). The layout is **72 bytes**,
and both its size and every field offset are pinned by a unit test
([`the_header_layout_stays_bounded_and_aligned`](ice-rpc/src/types/header.rs:544)):
iceoryx2 validates the `user_header` size when a service is opened, so every
process on a machine must be rebuilt together after a layout change. Staying
within the 128-byte `user_header` budget iceoryx2 grants leaves room for a few
more wire fields before that budget becomes the binding constraint.

### 4.3. Provider

One thread per channel:

1. it spins briefly, then blocks on a `WaitSet` attached to its `_req_notify`
   `Listener` (only a `Listener` is attachable, not a `Subscriber`);
2. it drains `{channel}_req`, reads the `RpcHeader` from `sample.user_header()`
   and takes the rkyv payload from `&sample[..]`;
3. it picks the dispatcher registered under `header.service_id` — an unknown id
   is logged and dropped, never mis-routed;
4. it builds the handler's task and polls it **once, here**: a handler that
   answers without yielding completes on this thread, one that `await`s is
   detached at its first `Pending` and runs as a task on the execution facade;
5. each response is published on `{channel}_resp`, with the request's
   correlation id copied into the response header and a channel-wide `seq`
   stamped on it, and the consumer is notified. A handler that answered in place
   publishes from this thread; one that yielded publishes from the thread of the
   executor it resumed on — `loan`+`send` convoy when several threads publish at
   once, which is why the ones that can stay on this thread do.

A provider does not start its channel itself: it **registers** its dispatcher
during `on_init`, and the channel threads start at the end of
`ServiceLocator::initialize_all`. That ordering is what keeps the guarantee the
consumer relies on — _a subscriber exists_ means _the provider is ready_.

### 4.4. Consumer

One cached publisher and one dispatch thread per **channel**:

- `native_call(channel, service_id, method, payload)` builds an
  `RpcHeader::request`, keeps its `correlation_id`, registers a typed handler
  under it, publishes the request and notifies the provider;
- the dispatch thread drains `{channel}_resp` and routes each sample to the
  handler registered for its id — several services of the channel share it;
- a terminal `WireEvent` (`Complete` / `Error`) ends the stream: there is no
  per-call connection to close, so the terminal event is part of the stream.

### 4.5. Tuning

| Setting                              | Value        | Why                                                                                                                                                                                                                                                                                                                                           |
| ------------------------------------ | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `subscriber_max_buffer_size`         | 1 024        | one term of the memory budget of a channel (see `max_loaned_samples`)                                                                                                                                                                                                                                                                         |
| `enable_safe_overflow`               | **false**    | enabled, a full subscriber buffer silently overwrites its **oldest pending sample** — losing a request that is never answered (a 5 s timeout in the benchmark). Disabled, `send()` reports `0` delivered and [`publish_until_delivered`](ice-rpc/src/transport/publish.rs:27) retries: the overflow becomes backpressure instead of data loss |
| `initial_max_slice_len`              | 256          | `slice` memory per sample; larger payloads grow the segment                                                                                                                                                                                                                                                                                   |
| `max_loaned_samples`                 | 1 024        | sizes the data segment of a publisher (`max_loaned_samples × ~400 B`): ~400 KB, against ~6.5 MB at the iceoryx2 default of 8 raised to 16 384 — untenable with dozens of services                                                                                                                                                             |
| `max_publishers` / `max_subscribers` | 16           | a channel is shared: every consuming process publishes on it, every provider subscribes to it                                                                                                                                                                                                                                                 |
| `max_nodes`                          | 32           | processes that can open the same channel at once                                                                                                                                                                                                                                                                                              |
| WaitSet deadline                     | 1 ms         | bounds the cost of a missed notification                                                                                                                                                                                                                                                                                                      |
| idle spin                            | 2 000 yields | the hot path stays at polling speed, the idle path blocks on the `WaitSet`                                                                                                                                                                                                                                                                    |

### 4.6. NodeId

`NodeId` is the process PID (`std::process::id()`). It is no longer a routing key
(the service name is); it is used to attribute a live iceoryx2 node to its
process.

### 4.7. Interceptors (optional)

A single `Interceptor` trait provides the middleware seam for authentication,
authorization, rate limiting, logging and metrics, on **both** sides of the wire:

- `before(&CallInfo) -> Result<(), RpcError>` runs before the request is decoded
  (server) or published (client). An `Err` rejects the call at once — the server
  answers without decoding or invoking the method, the client never reaches the
  bus. See `RpcError::Unauthorized`.
- `after(&CallInfo, &CallOutcome)` runs **exactly once** per call, with
  `outcome.ok` telling a clean completion from an error or an abandoned call.

Hooks are installed once per process (`set_server_interceptor` /
`set_client_interceptor`) and cost nothing when absent: one `OnceLock` load and a
branch per call. They run on the dispatch thread and must stay non-blocking. The
zero-copy header carries no free-form metadata, so a hook sees the service and
method ids (and names on the server) but no user tokens — cross-process identity
belongs at the Node.js / HTTP gateway. Direct (in-process) calls bypass the
transport and are not intercepted. Full guide: `ice-rpc/Readme.md`.

---

## 5. Payload encoding

The routing metadata (correlation id, service id, method, event kind, versions)
travels in the `user_header`, so the payload holds the rkyv bytes alone:
`rkyv(args)` for a request, `rkyv(WireEvent<T, E>)` for a response.

**Zero-copy applies to the header and to reading a payload in place — not to the
payload itself.** A request and a response each cross the shared-memory boundary
**once**, and each crossing is a single `memcpy`: a flat archive has to leave the
buffer it was built in to enter the sample iceoryx2 lent. Every other step is
either an allocation (the deserialization) or a borrow — never a copy of the bytes.

```mermaid
sequenceDiagram
    participant App as Caller
    participant CB as "Caller buffers"
    participant Q as "request channel (shm)"
    participant P as Provider
    participant RB as "Provider scratch (per stream)"
    participant S as "response channel (shm)"

    App->>CB: owned args - String, Vec<u8> or struct
    Note over CB: serialize with to_bytes_in into REQUEST_SCRATCH,<br/>thread-local and reused - no copy
    CB->>Q: write_from_slice
    Note over Q: COPY 1 of 2 - the whole archive enters the sample,<br/>next to the 80-byte RpcHeader in user_header
    Q->>P: the sample is borrowed, never copied
    Note over P: rkyv::from_bytes ON the sample (in place), then<br/>deserialize into the owned args - 1 alloc per variable field
    P->>RB: the service returns an owned value, serialized per event
    Note over RB: no copy - the stream's own scratch is reused
    RB->>S: write_from_slice
    Note over S: COPY 2 of 2 - the same payload, other direction
    S->>CB: routed back by correlation id
    Note over CB: from_bytes in place, then deserialize -<br/>1 alloc per variable field
    CB->>App: Event::Next(value) reached the caller
```

| Step                   | Byte copy                         | What happens                                                                                                                                                                                                                                                                                                                                                                                                         |
| ---------------------- | --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Build the value        | none                              | the caller builds its owned args, or the service builds its return value. Not a transport cost                                                                                                                                                                                                                                                                                                                       |
| Encode                 | **no copy**, but serialization    | `rkyv` walks the value into a reusable `AlignedVec` with `to_bytes_in`. A request uses the **thread-local** [`REQUEST_SCRATCH`](ice-rpc/src/transport/client/call.rs:291) — one allocation per thread, reused by every later call; a response uses the scratch [`observable_to_responses`](ice-rpc/src/transport/bridge.rs:160) owns — **one allocation per response stream**, reused for every event of that stream |
| Publish                | **one copy of the whole payload** | [`try_publish`](ice-rpc/src/transport/publish.rs:96) loans a sample and `write_from_slice`s the archive into it: this is where the bytes enter shared memory. The `RpcHeader` rides in the sample's `user_header`, not in the payload                                                                                                                                                                                |
| Deliver on the bus     | none                              | iceoryx2 makes the sample visible to its subscribers; the consumer receives a pointer to it                                                                                                                                                                                                                                                                                                                          |
| Decode                 | **none of the raw bytes**         | [`decode_aligned`](ice-rpc/src/transport/mod.rs:203) sees a 16-byte-aligned payload and calls `rkyv::from_bytes` **on the sample**. The provider decodes a request straight from the received slice — the `to_vec()` it used to do is gone, which is what keeps a request from paying a second payload-sized copy                                                                                                    |
| Materialise            | **no copy**, but deserialization  | `from_bytes` validates in place and deserializes into an owned `T`: what is left is **one allocation per variable field**, and that is a `malloc`, not a copy of the payload                                                                                                                                                                                                                                         |
| Decode, unaligned only | one copy                          | the fallback: a payload built by hand, or a buffer read outside the transport, is first copied into a 16-byte-aligned `AlignedVec`. The transport never takes that path itself                                                                                                                                                                                                                                       |

The sample is requested with `payload_alignment(Alignment::new(16))`, the
alignment `rkyv::to_bytes` produces, so a delivered payload is aligned by
construction and the in-place path is the one actually taken. The copy is kept
for the callers that cannot promise that alignment — a payload built by hand, a
buffer read outside the transport — because `rkyv::from_bytes` fails at runtime
on a misaligned slice for any type whose alignment is greater than 1, which is
what silently produced empty response streams before.

In one line: **zero-copy header, one copy into shared memory per direction,
serialized rkyv payload, alignment-safe decoding.** The same care applies to the
observer: the `stats` mode reads the header and the payload length and never
touches the payload, while the `detail` mode pays one decode per sample by design
([§17](#17-out-of-band-monitoring)).

The service-name limit is shared with `ice-rpc-macros`, which rejects a longer
name at compile time: `SERVICE_NAME_LEN` = 64, the limit of the `group` parameter
of `#[service]`. Method names have **no** limit: the header carries a 4-byte
`method_id` rather than the name, which is why the header shrank to 72 bytes and
has room for the W3C `span_id` and `traceparent_version` fields.

### 5.1. Stale iceoryx2 services

Changing the wire format (the header, the payload alignment, `enable_safe_overflow`,
and the buffer sizes or port limits resolved from `tuning.rs`) changes the
service's static configuration, and iceoryx2 refuses to open a service whose
recorded configuration differs from the requested one. A process killed while it
holds a service can also leave a file without its shared memory, which iceoryx2
tries to remove in an **unbounded recursion** (of the builder's `Debug` output)
and ends in `thread has overflowed its stack`.

Both failures are reported as [`RpcError::ProtocolMismatch`](ice-rpc-rx/src/error.rs:20),
which is deliberately **not retryable** and whose message names the iceoryx2
variant and the remedy, so a failing startup log is enough to act.

The procedure is documented once, in
[`docs/wire-compat.md`](docs/wire-compat.md): stop every process of the previous
build, remove the iceoryx2 root path —
[`scripts/purge-iceoryx2-root.sh`](scripts/purge-iceoryx2-root.sh) resolves it per
OS, shows what it holds and only removes it with `--yes` — then rebuild everything
and restart the provider first.

---

## 6. Service liveness (native iceoryx2 node monitoring)

There is no registry: a consumer opens the service by name on the first call, so
addressing is entirely static. What remains is **liveness**:

- each process owns one iceoryx2 `Node`; the OS releases its monitoring lock when
  the process dies, so `Node::list` stops reporting it;
- liveness is **pulled**, not polled: the observer's
  [`is_pid_alive`](ice-rpc-monitor/src/liveness.rs:1) runs one `Node::list` on
  demand and answers for a given PID (conservatively — a failed scan counts as
  "alive");
- because a call re-opens its service on demand, a restarted provider is picked
  up by the next call — there is no discovery cache to invalidate.

---

## 7. Smart Proxy Node (3 modes)

### 7.1. Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                     SMART PROXY NODE (3 MODES)                       │
│                                                                      │
│  DatabaseServiceProxy                                                │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  mode: RwLock<DatabaseServiceMode>                             │  │
│  │  deps: Vec<&'static str>                                       │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                      │
│  ┌──────────────────────────┐ ┌──────────────────────────┐          │
│  │  MODE 1: PROVIDER        │ │  MODE 2: CONSUMER        │          │
│  │                          │ │                          │          │
│  │  local_impl: Arc<dyn Tr> │ │  no local state          │          │
│  │  init_hook: Arc<dyn Init>│ │                          │          │
│  │  server_started: bool    │ │                          │          │
│  │                          │ │                          │          │
│  │  Direct local call       │ │  IPC call via the        │          │
│  │  (no serialization)      │ │  transport (rkyv)        │          │
│  └──────────────────────────┘ └──────────────────────────┘          │
│                                                                      │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │  MODE 3: PROVIDER NODEJS                                     │    │
│  │                                                              │    │
│  │  No local state — delegates to the NodeJsBridge (singleton)  │    │
│  │                                                              │    │
│  │  IPC (rkyv) → deserialize → Value tree → Bridge → JS         │    │
│  │  JS → Bridge → Value tree → rkyv → IPC                       │    │
│  │                                                              │    │
│  │  The JS callback is UNIQUE for all services.                 │    │
│  │  No JSON text: N-API converts the Value tree to JS objects   │    │
│  └──────────────────────────────────────────────────────────────┘    │
│                                                                      │
│  Constructors :                                                      │
│    provide(impl)          → simple Provider (default ServiceInit)    │
│    provide_with_init(impl)→ Provider with custom init hook           │
│    consume()              → pure Consumer (IPC only)                 │
│    provide_json()       → NodeJS Provider (generic JS bridge)      │
└──────────────────────────────────────────────────────────────────────┘
```

### 7.2. Method delegation

```rust
impl DatabaseService for DatabaseServiceProxy {
    async fn get_user_age(&self, name: String) -> Observable<i32, DatabaseError> {
        let mode = self.mode.read().await;
        match &*mode {
            Mode::Provider { local_impl, .. } => {
                // Direct local call, without serialization
                ice_rpc::codegen::local_call_scoped(
                    Self::SERVICE, Self::SERVICE_NAME, "get_user_age",
                    local_impl.get_user_age(name),
                ).await
            }
            Mode::Consumer => {
                // Remote call: the request is serialized and published on the channel
                let req_val = DatabaseServiceRequest::GetUserAge { name };
                ice_rpc::codegen::serialize_and_call::<i32, DatabaseError, _>(
                    "db",
                    Self::SERVICE,
                    ice_rpc::codegen::method_id_of("get_user_age"),
                    &req_val,
                ).unwrap_or_else(ice_rpc::Observable::from_technical_error)
            }
            Mode::ProviderJson => {
                // Calls arrive over IPC and are bridged to the JS host
                ice_rpc::Observable::from_technical_error(ice_rpc::RpcError::Internal(
                    "ProviderJson: direct calls are not supported — use IPC".into()
                ))
            }
        }
    }
}
```

### 7.3. ProviderJson lifecycle

In ProviderJson mode, `ServiceLifecycle::init()` starts a transport service whose
dispatcher bridges each RPC method to the JS host:

1. `deserialize_request_to_value(method, payload)` decodes the rkyv request into a
   `serde_json::Value`;
2. `ice_rpc::json::dispatch_json(…)` hands it to the registered
   `JsonDispatcher` and returns the stream of its events — each event becomes its
   own wire sample, so a method may answer several values;
3. `serialize_response_from_value(method, value)` encodes each event back into a
   rkyv `WireEvent` sample.

The `Value` is an **in-memory tree**, not JSON text: N-API converts it to V8
objects directly, so there is no `JSON.stringify` / `JSON.parse`. The tree is
the intermediate cost of the bridge; its measured cost and the decision not to
move it into napi objects are documented in
[`nodejs-json-bridge-adr.md`](docs/nodejs-json-bridge-adr.md).

`ice_rpc::json` holds an `Arc<dyn JsonDispatcher>` registered at startup
by the JSON host (`ice-rpc-nodejs` calls `set_json_dispatcher`), which avoids a
circular `common` → `ice-rpc-nodejs` dependency and lets any other host — a Rust
test today, a future WASM bridge — implement that same trait.

---

## 8. Lifecycle (ServiceLifecycle)

### 8.1. Topological sort

[`ServiceLocator::initialize_all()`](ice-rpc/src/locator.rs:139) sorts the services
by the dependencies declared via
[`ServiceInit::dependencies()`](ice-rpc/src/service_traits.rs:86) :

```
┌──────────────────────────────────────────────────────────────────────┐
│                TOPOLOGICAL SORT — KAHN'S ALGORITHM                   │
│                                                                      │
│  Registered services :                                               │
│    ConfigService   → dependencies() = []                             │
│    DatabaseService → dependencies() = ["ConfigService"]              │
│    HttpService     → dependencies() = []                             │
│                                                                      │
│  Dependency graph :                                                  │
│                                                                      │
│    ┌──────────────┐     ┌──────────────┐                             │
│    │ ConfigService│     │ HttpService  │   ← roots (degree 0)        │
│    └──────┬───────┘     └──────────────┘                             │
│           │                                                          │
│    ┌──────▼───────┐                                                  │
│    │DatabaseSvc   │  ← depends on ConfigService                      │
│    └──────────────┘                                                  │
│                                                                      │
│  Initialization order :                                              │
│    1. ConfigService (degree 0)                                       │
│    2. HttpService   (degree 0)                                       │
│    3. DatabaseService (degree 1, after ConfigService)                │
│                                                                      │
│  A dependency that is not registered locally is treated as           │
│  external (provided by another process) and never blocks.            │
│  A cycle falls back to the registration order.                       │
└──────────────────────────────────────────────────────────────────────┘
```

### 8.2. Provider startup

```
┌──────────────────────────────────────────────────────────────────────┐
│                 PROVIDER INITIALIZATION                              │
│                                                                      │
│  ServiceLifecycle::init()  [called from initialize_all()]            │
│  │                                                                   │
│  ├─ 1. init_hook.on_init()                                           │
│  │     → Application initialization (DB connection, TOML file...)    │
│  │     → Returns false → initialize_all() fails                      │
│  │                                                                   │
│  ├─ 2. dispatcher = Proxy::native_dispatcher(local_impl.clone())     │
│  │                                                                   │
│  └─ 3. spawn_native_service(name, dispatcher, cancel_token)          │
│        └─ one background thread:                                     │
│             • opens {channel}_req / {channel}_resp                   │
│             • blocks on the WaitSet attached to {channel}_req_notify │
│             • dispatches each request and publishes the responses    │
└──────────────────────────────────────────────────────────────────────┘
```

### 8.3. Consumer startup

```
┌──────────────────────────────────────────────────────────────────────┐
│                 CONSUMER INITIALIZATION                              │
│                                                                      │
│  ServiceLifecycle::init()  → true (nothing to do)                    │
│                                                                      │
│  The ports are created lazily on the FIRST call:                     │
│  │                                                                   │
│  └─ native_call(service, method, payload)                            │
│       1. consumer_ports(service)  [cached per process]               │
│          • {channel}_req publisher  + notifier                       │
│          • {channel}_resp subscriber + listener                      │
│          • one response dispatch thread                              │
│       2. cid = next_correlation_id()                                 │
│       3. register_response_handler(cid, typed handler)               │
│       4. publish the request (header + payload) + notify             │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 9. Complete flow of an RPC call

```
┌──────────────────────────────────────────────────────────────────────────┐
│             COMPLETE FLOW OF AN RPC CALL (get_user_age)                   │
│                                                                          │
│  CONSUMER (PID=1000)                    PROVIDER (PID=2000)              │
│  ═══════════════════                    ═══════════════════              │
│                                                                          │
│  proxy.get_user_age("Alice")                                             │
│    │                                                                     │
│    ▼                                                                     │
│  Proxy → consumer mode (serialize_and_call)                              │
│    │                                                                     │
│    ├─1. rkyv::to_bytes_in(Request::GetUserAge { name: "Alice" })         │
│    │                                                                     │
│    ├─2. consumer_ports("DatabaseService")  [created once, then cached]   │
│    │                                                                     │
│    ├─3. cid = next_correlation_id()        ← 8 bytes (pid ++ counter)   │
│    │                                                                     │
│    ├─4. register_response_handler(cid, move |bytes| {                    │
│    │       decode_aligned::<WireEvent<T, E>>(bytes)                      │
│    │       → normalize_wire_event → tx.try_send_event(...)               │
│    │     })                                                              │
│    │                                                                     │
│    ├─5. header = RpcHeader::request(method, 1)                        │
│    │     loan_slice_uninit(len); *user_header_mut() = header; send()    │
│    │     notifier.notify() ──────────────────────────────────►           │
│    │                                                                     │
│    ▼                                                       WaitSet       │
│  rx.recv() waits...                                       woken up       │
│                                                           │               │
│                                              drain {channel}_req          │
│                                              read header; decode payload  │
│                                              dispatcher.dispatch(method)  │
│                                                           │               │
│                                              ⟳ observable_to_responses    │
│                                                rkyv::to_bytes(WireEvent)   │
│                                                publish header + bytes     │
│                                                notifier.notify() ────►    │
│                                                                           │
│  WaitSet woken up                                                         │
│  drain {channel}_resp                                                     │
│    → cid → response_handlers[cid]                                         │
│    → decode_aligned::<WireEvent<T, E>>                                    │
│    → tx.try_send_event(Event::Next(30))                                   │
│                                                                           │
│  ▼                                                                        │
│  rx.recv() → Some(Event::Next(30))    ← received by the user              │
└───────────────────────────────────────────────────────────────────────────┘
```

---

## 10. Crash and restart

Because the transport opens its service by name on demand, there is no connection
state to repair and no cache to invalidate:

- a call that fails while the provider is down surfaces as an in-stream
  `Event::Error(ObservableError::Technical(RpcError::TransportError(_)))`;
- once the provider restarts (same service name), the next call simply opens the
  service again and succeeds;
- an observer can see the node go away through `Node::list` / `is_pid_alive`
  (§11), but the recovery does not depend on it.

---

## 11. Node liveness — native iceoryx2 node monitoring

There is **no hand-written kernel lock**, and no in-process poller either.
iceoryx2's node monitoring (`<ipc_threadsafe::Service as Service>::Monitoring`)
is a file lock held by the node and released by the OS when the process dies.
`Node::list` exposes it as `NodeState::Alive` / `NodeState::Dead`, and
`UniqueNodeId::pid()` maps a node back to its process — which is ice-rpc's
`NodeId`. Liveness is read **on demand** through `alive_pids()` / `is_pid_alive()`.

| Aspect             | Behaviour                                                                                                                                    |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| **Provider**       | The iceoryx2 `Node` created at init already holds the monitoring lock; no extra lock is acquired.                                            |
| **Clean shutdown** | `transport::release_shared_node()` drops the `Node` (releasing the lock), after the ports; a peer then stops seeing it.                      |
| **Read path**      | `is_pid_alive(pid)` runs one `Node::list` and reports whether that PID owns an `Alive` node. No background poller is started by the library. |
| **Cost**           | A single `Node::list` costs ~475–680 µs, so it is pulled when observed (e.g. by the monitor's health view) rather than ticked continuously.  |
| **Failure policy** | Conservative: a failed or inconclusive scan reports the node as **alive**, never as a spurious death.                                        |

See [`ice-rpc-monitor/src/liveness.rs`](ice-rpc-monitor/src/liveness.rs:1) for the
implementation, [`ice-rpc/examples/node_liveness_probe.rs`](ice-rpc/examples/node_liveness_probe.rs:1)
for the diagnostic harness, and [`scripts/validate-node-liveness.sh`](scripts/validate-node-liveness.sh:1)
for the automated validation (clean shutdown vs `SIGKILL`).

---

## 12. Node.js gateway (NAPI-RS bridge)

The gateway lets a Node.js process **provide** and **consume** ice-rpc services:
the business logic is JavaScript, the IPC transport stays Rust. A service
declared with `#[service]` is not implemented in Rust at all — the generated
`ProviderJson` proxy bridges every incoming call to a single JavaScript
dispatcher, and the generated consumer entry points let JavaScript call any other
ice-rpc service of the machine.

The implementation is split in two crates:

- [`ice-rpc-nodejs`](ice-rpc-nodejs/Readme.md) — the **reusable engine** (bridge,
  lifecycle, dispatch, stable error codes). It knows **no service**: the list is a
  compile-time parameter of the addon, supplied through the `gateway!` macro,
  which also emits the eight N-API functions.
- [`gateway_nodejs`](gateway_nodejs/Readme.md) — the **reference addon**, and the
  template for your own: it names the services it serves (`common`'s) and carries
  no logic of its own.

The full contract — signatures, argument convention, event envelope, error codes,
lifecycle — is in [`docs/nodejs-gateway-api-v3.md`](docs/nodejs-gateway-api-v3.md).
An addon built around **your** services is described in
[`ice-rpc-nodejs/Readme.md`](ice-rpc-nodejs/Readme.md); the reference addon's own
guide is [`gateway_nodejs/Readme.md`](gateway_nodejs/Readme.md).

### 12.1. Flow of an incoming IPC call

```mermaid
sequenceDiagram
    participant C as Consumer in another process
    participant T as Transport dispatch thread
    participant G as generated ProviderJson handler
    participant B as NodeJsBridge
    participant J as JavaScript dispatcher
    C->>T: publish on DatabaseService_req
    T->>G: route by method
    G->>G: rkyv request to serde_json::Value
    G->>B: start_call cid service method args
    B->>J: ThreadsafeFunction call
    J->>J: business logic, then emits its events
    J->>B: emitNodejsEvent cid { data }
    B-->>G: one Next per call
    G->>T: one wire sample per event
    J->>B: resolveNodejsCall cid { data | error | {} }
    B-->>G: one CompleteWith/Error/Complete, then the call is closed
    G->>T: rkyv WireEvent samples
    T->>C: publish on DatabaseService_resp
```

### 12.2. Node.js API

```javascript
const gateway = require("gateway-nodejs");

// 1. Register only the services THIS process provides.
gateway.registerService("ContextService");

// 2. One dispatcher for every service. The signature is (err, call).
gateway.init((err, call) => {
  if (err) return;
  const { correlationId, service, method, args } = call;
  // args is a native JS value: N-API converted the intermediate Value tree,
  // and no JSON.parse is involved.
  // The terminal envelope carries the outcome: `{ data }` closes with one last
  // value (a single CompleteWith sample), `{ error }` with a business error,
  // and `{}` without a value.
  gateway.resolveNodejsCall(correlationId, { data: store.get(args) });
});

// 3. Consume: the proxy is created on demand, nothing to declare.
const age = await gateway.callService(
  "DatabaseService",
  "get_user_age",
  "Alice",
);
const values = await gateway.callServiceStream(
  "NotificationService",
  "watch",
  3,
);

// 4. Clean shutdown releases the IPC resources.
await gateway.shutdown();
```

An intermediate value of a multi-value method is pushed with
`emitNodejsEvent(correlationId, { data })`, and the call is closed by
`resolveNodejsCall` alone: the closing event is **derived from its envelope**,
never passed as a `type`, so a call can no longer end on a bare `Next`.

### 12.3. Key points

| Characteristic              | Description                                                                                                                                                                             |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Single bridge**           | One `NodeJsBridge` per gateway, owning the calls JavaScript has not closed yet                                                                                                          |
| **No JSON text**            | No `JSON.parse`/`JSON.stringify`: N-API converts the intermediate `serde_json::Value` tree to native JS objects; see [the ADR](docs/nodejs-json-bridge-adr.md) for its measured cost    |
| **Single callback**         | One JS dispatcher `(err, call)` for every service and method                                                                                                                            |
| **Generated surface**       | `#[service]` emits the provider converters and the `JsonInvoker` the consumer side dispatches to; `gateway!` emits the eight N-API functions, so neither can drift from the declaration |
| **No direct iceoryx2**      | Neither `ice-rpc-nodejs` nor an addon depends on `iceoryx2`: everything goes through `ice-rpc`                                                                                          |
| **Non-blocking calls**      | `callService` and `callServiceStream` run on the libuv thread pool; the Node.js event loop is never blocked                                                                             |
| **Stable codes**            | Every failure starts with a documented code (`E_NO_PROVIDER`, `E_TIMEOUT`, `E_BUSINESS`, …)                                                                                             |
| **Bounded waits**           | The transport thread waits for the first event at most 30 s, and the pending table is capped                                                                                            |
| **Two-process consumption** | A process cannot consume a service it provides: the locator returns the registered provider proxy                                                                                       |

## 13. HTTP REST gateway

The HTTP REST gateway is a built-in HTTP server based on [trillium](https://github.com/trillium-rs/trillium) that automatically exposes all ice-rpc services through a REST API. Each service method is dynamically accessible at the URL `/{service}/{method}` without any manual route declaration.

### 13.1. Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    HTTP REST GATEWAY — ARCHITECTURE                       │
│                                                                          │
│  HTTP client (curl, browser, another app)                                 │
│       │                                                                   │
│       │  GET  /DatabaseService/get_user_age?name=Alice                    │
│       │  POST /ConfigService/set_config  {"key":"val"}                    │
│       ▼                                                                   │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │                    Trillium Handler (port 8080)                    │  │
│  │                                                                    │  │
│  │  ┌──────────────────────────────────────────────────────────────┐  │  │
│  │  │ Origin Check                                                  │  │  │
│  │  │  → If Origin header present : checks *.my-domain.com          │  │  │
│  │  │  → Otherwise : lets it through (non-browser clients)          │  │  │
│  │  └──────────────────────────────────────────────────────────────┘  │  │
│  │                                                                    │  │
│  │  Route /{service}/{method}                                        │  │
│  │  ┌──────────────────────────────────────────────────────────────┐  │  │
│  │  │ GET  → handle_get()  : query params → params_to_json()       │  │  │
│  │  │ POST → handle_post() : JSON body → passed directly           │  │  │
│  │  └──────────────────────────────────────────────────────────────┘  │  │
│  │                          │                                         │  │
│  └──────────────────────────┼─────────────────────────────────────────┘  │
│                             │                                            │
│                             ▼                                            │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │                HttpGatewayState (lazy cache)                       │  │
│  │                                                                    │  │
│  │  cache : HashMap<String, Arc<dyn JsonInvoker>>                     │  │
│  │  Fast-path : cache hit -> immediate return                         │  │
│  │  Slow-path : factory() -> consume() -> cache entry                 │  │
│  └──────────────────────────────────┬─────────────────────────────────┘  │
│                                     │                                    │
│                                     ▼                                    │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │            JsonInvoker (generated once by the macro)               │  │
│  │                                                                    │  │
│  │  invoke_json_stream(method, args, sink) -> one match table         │  │
│  │      "get_user_age" => stream_json(self.get_user_age(name).await, sink)│
│  │      _              => None                   (-> HTTP 404)        │  │
│  └────────────────────────────────────────────────────────────────────┘  │
│                                     │                                    │
│                                     ▼                                    │
│                          ┌──────────────────┐                            │
│                          │   ice-rpc IPC    │                            │
│                          │  (iceoryx2 SHM)  │                            │
│                          └──────────────────┘                            │
└──────────────────────────────────────────────────────────────────────────┘
```

### 13.2. The `JsonInvoker` trait

The [`JsonInvoker`](ice-rpc/src/json.rs:87) trait is the contract between a JSON transport and the ice-rpc proxies. It allows the dynamic invocation of an RPC method from JSON parameters :

```rust
#[async_trait::async_trait]
pub trait JsonInvoker: Send + Sync {
    /// Logical name of the service.
    fn service_name(&self) -> &'static str;

    /// Streams the events of one call; `None` when the service has no such
    /// method, so a caller can tell a typo from a call that failed.
    async fn invoke_json_stream(
        &self,
        method: &str,
        args: serde_json::Value,
        sink: JsonEventSink,
    ) -> Option<()>;
}
```

There is **one** entry point: every transport derives its answer from the events.
A unary transport calls `first_json`, which reads the first event and drops the
call — that cancellation is what makes an endless stream answerable, and it is
why `JsonOutcome::Nothing` still exists: a service may legitimately complete
without emitting any value, which a bare `null` could not be told apart from a
real `null` payload.

This trait is **implemented automatically** by the `#[service]` macro on each Proxy
type (via the [`ice-rpc-macros/src/codegen/json.rs`](ice-rpc-macros/src/codegen/json.rs:1)
module), **once per service**, whatever the JSON transport. The user never needs to
implement it manually — and neither does a gateway: the HTTP gateway and the
Node.js bridge both dispatch to this single view, so the two cannot drift apart.

### 13.3. URL and response format

| HTTP method | URL                                       | Parameters   | Example                                                                                                                                   |
| ----------- | ----------------------------------------- | ------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `GET`       | `/{service}/{method}?arg1=val1&arg2=val2` | Query string | `curl "http://localhost:8080/DatabaseService/get_user_age?name=Alice"`                                                                    |
| `POST`      | `/{service}/{method}`                     | JSON body    | `curl -X POST http://localhost:8080/DatabaseService/get_person -H 'Content-Type: application/json' -d '{"nom":"Dupont","prenom":"Jean"}'` |

**Success response :**

```json
{"status":"ok","data":{...}}
```

**Business error response :**

```json
{ "status": "error", "code": "E_BUSINESS", "error": "error message" }
```

**Invalid JSON body response (400) :**

```json
{
  "status": "error",
  "code": "E_INVALID_JSON",
  "error": "the request body is not valid JSON: …"
}
```

**Unknown service response (404) :**

```json
{
  "status": "error",
  "code": "E_UNKNOWN_SERVICE",
  "error": "Unknown service 'X'. No provider detected."
}
```

**Unknown method response (404) :**

```json
{
  "status": "error",
  "code": "E_UNKNOWN_METHOD",
  "error": "Unknown method 'X' for service 'Y'"
}
```

### 13.4. GET parameter conversion

The query strings are converted automatically to JSON with smart scalar interpretation :

| Raw value            | Inferred JSON type    |
| -------------------- | --------------------- |
| `"true"` / `"false"` | Boolean               |
| `"null"` / `"none"`  | Null                  |
| `"42"` / `"-1"`      | Integer               |
| `"3.14"`             | Floating-point number |
| `"Alice"`            | String                |

If a single parameter is present, its value is passed directly (no object). If several parameters are present, they are grouped into a JSON object `{"key1": val1, "key2": val2}`.

### 13.5. Origin security check

The trillium handler checks the HTTP `Origin` header to prevent unauthorized cross-origin requests :

- **Absent** : the request goes through (non-browser clients : curl, scripts, etc.)
- **Present** : the value must match `*.{domain}` or `{domain}` exactly
- **Non-conforming** : `403 Forbidden`

The allowed domain is configurable via the `ICE_HTTP_ALLOWED_ORIGIN` environment variable (default : `"my-domain.com"`). `HttpGatewayConfig::with_origin_policy` replaces that default with an explicit domain list (`OriginPolicy::AllowDomains`), accepts every origin (`AllowAny`), or leaves CORS to a reverse proxy (`Disabled`).

```bash
# Allow requests from example.com and *.example.com
export ICE_HTTP_ALLOWED_ORIGIN=example.com
```

The gateway also answers the browser preflight (`OPTIONS`) for an accepted
origin and echoes that origin in `Access-Control-Allow-Origin` (`Vary: Origin`),
so a page from an allowed origin can read the response and send a JSON `POST`.

### 13.6. HTTP gateway usage

The HTTP gateway is available via the **`http` feature flag** of the `ice-rpc` crate :

```toml
[dependencies]
ice-rpc = { features = ["tokio", "http-tokio"] }
```

**Full startup :**

```rust
#[ice_rpc::main(tokio)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Starts the HTTP gateway on port 8080 and blocks until Ctrl+C.
    // `#[ice_rpc::main]` handles the ice-rpc bootstrap and shutdown.
    ice_rpc::start_http_gateway!(8080, DatabaseServiceProxy, ConfigServiceProxy).await;

    Ok(())
}
```

**Key points :**

- [`start_http_gateway!`](ice-rpc/src/lib.rs:448) builds the `name → factory` mapping and starts the gateway
- The gateway consumes the other ice-rpc services of the process through the `ServiceLocator`
- The shutdown is graceful : the trillium server stops cleanly via [`global_cancel_token()`](ice-rpc/src/lib.rs)
- The logs display example URLs at startup

**Custom handlers and configuration :**

The gateway is a trillium handler, so a deployment can mount its own routes on the same listener through `ice_rpc::http`. A handler mounted **before** the gateway runs first (authentication, logging, rate limiting); one mounted **after** it only runs for a path the gateway declined, which is what `Unmatched::Decline` enables.

```rust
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

- A declined path bypasses the gateway's origin policy, so the handler that answers owns its CORS headers; a path the gateway serves always goes through the policy.
- `HttpGatewayConfig` also sets the bind address (`with_bind_address`) and whether `/_rpc/services` and `/_rpc/schema` are exposed (`with_introspection`).
- `ice_rpc::http` re-exports `trillium`, so a custom handler names the same version the gateway is built against.
- The Phoenix Channels gateway composes the same way: `ice_rpc::gateway_handler` returns one handler serving `{path}/websocket` to Phoenix and REST everywhere else — the socket path is routed first, so a handshake on any other path cannot upgrade — and `ice_rpc::http::serve_on(config.bind_address(), port, handler)` runs it on the address `ChannelsGatewayConfig` names.
- The unchanged path remains `start_http_gateway!` / `start_channels_gateway!`, whose behavior is exactly the default configuration.

### 13.7. Code generation — `impl JsonInvoker`

The [`#[service]`](ice-rpc-macros/src/codegen/json.rs:1) procedural macro generates the [`JsonInvoker`](ice-rpc/src/json.rs:176) implementation for each Proxy. It is emitted **once per service**, for `json` or `http`, and it names no transport. The generated code performs :

1. **Match on the method name** → branches to the corresponding RPC method
2. **JSON deserialization** → conversion of the parameters to the expected Rust types, reported as `JsonCallError::InvalidArgs` when they do not fit
3. **RPC call** → call of the method on the proxy (local or IPC depending on the mode)
4. **Streaming** → `ice_rpc::codegen::stream_json(call, sink)`: one event per value, with a business failure mapped onto `JsonStreamEvent::Failed`; a unary transport calls `first_json`, which takes the first event and cancels the rest

```
┌──────────────────────────────────────────────────────────────────┐
│            JsonInvoker GENERATION BY THE MACRO                   │
│                                                                  │
│  #[service("DatabaseService")]                                   │
│  pub trait DatabaseService {                                     │
│      async fn get_user_age(&self, name: String)                  │
│          -> Observable<i32, DatabaseError>;                      │
│      async fn get_person(&self, nom: String, prenom: String)     │
│          -> Observable<Person, DatabaseError>;                   │
│  }                                                               │
│                         │                                         │
│                         ▼                                         │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ Generated impl for DatabaseServiceProxy                      │  │
│  │                                                              │  │
│  │ impl JsonInvoker for DatabaseServiceProxy {                  │  │
│  │     fn service_name() -> "DatabaseService"                   │  │
│  │                                                              │  │
│  │     async fn invoke_json_stream(method, args, sink) {        │  │
│  │         match method {                                       │  │
│  │             "get_user_age" => {                              │  │
│  │                 let name: String = from_value(args)?;        │  │
│  │                 // one line: the loop lives in stream_json   │  │
│  │                 stream_json(self.get_user_age(name).await, sink)│
│  │             }                                                │  │
│  │             "get_person" => {                                │  │
│  │                 // multi-params : per-field extraction       │  │
│  │                 let nom: String = from_value(args["nom"])    │  │
│  │                 let prenom: String = from_value(args["prenom"])│  │
│  │                 ...                                          │  │
│  │             }                                                │  │
│  │             _ => None   // no such method: gateway 404       │  │
│  │         }                                                    │  │
│  │     }                                                        │  │
│  │ }                                                            │  │
│  └──────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────┘
```

### 13.8. Introspection

Two read-only routes describe the exposed surface without calling a service:

| Route                | Content                                                                    |
| -------------------- | -------------------------------------------------------------------------- |
| `GET /_rpc/services` | service names and their method names                                       |
| `GET /_rpc/schema`   | arguments, Rust types, success/error types, `oneway` and `streaming` flags |

```bash
curl http://localhost:8080/_rpc/services
curl http://localhost:8080/_rpc/schema
```

```json
{
  "protocol": 3,
  "services": [
    {
      "name": "DatabaseService",
      "methods": [
        {
          "name": "get_user_age",
          "args": [{ "name": "name", "type": "String" }],
          "returns": { "ok": "i32", "error": "DatabaseError" },
          "oneway": false,
          "streaming": true
        }
      ]
    }
  ]
}
```

The metadata is generated by [`#[service]`](ice-rpc-macros/src/codegen/json.rs:231)
from the trait declaration, so it cannot drift from the service. It describes
the Rust surface; it is not a JSON Schema validator. Both routes follow the same
`Origin`/CORS policy as the call routes and answer `405` on any verb other than
`GET`.

The same surface is available in Rust, without an HTTP round-trip. Each
`#[service]` submits its view into the link-time
[`JSON_VIEWS`](ice-rpc/src/json.rs:1) registry, and
[`ServiceLocator`](ice-rpc/src/locator.rs:1) reads it by `(service, method)`:

```rust,ignore
let locator = ice_rpc::ServiceLocator::global();

// The exact declaration: argument names and Rust types, success/error types.
let echo = locator
    .json_method("DatabaseService", "get_user_age")
    .expect("a linked method");

// A provider registered in this process answers in-process; without one, the
// linked view is a consumer and its first call waits for a provider.
let view = locator.json_view("DatabaseService").await.expect("a linked view");

// One call, routed by name: the first value, `Nothing` or `Accepted`.
let outcome = locator
    .invoke_json("DatabaseService", "get_user_age", json!({ "name": "Alice" }))
    .await;

// A `(service, method)` pair the locator cannot route is handed to the fallback
// method as one JSON string `{ "service", "method", "args" }`.
locator
    .set_json_fallback(Some(ice_rpc::json::JsonFallback::new(
        FallbackServiceProxy::SERVICE_NAME,
        "handle",
    )))
    .await;
```

This is what a generic gateway consumes: no `name → factory` list of its own,
and a service that is not linked into the binary is simply `None`. A provider
registered by `run_provider!` is cached as a **local** view, so `invoke_json`
calls it through `local_call_scoped` with no bus round-trip; a `ProviderJson`
host stays on IPC because its implementation lives in the JavaScript runtime.
A fallback that is configured but not linked is reported as `E_TRANSPORT`,
never confused with an unknown method.

A runnable case: the Phoenix Channels example also mounts the REST gateway, so
it serves the introspection routes on port `8080`.

```bash
cargo run -p ice-rpc --example channels-gateway-app --features tokio,channels-tokio
# in another terminal
curl -s http://127.0.0.1:8080/_rpc/services
curl -s http://127.0.0.1:8080/_rpc/schema
```

Both routes accept `service` and `method` filters:

```bash
curl -s 'http://127.0.0.1:8080/_rpc/services?service=GreeterService'
curl -s 'http://127.0.0.1:8080/_rpc/services?service=GreeterService&method=hello'
curl -s 'http://127.0.0.1:8080/_rpc/schema?service=GreeterService&method=hello'
```

A filtered `/services` returns the detailed `/schema` shape, because a list of
method names cannot describe the arguments. `method` requires `service`; an
empty value is a `400 E_INVALID_ARGS`, an unknown service or method is a
`404 E_UNKNOWN_SERVICE` / `E_UNKNOWN_METHOD`.

---

## 14. iceoryx2 configuration

`ice-rpc` does not configure iceoryx2 and never writes a config file. It reads
the configuration iceoryx2 resolves itself (`Config::global_config()`):
`./config/iceoryx2.toml` first, then the user config directory, then the global
config directory, and finally the compiled-in default.

No configuration file is required. On top of that effective configuration,
`ice-rpc` raises iceoryx2's conservative compiled-in port counts to the capacity
its channels need. The subscriber buffer and the publisher loan limit keep their
defaults: a full buffer is backpressure, not loss, and raising the loan limit is
an explicit throughput/memory trade-off.
A deployment that needs a shared, non-default root path, or more capacity,
provides a TOML file once; every process that discovers it then shares the same
configuration and the same shared-memory domain. `ice-rpc` only overrides the
dead-node cleanup policy locally, which changes the reaping behaviour but never
which entities are visible on the bus.

The `shm/` directory is created automatically by iceoryx2 for its shared-memory resources.

---

## 15. Consuming a response

A service method returns the observable directly (no `Result`), and a terminal
error travels in-band as `Event::Error(ObservableError<E>)`.

Every terminal and operator is an inherent method on the `Observable` (nothing to
import):

```rust
// First value only. `Complete`/closed → `ObservableError::Empty`,
// terminal error → `ObservableError::Business` or `ObservableError::Technical`.
let age = db.get_user_age("Alice".into()).await.first_value().await?;

// First matching value.
let age = db.get_user_age("Alice".into()).await
    .first_with(|v| *v > 0)
    .await?;

// Cancellable consumption: the token fires a terminal
// `RpcError::Cancelled`, surfaced by `first_value` as `ObservableError::Technical`.
let stream = db.get_user_age("Alice".into()).await.take_until(my_cancel_token);
let age = stream.first_value().await?;
```

Dropping a response stream whose call is still in flight is what makes the
cancellation **remote**: the consumer publishes an `EventKind::Cancel` carrying
the call's correlation id on the request channel, and the provider drops the
handler's future instead of letting it run to completion. The two cases are told
apart exactly — a call whose terminal event was read is released in silence, an
abandoned one is cancelled.

The implementation is what makes it effective, by reading **its own** token:

```rust,ignore
async fn generate_report(&self, id: String) -> Observable<Report, DbError> {
    let cancel = CallContext::cancellation().expect("a served call always has one");
    // The operator turns the token into the end of the response stream: the work
    // stops where the caller abandoned it, instead of after the last value.
    self.build_report(id).take_until(&cancel)
}
```

Cancellation is **cooperative**: it takes effect at an `await` point. A handler
that computes without ever yielding — and a Node.js handler, synchronous by
construction — is not interrupted mid-poll, and a blocking library called through
`spawn_blocking` only stops if it watches the token itself. On the provider side
the transport drops the **handler's** future, so a producer task the handler
offloaded its work to has to watch the token itself — which is exactly what the
example below does.

[`examples/remote_cancel.rs`](ice-rpc/examples/remote_cancel.rs) runs both halves,
in one process or in two, and the provider logs the line that proves the signal
arrived:

```bash
cargo run -p ice-rpc --example remote_cancel --features tokio
cargo run -p ice-rpc --example remote_cancel --features tokio -- provider
cargo run -p ice-rpc --example remote_cancel --features tokio -- consumer
```

---

## 16. Clean shutdown

```
┌──────────────────────────────────────────────────────────────────────┐
│                     SHUTDOWN — CRITICAL ORDER                         │
│                                                                      │
│  Ctrl+C (SIGINT) / SIGTERM                                            │
│    │                                                                  │
│    ▼                                                                  │
│  iceoryx2 owns the SIGINT/SIGTERM handler (init() selects the        │
│  HandleTerminationRequests mode) and the WaitSet reports it.         │
│                                                                      │
│  Both paths end in:                                                  │
│    │                                                                  │
│    ▼                                                                  │
│  request_shutdown()  -> logs and cancels both tokens                 │
│    → every transport dispatch thread observes is_cancelled()         │
│      and exits its loop                                              │
│    │                                                                  │
│    ▼                                                                  │
│  ServiceLocator::release_node().await                                │
│    → waits for the registered spawn_blocking JoinHandles             │
│      (via register_shutdown_handle)                                  │
│                                                                      │
│  ShutdownGuard (RAII) guarantees the cancellation on panic and on    │
│  the normal end of main.                                             │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Development

### Git hooks

The repository ships a versioned pre-commit hook in `.githooks/` that runs
`cargo fmt --all` and re-stages the reformatted Rust files, so a commit cannot
fail the CI _Format check_ step (`cargo fmt --all -- --check`). Enable it **once
per clone**:

```bash
scripts/install-git-hooks.sh
```

which only runs `git config core.hooksPath .githooks`. The hook is inert when no
Rust file is staged, and it re-stages **only** the files that were already staged,
so an unstaged edit is never swept into the commit. Undo with
`git config --unset core.hooksPath`.

---

## Release

The project version lives in a single place: the `[workspace.package]` section of the root `Cargo.toml`. Every Rust crate inherits it through `version.workspace = true` — `ice-rpc-nodejs`, the Node.js engine, included — and every inter-crate **dependency requirement** (`ice-rpc` → `ice-rpc-macros`, `ice-rpc-nodejs` → `ice-rpc`, an addon → `ice-rpc-nodejs`) is shared via `[workspace.dependencies]`. The Node.js gateway version (`gateway_nodejs/package.json` and `gateway_nodejs/package-lock.json`) is kept in sync by `cargo release` through `pre-release-replacements`.

### Prerequisites

- [`cargo-make`](https://github.com/sagiegurari/cargo-make) : `cargo install cargo-make`
- [`cargo-release`](https://github.com/crate-ci/cargo-release) : `cargo install cargo-release`
- [`git-cliff`](https://github.com/orhun/git-cliff) : `cargo install git-cliff --locked`
- a crates.io token (`cargo login`, or `CARGO_REGISTRY_TOKEN`)
- push access to the remote

The git working tree must be clean, and `main` must be exactly at `origin/main`, before running a release.

### One command

```bash
cargo make release                 # patch
cargo make release-minor
cargo make release-major

cargo make release-dry-run         # preview, no change
cargo make release-resume          # push + publish the tag already on HEAD
cargo make release-patch -- --yes  # skip the confirmation prompt
```

The task runs the same checks as CI (format, clippy, workspace tests, the gateway surface and its round trip), then regenerates the root `CHANGELOG.md` from the Conventional Commit history for the released tag and commits it, bumps the version, synchronizes `gateway_nodejs/package.json` and its lock file, creates the release commit and the tag, pushes the commit and the tag atomically, and publishes the crates in dependency order. It waits for each version to appear in the registry before publishing the crate that depends on it.

`release-resume` finishes a release that was bumped locally with `version-*`, or interrupted after the tag was created: it pushes the commit and the tag, then publishes the crates, without bumping again. If commits were added after the bump, `cargo make release-resume -- --retag` moves the tag onto `HEAD` first, so the pushed tag and the published source match.

`gateway_nodejs` is **not** published to npm: the reference addon stays in the repository, and an addon is built and published by whoever owns the services it serves. The `release-*` tasks force `workspace = false`, so cargo-make runs them once from the workspace root.

The `Publishing …` plan that `cargo release` prints is not an action: `--no-publish` skips the crates.io publication, and the members marked `publish = false` (`examples/common`, `ice-rpc-monitor`, `gateway_nodejs`, `ice-rpc-macros-tests`) are never published.

### Changelog

The root `CHANGELOG.md` is generated from the Conventional Commit history with
[`git-cliff`](https://github.com/orhun/git-cliff): the configuration lives in
`cliff.toml`, and `scripts/changelog.sh` writes the file. The release task calls
it for the tag being released and commits the result before `cargo release`, so
the tag carries its own section.

```bash
cargo make changelog          # regenerate CHANGELOG.md from the tag history
cargo make changelog-preview  # print the unreleased entries only
```

`chore(release)` and `docs(changelog)` commits are skipped; `chore(deps)`
updates are grouped under **Dependencies**.

### Manual equivalent

`version-patch`, `version-minor` and `version-major` keep the bump-only behaviour: they bump, commit and tag locally, without publish or push. The remaining steps, if driven by hand, are:

```bash
scripts/changelog.sh --tag vX.Y.Z   # regenerate the changelog for the next tag
git add CHANGELOG.md && git commit -m "docs(changelog): vX.Y.Z"

cargo release patch --workspace --no-publish --no-confirm --execute
cargo release patch --workspace --no-publish --no-confirm   # dry run

cargo login                       # once per machine
cargo publish -p ice-rpc-rx       # the reactive layer, without iceoryx2
cargo publish -p ice-rpc-macros
cargo publish -p ice-rpc
cargo publish -p ice-rpc-nodejs   # the Node.js engine addons build on

git push origin main
git push origin vX.Y.Z
```

Do **not** publish `gateway_nodejs` (the reference addon), `examples/common` or
`ice-rpc-macros-tests`. `gateway_nodejs` stays in the repository: an addon is built
and published by whoever owns the services it serves.

---

## 17. Out-of-band monitoring

[`ice-rpc-monitor`](ice-rpc-monitor/Readme.md) is a standalone workspace binary
that observes the traffic **without touching the hot path**: it attaches in
read-only mode to the iceoryx2 services a process already exposes
(`{channel}_req`, `{channel}_resp` and their `_notify` event services) and reads
the zero-copy `RpcHeader` only.

Two capture modes, because reading the payload is not free:

| Mode              | Reads/decodes the payload | Use case                                                           |
| ----------------- | ------------------------- | ------------------------------------------------------------------ |
| `stats` (default) | never                     | high throughput: counts, error kinds, exact latency, observer loss |
| `detail`          | yes (decoded)             | debugging at moderate throughput: the message content              |

Decoding is opt-in: building the service definitions with the `monitoring`
feature makes `#[service]` generate a `{Service}Decoder` per service and submit
it into a link-time registry (`ice_rpc::monitor::DECODERS`), which
`Decoders::linked()` reads back to render each message with the `Display`
implementation of the service types, or with their `Debug` implementation when
they have none. The observer maintains no list: the services it can decode are
the ones linked into its binary. See
[`ice-rpc-monitor`](ice-rpc-monitor/Readme.md#decoding-the-messages).

Beyond the bus traffic, the observer also inventories the **health of the
network**: nodes by liveness state, iceoryx2 services and their participants,
per-channel publishers/subscribers and capacity, optional per-process resources
(`process-metrics` feature) and a measured shared-memory footprint. The scan is
throttled (`--health-interval-ms`, `0` disables) and never reports a live node as
dead. See [`ice-rpc-monitor`](ice-rpc-monitor/Readme.md#health-of-the-network).

With `--live` (or `cargo make monitoring-live`) the console is redrawn in place —
like `top`, no scrolling — using the alternate screen buffer, with the most
recent decoded messages shown inside the frame. The mode disables itself when
stdout is not a terminal.

```bash
# Stats on every discovered channel, Prometheus endpoint on :9898.
cargo run -p ice-rpc-monitor

# Full capture (`--detail`) on one channel only, NDJSON trace stream to a file.
cargo run -p ice-rpc-monitor -- \
    --detail-channel DatabaseService --trace-sample-rate 1 --trace-file traces.ndjson

# Console example: live stats, plus the messages with --detail (--demo is standalone).
cargo run -p ice-rpc-monitor --example console-monitor -- --demo --detail
```

It is a **separate process**, so its cost never runs on the observed processes.
`iceoryx2` natively supports several subscribers per service, and because the
transport disables safe overflow
([§4.5](#45-tuning)), a saturated observer is skipped by the publisher instead of
blocking it; the loss is measured from `seq` holes rather than guessed.

The exact latency comes from the header timestamps
(`response.timestamp_ns - request.timestamp_ns`), and the real response kind
(`complete` / `error`) is stamped by the provider, so completion and error rates
are countable without decoding rkyv.
