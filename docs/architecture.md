# Architecture

Internal design of `ice-rpc`: how a call reaches a provider, what crosses the
shared memory, and how the process starts and stops. This is the detailed
counterpart of the root [Readme](../Readme.md); the user guide lives in
[`ice-rpc/Readme.md`](../ice-rpc/Readme.md).

## 1. Transport

### One channel per group of services

A **channel** is the unit of transport: one request channel, one response
channel and one dispatch thread. Services sharing a `group`
(`#[service("GetPerson", group = "db")]`) share them; `group` defaults to the
service name, i.e. one channel per service.

`group` also accepts a path to a `&'static str` constant
(`group = common::SHARED_CHANNEL`), so several crates can share a channel from
one declaration; every declaration then reads it back from `<Proxy>::GROUP`.

Each channel maps to four iceoryx2 services:

| iceoryx2 service        | Direction           | Contents                                               |
| ----------------------- | ------------------- | ------------------------------------------------------ |
| `{channel}_req`         | consumer → provider | `RpcHeader` in `user_header` + `rkyv(args)`            |
| `{channel}_resp`        | provider → consumer | `RpcHeader` in `user_header` + `rkyv(WireEvent<T, E>)` |
| `{channel}_req_notify`  | event               | wake-up signal for the provider                        |
| `{channel}_resp_notify` | event               | wake-up signal for the consumer                        |

Grouping makes the transport cost independent of the number of services:

|                                | 50 services, `G = N` | 50 services, `G = 7` | `G = 1` |
| ------------------------------ | -------------------- | -------------------- | ------- |
| iceoryx2 services              | 200                  | 28                   | 4       |
| Data segments                  | 100                  | 14                   | 2       |
| Dispatch threads (per process) | 50                   | 7                    | 1       |

### The dispatch thread is a router

The channel thread receives the requests and polls each handler once, on that
very thread. A handler that answers without yielding (a cache lookup, in-process
state) completes there; one that `await`s is detached at its first `Pending` and
becomes an independent task on the execution facade, so a `query_db` awaiting
100 ms does not hold back the next request of the same group.

The thread is also the channel's **publisher**, and the only one to publish
*in place*: a handler that answers during its inline poll publishes from it, one
that yielded publishes from whatever thread of the executor it resumed on. Both
properties are covered by tests:

- `ice-rpc-macros-tests/tests/dispatch_serialization.rs` — a fast call issued
  while a 400 ms call is in flight answers in ~300 µs;
- `ice-rpc-macros-tests/tests/dispatch_load.rs` — `N` concurrent calls that await
  30 ms each keep a latency of `1.01 × 30 ms` from `N = 1` to `N = 8`.

What the single thread still bounds is routing and publication throughput: a
service needing more than ~50k req/s belongs alone in its group (measured
ceiling: ~350k req/s per channel and thread).

**Why not iceoryx2's `request_response`?** It allocates one channel (and one
data segment) per request in flight, which caps the throughput far below what
the shared-memory bus can do. With pub/sub the ports are created once and every
call is a single loaned sample; correlating the responses by request id gives
the same call/response semantics for a fraction of the cost.

### Tuning

| Setting                              | Value        | Why                                                                                                                                                                                                                          |
| ------------------------------------ | ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `subscriber_max_buffer_size`         | 1 024        | one term of the memory budget of a channel (see `max_loaned_samples`)                                                                                                                                                        |
| `enable_safe_overflow`               | **false**    | enabled, a full subscriber buffer silently overwrites its oldest pending sample — losing a request that is never answered. Disabled, `send()` reports `0` delivered and [`publish_until_delivered`](../ice-rpc/src/transport/publish.rs:27) retries: overflow becomes backpressure instead of data loss |
| `initial_max_slice_len`              | 256          | `slice` memory per sample; larger payloads grow the segment                                                                                                                                                                  |
| `max_loaned_samples`                 | 1 024        | sizes the data segment of a publisher (`max_loaned_samples × ~400 B`): ~400 KB, against ~6.5 MB at the iceoryx2 default of 8 raised to 16 384 — untenable with dozens of services                                             |
| `max_publishers` / `max_subscribers` | 16           | a channel is shared: every consuming process publishes on it, every provider subscribes to it                                                                                                                                |
| `max_nodes`                          | 32           | processes that can open the same channel at once                                                                                                                                                                             |
| WaitSet wake-up                      | event-driven | data via the listener, cancellation via a `UserTrigger`; the wait is re-entered every 100 ms (`WAITSET_SIGNAL_POLL`), because a termination signal wakes one arbitrary thread and the flag is only read when the wait is entered |
| idle spin                            | 2 000 yields | the hot path stays at polling speed, the idle path blocks on the `WaitSet`                                                                                                                                                   |

## 2. Zero-copy header

Every sample carries an `RpcHeader`
([`ice_rpc::types::header`](../ice-rpc/src/types/header.rs)) in iceoryx2's
`user_header`: a plain `#[repr(C)] ZeroCopySend` struct copied in place by the
bus, so it costs no serialization and no allocation.

| Field                 | Type       | Contents                                                                                                              |
| --------------------- | ---------- | --------------------------------------------------------------------------------------------------------------------- |
| `correlation_id`      | `[u8; 8]`  | 32-bit process id ++ 32-bit counter; identifies one in-flight call                                                    |
| `timestamp_ns`        | `u64`      | emission time (ns since the Unix epoch), stamped by the emitter                                                       |
| `seq`                 | `u64`      | per-publisher, per-channel monotonic sample counter, read by the observer to count the samples it missed              |
| `trace_id`            | `[u8; 16]` | W3C trace id, shared by every hop of a call tree; zero when no trace is propagated                                    |
| `parent_span_id`      | `u64`      | W3C `parent-id`: the span of the caller, onto which the receiver parents its own span (never zero for a traced call)  |
| `span_id`             | `u64`      | W3C `span-id` of the hop that emitted the sample; unique per span and never zero                                      |
| `service_id`          | `u32`      | FNV-1a of the service name; selects the dispatcher inside a shared channel                                            |
| `method_id`           | `u32`      | FNV-1a of the exposed method name (the Rust name unless `#[name]` overrides it); selects the handler before decoding  |
| `traceparent_version` | `u8`       | W3C `traceparent` version byte (always `0`)                                                                           |
| `event_kind`          | `u8`       | `Request` / `Next` / `Complete` / `Error` / `RpcError` / `Cancel`                                                     |
| `protocol_version`    | `u16`      | framing version, validated by the provider                                                                            |
| `service_version`     | `u16`      | service API version, validated by the provider and echoed on the responses                                            |
| `flags`               | `u8`       | W3C trace flags (bit 0: sampled)                                                                                      |

The header is **72 bytes**: it shrank from 120 when `method_name` became a
4-byte `method_id`, and from 80 when the correlation id became a compact
eight-byte `pid ++ counter` token. Both its size and every field offset are
pinned by a unit test
([`the_header_layout_stays_bounded_and_aligned`](../ice-rpc/src/types/header.rs:544)):
iceoryx2 validates the `user_header` size when a service is opened, so every
process on a machine must be rebuilt together after a layout change. Staying
within the 128-byte `user_header` budget leaves room for more wire fields.

Notes on the fields:

- `event_kind` is a `u8` because `ZeroCopySend` is only derivable on structs;
  the enum lives in [`EventKind`](../ice-rpc/src/types/header.rs:45) and is
  converted with `as_u8()` / `from_u8()`. A response carries the real kind of its
  sample, so an observer counts completion and errors without decoding the
  payload.
- `Error` labels a **business** error, whose payload is the service's
  `WireEvent<T, E>`; `RpcError` labels a **transport-level** rejection — unknown
  method, unknown service, protocol or interface-version mismatch — whose payload
  is a bare `RpcError`. A rejection must be decodable **without** the service
  types, since the provider cannot name them for a method it does not have; that
  is what lets it answer such a call immediately instead of leaving the client to
  time out.
- `EventKind::Cancel` is a request-direction kind: it asks the provider to
  abandon the call named by the correlation id, so a cancellation needs neither
  an extra service nor an extra port. It is **not** terminal. `from_u8` being
  fail-closed, a provider from an older build reads it as `EventKind::Error`,
  logs an unexpected sample and ignores it — see
  [`wire-compat.md`](wire-compat.md).
- `service_id` is a `const fn` of the name
  ([`service_id_of`](../ice-rpc/src/types/header.rs:360)), so provider and
  consumer derive the **same** value with no coordination and no discovery; a
  collision between two services of a channel is detected when the channel is
  registered.
- The header carries **no emitter identity**: iceoryx2's native sample header
  already exposes the source `node_id` (hence the PID) and the unique
  `publisher_id`, which the transport re-exports as
  [`Emitter`](../ice-rpc/src/transport/monitor.rs:62). Duplicating it in the wire
  header would only risk a divergence, and the native `publisher_id` is a more
  robust key than a PID for scoping `seq` — it survives a PID reuse.
- The trace fields are the W3C `traceparent` contents, so an exporter can be
  wired without another wire field.

The monitoring fields make the header **self-describing for an out-of-band
observer** (`ice-rpc-monitor`): it subscribes to the same services, reads the
header without touching the rkyv payload, and derives an exact latency
(`response.timestamp_ns - request.timestamp_ns`) plus its own sample loss (`seq`
holes, scoped by the native `publisher_id`).

`NodeId` is the process PID (`std::process::id()`). It is no longer a routing
key (the service name is); it attributes a live iceoryx2 node to its process.

## 3. Payload encoding

The routing metadata travels in the `user_header`, so the payload holds the rkyv
bytes alone: `rkyv(args)` for a request, `rkyv(WireEvent<T, E>)` for a response.

**Zero-copy applies to the header and to reading a payload in place — not to the
payload itself.** A request and a response each cross the shared-memory boundary
**once**, and each crossing is a single `memcpy`. Every other step is either an
allocation (the deserialization) or a borrow — never a copy of the bytes.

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
    Note over Q: COPY 1 of 2 - the whole archive enters the sample,<br/>next to the 72-byte RpcHeader in user_header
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

| Step                   | Byte copy                         | What happens                                                                                                                                                                                                                                                                                                                                          |
| ---------------------- | --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Build the value        | none                              | the caller builds its owned args, or the service builds its return value. Not a transport cost                                                                                                                                                                                                                                                        |
| Encode                 | **no copy**, but serialization    | `rkyv` walks the value into a reusable `AlignedVec` with `to_bytes_in`. A request uses the **thread-local** [`REQUEST_SCRATCH`](../ice-rpc/src/transport/client/call.rs:291) — one allocation per thread, reused by every later call; a response uses the scratch [`observable_to_responses`](../ice-rpc/src/transport/bridge.rs:160) owns — one allocation per response stream |
| Publish                | **one copy of the whole payload** | [`try_publish`](../ice-rpc/src/transport/publish.rs:96) loans a sample and `write_from_slice`s the archive into it: this is where the bytes enter shared memory. The `RpcHeader` rides in the sample's `user_header`                                                                                                                                   |
| Deliver on the bus     | none                              | iceoryx2 makes the sample visible to its subscribers; the consumer receives a pointer to it                                                                                                                                                                                                                                                            |
| Decode                 | **none of the raw bytes**         | [`decode_aligned`](../ice-rpc/src/transport/wire.rs:91) sees a 16-byte-aligned payload and calls `rkyv::from_bytes` **on the sample**; the provider decodes a request straight from the received slice                                                                                                                                                  |
| Materialise            | **no copy**, but deserialization  | `from_bytes` validates in place and deserializes into an owned `T`: one allocation per variable field — a `malloc`, not a copy of the payload                                                                                                                                                                                                          |
| Decode, unaligned only | one copy                          | the fallback: a payload built by hand, or a buffer read outside the transport, is first copied into a 16-byte-aligned `AlignedVec`. The transport never takes that path itself                                                                                                                                                                         |

The sample is requested with `payload_alignment(Alignment::new(16))`, the
alignment `rkyv::to_bytes` produces, so a delivered payload is aligned by
construction and the in-place path is the one actually taken. The copy is kept
for callers that cannot promise that alignment, because `rkyv::from_bytes` fails
at runtime on a misaligned slice for any type whose alignment is greater than 1.

In one line: **zero-copy header, one copy into shared memory per direction,
serialized rkyv payload, alignment-safe decoding.**

The service-name limit is shared with `ice-rpc-macros`, which rejects a longer
name at compile time: `SERVICE_NAME_LEN` = 64, the limit of the `group`
parameter of `#[service]`. Method names have **no** limit: the header carries a
4-byte `method_id`.

### Stale iceoryx2 services

Changing the wire format (the header, the payload alignment,
`enable_safe_overflow`, the buffer sizes or port limits resolved from
`tuning.rs`) changes the service's static configuration, and iceoryx2 refuses to
open a service whose recorded configuration differs from the requested one. A
process killed while it holds a service can also leave a file without its shared
memory, which iceoryx2 tries to remove in an unbounded recursion and ends in
`thread has overflowed its stack`.

Both failures are reported as
[`RpcError::ProtocolMismatch`](../ice-rpc-rx/src/error.rs:20), deliberately
**not retryable** and whose message names the iceoryx2 variant and the remedy.

The procedure is documented once, in [`wire-compat.md`](wire-compat.md): stop
every process of the previous build, remove the iceoryx2 root path —
[`scripts/purge-iceoryx2-root.sh`](../scripts/purge-iceoryx2-root.sh) resolves it
per OS, shows what it holds and only removes it with `--yes` — then rebuild
everything and restart the provider first.

## 4. Complete flow of an RPC call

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

## 5. Lifecycle

### Topological sort

[`ServiceLocator::initialize_all()`](../ice-rpc/src/locator.rs:447) sorts the
services by the dependencies declared via
[`ServiceInit::dependencies()`](../ice-rpc/src/service_traits.rs:86) (Kahn's
algorithm):

- a dependency that is not registered locally is treated as **external**
  (provided by another process) and never blocks;
- a cycle falls back to the registration order.

### Provider startup

`ServiceLifecycle::init()` is called from `initialize_all()`:

1. `init_hook.on_init()` — application initialization (DB connection, config
   file…); returning `false` fails `initialize_all()`;
2. `dispatcher = Proxy::native_dispatcher(local_impl.clone())`;
3. `spawn_native_service(name, dispatcher, cancel_token)` — one background
   thread opens `{channel}_req` / `{channel}_resp`, blocks on the `WaitSet`
   attached to `{channel}_req_notify`, dispatches each request and publishes the
   responses.

A provider does not start its channel itself: it **registers** its dispatcher
during `on_init`, and the channel threads start at the end of
`ServiceLocator::initialize_all`. That ordering keeps the guarantee the consumer
relies on — _a subscriber exists_ means _the provider is ready_.

### Consumer startup

`ServiceLifecycle::init()` returns `true` (nothing to do). The ports are created
lazily on the **first** call:

1. `consumer_ports(service)` (cached per process) — `{channel}_req` publisher +
   notifier, `{channel}_resp` subscriber + listener, one response dispatch
   thread;
2. `cid = next_correlation_id()`;
3. `register_response_handler(cid, typed handler)`;
4. publish the request (header + payload) and notify.

### Provider and consumer inside the transport

- **Provider** — one thread per channel: spin briefly, then block on a `WaitSet`
  attached to its `_req_notify` `Listener` (only a `Listener` is attachable, not
  a `Subscriber`); drain `{channel}_req`, read `RpcHeader` from
  `sample.user_header()` and the rkyv payload from `&sample[..]`; pick the
  dispatcher registered under `header.service_id` (an unknown id is logged and
  dropped, never mis-routed); poll the handler once on this thread; publish each
  response on `{channel}_resp` with the request correlation id copied into the
  response header and a channel-wide `seq`, then notify the consumer.
- **Consumer** — one cached publisher and one dispatch thread per **channel**:
  `native_call(channel, service_id, method, payload)` builds an
  `RpcHeader::request`, keeps its `correlation_id`, registers a typed handler
  under it, publishes the request and notifies the provider; the dispatch thread
  drains `{channel}_resp` and routes each sample to the handler registered for
  its id (several services of the channel share it); a terminal `WireEvent`
  (`Complete` / `Error`) ends the stream — there is no per-call connection to
  close.

## 6. Smart Proxy (3 modes)

| Mode           | State                                                    | Call path                                          |
| -------------- | -------------------------------------------------------- | -------------------------------------------------- |
| `Provider`     | `local_impl: Arc<dyn Trait>`, optional `init_hook`       | direct local call, no serialization                |
| `Consumer`     | none                                                     | IPC call through the transport (rkyv)              |
| `ProviderJson` | none — delegates to the Node.js bridge (process-wide)    | IPC (rkyv) → `Value` tree → bridge → JavaScript    |

Constructors: `provide(impl)`, `provide_with_init(impl)`, `consume()`,
`provide_json()`.

In `ProviderJson` mode, `ServiceLifecycle::init()` starts a transport service
whose dispatcher bridges each RPC method to the JS host:

1. `deserialize_request_to_value(method, payload)` decodes the rkyv request into
   a `serde_json::Value`;
2. `ice_rpc::json::dispatch_json(…)` hands it to the registered `JsonDispatcher`
   and returns the stream of its events — each event becomes its own wire
   sample, so a method may answer several values;
3. `serialize_response_from_value(method, value)` encodes each event back into a
   rkyv `WireEvent` sample.

The `Value` is an **in-memory tree**, not JSON text: N-API converts it to V8
objects directly, so there is no `JSON.stringify` / `JSON.parse`. Its measured
cost and the decision not to move it into napi objects are documented in
[`nodejs-json-bridge-adr.md`](nodejs-json-bridge-adr.md).

`ice_rpc::json` holds an `Arc<dyn JsonDispatcher>` registered at startup
(`ice-rpc-nodejs` calls `set_json_dispatcher`), which avoids a circular
`common` → `ice-rpc-nodejs` dependency and lets any other host implement the
same trait.

The consumer half of a proxy delegates its methods through
`ice_rpc::codegen::serialize_and_call`, the provider half through
`local_call_scoped` (direct call, no serialization).

## 7. Node liveness, crash and restart

There is no registry: a consumer opens the service by name on the first call, so
addressing is entirely static. What remains is **liveness**:

- each process owns one iceoryx2 `Node`; the OS releases its monitoring file lock
  when the process dies, so `Node::list` stops reporting it;
- the native node monitoring exposes each node as `Alive` / `Dead`;
  `UniqueNodeId::pid()` maps a node back to its process — ice-rpc's `NodeId`;
- liveness is **pulled**, not polled: `alive_pids()` / `is_pid_alive()` run one
  `Node::list` on demand and answer for a given PID (conservatively — a failed
  scan counts as "alive");
- a single `Node::list` costs ~475–680 µs, so it is pulled when observed (e.g.
  by the monitor's health view) rather than ticked continuously;
- because a call re-opens its service on demand, a restarted provider is picked
  up by the next call — there is no discovery cache to invalidate and no
  connection state to repair.

What a caller observes:

- a call that fails while the provider is down surfaces as an in-stream
  `Event::Error(ObservableError::Technical(RpcError::TransportError(_)))`;
- once the provider restarts (same service name), the next call simply opens the
  service again and succeeds;
- an observer can see the node go away through `Node::list` / `is_pid_alive`,
  but recovery does not depend on it.

| Aspect             | Behaviour                                                                                                                                    |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| **Provider**       | The iceoryx2 `Node` created at init already holds the monitoring lock; no extra lock is acquired.                                            |
| **Clean shutdown** | `transport::release_shared_node()` drops the `Node` (releasing the lock), after the ports; a peer then stops seeing it.                      |
| **Read path**      | `is_pid_alive(pid)` runs one `Node::list` and reports whether that PID owns an `Alive` node. No background poller is started by the library. |
| **Failure policy** | Conservative: a failed or inconclusive scan reports the node as **alive**, never as a spurious death.                                        |

See [`ice-rpc-monitor/src/liveness.rs`](../ice-rpc-monitor/src/liveness.rs:1) for
the implementation,
[`ice-rpc/examples/node_liveness_probe.rs`](../ice-rpc/examples/node_liveness_probe.rs:1)
for the diagnostic harness, and
[`scripts/validate-node-liveness.sh`](../scripts/validate-node-liveness.sh:1)
for the automated validation (clean shutdown vs `SIGKILL`).

## 8. Clean shutdown

```
Ctrl+C (SIGINT) / SIGTERM
   │
   ├─ iceoryx2 owns the signal handler (init() selects
   │  HandleTerminationRequests) and the WaitSet reports it
   ▼
request_shutdown()  -> logs and cancels both tokens
   → every transport dispatch thread observes is_cancelled() and exits its loop
   ▼
ServiceLocator::release_node().await
   → waits for the registered spawn_blocking JoinHandles
     (via register_shutdown_handle)
```

`ShutdownGuard` (RAII) guarantees the cancellation on panic and on the normal
end of `main`.

## 9. Source map

```
ice-rpc-rx/                     ← reactive layer (no iceoryx2)
├── event.rs                    ← Event, ObservableError, Sender / Subscriber
├── stream.rs                   ← Observable (recv/next/collect), channel()
├── error.rs                    ← RpcError
├── creation.rs                 ← from(), of(), throw_error(), defer(), from_future()
├── subject.rs                  ← Subject (multicast, with replay)
├── subscribe.rs                ← Subscription, push-based consumption
├── transform/                  ← operators: map, filter, scan, delay, timeout, …
└── rt/                         ← execution facade + CancellationToken

ice-rpc/                        ← main crate (library + runtime)
├── transport/                  ← pub/sub transport: one request and one response
│   │                             channel per channel (group of services), correlated
│   │                             by the 8-byte id of the zero-copy header
│   ├── mod.rs                  ← aliases and re-exports of node, wire and channel config
│   ├── node.rs                 ← shared node, orphan sweep and cleanup
│   ├── wire.rs                 ← rkyv wire encoding and aligned decoding
│   ├── channel_config.rs       ← ChannelConfig, AllocationPolicy, declare_channel
│   ├── tuning.rs               ← protocol invariants + runtime tuning constants
│   ├── open.rs                 ← service opening + mismatch / stale-state diagnosis
│   ├── notify.rs               ← coalesced wake-up notifications
│   ├── waitset.rs              ← blocking wait (Notifier / Listener / WaitSet)
│   ├── pump.rs                 ← receive loop shared by both dispatch threads
│   ├── publish.rs              ← retrying publication (publish_until_delivered)
│   ├── bridge.rs               ← Observable → wire samples, ServiceDispatcher
│   ├── native_host.rs          ← native handler shared by every service
│   ├── json_host.rs            ← JSON host handler shared by every service
│   ├── monitor.rs              ← read-only observation surface (Emitter, monitor ports)
│   ├── client/                 ← request publication + response routing
│   │   ├── call.rs             ← blocking / async / one-way call entry points
│   │   ├── ports.rs            ← per-channel ports and their process-wide cache
│   │   └── dispatch.rs         ← response routing + remote Cancel of abandoned calls
│   └── server/                 ← channel creation and dispatch
│       ├── dispatch.rs         ← routes one request to its service dispatcher
│       ├── response.rs         ← response publication + in-flight calls a Cancel fires
│       └── registry.rs         ← deferred channel start during service initialization
├── types/                      ← RpcHeader, WireEvent, CallContext, NodeId, consts
├── monitor.rs                  ← ServiceDecoder, Decoders::linked (link-time registry)
├── http_gateway.rs / http.rs   ← HTTP REST gateway (trillium) + composition surface
├── http_gateway/               ← CORS, introspection and query/JSON parsing
├── channels_gateway/           ← Phoenix Channels gateway
├── gateway_registry.rs         ← lazy name → JSON view, shared by both gateways
├── locator.rs                  ← ServiceLocator (register/get + topological order)
├── service_traits.rs           ← ServiceLifecycle / ServiceConsumer / ServiceNamed / ServiceInit
├── global.rs / hash.rs / sync.rs / labels.rs / shutdown.rs
├── config.rs                   ← iceoryx2 effective configuration
├── interceptor.rs              ← optional before/after call hook
├── trace.rs                    ← propagation seam between a collector and the wire
├── codegen.rs                  ← internal facade for the generated code (doc-hidden)
└── json.rs                     ← the JSON contract: caller side + host side

ice-rpc-macros/                 ← procedural macros
├── lib.rs                      ← #[service], #[ice_rpc::main] and #[ice_rpc::payload] façade
├── payload.rs / service.rs     ← macro expansions and their tests
├── entry.rs / features.rs / model.rs / hash.rs
└── codegen/                    ← helpers, server, proxy, lifecycle, decoder, json, channel

ice-rpc-monitor/                ← out-of-band observer (library + CLI), read-only
├── collector.rs / correlate.rs / liveness.rs / loss.rs
├── health.rs / traces.rs / metrics/ / console.rs / prometheus.rs
└── cleanup.rs / shutdown.rs / config.rs

ice-rpc-nodejs/                 ← reusable Node.js engine (NAPI-RS)
├── macros.rs                   ← the gateway! macro: service table + N-API functions
├── bridge.rs                   ← JS dispatcher, pending-calls table
├── services.rs / consumer.rs   ← service table, consumer dispatch
├── napi_api.rs / state.rs / error.rs

gateway_nodejs/                 ← reference addon: names its services, no logic
examples/common/                ← example service definitions (not shipped)
```
