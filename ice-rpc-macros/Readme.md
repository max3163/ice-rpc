# ice-rpc-macros

Procedural macros for the [ice-rpc](https://crates.io/crates/ice-rpc) framework.

| Macro                          | Role                                                                                      |
| ------------------------------ | ----------------------------------------------------------------------------------------- |
| `#[service]` / `#[service("Name")]` | Generates Request, Proxy, Mode, native dispatcher and lifecycle implementations      |
| `#[payload]`                   | Supplies the rkyv derives (and `Debug`) a service payload needs, plus the `json` serde ones |
| `#[main]`                      | Wraps `main` with the ice-rpc bootstrap (init + runtime) and the clean shutdown           |

Normally you do not depend on this crate directly: `ice-rpc` re-exports the
three macros.

```rust,ignore
use ice_rpc::{service, Observable};

#[service("MyService")]
pub trait MyService: Send + Sync + 'static {
    async fn hello(&self, name: String) -> Observable<String, MyError>;
}
```

## Generated code

For a trait `DatabaseService` annotated with `#[service("DatabaseService")]`:

- `DatabaseServiceRequest` — rkyv-serializable enum (one variant per method);
- `DatabaseServiceProxy` — smart proxy supporting `Provider`, `Consumer` and
  `ProviderJson` modes;
- `DatabaseServiceMode` — the mode enum;
- `DatabaseServiceProxy::native_dispatcher` — the provider-side `ServiceDispatcher`;
- `ServiceLifecycle`, `ServiceNamed` and `ServiceInit` implementations;
- with `monitoring` only: `impl Display for DatabaseServiceRequest`, a
  `DatabaseServiceDecoder`, and its link-time registration into
  `ice_rpc::monitor::DECODERS`. Values render with their `Display` when they have
  one, with their `Debug` otherwise;
- with `json` only: `impl JsonInvoker` — the single view every JSON transport
  dispatches to (`invoke_json_stream`, one match table per service) — plus the
  rkyv ↔ `serde_json::Value` converters, the `ProviderJson` mode and its
  `provide_json()` constructor. The host half is reachable only from
  `provide_json()`, so the linker drops it in a binary that never builds such a
  proxy.

## Features

| Feature      | Default | Effect                                                                                                                                                                                                                                                                                                              |
| ------------ | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `monitoring` | off     | Also generate `impl Display for {Trait}Request`, the `{Trait}Decoder` implementing `ice_rpc::monitor::ServiceDecoder`, and its registration into `ice_rpc::monitor::DECODERS` — a `linkme` distributed slice the linker assembles, read back with `Decoders::linked()`. Arguments and return types only have to be `Debug`. |
| `json`       | off     | Also generate the JSON view of the service: `impl JsonInvoker`, the rkyv ↔ `serde_json::Value` converters, and the `ProviderJson` mode with its `provide_json()` constructor. Each service also submits a `JsonViewRegistration` into the link-time `ice_rpc::json::JSON_VIEWS` slice, so `ServiceLocator::json_view(name)` and `json_methods(name)` resolve the view by name. See [`docs/nodejs-json-bridge-adr.md`](../docs/nodejs-json-bridge-adr.md). |

Two switches, read in exactly one place: `Features::from_cfg`. Every generator
receives the set as a value, so a build that asks for nothing generates nothing
optional and the golden matrix is four combinations.

`#[payload]` reads the same set: with `json` on, it adds `Serialize` and
`Deserialize` to the item's derivations, through `ice_rpc::codegen::serde`. A
derivation already written on the item, or `#[payload(no_serde)]`, opts out.

**Always enable them through `ice-rpc`, never on this crate directly**
(`ice-rpc/json`, `ice-rpc/monitoring`): `Features::from_cfg` reads the features
of the build that compiles _this_ crate.

## Service parameters

`#[service]` accepts optional parameters, combinable in any order:

```rust,ignore
#[service("MyService", version = 1, group = "db", blocking)]
pub trait MyService: Send + Sync + 'static {
    async fn hello(&self, name: String) -> Observable<String, MyError>;
}

// The channel may also come from a constant shared by several crates.
#[service("OtherService", group = common::SHARED_CHANNEL)]
pub trait OtherService: Send + Sync + 'static {
    async fn hello(&self, name: String) -> Observable<String, MyError>;
}
```

| Parameter           | Type              | Default      | Description                                                                                                                                                                              |
| ------------------- | ----------------- | ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `version`           | integer           | `1`          | Service interface version carried in the RPC header. An incompatible peer is rejected with `RpcError::IncompatibleVersion`.                                                              |
| `group`             | string or `const` | service name | **Channel** shared with the other services of the same group: one request channel, one response channel and one dispatch thread. A `&'static str` constant path avoids repeating the literal. |
| `max_slice_len`     | integer           | `256`        | Initial slice length of the channel's publishers (a performance hint in `grow` mode, a hard cap in `fixed` mode).                                                                        |
| `allocation`        | `"grow"`/`"fixed"` | `"grow"`    | What happens when a payload exceeds `max_slice_len`.                                                                                                                                     |
| `max_loaned_samples` | integer          | `2`          | How many samples a publisher may loan in parallel.                                                                                                                                       |
| `blocking`          | flag              | off          | Generates a synchronous twin `{method}_blocking` of every method on the proxy.                                                                                                           |
| `no_tracing`        | flag              | off          | This service emits no `tracing` span of its own while the call context is still installed and propagated.                                                                                |
| `no_monitoring`     | flag              | off          | Its decoder is not submitted to the link-time registry and its channel is hidden from `discover_channels`.                                                                               |

Every service of a group must declare the same `max_slice_len` and `allocation`;
the first declaration wins.

The macro does not bound the response wait: use the `Observable` operators
(`timeout`, `take_until`).

## Method names

By default a method is keyed by its Rust name. A `#[name("…")]` attribute
overrides that **exposed** name — the key used on the wire (its FNV-1a id) and
in the JSON and monitoring surfaces — while the Rust method keeps its name:

```rust,ignore
#[service("ConfigService")]
pub trait ConfigService: Send + Sync + 'static {
    #[name("GetName")]
    async fn get(&self, key: String) -> Observable<String, ConfigError>;
}
```

Both `#[name("…")]` and `#[name = "…"]` are accepted. Two methods of one service
must not expose the same name.

## Validation

At expansion time, the macro validates:

- service name length (`<= 64` characters) and allowed characters (ASCII
  alphanumeric, `_`, `-`);
- the same rules for a `group` given as a literal; a constant path is checked
  during constant evaluation;
- the exposed method name: at most one `#[name(..)]` per method, never empty, no
  duplicate exposed name in one service;
- service name uniqueness (a duplicate logical name in the same binary is a
  compile-time error).

## Requirements

Nothing beyond `ice-rpc`: `#[payload]` points the rkyv derives at the re-exported
crate, and everything the expansion names (`log`, `serde`, `async-trait`)
resolves through `ice_rpc::codegen`.

## License

Apache-2.0
