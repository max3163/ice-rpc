# ice-rpc — Inter-Process Communication via iceoryx2

[![CI](https://github.com/max3163/ice-rpc/actions/workflows/ci.yml/badge.svg)](https://github.com/max3163/ice-rpc/actions/workflows/ci.yml)
[![Security](https://github.com/max3163/ice-rpc/actions/workflows/security.yml/badge.svg)](https://github.com/max3163/ice-rpc/actions/workflows/security.yml)
[![codecov](https://codecov.io/gh/max3163/ice-rpc/branch/main/graph/badge.svg)](https://codecov.io/gh/max3163/ice-rpc)
[![REUSE](https://api.reuse.software/badge/github.com/max3163/ice-rpc)](https://api.reuse.software/info/github.com/max3163/ice-rpc)
[![crates.io](https://img.shields.io/crates/v/ice-rpc.svg)](https://crates.io/crates/ice-rpc)
[![docs.rs](https://docs.rs/ice-rpc/badge.svg)](https://docs.rs/ice-rpc)

`ice-rpc` is a Rust RPC library built on [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2)
for inter-process communication through shared memory. A service is a plain Rust
trait annotated with `#[service]`; the procedural macro generates the whole IPC
code: request enum, proxy (provider / consumer / JSON host), dispatcher and
lifecycle.

The transport is iceoryx2's **publish/subscribe**: one request channel and one
response channel per group of services, correlated by an 8-byte request id.
The **header is zero-copy** (written and read in place), while the **payload is
rkyv-serialized**, copied once into the shared-memory sample per direction and
read in place on the receiving side.

## Features

| Feature                          | What it gives you                                                                                                                               |
| -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `#[service]` code generation     | Request enum, `Proxy` with `Provider` / `Consumer` / `ProviderJson` modes, native dispatcher, lifecycle                                        |
| Zero-copy IPC                    | 72-byte `RpcHeader` in the sample's `user_header`, rkyv payload, in-place decoding                                                              |
| Lazy proxies, topological init   | The consumer link opens on the first call; `dependencies()` only orders the services of the same process                                        |
| Crash-safe                       | No registry and no cache: a call re-opens its service by name, and liveness comes from iceoryx2's native node monitoring                        |
| Optional HTTP REST gateway       | `http-<mode>` features expose `/{service}/{method}`, plus `/_rpc/services` and `/_rpc/schema` introspection                                    |
| Optional Phoenix Channels        | `channels-<mode>` features mount a WebSocket gateway on the same trillium server (see [`phoenix-channels-gateway.md`](docs/phoenix-channels-gateway.md)) |
| Optional JSON view (`json`)      | `JsonInvoker` + rkyv ↔ `Value` converters, shared by the HTTP gateway and the Node.js bridge                                                     |
| Optional Node.js bridge          | [`ice-rpc-nodejs`](ice-rpc-nodejs/Readme.md) lets a Node.js process provide and consume services, business logic staying in JavaScript            |
| Optional monitoring (`monitoring`) | `#[service]` generates a decoder registered at link time, so [`ice-rpc-monitor`](ice-rpc-monitor/Readme.md) renders observed payloads in clear text |
| Optional tracing (`tracing`)     | One span per served call, carrying the caller's correlation and W3C trace ids                                                                   |

## Architecture at a glance

```
Consumer process                       Provider process
┌──────────────────┐                   ┌──────────────────┐
│ Proxy (Consumer) │  {channel}_req    │ dispatcher       │
│                  │ ────────────────► │                  │
│                  │  {channel}_resp   │                  │
│                  │ ◄──────────────── │                  │
└──────────────────┘                   └──────────────────┘
```

- Four iceoryx2 services per channel: `{channel}_req`, `{channel}_resp`, and
  the two `*_notify` wake-up events.
- One dispatch thread per channel, shared by the services of a `group`.
- `RpcHeader` (72 bytes, `#[repr(C)]`) carries correlation id, service id,
  method id, event kind, versions and the W3C trace ids; the payload holds the
  rkyv bytes alone.

The full design — tuning values, header layout, payload steps, lifecycle,
shutdown — is in [`docs/architecture.md`](docs/architecture.md).

## Workspace

| Crate                                     | Role                                                                 |
| ----------------------------------------- | -------------------------------------------------------------------- |
| [`ice-rpc`](ice-rpc/Readme.md)            | Main crate: transport, locator, gateways, interceptors               |
| [`ice-rpc-rx`](ice-rpc-rx/Readme.md)      | Reactive stream layer (`Observable`, operators, execution facade)    |
| [`ice-rpc-macros`](ice-rpc-macros/Readme.md) | Procedural macros: `#[service]`, `#[ice_rpc::payload]`, `#[ice_rpc::main]` |
| [`ice-rpc-monitor`](ice-rpc-monitor/Readme.md) | Out-of-band read-only observer (library + CLI)                  |
| [`ice-rpc-nodejs`](ice-rpc-nodejs/Readme.md) | Reusable Node.js engine (NAPI-RS)                               |
| [`gateway_nodejs`](gateway_nodejs/Readme.md) | Reference Node.js addon (not published)                         |
| `examples/common`                         | Example services shared by the examples (not published)              |

## Documentation

| Document                                                       | Content                                                   |
| -------------------------------------------------------------- | --------------------------------------------------------- |
| [`ice-rpc/Readme.md`](ice-rpc/Readme.md)                       | User guide: installation, quick start, API, gateways      |
| [`docs/architecture.md`](docs/architecture.md)                 | Internal design: transport, header, payload, lifecycle    |
| [`docs/features.md`](docs/features.md)                         | Valid Cargo feature combinations and what each proves     |
| [`docs/wire-compat.md`](docs/wire-compat.md)                   | Wire format changes and stale iceoryx2 services           |
| [`docs/phoenix-channels-gateway.md`](docs/phoenix-channels-gateway.md) | Phoenix Channels protocol, error codes, limits    |
| [`docs/nodejs-gateway-api-v3.md`](docs/nodejs-gateway-api-v3.md) | Node.js gateway contract: envelope, errors, lifecycle   |
| [`docs/nodejs-json-bridge-adr.md`](docs/nodejs-json-bridge-adr.md) | JSON bridge cost and design decisions                 |
| [`docs/adr-proptest.md`](docs/adr-proptest.md)                 | Property-based testing decisions                          |

## Quick start

```rust,ignore
use ice_rpc::{Observable, service};

#[ice_rpc::payload]
#[derive(Debug, Clone)]
pub enum GreeterError {
    EmptyName,
}

#[service("GreeterService")]
pub trait GreeterService {
    async fn hello(&self, name: String) -> Observable<String, GreeterError>;
}
```

A complete, runnable example — service, provider, consumer, in one file — lives
in [`examples/quickstart.rs`](ice-rpc/examples/quickstart.rs). The walkthrough
is [`ice-rpc/Readme.md#quick-start`](ice-rpc/Readme.md#quick-start):

```bash
cargo run -p ice-rpc --example quickstart --features tokio -- provider
cargo run -p ice-rpc --example quickstart --features tokio -- consumer
```

## Requirements

- Rust **1.98** or newer, declared as `rust-version` in the workspace manifest.
  The floor comes from `trillium-http` 1.8.x, reached only through the optional
  HTTP features; a dedicated CI job compiles the workspace and every optional
  feature on exactly that toolchain.
- The workspace enforces a shared lint baseline through `[workspace.lints]`:
  `unsafe_op_in_unsafe_fn`, `missing_docs`, `undocumented_unsafe_blocks`
  (every `unsafe` block carries a `// SAFETY:` justification) and `unwrap_used`
  (`unwrap` is banned in library code, since the release profile sets
  `panic = "abort"`).

## Development

Enable the versioned pre-commit hook once per clone (it runs `cargo fmt --all`
and re-stages the reformatted Rust files):

```bash
scripts/install-git-hooks.sh
```

Useful commands:

```bash
cargo make features-matrix       # prove every valid feature combination compiles
cargo make monitoring-demo-detail  # self-contained observer demo
cargo fmt --all
```

## Release

The version lives in `[workspace.package]` of the root `Cargo.toml`; every crate
inherits it, and the Node.js gateway version is synchronized by `cargo release`.
Prerequisites: `cargo-make`, `cargo-release`, `git-cliff`, a crates.io token.
The working tree must be clean and `main` at `origin/main`.

```bash
cargo make release                 # patch (also release-minor / release-major)
cargo make release-dry-run         # preview, no change
cargo make release-resume          # push + publish the tag already on HEAD
cargo make changelog               # regenerate CHANGELOG.md with git-cliff
```

The task runs the CI checks, regenerates `CHANGELOG.md`, bumps the version,
commits and tags, pushes, and publishes the crates in dependency order
(`ice-rpc-rx`, `ice-rpc-macros`, `ice-rpc`, `ice-rpc-nodejs`).
`gateway_nodejs`, `examples/common`, `ice-rpc-monitor` and `ice-rpc-macros-tests`
are never published.

## License

Apache-2.0
