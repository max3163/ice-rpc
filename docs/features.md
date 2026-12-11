# Feature matrix

Cargo features are additive, so a **binary** picks its shape with
`--no-default-features` and exactly one execution mode. This page is the single
table of combinations that are valid, and `cargo make features-matrix` proves
each row compiles on its own.

## Execution modes (mutually exclusive)

| Feature | Facade | Use it when |
|---|---|---|
| `rt-async` (default) | the crate's own executor on OS threads | no application runtime, or the blocking examples |
| `client` | `rt-none`: no pool, no async runtime | a pure blocking consumer; the lightest build |
| `tokio` | tokio only | the application already runs on tokio |
| `smol` | smol only, sharing the global executor | the application already runs on smol |

`tokio` + `smol` is a `compile_error!` in
`ice-rpc-rx/src/rt/mod.rs`: pick one facade. Enabling one mode does not remove
the other from the dependency graph, because Cargo features are additive; the
strict rows below use `--no-default-features`.

## Gateways (each carries its adapter)

A gateway without a runtime adapter cannot compile, so there is deliberately no
standalone `http` or `channels` feature: the adapter is part of the name.

| Feature | Mounts | Adapter |
|---|---|---|
| `http-threads` | REST gateway | trillium-smol on the fallback mode |
| `http-smol` | REST gateway | trillium-smol, sharing smol |
| `http-tokio` | REST gateway | trillium-tokio |
| `channels-threads` | Phoenix Channels + REST on the same listener | trillium-smol on the fallback mode |
| `channels-smol` | Phoenix Channels + REST on the same listener | trillium-smol, sharing smol |
| `channels-tokio` | Phoenix Channels + REST on the same listener | trillium-tokio |
| `full` | `http-tokio` + `channels-tokio` + `operators` | one complete tokio deployment |

## Orthogonal features

| Feature | Adds | Default |
|---|---|---|
| `operators` | the reactive operators, the `Subject` and the push-based `Subscription` | on |
| `json` | the JSON contract: converters, the `JsonInvoker` view and the `ProviderJson` mode | off |
| `monitoring` | the generated decoder and the link-time registry an out-of-band observer reads | off |
| `tracing` | one span per provider call, carrying the call's ids | off |

## Valid combinations

| Row | Command | Proves |
|---|---|---|
| default | `cargo build` | `rt-async` + `operators` |
| client | `cargo check -p ice-rpc --no-default-features --features client` | the lightest blocking consumer |
| REST, fallback mode | `cargo check -p ice-rpc --no-default-features --features http-threads` | a gateway on the crate's own executor |
| REST, smol | `cargo check -p ice-rpc --no-default-features --features http-smol` | a gateway sharing the application executor |
| REST, tokio | `cargo check -p ice-rpc --no-default-features --features http-tokio` | a gateway on tokio |
| Phoenix, fallback mode | `cargo check -p ice-rpc --no-default-features --features channels-threads` | both gateways on one listener |
| Phoenix, smol | `cargo check -p ice-rpc --no-default-features --features channels-smol` | both gateways, shared executor |
| Phoenix, tokio | `cargo check -p ice-rpc --no-default-features --features channels-tokio` | both gateways on tokio |
| full | `cargo check -p ice-rpc --no-default-features --features full` | the complete tokio deployment |
| reactive layer, tokio | `cargo test -p ice-rpc-rx --no-default-features --features tokio` | the facade alone, without the fallback |
| reactive layer, smol | `cargo test -p ice-rpc-rx --no-default-features --features smol` | the facade alone, without the fallback |

`cargo make features-matrix` runs these rows in one command.

## Invalid combinations

| Combination | Why it is refused |
|---|---|
| `tokio` + `smol` | two executors in one binary: `compile_error!` in `ice-rpc-rx::rt` |
| `http` (or `channels`) without adapter | no such feature exists: the gateway would not compile |
| `client` + a gateway | a gateway needs an execution mode that can spawn, which `rt-none` does not provide |
