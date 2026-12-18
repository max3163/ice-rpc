# ice-rpc-rx

Reactive stream layer of [`ice-rpc`](../ice-rpc/Readme.md): the stream
vocabulary, the operators, the multicast primitive and the execution facade they
need.

This crate is the foundation `ice-rpc` builds on. It owns `Observable`, `Event`,
`ObservableError`, `RpcError` and the runtime-agnostic `rt` facade, and it knows
**nothing about the wire**: no framing, no serialization format, no iceoryx2.

## Why a separate crate

In Rust an inherent `impl` must live in the crate that defines the type, so the
operators can only follow `Observable`. Putting `Observable` here keeps the
operators as **inherent methods** — one stream type, no extension trait to
import, no wrapper, no `into_observable`.

It also lets the operators be tested without shared memory, and `ice-rpc`
re-exports every item under its historical path.

## Usage

As a consumer of `ice-rpc`, depend on `ice-rpc` and use `ice_rpc::Observable`:

```toml
[dependencies]
ice-rpc-rx = { version = "0.5", default-features = false }
```

```rust
use ice_rpc_rx::{from, Observable};

let stream: Observable<i32, String> = from([1, 2, 3]);
let doubled = stream.map(|v| v * 2);
```

## Operators

Every operator is an inherent method on `Observable`, so there is nothing to
import. Each method carries its semantics and a runnable example in the crate
documentation.

| ReactiveX category             | Operators                                                                                        |
| ------------------------------ | ------------------------------------------------------------------------------------------------ |
| Transforming                   | `map`, `map_err`, `scan`, `switch_map` (projection: an `Observable` or a `Future` producing one) |
| Filtering                      | `filter`, `take`, `distinct_until_changed`, `skip`, `first`, `first_with`                        |
| Combining                      | `merge`, `start_with`                                                                            |
| Conditional / Boolean          | `take_until`, `take_until_token`                                                                 |
| Error handling                 | `catch_error`, `retry_with`                                                                      |
| Utility                        | `tap`, `finalize`, `delay`, `timeout`                                                            |
| Terminals (they end the chain) | `collect`, `first_value`, `last_value`, `for_each`, `subscribe`, `subscribe_all`, `next`, `recv` |

A projection handed to `switch_map`, the right operand of `merge` and the
`notifier` of `take_until` accept an **`ObservableInput`**: either an
`Observable`, or a `Future` that produces one — the shape of an `async fn` client
call:

```rust
stream.switch_map(move |x| async move { proxy.get_other(x).await });
stream.merge(async move { proxy.watch().await });
stream.take_until(async move { proxy.stop_signal().await });
```

Two rules hold for every operator. It is **pull-based and lazy**: it only wraps
its source in a boxed stream, so there is no intermediate channel and no spawned
task, and nothing runs until a terminal consumes the pipeline. And it never drops
or reorders a terminal event, unless its own documentation says otherwise
(`catch_error`, `take`, `first`, `timeout`, `take_until`, `take_until_token`).

Only `map_err` and `catch_error` act on the **business** error; a technical
`RpcError` is fatal and travels untouched.

## Layout

| Module      | Contents                                                                                                          |
| ----------- | ----------------------------------------------------------------------------------------------------------------- |
| `event`     | `Event`, `ObservableError`, the producer-side `Sender`                                                            |
| `stream`    | `Observable`, `channel`, `unbounded_channel`                                                                      |
| `error`     | `RpcError`, the technical error of the whole stack                                                                |
| `creation`  | `from`, `of`, `throw_error`, `defer`, `from_future`, `ObservableInput`, `Observable::create`                      |
| `subject`   | `Subject`, the multicast source _(gated by `operators`)_                                                          |
| `subscribe` | `Subscription`, the cancellation handle — awaited to join the subscription (`sub.await`) _(gated by `operators`)_ |
| `transform` | the operators, carried by `Observable` _(gated by `operators`)_                                                   |
| `rt`        | execution facade (`spawn`, `Spawner`, `sleep`, `block_on`) and `CancellationToken`                                |

## Execution modes

| Feature              | `spawn`                                                                               | `sleep`              | blocking pool                     |
| -------------------- | ------------------------------------------------------------------------------------- | -------------------- | --------------------------------- |
| `rt-async` (default) | an `async-executor` instance this crate owns, on `available_parallelism()` OS threads | `futures-timer`      | `blocking`                        |
| `tokio`              | `tokio::spawn`                                                                        | `tokio::time::sleep` | tokio's pool                      |
| `smol`               | `smol::spawn` (the application's global executor)                                     | `smol::Timer`        | `smol::unblock`                   |
| `rt-none`            | _absent_ — no executor                                                                | _absent_ — no timer  | dedicated-thread `spawn_blocking` |

`ice-rpc` forwards its own features here, so the choice is made once, at the top
of the dependency tree. The modes are exclusive (`tokio` + `smol` is a compile
error) and selected by priority `tokio` > `smol` > `rt-async` > `rt-none`.
Cargo features being additive, enabling a mode leaves the fallback in the graph;
a build that carries one runtime only uses `default-features = false`.

`rt-none` is the **lightest** mode and the only one that pulls no async runtime
at all. It is the mode `ice-rpc`'s `client` feature selects, for a pure blocking
consumer. The reactive surface (operators, `Subject`, `Subscription`) is a
separate `operators` feature — on by default, off for the light client.

The modes are enforced by `cargo tree` assertions in CI, one per mode. See
[`docs/features.md`](../docs/features.md) for the valid combinations.

## License

Apache-2.0, like the rest of the workspace.
