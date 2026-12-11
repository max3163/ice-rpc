//! Reactive layer of ice-rpc: the stream vocabulary, the operators, the
//! multicast primitive and the execution facade they need.
//!
//! This crate is the foundation of `ice-rpc`. It owns [`Observable`], [`Event`],
//! [`ObservableError`] and [`RpcError`], and it knows **nothing about the wire**:
//! no framing, no serialization format, no transport. `ice-rpc` depends on it and
//! re-exports every item under its historical path, so a consumer of `ice-rpc`
//! sees one single stream type and imports nothing new.
//!
//! | Module | Contents |
//! |--------|----------|
//! | `event` | [`Event`], [`ObservableError`], the producer-side [`Sender`] and [`Subscriber`] |
//! | `stream` | [`Observable`] and the local [`channel`] constructors |
//! | `error` | [`RpcError`], the technical error of the whole stack |
//! | `creation` | [`from`], [`of`], [`throw_error`], [`defer`], [`from_future`], [`ObservableInput`], [`Observable::create`] |
//! | `subject` | [`Subject`], the multicast source |
//! | `subscribe` | [`Subscription`], the cancellation handle — and the `Future` awaited to join it |
//! | `transform` | the operators carried by [`Observable`] |
//! | [`rt`] | execution facade and [`CancellationToken`] |
//!
//! The operators are **inherent methods** on [`Observable`]: no extension trait to
//! import, one single stream type from the first operator to the last.
//!
//! ```rust,ignore
//! // `stream` is the native type returned by an ice-rpc service.
//! let stream: ice_rpc_rx::Observable<i32, String> = proxy.foo().await;
//!
//! let odds = stream.filter(|v| *v % 2 == 1).map(|v| v * 10).take(5);
//! let first = odds.first_value().await?;
//! ```
//!
//! - [`Observable`] — the operators (`map`, `filter`, `distinct_until_changed`,
//!   `map_err`, `scan`, `switch_map`, `take`, `skip`, `first`, `first_with`,
//!   `merge`, `start_with`, `tap`, `finalize`, `delay`, `timeout`, `catch_error`,
//!   `take_until`, `take_until_token`) and the
//!   terminals (`first_value`, `last_value`, `collect`, `for_each`, `subscribe`,
//!   `subscribe_all`, `next`, `recv`). Every operator is a pull-based
//!   combinator: no intermediate channel, no spawned task. Each has its own
//!   reference, with a runnable example, on [`Observable`].
//! - [`Subject`] — the push side: a multi-producer / multi-consumer multicast
//!   source. [`Subject::new`] multicasts to the current subscribers,
//!   [`Subject::replay`] also replays the last `n` values (and the terminal
//!   state) to late subscribers.
//! - `Observable::subscribe` / `Observable::subscribe_all` — push-based
//!   consumption through RxJS-style callbacks. [`Subscription`] is the
//!   cancellation handle **and** a `Future`: `sub.await` joins the subscription,
//!   the shape `JoinHandle` uses, while keeping the handle and
//!   [`unsubscribe`](Subscription::unsubscribe)ing it is how a caller stops a
//!   stream early.
//! - [`from`], [`of`], [`throw_error`] — channel-free local constructors;
//!   [`defer`] and [`from_future`] defer their work to the first poll, so a
//!   service call is only issued when someone consumes the stream.
//! - [`ObservableInput`] — the bridge a projection uses to accept **either** an
//!   `Observable` or a `Future` that produces one, so an `async fn` client call
//!   composes without an explicit [`defer`] (RxJS `ObservableInput`).
//!
//! ## Operators
//!
//! | ReactiveX category | Operators |
//! |---|---|
//! | Transforming | [`map`](Observable::map), [`map_err`](Observable::map_err), [`scan`](Observable::scan), [`switch_map`](Observable::switch_map) |
//! | Filtering | [`filter`](Observable::filter), [`take`](Observable::take), [`distinct_until_changed`](Observable::distinct_until_changed), [`skip`](Observable::skip), [`first`](Observable::first), [`first_with`](Observable::first_with) |
//! | Combining | [`merge`](Observable::merge), [`start_with`](Observable::start_with) |
//! | Conditional / Boolean | [`take_until`](Observable::take_until), [`take_until_token`](Observable::take_until_token) |
//! | Error handling | [`catch_error`](Observable::catch_error), [`retry_with`] |
//! | Utility | [`tap`](Observable::tap), [`finalize`](Observable::finalize), [`delay`](Observable::delay), [`timeout`](Observable::timeout) |
//! | Terminals (they end the chain) | [`collect`](Observable::collect), [`first_value`](Observable::first_value), [`last_value`](Observable::last_value), [`for_each`](Observable::for_each), [`subscribe`](Observable::subscribe), [`subscribe_all`](Observable::subscribe_all), [`next`](Observable::next), [`recv`](Observable::recv) |
//!
//! Two rules hold for every operator: it is **pull-based and lazy** (it only
//! wraps its source in a boxed stream — no intermediate channel, no spawned
//! task), and it never drops or reorders a terminal event unless its own
//! documentation says otherwise. Only [`map_err`](Observable::map_err) and
//! [`catch_error`](Observable::catch_error) act on the **business** error; a
//! technical [`RpcError`] is fatal and travels untouched.
//!
//! ## Normalization
//!
//! A source may carry a single response as an internal single-sample
//! optimization. [`Observable::recv`] normalizes it into `Next` followed by
//! `Complete`, so consuming code always observes a uniform stream of `Next`
//! values followed by a terminal event (`Complete` or `Error`).
//!
//! ## Timeouts
//!
//! [`Observable::timeout`] is a per-event **silence watchdog** on an
//! active stream, reset after every event.

#![cfg_attr(test, allow(clippy::unwrap_used))]
// test code may panic
// `expect` stays legal, but only where an invariant justifies it: every
// production site carries an `#[expect(..., reason = "…")]`, so the lint turns a
// new one into a warning instead of letting the policy rot.
#![cfg_attr(not(test), warn(clippy::expect_used))]

mod creation;
mod error;
mod event;
pub mod rt;
mod stream;
#[cfg(feature = "operators")]
mod subject;
#[cfg(feature = "operators")]
mod subscribe;
#[cfg(feature = "operators")]
mod transform;

// The reactive surface is gated behind `operators`, and so are its tests.
#[cfg(all(test, feature = "operators"))]
mod tests;

pub use creation::{ObservableInput, defer, from, from_future, of, throw_error};
pub use error::RpcError;
pub use event::{Event, ObservableError, Sender, Subscriber};
pub use rt::CancellationToken;
#[doc(hidden)]
pub use stream::CleanupAction;
pub use stream::{Observable, channel, unbounded_channel};
#[cfg(feature = "operators")]
pub use subject::Subject;
#[cfg(feature = "operators")]
pub use subscribe::Subscription;
#[cfg(feature = "operators")]
pub use transform::{RetryPolicy, retry_with};

/// Internal seam consumed by the code generated by `ice-rpc-macros`.
///
/// `#[doc(hidden)]`, and **not** part of the public API: these symbols are
/// semver-exempt for a consumer of `ice-rpc-rx`, but **not** for the codegen.
/// The canonical terminals live here rather than at the crate root, so the root
/// carries only what a developer writes by hand.
#[doc(hidden)]
pub mod codegen {
    pub use crate::stream::{collect_values, first_event};
}
