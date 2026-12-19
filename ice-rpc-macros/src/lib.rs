//! Procedural macros for the ice-rpc framework.
//!
//! The `#[service]` macro is the single entry point. It automatically
//! generates the Proxy, Client, Server and the lifecycle code
//! for an RPC service trait.

#![cfg_attr(test, allow(clippy::unwrap_used))] // test code may panic
mod codegen;
mod entry;
mod features;
mod hash;
mod model;
mod payload;
mod service;

/// Golden comparison of the whole `#[service]` expansion.
#[cfg(test)]
mod golden_tests;

// Private: the public value lives in `ice-rpc` (`types/consts.rs`) and must stay
// identical. It caps the service/channel name; method names have no limit.
pub(crate) const SERVICE_NAME_LEN: usize = 64;

use proc_macro::TokenStream;

use crate::features::Features;
use crate::payload::expand_payload;
use crate::service::expand_service_with;

/// `#[service]` attribute macro: generates the Proxy, Client, Server, and the
/// lifecycle code for an RPC service trait.
///
/// # Parameters
///
/// `"LogicalName"`, `version`, `group`, `max_slice_len`, `max_loaned_samples`,
/// `allocation`, `blocking`, `no_tracing` and `no_monitoring`.
///
/// `no_tracing` opts **this service** out of emitting `tracing` spans while the
/// `tracing` feature of `ice-rpc` stays on: the call context is still installed
/// (so `CallContext::current()` keeps its identity, its correlation id and the
/// incoming W3C trace, and a call it emits keeps propagating), but the hop opens
/// no span — and never hands its incoming context to the collector, since that
/// adoption is consumed by the span of the hop.
///
/// `no_monitoring` opts **this service** out of the automatic observation while
/// the `monitoring` feature of `ice-rpc` stays on: its decoder is not submitted
/// to the link-time `DECODERS` registry, and its channel is submitted to
/// `HIDDEN_CHANNELS` so `discover_channels` skips it. The generated decoder
/// remains available for an explicit `register` on
/// `ice_rpc::monitor::Decoders` — only the automatic path is off. The opt-out is
/// at **channel** granularity: a service sharing a `group`
/// hides the whole channel, so the services that must stay observable need a
/// distinct group.
///
/// `max_slice_len` sizes the initial slice of the channel's publishers. It is a
/// property of the **channel** (the `group`), so every service of a group must
/// declare the same value; when omitted, the runtime default
/// (`DEFAULT_MAX_SLICE_LEN`, 256) applies.
///
/// `max_loaned_samples` caps how many samples a publisher may loan in parallel.
/// It is a throughput/memory trade-off: a larger value lets more calls be in
/// flight, but multiplies the size of a grown data segment. When omitted,
/// iceoryx2's default of 2 applies.
///
/// `allocation` controls what happens when a payload exceeds `max_slice_len`:
/// `"grow"` (the default) lets the publisher grow, so a larger message still
/// travels; `"fixed"` makes the initial slice length a hard cap and a larger
/// payload fails with an `RpcError`. Like `max_slice_len`, it is a property of
/// the **channel**, so every service of a group must declare the same value.
///
/// `group` names the **channel** a service shares with the others of its group.
/// It accepts a string literal (`group = "db"`) or a path to a `&'static str`
/// constant (`group = common::SHARED_CHANNEL`), so several crates can share one
/// channel without repeating the literal. A literal is validated while the macro
/// expands; a constant is validated during constant evaluation, so both forms
/// fail the build instead of the first iceoryx2 call. The resolved name stays
/// reachable as `{Trait}Proxy::GROUP`.
///
/// # Naming a method
///
/// By default a method is keyed by its Rust name (the `get` of `async fn get`).
/// A `#[name("…")]` attribute on the method overrides that key:
///
/// ```ignore
/// #[name("GetName")]
/// async fn get(&self, key: String) -> Observable<String, ConfigError>;
/// ```
///
/// The override drives the wire id (FNV-1a of the new name), the JSON surface
/// (`callService(service, "GetName", …)`) and the monitoring decoder, while the
/// Rust method keeps its own name. It is how a service follows another naming
/// convention (`PascalCase`, a versioned name carrying digits) without renaming
/// the method. Two methods of one service must not expose the same name.
///
/// # The return type decides the kind of call
///
/// - `async fn f(..) -> Observable<T, E>` is a **request/response** method: the
///   caller gets a stream, and the provider answers.
/// - `async fn f(..);` — **no return type** — is a **one-way** method: the call is
///   published once, nothing is answered, and no terminal event exists. The
///   generated caller is therefore synchronous and returns
///   `Result<bool, RpcError>`, where the `bool` says whether a subscriber took
///   the sample; the provider handler runs and emits nothing.
///
/// There is no marker attribute and no implicit shape: a value-producing body
/// cannot compile without its return type, so the two vocabularies cannot be
/// confused by mistake. An explicit `-> ()` is refused with both alternatives
/// named — drop the return type, or answer `Observable<(), E>`.
///
/// A one-way method is already synchronous, so the `blocking` parameter adds no
/// `{method}_blocking` twin for it.
///
/// Automatically injects the async-trait attribute
/// (`#[ice_rpc::codegen::async_trait::async_trait]`), `Send + Sync + 'static`
/// as supertraits, and generates:
/// - The `{Trait}Request` enum (rkyv-serializable)
/// - The `{Trait}Proxy` struct (Provider/Consumer smart node, plus the
///   `ProviderJson` mode when the `json` block is on), whose `Consumer` mode is
///   the IPC consumer and whose `native_dispatcher()` constructor builds the
///   provider-side `ServiceDispatcher`
/// - The `ServiceLifecycle`, `ServiceInit`, `ServiceNamed` implementations
/// - The optional blocks its features ask for: the observer decoder
///   (`monitoring`) and the JSON view (`json`) — the `impl JsonInvoker` every
///   JSON transport dispatches to, the rkyv ↔ `serde_json::Value` converters,
///   and the `ProviderJson` mode with its `provide_json()` constructor. They
///   follow the Cargo features of this crate, read in one place
///   (`Features::from_cfg`).
///
/// The JSON block is emitted whole whatever the deployment: the host half is
/// reachable only from `provide_json()`, so a binary that never calls it does not
/// link it. Splitting the block by feature would instead ask every crate that
/// declares a service to know which process will call it, which a service cannot.
#[proc_macro_attribute]
pub fn service(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_service_with(attr.into(), item.into(), Features::from_cfg()).into()
}

/// Bootstraps ice-rpc around an `async fn main`.
///
/// Generates a synchronous `fn main` that initializes ice-rpc, awaits the
/// annotated body, then shuts ice-rpc down — **even when the body returns early
/// via `?` or `return`**.
///
/// # Runtime
///
/// The macro bundles no runtime of its own; it only chooses how `main` is
/// driven:
/// - `#[ice_rpc::main]` → driven by `ice_rpc::rt::block_on`, which polls the
///   body on the calling thread. The body still runs on the execution facade
///   the crate is built with — `rt-async` (the default) provides the executor
///   and the timers, `smol` its own — so this is *not* a runtime-free mode;
/// - `#[ice_rpc::main(tokio)]` → a dedicated multi-thread tokio runtime;
/// - `#[ice_rpc::main(pollster::block_on)]` → any user-provided `fn(Future) -> T`;
/// - `#[ice_rpc::main(rt-none)]` → **no runtime at all**: the annotated function
///   is a plain synchronous `fn main`, the body runs blocking, and ice-rpc is
///   shut down with `shutdown_blocking` on the way out. This is the only mode
///   that pulls in no async runtime.
///
/// # Example (blocking main)
/// ```rust,ignore
/// #[ice_rpc::main(rt-none)]
/// fn main() {
///     let proxy = ice_rpc::locator()
///         .get_blocking::<MyServiceProxy>()
///         .expect("the locator builds the proxy");
///     let value = proxy.hello_blocking("Alice".into()).first_value_blocking();
/// }
/// ```
///
/// # Example Async main
/// ```rust,ignore
/// #[ice_rpc::main(tokio)]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let proxy = ice_rpc::locator().get::<MyServiceProxy>().await?;
///     // ...
///     Ok(())
/// }
/// ```
#[proc_macro_attribute]
pub fn main(attr: TokenStream, item: TokenStream) -> TokenStream {
    entry::expand_main(attr.into(), item.into())
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// `#[payload]` attribute macro: derives the traits an ice-rpc service payload
/// needs, **without the crate naming `rkyv`** — and without its author having to
/// ask for `Debug`.
///
/// Expands to the annotated item preceded by
/// `#[derive(ice_rpc::codegen::rkyv::Archive, ice_rpc::codegen::rkyv::Deserialize, ice_rpc::codegen::rkyv::Serialize)]`
/// and `#[rkyv(crate = ice_rpc::codegen::rkyv)]`. The second attribute is what makes
/// the dependency disappear: without it the rkyv derive expands against the
/// default `::rkyv` path, and the service crate would have to declare it.
///
/// # `Debug`
///
/// The generated derivation carries `Debug` as well, **unless the item derives
/// it already or opts out**. A payload type must be `Debug` to be observable: a
/// service built with the `monitoring` feature derives `Debug` on its generated
/// `{Trait}Request` enum, so an out-of-band observer can render the arguments.
/// Supplying the trait here turns a puzzling error on generated code into a
/// populated payload type.
///
/// It is never derived twice — that would be an `E0119`, two `impl Debug for X`.
/// An item whose own `#[derive(..)]` names `Debug`, whatever the spelling
/// (`std::fmt::Debug` included), keeps its derivation alone. A **hand-written
/// `impl Debug`** is invisible to an attribute macro, which only sees the item it
/// annotates, so such a type says so:
///
/// ```rust,ignore
/// #[ice_rpc::payload(no_debug)] // `impl Debug` is written by hand
/// pub struct Query {
///     pub key: String,
/// }
/// ```
///
/// `Display` is deliberately not part of the set: it is not derivable — there is
/// no `#[derive(Display)]` — and it has no canonical generated form. The
/// framework prefers a hand-written `Display` when the type has one, and falls
/// back to this `Debug` form otherwise.
///
/// # `Display`, for an error payload
///
/// `std::error::Error` requires `Debug` **and** `Display`, and `?` converts into
/// a `Box<dyn Error>` only through that trait: a payload used as a service error
/// therefore needs a `Display` as soon as it is propagated with `?` from a `main`
/// returning `Result<(), Box<dyn Error>>`. `Debug` comes from the macro; the
/// `Display` is asked for explicitly, because the *good* rendering — a sentence
/// rather than a field dump — is the one the author writes by hand and an
/// attribute macro cannot detect:
///
/// ```rust,ignore
/// #[ice_rpc::payload(display)] // `impl Display` delegating to `Debug`
/// pub enum MyError {
///     NotFound,
/// }
/// ```
///
/// The generated implementation is `Debug::fmt`, so it must not be combined with
/// a hand-written `impl Display` (an `E0119`), and `no_debug` is refused
/// alongside it, since the delegation would have nothing to render.
///
/// Any `#[derive(..)]`, doc comment or other attribute already on the item is
/// preserved — the generated derives are added in a **second** `#[derive(..)]`,
/// which the compiler merges with the item's own.
///
/// # serde
///
/// When the `json` block is compiled in (the `json` feature of `ice-rpc`, which
/// forwards to this crate), the macro also derives `Serialize` and `Deserialize`,
/// through `ice_rpc::codegen::serde`: the JSON converters read every argument and
/// response through them. Writing them by hand — and keeping them on the same
/// feature as the codegen — used to be the caller's job; it is now the macro's, so
/// the two cannot drift apart, and the service crate needs no `serde` dependency.
///
/// A `#[derive(serde::Serialize, serde::Deserialize)]` already on the item is left
/// alone (a second derivation of one trait is an `E0119`), as is an item that
/// carries its own `#[serde(crate = ..)]`. `no_serde` opts out for a type whose
/// implementations are hand-written, which an attribute macro cannot see.
///
/// # Recursive types
///
/// A type that contains itself cannot be derived without help: the deduced
/// bound `Vec<Tree>: Serialize<S>` requires `Tree: Serialize<S>`, and the
/// compiler overflows while evaluating the cycle. `recursive` generates the
/// three bounds rkyv needs and omits the deduced bound on every field whose
/// type mentions the item:
///
/// ```rust,ignore
/// #[ice_rpc::payload(recursive)]
/// pub enum LayoutNode {
///     Row { children: Vec<LayoutNode>, size: i32 },
///     Leaf { name: String },
/// }
/// ```
///
/// A field the analysis cannot see — a type alias, a qualified path, an
/// associated type, or one edge of a mutually recursive pair — is marked by
/// hand. The macro consumes the marker and emits `#[rkyv(omit_bounds)]`:
///
/// ```rust,ignore
/// #[ice_rpc::payload(recursive)]
/// pub struct Node {
///     #[ice_rpc(recursive)]
///     children: other::Children,
/// }
/// ```
///
/// Only direct recursion is detected automatically. A type alias hides the
/// self-reference, and a mutually recursive pair needs a marker on at least
/// one edge; in practice both types carry `recursive`, since each derives its
/// own bounds. A type defined in another crate cannot be annotated from this
/// one: wrap it locally or write the bounds by hand.
///
/// # Generic recursive types
///
/// For a generic item, `recursive` adds the rkyv bounds of every type
/// parameter (`Archive`, `Serialize`, `Deserialize`, `CheckBytes`). A generic
/// recursive field may only use the transparent wrappers `Vec`, `VecDeque`,
/// `Option`, `Box`, `Rc`, `Arc`, `Cow`, `PhantomData` and `Result`; a wrapper
/// with its own bounds (`HashMap`, `BTreeMap`, a custom container) is refused,
/// because omitting the field bound also removes `K: Hash + Eq` and
/// `K::Archived: Hash + Eq`, which the macro cannot guess. Write
/// `#[rkyv(omit_bounds)]` and the bounds by hand for that case.
///
/// An attribute the author already wrote wins: a manual `#[rkyv(omit_bounds)]`
/// is not duplicated, and a manual `#[rkyv(serialize_bounds(..))]`,
/// `deserialize_bounds` or `bytecheck` is left alone. A recursive field that
/// carries `#[rkyv(with = ..)]` is refused, since its wrapper bound would be
/// lost.
///
/// # Depth
///
/// `recursive` does not bound the depth of the value. Serialization,
/// validation and deserialization all recurse, so a very deep tree can exhaust
/// the stack; the provider must bound the shape it accepts before walking it.
/// The JSON reader has its own 128-level limit, and an externally tagged enum
/// costs two levels per node.
///
/// The wire shape is rkyv's: only where-clauses change, so a peer compiled
/// with hand-written bounds remains compatible.
///
/// Applies to a `struct` or an `enum` only, and refuses an item that already
/// carries an rkyv `crate` attribute, since this macro sets that attribute
/// itself.
///
/// ```rust,ignore
/// #[ice_rpc::payload] // rkyv derives + `Debug`
/// pub struct Query {
///     pub key: String,
/// }
/// ```
#[proc_macro_attribute]
pub fn payload(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_payload(attr.into(), item.into(), Features::from_cfg()).into()
}
