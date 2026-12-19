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

/// Golden comparison of the whole `#[service]` expansion.
#[cfg(test)]
mod golden_tests;

// Private: the public value lives in `ice-rpc` (`types/consts.rs`) and must stay
// identical. It caps the service/channel name; method names have no limit.
pub(crate) const SERVICE_NAME_LEN: usize = 64;

use proc_macro::TokenStream;
use quote::quote;
use syn::{Ident, ItemTrait, LitStr, Type};

use crate::features::Features;
use crate::model::{AllocationPolicy, ChannelName, ServiceAttr, ServiceModel};

use crate::codegen::{
    decoder::{DecoderGenInput, gen_decoder},
    json::{
        JsonGenInput, gen_json_invoker_impl, gen_json_provider_from_request_fn,
        gen_json_provider_from_response_fn, gen_json_provider_method,
    },
    lifecycle::{LifecycleGenInput, gen_lifecycle},
    proxy::{
        ProxyGenInput, ProxyMethodGenInput, ProxyOnewayGenInput, gen_proxy,
        gen_proxy_blocking_method, gen_proxy_method, gen_proxy_oneway_call,
        gen_proxy_oneway_method,
    },
    server::gen_native_dispatcher,
};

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

/// The body of [`service`], on `proc_macro2` tokens so that it stays testable.
///
/// A `proc_macro::TokenStream` cannot be built outside an actual expansion, so
/// everything below the wrapper is written on the `proc_macro2` type: it is what
/// lets the golden test in `tests/golden` expand a trait and read the result.
/// `entry::expand_main` uses the same indirection.
///
/// `features` is the only thing that decides what is generated: no generator
/// reads a Cargo feature, so the same call with the same set produces the same
/// expansion in every build.
fn expand_service_with(
    attr: proc_macro2::TokenStream,
    item: proc_macro2::TokenStream,
    features: Features,
) -> proc_macro2::TokenStream {
    let service_attr = match syn::parse2::<ServiceAttr>(attr) {
        Ok(service_attr) => service_attr,
        Err(e) => return e.to_compile_error(),
    };
    let mut input_trait = match syn::parse2::<ItemTrait>(item) {
        Ok(input_trait) => input_trait,
        Err(e) => return e.to_compile_error(),
    };

    // Read and validated once by the model; every generator works from it, so none
    // can accept a signature another one refused. This runs before the trait is
    // rewritten, because the model consumes the per-method `#[name(..)]` override.
    let model = match ServiceModel::read(&service_attr, &input_trait) {
        Ok(model) => model,
        Err(e) => return e.to_compile_error(),
    };

    inject_trait_requirements(&mut input_trait);
    // The override is consumed; leaving it would reach the compiler as an unknown
    // attribute once the trait is re-emitted.
    strip_method_name_attrs(&mut input_trait);

    // Whether every method gets a synchronous twin, on client and proxy.
    let blocking = service_attr.blocking;
    // Whether this service opts out of emitting spans, wherever it is served.
    let no_tracing = service_attr.no_tracing;
    // Whether this service opts out of the automatic observation.
    let no_monitoring = service_attr.no_monitoring;

    let trait_name = &model.trait_name;
    let visibility = &model.visibility;
    let logical_name_lit = model.logical_name.clone();
    // Tokens, not a literal: the channel may be a path to a shared constant.
    let group = model.group.to_tokens();
    let service_version = model.service_version;

    // The default lives in `ice-rpc` (`DEFAULT_MAX_SLICE_LEN`), so the two crates
    // cannot drift apart.
    let max_slice_len = match model.max_slice_len {
        Some(value) => quote! { #value },
        None => quote! { ice_rpc::codegen::DEFAULT_MAX_SLICE_LEN },
    };
    // Same rule for the loan limit: absent from the attribute, it stays at
    // iceoryx2's default instead of silently hiding the channel's bottleneck.
    let max_loaned_samples = match model.max_loaned_samples {
        Some(value) => quote! { #value },
        None => quote! { ice_rpc::codegen::DEFAULT_MAX_LOANED_SAMPLES },
    };
    // The default lives in `ice-rpc` too: the channel grows unless the service
    // explicitly asks for a fixed slice.
    let allocation_policy = match model.allocation {
        AllocationPolicy::Grow => quote! { ice_rpc::codegen::AllocationPolicy::Grow },
        AllocationPolicy::Fixed => quote! { ice_rpc::codegen::AllocationPolicy::Fixed },
    };

    let req_enum_name = &model.req_enum_name;
    let proxy_name = &model.proxy_name;
    let mode_name = &model.mode_name;
    let init_default_name = &model.init_default_name;

    // Declared once and read by both the client call and the provider registration,
    // so the interface version can neither be dropped nor drift.
    let service_ref = quote! { <#proxy_name>::SERVICE };
    // Next to the identity: a span shows the name, the header only carries its hash.
    let service_name = quote! { <#proxy_name>::SERVICE_NAME };

    // The method ids come from the model, which hashed each name with the macro's
    // own copy of FNV-1a (see `hash.rs`) to refuse a collision while reading the
    // trait. These assertions pin that copy to the runtime one, which stays the
    // authority for observers and hand-written callers: a drift would leave a
    // method the transport routes nameless to the observer, and only a build-time
    // check can catch it before that happens in production.
    let method_id_checks = model.methods.iter().map(|method| {
        // The id hashes the exposed name, so the assertion must use the same
        // string `#[name(..)]` may have changed.
        let name = LitStr::new(&method.wire_name, method.fn_name.span());
        let id = method.method_id;
        let message = LitStr::new(
            &format!(
                "ice-rpc: the macro and ice_rpc::codegen::method_id_of disagree on the id of \
                 `{}`; the two FNV-1a implementations must stay identical",
                method.fn_name
            ),
            method.fn_name.span(),
        );
        quote! {
            const _: () = ::core::assert!(
                #id == ice_rpc::codegen::method_id_of(#name),
                #message
            );
        }
    });

    let mut req_variants = Vec::new();
    let mut proxy_blocking_methods = Vec::new();
    let mut proxy_oneway_calls = Vec::new();
    let mut json_provider_methods = Vec::new();
    let mut node_methods = Vec::new();

    // One pass over the model; the discriminant is the position in the trait.
    for (discriminant, method) in model.numbered_methods() {
        let var_name = &method.var_name;
        let arg_names: Vec<&Ident> = method.arg_names.iter().collect();
        let arg_types: Vec<&Type> = method.arg_types.iter().collect();

        // Carries the arguments of every method, one-way ones included.
        req_variants.push(quote! {
            #var_name { #(#arg_names: #arg_types),* } = #discriminant
        });

        if method.oneway {
            let proxy_oneway_input = ProxyOnewayGenInput {
                method,
                req_enum_name,
                group: &group,
                mode_name,
                visibility,
                json_provider: features.json,
                service_ref: &service_ref,
            };
            node_methods.push(gen_proxy_oneway_method(&proxy_oneway_input));
            proxy_oneway_calls.push(gen_proxy_oneway_call(&proxy_oneway_input));
            // Already synchronous: no `{method}_blocking` twin.
        } else {
            let proxy_method_input = ProxyMethodGenInput {
                method,
                req_enum_name,
                group: &group,
                mode_name,
                service_ref: &service_ref,
                service_name: &service_name,
                visibility,
                json_provider: features.json,
                no_tracing,
            };
            node_methods.push(gen_proxy_method(&proxy_method_input));
            if blocking {
                proxy_blocking_methods.push(gen_proxy_blocking_method(&proxy_method_input));
            }
        }

        // JSON host side only: a build that merely consumes JSON must not carry them.
        if features.json {
            json_provider_methods.push(gen_json_provider_method(proxy_name, method, no_tracing));
        }
    }

    let native_dispatcher = gen_native_dispatcher(
        proxy_name,
        trait_name,
        req_enum_name,
        &model.methods,
        no_tracing,
        &service_ref,
    );

    let proxy_input = ProxyGenInput {
        trait_name,
        visibility,
        proxy_name,
        mode_name,
        init_default_name,
        logical_name_lit: &logical_name_lit,
        group: &group,
        max_slice_len: &max_slice_len,
        max_loaned_samples: &max_loaned_samples,
        allocation_policy: &allocation_policy,
        service_ref: &service_ref,
        node_methods: &node_methods,
        blocking_methods: &proxy_blocking_methods,
        oneway_calls: &proxy_oneway_calls,
        json_provider: features.json,
        json_provider_methods: &json_provider_methods,
    };
    let proxy_output = gen_proxy(&proxy_input);

    let lifecycle_input = LifecycleGenInput {
        trait_name,
        proxy_name,
        mode_name,
        logical_name_lit: &logical_name_lit,
        service_version,
        group: &group,
        max_slice_len: &max_slice_len,
        max_loaned_samples: &max_loaned_samples,
        allocation_policy: &allocation_policy,
        json_provider: features.json,
    };
    let lifecycle_output = gen_lifecycle(&lifecycle_input);

    // The three optional blocks: inputs always built, only the generator call is
    // skipped, so nothing can drift into "declared but unused".
    let json_input = JsonGenInput {
        visibility,
        proxy_name,
        req_enum_name,
        methods: &model.methods,
    };
    // Provider-side converters, reached only by `provide_json()`.
    let (json_provider_from_request, json_provider_from_response) = if features.json {
        (
            gen_json_provider_from_request_fn(&json_input),
            gen_json_provider_from_response_fn(&json_input),
        )
    } else {
        (quote! {}, quote! {})
    };

    // One JSON view per service, whatever the transport: neither gateway carries
    // generated code of its own. The reading policy travels as an argument.
    let json_invoker = if features.json {
        gen_json_invoker_impl(&json_input)
    } else {
        quote! {}
    };

    // Opt-in `monitoring` decoding: the only part forcing `Display` on every type.
    let decoder_output = if features.monitoring {
        let decoder_name = Ident::new(&format!("{trait_name}Decoder"), trait_name.span());
        // `no_monitoring` keeps the decoder but hides its channel from automatic
        // discovery; the channel is the `group`, resolved to the logical name when
        // the service declares none.
        let hidden_channel = no_monitoring.then_some(&group);
        let decoder_input = DecoderGenInput {
            visibility,
            trait_name,
            req_enum_name,
            decoder_name: &decoder_name,
            logical_name_lit: logical_name_lit.as_str(),
            methods: &model.methods,
            hidden_channel,
        };
        gen_decoder(&decoder_input)
    } else {
        quote! {}
    };

    // A channel named by a shared constant cannot be validated while the macro
    // expands: the value is read during constant evaluation, so an invalid name
    // still fails the build instead of the first iceoryx2 call. A literal was
    // already validated by the model, and checking it twice would only cost a
    // second, differently worded error.
    let channel_name_check = match &model.group {
        ChannelName::Path(path) => quote! {
            const _: () = ice_rpc::codegen::const_ensure_channel_name(#path);
        },
        ChannelName::Literal(_) => quote! {},
    };

    // Unique symbol: a name collision fails at link time.
    let collision_symbol = syn::Ident::new(
        &format!("__ICE_RPC_SVC_{}", logical_name_lit.replace('-', "_")),
        proc_macro2::Span::call_site(),
    );

    let generated = quote! {
        #[repr(u8)]
        // Named through the re-export, so no service crate needs `rkyv`.
        #[derive(ice_rpc::codegen::rkyv::Archive, ice_rpc::codegen::rkyv::Deserialize, ice_rpc::codegen::rkyv::Serialize, Debug)]
        #[rkyv(crate = ice_rpc::codegen::rkyv)]
        #visibility enum #req_enum_name { #(#req_variants),* }

        impl #proxy_name {
            /// Identity of this service contract: its id inside the channel and
            /// its interface version, declared once and shared by the generated
            /// client and provider so the version cannot be lost between them.
            #visibility const SERVICE: ice_rpc::codegen::ServiceRef =
                ice_rpc::codegen::ServiceRef::new(
                    ice_rpc::codegen::service_id_of(#logical_name_lit),
                    #service_version,
                );
        }

        // One per method: the emitted id must be the one the runtime derives.
        #(#method_id_checks)*

        #native_dispatcher

        #proxy_output

        #lifecycle_output

        #json_provider_from_request
        #json_provider_from_response
        #json_invoker

        #decoder_output

        #channel_name_check

        #[doc(hidden)]
        #[unsafe(no_mangle)]
        static #collision_symbol: u8 = 0;
    };

    // Generated wrappers must not trip the consumer's `missing_docs` lint.
    let generated = codegen::helpers::allow_missing_docs(generated);

    let expanded = quote! {
        #[allow(unexpected_cfgs)]
        #input_trait

        #generated
    };

    expanded
}

/// The injected path is `ice_rpc::codegen::async_trait::async_trait`, not the bare
/// `async_trait`, so the service crate needs no `async-trait` dependency. A trait
/// that already names the attribute — either spelling — is left untouched: the
/// detection reads the last path segment, so `#[async_trait::async_trait]` and
/// `#[ice_rpc::async_trait]` are both recognized.
fn inject_trait_requirements(input_trait: &mut ItemTrait) {
    let already_annotated = input_trait.attrs.iter().any(|attr| {
        attr.path()
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "async_trait")
    });
    if !already_annotated {
        input_trait
            .attrs
            .push(syn::parse_quote! { #[ice_rpc::codegen::async_trait::async_trait] });
    }

    // Compared as rendered tokens: a path-qualified `Send` counts as missing.
    let present: Vec<String> = input_trait
        .supertraits
        .iter()
        .map(|bound| quote!(#bound).to_string())
        .collect();

    for required in [quote!(Send), quote!(Sync), quote!('static)] {
        if !present.contains(&required.to_string()) {
            input_trait.supertraits.push(syn::parse_quote!(#required));
        }
    }
}

/// Removes the per-method `#[name(..)]` overrides from a trait before it is
/// re-emitted.
///
/// `#[name("…")]` is consumed by [`ServiceModel::read`] to choose the exposed
/// name; it is not a real Rust attribute, so it must not reach the compiler once
/// the trait is re-emitted. Only methods are visited: the override lives there.
pub(crate) fn strip_method_name_attrs(input_trait: &mut ItemTrait) {
    for item in &mut input_trait.items {
        if let syn::TraitItem::Fn(method) = item {
            method.attrs.retain(|attr| !attr.path().is_ident("name"));
        }
    }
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

/// Options of [`payload`], read from the attribute's argument list.
#[derive(Default)]
struct PayloadOptions {
    /// `no_debug`: never add the `Debug` derivation. For a type whose `Debug` is
    /// written by hand — an `impl` an attribute macro cannot see — or one that
    /// must stay free of the trait.
    no_debug: bool,
    /// `display`: additionally generate `impl Display`, delegating to `Debug`.
    /// For an error payload that is propagated with `?` into a `Box<dyn Error>`,
    /// which needs the trait.
    display: bool,
    /// `no_serde`: never add the `Serialize` / `Deserialize` derivations. Same
    /// reason as `no_debug`: a hand-written impl is invisible to an attribute
    /// macro, and a second one is an `E0119`.
    no_serde: bool,
    /// `recursive`: generate the rkyv bounds a self-referential type needs, and
    /// omit the deduced bound on its recursive fields. Without it, rkyv's derive
    /// overflows while evaluating `Vec<T>: Serialize<S>` for a field of type
    /// `Vec<T>` inside `T` itself.
    recursive: bool,
}

impl syn::parse::Parse for PayloadOptions {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let mut options = Self::default();
        while !input.is_empty() {
            let ident: Ident = input.parse()?;
            if ident == "no_debug" {
                options.no_debug = true;
            } else if ident == "display" {
                options.display = true;
            } else if ident == "no_serde" {
                options.no_serde = true;
            } else if ident == "recursive" {
                options.recursive = true;
            } else {
                return Err(syn::Error::new(
                    ident.span(),
                    format!("unknown parameter `{ident}` for #[ice_rpc::payload]"),
                ));
            }
            if input.is_empty() {
                break;
            }
            input.parse::<syn::Token![,]>()?;
        }
        Ok(options)
    }
}

/// Body of [`payload`], kept on `proc_macro2` so a unit test can call it: a
/// `#[proc_macro_attribute]` function is only invocable from the compiler.
fn expand_payload(
    attr: proc_macro2::TokenStream,
    item: proc_macro2::TokenStream,
    features: Features,
) -> proc_macro2::TokenStream {
    let options = match syn::parse2::<PayloadOptions>(attr) {
        Ok(options) => options,
        Err(error) => return error.to_compile_error(),
    };

    let mut parsed = match syn::parse2::<syn::Item>(item) {
        Ok(parsed) => parsed,
        Err(error) => return error.to_compile_error(),
    };

    // Whatever the item carries: `struct` and `enum` hold the same fields. The
    // attributes, identifier and generics are cloned because the item itself is
    // mutated when `recursive` marks the recursive fields.
    let (item_attrs, item_ident, item_generics) = match &parsed {
        syn::Item::Struct(item) => (
            item.attrs.clone(),
            item.ident.clone(),
            item.generics.clone(),
        ),
        syn::Item::Enum(item) => (
            item.attrs.clone(),
            item.ident.clone(),
            item.generics.clone(),
        ),
        other => {
            return syn::Error::new_spanned(
                other,
                "#[ice_rpc::payload] may only be applied to a struct or an enum",
            )
            .to_compile_error();
        }
    };

    if rkyv_attr_has_key(&item_attrs, "crate") {
        return syn::Error::new_spanned(
            &parsed,
            "#[ice_rpc::payload] already sets `#[rkyv(crate = ..)]`; remove the one written on the item",
        )
        .to_compile_error();
    }

    // `Display` renders through `Debug`: refusing the pair here is clearer.
    if options.display && options.no_debug {
        return syn::Error::new_spanned(
            &parsed,
            "#[ice_rpc::payload] cannot combine `display` with `no_debug`: the generated `Display` renders through `Debug`",
        )
        .to_compile_error();
    }

    // `Debug` joins only when nothing else provides it (`E0119` otherwise), and a
    // hand-written `impl` is out of sight, hence `no_debug`.
    let debug = if options.no_debug || derives_trait(&item_attrs, "Debug") {
        quote! {}
    } else {
        quote! { Debug, }
    };

    // The JSON converters read everything through `serde`: both derivations follow
    // the codegen switch and name `ice_rpc::codegen::serde`. A type that already
    // derives either trait is left untouched (`E0119`, and it owns its `#[serde]`).
    let add_serde = features.json
        && !options.no_serde
        && !derives_trait(&item_attrs, "Serialize")
        && !derives_trait(&item_attrs, "Deserialize");

    let serde_derives = if add_serde {
        quote! {
            ice_rpc::codegen::serde::Serialize,
            ice_rpc::codegen::serde::Deserialize,
        }
    } else {
        quote! {}
    };

    // Only meaningful next to the derivations above.
    let serde_crate_attr = if add_serde {
        quote! { #[serde(crate = "ice_rpc::codegen::serde")] }
    } else {
        quote! {}
    };

    // Opt-in: a hand-written `impl Display` cannot be detected, so the macro never
    // guesses. `Debug::fmt` is the fallback shape, with the bounds it needs.
    let display = if options.display {
        let (impl_generics, ty_generics, where_clause) = item_generics.split_for_impl();
        let mut predicates = where_clause
            .map(|clause| clause.predicates.clone())
            .unwrap_or_default();
        predicates.push(syn::parse_quote!(
            #item_ident #ty_generics: ::std::fmt::Debug
        ));
        quote! {
            impl #impl_generics ::std::fmt::Display for #item_ident #ty_generics
            where #predicates
            {
                fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                    ::std::fmt::Debug::fmt(self, f)
                }
            }
        }
    } else {
        quote! {}
    };

    // A field marker without `recursive` would reach the compiler as an unknown
    // attribute; refusing it here names the missing option instead.
    let recursive_attrs = if options.recursive {
        match expand_recursive(&mut parsed, &item_ident, &item_generics, &item_attrs) {
            Ok(attributes) => attributes,
            Err(error) => return error.to_compile_error(),
        }
    } else {
        if let Some(field) = find_field_marker(&parsed) {
            return syn::Error::new_spanned(
                field,
                "#[ice_rpc(recursive)] on a field requires #[ice_rpc::payload(recursive)] on the item",
            )
            .to_compile_error();
        }
        quote! {}
    };

    quote! {
        #[derive(
            ice_rpc::codegen::rkyv::Archive,
            ice_rpc::codegen::rkyv::Deserialize,
            ice_rpc::codegen::rkyv::Serialize,
            #serde_derives
            #debug
        )]
        #[rkyv(crate = ice_rpc::codegen::rkyv)]
        #recursive_attrs
        #serde_crate_attr
        #parsed
        #display
    }
}

/// Whether one of the item's **own** `#[derive(..)]` already asks for `trait_name`.
///
/// The trait is matched on the last path segment, so `#[derive(std::fmt::Debug)]`
/// and `#[derive(serde::Serialize)]` count as well: what matters is that the trait
/// is derived once, whatever path spelling names it.
fn derives_trait(attrs: &[syn::Attribute], trait_name: &str) -> bool {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("derive"))
        .any(|attr| {
            let mut found = false;
            // A malformed `derive` is left to the compiler; only the trait matters.
            let _ = attr.parse_nested_meta(|meta| {
                if meta
                    .path
                    .segments
                    .last()
                    .is_some_and(|segment| segment.ident == trait_name)
                {
                    found = true;
                }
                Ok(())
            });
            found
        })
}

/// Whether any `#[rkyv(..)]` attribute of the item carries `key`.
///
/// A malformed attribute is left to the `rkyv` derive: only the key matters
/// here, and the derive reports the syntax error with its own span.
fn rkyv_attr_has_key(attrs: &[syn::Attribute], key: &str) -> bool {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("rkyv"))
        .any(|attr| {
            let mut found = false;
            let _ = attr.parse_nested_meta(|meta| {
                if meta.path.is_ident(key) {
                    found = true;
                }
                Ok(())
            });
            found
        })
}

/// Adds the rkyv bounds a recursive type needs, and marks its recursive fields.
///
/// A field is recursive when its type mentions the item's own name (`Node`,
/// `Node<T>`, `Self`) through a supported wrapper, or when the author marks it
/// with `#[ice_rpc(recursive)]`. The second form covers what a macro seeing only
/// this item cannot infer: type aliases, qualified paths, associated types, and
/// one edge of a mutually recursive pair.
fn expand_recursive(
    item: &mut syn::Item,
    item_ident: &Ident,
    item_generics: &syn::Generics,
    item_attrs: &[syn::Attribute],
) -> syn::Result<proc_macro2::TokenStream> {
    let type_params: Vec<Ident> = item_generics
        .type_params()
        .map(|parameter| parameter.ident.clone())
        .collect();
    let mut omitted = 0usize;

    visit_fields_mut(item, &mut |field| {
        let marked = strip_field_marker(field)?;
        let detected = type_mentions(&field.ty, item_ident);
        let manual = rkyv_attr_has_key(&field.attrs, "omit_bounds");
        if !marked && !detected && !manual {
            return Ok(());
        }

        // `omit_bounds` would drop the wrapper's bound, and the macro cannot
        // rebuild it without knowing the wrapper's own requirements.
        if rkyv_attr_has_key(&field.attrs, "with") {
            return Err(syn::Error::new_spanned(
                field,
                "#[ice_rpc::payload(recursive)] cannot infer the bounds of a recursive field that uses `#[rkyv(with = ..)]`; write `#[rkyv(omit_bounds)]` and the bounds by hand",
            ));
        }

        omitted += 1;

        if type_params
            .iter()
            .any(|parameter| type_mentions(&field.ty, parameter))
        {
            check_generic_wrappers(&field.ty, &type_params, item_ident)
                .map_err(|message| syn::Error::new_spanned(&mut *field, message))?;
        }

        if !manual {
            field.attrs.push(syn::parse_quote! { #[rkyv(omit_bounds)] });
        }
        Ok(())
    })?;

    if omitted == 0 {
        return Err(syn::Error::new_spanned(
            item,
            format!(
                "#[ice_rpc::payload(recursive)] found no recursive field in `{item_ident}`; remove `recursive`, or mark the field with `#[ice_rpc(recursive)]`"
            ),
        ));
    }

    Ok(recursive_attributes(item_attrs, &type_params))
}

/// Emits the three item-level rkyv attributes, with one bound set per type
/// parameter of a generic recursive item.
///
/// An attribute the author already wrote wins: a second key of the same name is
/// an error in `rkyv_derive` (`try_set_attribute`), so the macro never adds it.
fn recursive_attributes(
    item_attrs: &[syn::Attribute],
    type_params: &[Ident],
) -> proc_macro2::TokenStream {
    let archive = if type_params.is_empty() || rkyv_attr_has_key(item_attrs, "archive_bounds") {
        quote! {}
    } else {
        let parameter_bounds = type_params
            .iter()
            .map(|parameter| quote! { #parameter: ice_rpc::codegen::rkyv::Archive });
        quote! {
            #[rkyv(archive_bounds(#(#parameter_bounds,)*))]
        }
    };

    let serialize = if rkyv_attr_has_key(item_attrs, "serialize_bounds") {
        quote! {}
    } else {
        let parameter_bounds = type_params
            .iter()
            .map(|parameter| quote! { #parameter: ice_rpc::codegen::rkyv::Serialize<__S> });
        quote! {
            #[rkyv(serialize_bounds(
                #(#parameter_bounds,)*
                __S: ice_rpc::codegen::rkyv::ser::Writer
                    + ice_rpc::codegen::rkyv::ser::Allocator,
                __S::Error: ice_rpc::codegen::rkyv::rancor::Source,
            ))]
        }
    };

    let deserialize = if rkyv_attr_has_key(item_attrs, "deserialize_bounds") {
        quote! {}
    } else {
        let parameter_bounds = type_params.iter().map(|parameter| {
            quote! {
                #parameter: ice_rpc::codegen::rkyv::Archive,
                <#parameter as ice_rpc::codegen::rkyv::Archive>::Archived:
                    ice_rpc::codegen::rkyv::Deserialize<#parameter, __D>,
            }
        });
        quote! {
            #[rkyv(deserialize_bounds(
                #(#parameter_bounds)*
                __D::Error: ice_rpc::codegen::rkyv::rancor::Source,
            ))]
        }
    };

    let bytecheck = if rkyv_attr_has_key(item_attrs, "bytecheck") {
        quote! {}
    } else {
        let parameter_bounds = type_params.iter().map(|parameter| {
            quote! {
                #parameter: ice_rpc::codegen::rkyv::Archive,
                <#parameter as ice_rpc::codegen::rkyv::Archive>::Archived:
                    ice_rpc::codegen::rkyv::bytecheck::CheckBytes<__C>,
            }
        });
        quote! {
            #[rkyv(bytecheck(bounds(
                #(#parameter_bounds)*
                __C: ice_rpc::codegen::rkyv::validation::ArchiveContext,
                __C::Error: ice_rpc::codegen::rkyv::rancor::Source,
            )))]
        }
    };

    quote! {
        #archive
        #serialize
        #deserialize
        #bytecheck
    }
}

/// Applies `visit` to every field of a struct or an enum, and does nothing for
/// another item kind — [`expand_payload`] has already rejected it.
fn visit_fields_mut(
    item: &mut syn::Item,
    visit: &mut impl FnMut(&mut syn::Field) -> syn::Result<()>,
) -> syn::Result<()> {
    match item {
        syn::Item::Struct(item) => {
            for field in item.fields.iter_mut() {
                visit(field)?;
            }
        }
        syn::Item::Enum(item) => {
            for variant in item.variants.iter_mut() {
                for field in variant.fields.iter_mut() {
                    visit(field)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Returns the first field carrying an `#[ice_rpc(..)]` marker, for the error
/// that names the missing `recursive` option.
fn find_field_marker(item: &syn::Item) -> Option<&syn::Field> {
    fn find_in_fields(fields: &syn::Fields) -> Option<&syn::Field> {
        fields.iter().find(|field| {
            field
                .attrs
                .iter()
                .any(|attr| attr.path().is_ident("ice_rpc"))
        })
    }

    match item {
        syn::Item::Struct(item) => find_in_fields(&item.fields),
        syn::Item::Enum(item) => item
            .variants
            .iter()
            .find_map(|variant| find_in_fields(&variant.fields)),
        _ => None,
    }
}

/// Removes `#[ice_rpc(..)]` from a field and reports whether it said
/// `recursive`. The attribute is consumed by this macro, so it must never reach
/// the compiler as an unresolved attribute.
fn strip_field_marker(field: &mut syn::Field) -> syn::Result<bool> {
    let mut seen = false;
    let mut marked = false;
    let mut error = None;

    for attr in &field.attrs {
        if !attr.path().is_ident("ice_rpc") {
            continue;
        }
        seen = true;
        match attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("recursive") {
                marked = true;
                Ok(())
            } else {
                Err(meta.error("unknown `ice_rpc` field parameter; expected `recursive`"))
            }
        }) {
            Err(parse_error) if error.is_none() => error = Some(parse_error),
            _ => {}
        }
    }

    field.attrs.retain(|attr| !attr.path().is_ident("ice_rpc"));

    if let Some(error) = error {
        return Err(error);
    }
    if seen && !marked {
        return Err(syn::Error::new_spanned(
            field,
            "the `#[ice_rpc(..)]` field marker requires `recursive`",
        ));
    }
    Ok(marked)
}

/// Whether `ty` mentions `name` directly or as a generic argument of a wrapper.
///
/// Deliberately conservative: only `Self` and an **unqualified** path whose
/// last segment is `name` count. `other::Node` is therefore not treated as
/// recursive, which avoids omitting a bound the field genuinely needs; the
/// field marker covers a same-type path written with a module prefix.
fn type_mentions(ty: &Type, name: &Ident) -> bool {
    match ty {
        Type::Path(type_path) => {
            let is_self = type_path.qself.is_none() && type_path.path.is_ident("Self");
            let is_unqualified_name = type_path.qself.is_none()
                && type_path.path.segments.len() == 1
                && type_path
                    .path
                    .segments
                    .first()
                    .is_some_and(|segment| segment.ident == *name);
            is_self
                || is_unqualified_name
                || type_path
                    .path
                    .segments
                    .iter()
                    .any(|segment| match &segment.arguments {
                        syn::PathArguments::None => false,
                        syn::PathArguments::AngleBracketed(arguments) => {
                            arguments.args.iter().any(|argument| match argument {
                                syn::GenericArgument::Type(ty) => type_mentions(ty, name),
                                syn::GenericArgument::AssocType(assoc) => {
                                    type_mentions(&assoc.ty, name)
                                }
                                _ => false,
                            })
                        }
                        syn::PathArguments::Parenthesized(arguments) => {
                            arguments
                                .inputs
                                .iter()
                                .any(|argument| type_mentions(&argument.ty, name))
                                || match &arguments.output {
                                    syn::ReturnType::Type(_, ty) => type_mentions(ty, name),
                                    syn::ReturnType::Default => false,
                                }
                        }
                    })
        }
        Type::Tuple(tuple) => tuple.elems.iter().any(|ty| type_mentions(ty, name)),
        Type::Array(array) => type_mentions(&array.elem, name),
        Type::Slice(slice) => type_mentions(&slice.elem, name),
        Type::Reference(reference) => type_mentions(&reference.elem, name),
        Type::Ptr(pointer) => type_mentions(&pointer.elem, name),
        Type::Paren(paren) => type_mentions(&paren.elem, name),
        Type::Group(group) => type_mentions(&group.elem, name),
        _ => false,
    }
}

/// The wrappers whose rkyv `Serialize`/`Deserialize`/`CheckBytes` impls add no
/// bound beyond the element type itself.
const SAFE_GENERIC_WRAPPERS: &[&str] = &[
    "Vec",
    "VecDeque",
    "Option",
    "Box",
    "Rc",
    "Arc",
    "Cow",
    "PhantomData",
    "Result",
];

/// Rejects a generic recursive field whose wrapper has its own bounds.
///
/// `omit_bounds` removes the whole `HashMap<K, V>: Serialize<__S>` predicate,
/// which also carried `K: Hash + Eq` and `K::Archived: Hash + Eq`. The macro
/// cannot know the bounds of an arbitrary container, so it names the field
/// instead of producing a puzzle of missing-trait errors. Concrete wrappers
/// (no type parameter in the field) are left alone: their impls need no help.
fn check_generic_wrappers(
    ty: &Type,
    type_params: &[Ident],
    item_ident: &Ident,
) -> Result<(), String> {
    match ty {
        Type::Path(type_path) => {
            let is_type_parameter = type_path.qself.is_none()
                && type_path.path.segments.len() == 1
                && type_path
                    .path
                    .segments
                    .first()
                    .is_some_and(|segment| type_params.contains(&segment.ident));
            if is_type_parameter {
                return Ok(());
            }

            if type_params
                .iter()
                .any(|parameter| type_mentions(ty, parameter))
            {
                let last = type_path.path.segments.last().map(|segment| &segment.ident);
                let allowed = last.is_some_and(|ident| {
                    ident == item_ident
                        || SAFE_GENERIC_WRAPPERS
                            .iter()
                            .any(|wrapper| ident == *wrapper)
                });
                if !allowed {
                    let name =
                        last.map_or_else(|| "<unknown>".to_string(), |ident| ident.to_string());
                    return Err(format!(
                        "a generic recursive field may only use the transparent wrappers {} or the recursive type itself, not `{name}`; write `#[rkyv(omit_bounds)]` and the wrapper's bounds by hand",
                        SAFE_GENERIC_WRAPPERS.join(", "),
                    ));
                }
            }

            for segment in &type_path.path.segments {
                match &segment.arguments {
                    syn::PathArguments::None => {}
                    syn::PathArguments::AngleBracketed(arguments) => {
                        for argument in &arguments.args {
                            match argument {
                                syn::GenericArgument::Type(ty) => {
                                    check_generic_wrappers(ty, type_params, item_ident)?;
                                }
                                syn::GenericArgument::AssocType(assoc) => {
                                    check_generic_wrappers(&assoc.ty, type_params, item_ident)?;
                                }
                                _ => {}
                            }
                        }
                    }
                    syn::PathArguments::Parenthesized(arguments) => {
                        for argument in &arguments.inputs {
                            check_generic_wrappers(&argument.ty, type_params, item_ident)?;
                        }
                        if let syn::ReturnType::Type(_, ty) = &arguments.output {
                            check_generic_wrappers(ty, type_params, item_ident)?;
                        }
                    }
                }
            }
            Ok(())
        }
        Type::Tuple(tuple) => {
            for elem in &tuple.elems {
                check_generic_wrappers(elem, type_params, item_ident)?;
            }
            Ok(())
        }
        Type::Array(array) => check_generic_wrappers(&array.elem, type_params, item_ident),
        Type::Slice(slice) => check_generic_wrappers(&slice.elem, type_params, item_ident),
        Type::Reference(reference) => {
            check_generic_wrappers(&reference.elem, type_params, item_ident)
        }
        Type::Ptr(pointer) => check_generic_wrappers(&pointer.elem, type_params, item_ident),
        Type::Paren(paren) => check_generic_wrappers(&paren.elem, type_params, item_ident),
        Type::Group(group) => check_generic_wrappers(&group.elem, type_params, item_ident),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod payload_tests {
    use super::{Features, check_generic_wrappers, expand_payload, type_mentions};
    use quote::quote;

    /// Expands without any optional block, which is the state most assertions
    /// below are written against.
    ///
    /// The set is explicit, never `Features::from_cfg()`: a test must not depend
    /// on the features of the build that runs it.
    fn expand(
        attr: proc_macro2::TokenStream,
        item: proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        expand_payload(
            attr,
            item,
            Features {
                monitoring: false,
                json: false,
            },
        )
    }

    /// Same, with the `json` block compiled in: the serde derivations belong to it.
    fn expand_json(
        attr: proc_macro2::TokenStream,
        item: proc_macro2::TokenStream,
    ) -> proc_macro2::TokenStream {
        expand_payload(
            attr,
            item,
            Features {
                monitoring: false,
                json: true,
            },
        )
    }

    /// The generated derivation alone — everything before the `#[rkyv(..)]` the
    /// macro also emits. The item, and thus its own `#[derive(..)]`, comes after.
    fn generated_derivation(out: &proc_macro2::TokenStream) -> String {
        let rendered = out.to_string();
        rendered
            .split("# [rkyv")
            .next()
            .unwrap_or_default()
            .to_string()
    }

    #[test]
    fn payload_adds_the_rkyv_derives_and_redirects_the_crate() {
        let out = expand(
            quote! {},
            quote! {
                #[derive(Debug, Clone)]
                pub struct Query {
                    pub key: String,
                }
            },
        )
        .to_string();
        assert!(
            out.contains("ice_rpc :: codegen :: rkyv :: Archive"),
            "{out}"
        );
        assert!(
            out.contains("ice_rpc :: codegen :: rkyv :: Deserialize"),
            "{out}"
        );
        assert!(
            out.contains("ice_rpc :: codegen :: rkyv :: Serialize"),
            "{out}"
        );
        assert!(
            out.contains("rkyv (crate = ice_rpc :: codegen :: rkyv)"),
            "{out}"
        );
        // The item's own derive and declaration are preserved.
        assert!(out.contains("derive (Debug , Clone)"), "{out}");
        assert!(out.contains("pub struct Query"), "{out}");
    }

    #[test]
    fn payload_adds_debug_when_the_item_does_not_derive_it() {
        let out = expand(
            quote! {},
            quote! {
                pub struct Query { pub key: String }
            },
        );
        // `monitoring` derives `Debug`, so an empty payload is still observable.
        let generated = generated_derivation(&out);
        assert!(generated.contains("Debug"), "{out}");
    }

    #[test]
    fn payload_keeps_the_items_own_debug_derivation() {
        let out = expand(
            quote! {},
            quote! {
                #[derive(Debug, Clone)]
                pub struct Query { pub key: String }
            },
        );
        // Deriving it twice would be an `E0119`.
        let generated = generated_derivation(&out);
        assert!(!generated.contains("Debug"), "{out}");
    }

    #[test]
    fn payload_detects_a_fully_qualified_debug_derive() {
        let out = expand(
            quote! {},
            quote! {
                #[derive(std::fmt::Debug)]
                pub struct Query { pub key: String }
            },
        );
        let generated = generated_derivation(&out);
        assert!(!generated.contains("Debug"), "{out}");
    }

    #[test]
    fn payload_no_debug_leaves_the_derivation_to_a_hand_written_impl() {
        let out = expand(
            quote! { no_debug },
            quote! {
                pub struct Point { pub x: i32 }
            },
        );
        let generated = generated_derivation(&out);
        assert!(!generated.contains("Debug"), "{out}");
        assert!(
            generated.contains("ice_rpc :: codegen :: rkyv :: Archive"),
            "{out}"
        );
    }

    #[test]
    fn payload_display_delegates_to_debug() {
        let out = expand(
            quote! { display },
            quote! {
                pub enum MyError { NotFound }
            },
        );
        let rendered = out.to_string();
        // The trait `?` needs to reach a `Box<dyn Error>`, rendered by `Debug`.
        assert!(
            rendered.contains(
                "impl :: std :: fmt :: Display for MyError where MyError : :: std :: fmt :: Debug"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(":: std :: fmt :: Debug :: fmt (self , f)"),
            "{rendered}"
        );
        // `Display` needs something to render, so `Debug` is still derived.
        assert!(generated_derivation(&out).contains("Debug"), "{rendered}");
    }

    #[test]
    fn payload_display_on_a_generic_type_bounds_the_delegation() {
        let out = expand(
            quote! { display },
            quote! {
                pub struct Wrapper<T> { pub inner: T }
            },
        )
        .to_string();
        // The derived `Debug` carries the `T: Debug` bounds: state them.
        assert!(
            out.contains("where Wrapper < T > : :: std :: fmt :: Debug"),
            "{out}"
        );
    }

    #[test]
    fn payload_refuses_display_combined_with_no_debug() {
        let out = expand(
            quote! { display, no_debug },
            quote! {
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(
            out.contains("cannot combine `display` with `no_debug`"),
            "{out}"
        );
    }

    #[test]
    fn payload_refuses_an_unknown_parameter() {
        let out = expand(
            quote! { debug },
            quote! {
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(out.contains("unknown parameter `debug`"), "{out}");
    }

    #[test]
    fn payload_works_on_an_enum() {
        let out = expand(
            quote! {},
            quote! {
                pub enum Status { Ok, Nok }
            },
        )
        .to_string();
        assert!(
            out.contains("ice_rpc :: codegen :: rkyv :: Archive"),
            "{out}"
        );
        assert!(out.contains("pub enum Status"), "{out}");
    }

    #[test]
    fn payload_adds_serde_derives_when_the_json_block_is_on() {
        let out = expand_json(
            quote! {},
            quote! {
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(
            out.contains("ice_rpc :: codegen :: serde :: Serialize"),
            "{out}"
        );
        assert!(
            out.contains("ice_rpc :: codegen :: serde :: Deserialize"),
            "{out}"
        );
        // Resolved through the re-export: no `serde` dependency in the service crate.
        assert!(
            out.contains(r#"serde (crate = "ice_rpc::codegen::serde")"#),
            "{out}"
        );
    }

    #[test]
    fn payload_without_the_json_block_adds_no_serde() {
        let out = expand(
            quote! {},
            quote! {
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(!out.contains("serde"), "{out}");
    }

    /// A type that already derives the pair keeps its own — a second derivation
    /// would be an `E0119` — and its author keeps ownership of the container
    /// attributes.
    #[test]
    fn payload_keeps_a_serde_derivation_already_written() {
        let out = expand_json(
            quote! {},
            quote! {
                #[derive(serde::Serialize, serde::Deserialize)]
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        // Nothing added: a second derivation would be an `E0119`.
        assert_eq!(out.matches("serde :: Serialize").count(), 1, "{out}");
        assert!(!out.contains("codegen :: serde :: Serialize"), "{out}");
        assert!(!out.contains("codegen :: serde :: Deserialize"), "{out}");
        assert!(!out.contains("serde (crate = "), "{out}");
    }

    #[test]
    fn payload_no_serde_opts_out() {
        let out = expand_json(
            quote! { no_serde },
            quote! {
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(!out.contains("serde"), "{out}");
    }

    #[test]
    fn payload_refuses_a_non_struct_or_enum_item() {
        let out = expand(quote! {}, quote! { fn free() {} }).to_string();
        assert!(
            out.contains("may only be applied to a struct or an enum"),
            "{out}"
        );
    }

    #[test]
    fn payload_refuses_an_item_that_already_sets_the_rkyv_crate() {
        let out = expand(
            quote! {},
            quote! {
                #[rkyv(crate = other::place)]
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(out.contains("already sets"), "{out}");
    }

    // ── Recursive types ────────────────────────────────────────────────

    #[test]
    fn recursive_marks_a_directly_recursive_field_and_adds_the_bounds() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub enum LayoutNode {
                    Row {
                        #[rkyv(omit_bounds)]
                        children: Vec<LayoutNode>,
                        size: i32,
                    },
                    Leaf { name: String },
                }
            },
        )
        .to_string();
        assert!(out.contains("serialize_bounds"), "{out}");
        assert!(out.contains("deserialize_bounds"), "{out}");
        assert!(out.contains("bytecheck (bounds"), "{out}");
        assert!(
            out.contains("__S : ice_rpc :: codegen :: rkyv :: ser :: Writer"),
            "{out}"
        );
        // The author's manual `omit_bounds` is kept, not doubled.
        assert_eq!(out.matches("omit_bounds").count(), 1, "{out}");
    }

    #[test]
    fn recursive_adds_omit_bounds_on_a_detected_field() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub struct Node {
                    pub next: Option<Box<Self>>,
                    pub value: i32,
                }
            },
        )
        .to_string();
        assert!(out.contains("rkyv (omit_bounds)"), "{out}");
        // Only the recursive field is marked.
        assert_eq!(out.matches("omit_bounds").count(), 1, "{out}");
    }

    #[test]
    fn recursive_accepts_a_field_marker_for_an_opaque_field() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub struct Node {
                    #[ice_rpc(recursive)]
                    pub children: Kids,
                    pub value: i32,
                }
            },
        )
        .to_string();
        assert!(out.contains("rkyv (omit_bounds)"), "{out}");
        assert!(
            !out.contains("ice_rpc (recursive)"),
            "the marker must be consumed: {out}"
        );
    }

    #[test]
    fn recursive_without_a_recursive_field_is_refused() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub struct Query { pub key: String }
            },
        )
        .to_string();
        assert!(out.contains("found no recursive field"), "{out}");
    }

    #[test]
    fn a_field_marker_requires_the_recursive_option() {
        let out = expand(
            quote! {},
            quote! {
                pub struct Node {
                    #[ice_rpc(recursive)]
                    pub children: Vec<Node>,
                }
            },
        )
        .to_string();
        assert!(
            out.contains("requires #[ice_rpc::payload(recursive)]"),
            "{out}"
        );
    }

    #[test]
    fn recursive_keeps_an_authors_serialize_bounds() {
        let out = expand(
            quote! { recursive },
            quote! {
                #[rkyv(serialize_bounds(__S: other::Bounds))]
                pub struct Node {
                    #[rkyv(omit_bounds)]
                    pub children: Vec<Node>,
                }
            },
        )
        .to_string();
        assert_eq!(out.matches("rkyv (serialize_bounds").count(), 1, "{out}");
        assert!(out.contains("deserialize_bounds"), "{out}");
        assert!(out.contains("bytecheck (bounds"), "{out}");
    }

    #[test]
    fn recursive_generic_adds_the_parameter_bounds() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub struct Tree<T> {
                    pub value: T,
                    pub children: Vec<Tree<T>>,
                }
            },
        )
        .to_string();
        assert!(
            out.contains("archive_bounds (T : ice_rpc :: codegen :: rkyv :: Archive"),
            "{out}"
        );
        assert!(
            out.contains("T : ice_rpc :: codegen :: rkyv :: Serialize < __S >"),
            "{out}"
        );
        assert!(
            out.contains("< T as ice_rpc :: codegen :: rkyv :: Archive > :: Archived"),
            "{out}"
        );
        assert_eq!(out.matches("omit_bounds").count(), 1, "{out}");
    }

    #[test]
    fn recursive_refuses_a_generic_field_behind_a_container_with_its_own_bounds() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub struct Tree<K> {
                    pub children: HashMap<K, Box<Tree<K>>>,
                }
            },
        )
        .to_string();
        assert!(out.contains("transparent wrappers"), "{out}");
        assert!(out.contains("HashMap"), "{out}");
    }

    #[test]
    fn recursive_refuses_a_recursive_field_with_a_with_wrapper() {
        let out = expand(
            quote! { recursive },
            quote! {
                pub struct Node {
                    #[rkyv(with = Wrapper)]
                    pub children: Vec<Node>,
                }
            },
        )
        .to_string();
        assert!(out.contains("cannot infer the bounds"), "{out}");
    }

    #[test]
    fn type_mentions_only_sees_self_and_unqualified_names() {
        let node: syn::Ident = syn::parse_quote!(Node);
        assert!(type_mentions(&syn::parse_quote!(Vec<Self>), &node));
        assert!(type_mentions(&syn::parse_quote!(Option<Box<Node>>), &node));
        assert!(type_mentions(
            &syn::parse_quote!(HashMap<String, Node>),
            &node
        ));
        assert!(type_mentions(&syn::parse_quote!(Node<T>), &node));
        assert!(!type_mentions(&syn::parse_quote!(i32), &node));
        assert!(!type_mentions(&syn::parse_quote!(Vec<Other>), &node));
        assert!(!type_mentions(&syn::parse_quote!(other::Node), &node));
    }

    #[test]
    fn generic_wrappers_allow_transparent_containers_and_the_item() {
        let params: Vec<syn::Ident> = vec![syn::parse_quote!(K)];
        let item: syn::Ident = syn::parse_quote!(Node);
        assert!(
            check_generic_wrappers(&syn::parse_quote!(Vec<(K, Node<K>)>), &params, &item).is_ok()
        );
        assert!(
            check_generic_wrappers(&syn::parse_quote!(HashMap<K, Box<Node<K>>>), &params, &item,)
                .is_err()
        );
    }
}

#[cfg(test)]
mod entry_tests {
    use super::entry::expand_main;
    use proc_macro2::TokenStream;
    use quote::quote;

    fn expand(attr: TokenStream, item: TokenStream) -> String {
        expand_main(attr, item)
            .expect("expansion should succeed")
            .to_string()
    }

    #[test]
    fn main_default_uses_the_agnostic_driver() {
        let out = expand(
            quote! {},
            quote! { async fn main() -> Result<(), String> { Ok(()) } },
        );
        assert!(out.contains("ice_rpc :: rt :: block_on"), "{out}");
        assert!(out.contains("ice_rpc :: codegen :: init ()"), "{out}");
        assert!(out.contains("-> Result < () , String >"), "{out}");
        assert!(
            out.starts_with("fn main"),
            "the generated main must be sync: {out}"
        );
        assert!(!out.contains("async fn main"), "{out}");
    }

    #[test]
    fn main_tokio_builds_a_tokio_runtime() {
        let out = expand(quote! { tokio }, quote! { async fn main() {} });
        assert!(out.contains("new_multi_thread"), "{out}");
        assert!(!out.contains("ice_rpc :: rt :: block_on"), "{out}");
    }

    #[test]
    fn main_custom_driver_is_used_verbatim() {
        let out = expand(quote! { smol::block_on }, quote! { async fn main() {} });
        assert!(out.contains("smol :: block_on"), "{out}");
    }

    #[test]
    fn main_wraps_body_in_an_inner_async_block() {
        let out = expand(quote! {}, quote! { async fn main() {} });
        // After the awaited body, so an early `return` cannot skip it.
        let shutdown = out.find("shutdown").expect("shutdown() missing");
        let body_await = out.find(". await").expect("body await missing");
        assert!(body_await < shutdown, "{out}");
    }

    #[test]
    fn main_rejects_a_synchronous_function() {
        let err = expand_main(quote! {}, quote! { fn main() {} }).unwrap_err();
        assert!(err.to_string().contains("async fn main"));
    }

    #[test]
    fn main_rt_none_wraps_a_synchronous_main() {
        let out = expand(quote! { rt-none }, quote! { fn main() {} });
        assert!(out.contains("ice_rpc :: codegen :: init ()"), "{out}");
        assert!(out.contains("shutdown_blocking"), "{out}");
        assert!(out.starts_with("fn main"), "{out}");
        // No runtime, no future: nothing `async`, nothing `block_on`.
        assert!(!out.contains("async"), "{out}");
        assert!(!out.contains("block_on"), "{out}");
    }

    #[test]
    fn main_rt_none_rejects_an_async_function() {
        let err = expand_main(quote! { rt-none }, quote! { async fn main() {} }).unwrap_err();
        assert!(err.to_string().contains("synchronous"), "{err}");
    }
}

#[cfg(test)]
mod trait_requirements_tests {
    use super::inject_trait_requirements;
    use syn::ItemTrait;

    #[test]
    fn a_bare_trait_gets_the_attribute_and_the_three_bounds() {
        let mut item: ItemTrait = syn::parse_quote! { trait Bare {} };
        inject_trait_requirements(&mut item);
        assert_eq!(item.attrs.len(), 1);
        assert_eq!(item.supertraits.len(), 3);
    }

    #[test]
    fn a_trait_that_already_declares_them_keeps_one_copy() {
        let mut item: ItemTrait = syn::parse_quote! {
            #[async_trait::async_trait]
            trait Declared: Send + Sync + 'static {}
        };
        inject_trait_requirements(&mut item);
        // `syn` nodes have no `Debug` without `extra-traits`: show the tokens.
        let rendered = quote::quote!(#item).to_string();
        assert_eq!(
            item.attrs.len(),
            1,
            "the attribute must not be duplicated: {rendered}"
        );
        assert_eq!(
            item.supertraits.len(),
            3,
            "the bounds must not be duplicated: {rendered}"
        );
    }

    #[test]
    fn a_partially_declared_trait_is_completed_in_order() {
        let mut item: ItemTrait = syn::parse_quote! { trait Partial: Send {} };
        inject_trait_requirements(&mut item);
        let rendered = quote::quote!(#item).to_string();
        assert!(
            rendered.contains("Send + Sync + 'static"),
            "the missing bounds must be appended after the declared one: {rendered}"
        );
    }
}
