//! Expansion of the `#[ice_rpc::service]` attribute macro.

use quote::quote;
use syn::{Ident, ItemTrait, LitStr, Type};

use crate::features::Features;
use crate::model::{AllocationPolicy, ChannelName, ServiceAttr, ServiceModel};

use crate::codegen::{
    ServiceGenContext,
    decoder::{DecoderGenInput, gen_decoder},
    json::{
        JsonGenInput, gen_json_invoker_impl, gen_json_provider_from_request_fn,
        gen_json_provider_from_response_fn, gen_json_provider_method,
    },
    lifecycle::gen_lifecycle,
    proxy::{
        ProxyGenInput, ProxyMethodGenInput, ProxyOnewayGenInput, gen_proxy,
        gen_proxy_blocking_method, gen_proxy_method, gen_proxy_oneway_call,
        gen_proxy_oneway_method,
    },
    server::gen_native_dispatcher,
};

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
pub(crate) fn expand_service_with(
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

    // Shared by every generator, so the per-service tokens are written once.
    let context = ServiceGenContext {
        trait_name,
        req_enum_name,
        proxy_name,
        mode_name,
        init_default_name,
        visibility,
        logical_name: &logical_name_lit,
        service_version,
        group: &group,
        max_slice_len: &max_slice_len,
        max_loaned_samples: &max_loaned_samples,
        allocation_policy: &allocation_policy,
        service_ref: &service_ref,
        service_name: &service_name,
        json_provider: features.json,
        no_tracing,
    };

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
                context: &context,
                method,
            };
            node_methods.push(gen_proxy_oneway_method(&proxy_oneway_input));
            proxy_oneway_calls.push(gen_proxy_oneway_call(&proxy_oneway_input));
            // Already synchronous: no `{method}_blocking` twin.
        } else {
            let proxy_method_input = ProxyMethodGenInput {
                context: &context,
                method,
            };
            node_methods.push(gen_proxy_method(&proxy_method_input));
            if blocking {
                proxy_blocking_methods.push(gen_proxy_blocking_method(&proxy_method_input));
            }
        }

        // JSON host side only: a build that merely consumes JSON must not carry them.
        if features.json {
            json_provider_methods.push(gen_json_provider_method(&context, method));
        }
    }

    let native_dispatcher = gen_native_dispatcher(&context, &model.methods);

    let proxy_input = ProxyGenInput {
        context: &context,
        node_methods: &node_methods,
        blocking_methods: &proxy_blocking_methods,
        oneway_calls: &proxy_oneway_calls,
        json_provider_methods: &json_provider_methods,
    };
    let proxy_output = gen_proxy(&proxy_input);

    let lifecycle_output = gen_lifecycle(&context);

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
    let generated = crate::codegen::helpers::allow_missing_docs(generated);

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
