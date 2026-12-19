//! Expansion of the `#[ice_rpc::payload]` attribute macro.

use crate::features::Features;
use quote::quote;
use syn::{Ident, Type};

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
pub(crate) fn expand_payload(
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
    use super::{check_generic_wrappers, expand_payload, type_mentions};
    use crate::features::Features;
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
