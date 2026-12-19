//! The single reading of a `#[service]` trait.
//!
//! Everything the generators need about a service — names, versions, generated
//! type names, and one [`RpcMethod`] per method — is computed **once**, here, and
//! validated here.
//!
//! Before this module, `service()` walked the trait inline and
//! `nodejs_methods_vec` walked it a second time, each recomputing the request
//! variant name, the argument list and the return types; the service name was
//! validated by a block of three rules that `validate_channel_name` repeated
//! word for word for the group. A generator could therefore read a signature the
//! other passes had rejected, and a name could be accepted for one role and
//! refused for the other.

use proc_macro2::{Ident, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::{ItemTrait, LitInt, LitStr, TraitItem, Type, Visibility};

use crate::SERVICE_NAME_LEN;
use crate::codegen::helpers::{extract_rpc_result_types, g_variant_name, is_unit_type};
use crate::hash::method_id_of;

/// How the **channel** of a service is named in `#[service]`.
///
/// Both forms resolve to the same `&'static str` in the generated code, so the
/// transport never distinguishes them at runtime.
// No `Debug` derive: `syn::ExprPath` does not implement it without the
// `extra-traits` feature of `syn`, so the path is rendered as tokens below.
#[derive(Clone)]
pub enum ChannelName {
    /// A string literal written in the attribute, or the logical-name default.
    ///
    /// The value is known while the macro expands, so it is validated there.
    Literal(String),
    /// A path to a `&'static str` constant, possibly declared in another crate.
    ///
    /// The macro cannot read the value: the generated code checks it during
    /// constant evaluation, so an invalid name still fails the build.
    Path(syn::ExprPath),
}

impl std::fmt::Debug for ChannelName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Literal(name) => formatter.debug_tuple("Literal").field(name).finish(),
            Self::Path(path) => formatter
                .debug_tuple("Path")
                .field(&path.to_token_stream().to_string())
                .finish(),
        }
    }
}

impl ChannelName {
    /// Tokens naming the channel, usable wherever a `&'static str` is expected.
    pub fn to_tokens(&self) -> TokenStream {
        match self {
            Self::Literal(name) => {
                let lit = LitStr::new(name, Span::call_site());
                quote!(#lit)
            }
            Self::Path(path) => path.to_token_stream(),
        }
    }

    /// The name as written, when the channel is spelled as a literal.
    pub fn literal(&self) -> Option<&str> {
        match self {
            Self::Literal(name) => Some(name),
            Self::Path(_) => None,
        }
    }
}

/// How the publishers of a channel grow when a payload exceeds `max_slice_len`.
///
/// The attribute value is a string: `allocation = "grow"` (default) or
/// `allocation = "fixed"`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AllocationPolicy {
    /// Grow past the initial slice length (`AllocationStrategy::PowerOfTwo`).
    #[default]
    Grow,
    /// Treat the initial slice length as a hard cap (`AllocationStrategy::Static`).
    Fixed,
}

/// Optional parameters of the `#[service]` macro.
///
/// - `#[service]` → the logical name = the trait name in lowercase.
/// - `#[service("MyService")]` → explicit logical name.
/// - `#[service(version = 1)]` → service interface version (default: `1`).
/// - `#[service(..., group = "db")]` → the **channel** this service shares with
///   the other services of the same group. A channel is the unit of transport:
///   it owns one request channel, one response channel and one dispatch thread,
///   and the samples are routed by the service id carried in the header.
///   Defaults to the service name, i.e. one channel per service. The resolved
///   name is exposed as the proxy constant `GROUP`, next to `SERVICE_NAME`, so a
///   caller never repeats the literal.
/// - `#[service(..., group = common::SHARED)]` → the same channel, named through
///   a path to a `&'static str` constant: several service crates can share one
///   channel without repeating the literal. A literal is validated while the
///   macro expands; a constant is validated during constant evaluation, so both
///   forms fail the build rather than a runtime name check.
/// - `#[service(..., max_slice_len = 4096)]` → the initial slice length of the
///   channel's publishers, in payload elements. It is a property of the
///   **channel**, so every service of a group must declare the same value; when
///   omitted, the runtime default (`DEFAULT_MAX_SLICE_LEN`, 256) applies.
/// - `#[service(..., max_loaned_samples = 8)]` → how many samples a publisher may
///   loan in parallel. This is a throughput/memory trade-off: raising it lets more
///   calls be in flight, but multiplies the size of a grown data segment. It is a
///   property of the **channel**; when omitted, iceoryx2's default of 2 applies.
/// - `#[service(..., allocation = "fixed")]` → what happens when a payload
///   exceeds `max_slice_len`: `"grow"` (the default) lets the publisher grow
///   past the initial slice, `"fixed"` makes it a hard cap. Like `max_slice_len`,
///   it is a property of the **channel**, so every service of a group must
///   declare the same value.
/// - `#[service(..., blocking)]` → also generate a **blocking** twin of every
///   method (`{method}_blocking`) on the `{Trait}Proxy`, for a consumer that runs
///   no async runtime: the twin returns the `Observable` directly instead of a
///   future, so the caller never spells `block_on` for the call. Off by default —
///   a service that does not need it pays neither the method nor its
///   documentation.
/// - `#[service(..., no_tracing)]` → this service emits **no** `tracing` span of
///   its own, even when the `tracing` feature of `ice-rpc` is on. The call
///   context is still installed, so the implementation keeps its identity, its
///   correlation id and the incoming W3C trace, and the trace keeps propagating
///   to the calls it emits; only the span of the hop disappears. Off by default —
///   a deployment that collects every hop declares nothing.
/// - `#[service(..., no_monitoring)]` → this service stays out of the **automatic**
///   observation: its decoder is not submitted to the link-time registry, and its
///   channel is hidden from `discover_channels`, so a monitor neither decodes nor
///   attaches to it by default. The generated decoder remains available for an
///   explicit registration. Off by default — a deployment that observes every
///   service declares nothing.
/// - `#[service("MyService", version = 2, group = "db")]` → all.
#[derive(Debug)]
pub struct ServiceAttr {
    /// Explicit logical name, or `None` to derive it from the trait name.
    pub logical_name: Option<String>,
    /// Channel shared with the other services of the same group.
    pub group: Option<ChannelName>,
    /// Service interface version carried in the RPC header.
    pub service_version: u16,
    /// Initial slice length of the channel's publishers, when declared.
    pub max_slice_len: Option<usize>,
    /// Maximum samples a publisher may loan in parallel, when declared.
    pub max_loaned_samples: Option<usize>,
    /// How the channel's publishers grow when a payload exceeds `max_slice_len`.
    pub allocation: AllocationPolicy,
    /// Whether a blocking twin of every method is generated (`blocking`).
    pub blocking: bool,
    /// Whether this service opts out of emitting spans (`no_tracing`).
    pub no_tracing: bool,
    /// Whether this service opts out of automatic observation (`no_monitoring`).
    pub no_monitoring: bool,
}

impl syn::parse::Parse for ServiceAttr {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let mut logical_name: Option<String> = None;
        let mut group: Option<ChannelName> = None;
        let mut service_version: u16 = 1;
        let mut max_slice_len: Option<usize> = None;
        let mut max_loaned_samples: Option<usize> = None;
        let mut allocation = AllocationPolicy::default();
        let mut blocking: bool = false;
        let mut no_tracing: bool = false;
        let mut no_monitoring: bool = false;

        if input.is_empty() {
            return Ok(Self {
                logical_name,
                group,
                service_version,
                max_slice_len,
                max_loaned_samples,
                allocation,
                blocking,
                no_tracing,
                no_monitoring,
            });
        }

        while !input.is_empty() {
            if input.peek(LitStr) {
                let name: LitStr = input.parse()?;
                logical_name = Some(name.value());
            } else {
                let ident: Ident = input.parse()?;
                if ident == "blocking" {
                    // A bare flag: no `= value`, but the separating comma is consumed.
                    blocking = true;
                } else if ident == "no_tracing" {
                    // A bare flag, like `blocking`: the service opts out of spans.
                    no_tracing = true;
                } else if ident == "no_monitoring" {
                    // A bare flag, like `no_tracing`: the service opts out of the
                    // automatic observation of the decoder registry and discovery.
                    no_monitoring = true;
                } else if ident == "group" {
                    input.parse::<syn::Token![=]>()?;
                    // The literal is the historical form and is validated while the
                    // macro expands. A path names a constant the macro cannot read,
                    // so the generated code checks it during constant evaluation.
                    group = Some(if input.peek(LitStr) {
                        ChannelName::Literal(input.parse::<LitStr>()?.value())
                    } else {
                        ChannelName::Path(input.parse()?)
                    });
                } else if ident == "version" {
                    input.parse::<syn::Token![=]>()?;
                    let lit: LitInt = input.parse()?;
                    service_version = lit.base10_parse::<u16>()?;
                } else if ident == "allocation" {
                    input.parse::<syn::Token![=]>()?;
                    let lit: LitStr = input.parse()?;
                    allocation = match lit.value().as_str() {
                        "grow" => AllocationPolicy::Grow,
                        "fixed" => AllocationPolicy::Fixed,
                        other => {
                            return Err(syn::Error::new(
                                lit.span(),
                                format!(
                                    "allocation must be \"grow\" or \"fixed\", got \"{other}\""
                                ),
                            ));
                        }
                    };
                } else if ident == "max_slice_len" {
                    input.parse::<syn::Token![=]>()?;
                    let lit: LitInt = input.parse()?;
                    let value = lit.base10_parse::<usize>()?;
                    // A slice of 0 cannot carry a payload and iceoryx2 refuses it.
                    if value == 0 {
                        return Err(syn::Error::new(
                            lit.span(),
                            "max_slice_len must be greater than 0",
                        ));
                    }
                    max_slice_len = Some(value);
                } else if ident == "max_loaned_samples" {
                    input.parse::<syn::Token![=]>()?;
                    let lit: LitInt = input.parse()?;
                    let value = lit.base10_parse::<usize>()?;
                    // iceoryx2 cannot create a publisher that may not loan one sample.
                    if value == 0 {
                        return Err(syn::Error::new(
                            lit.span(),
                            "max_loaned_samples must be greater than 0",
                        ));
                    }
                    max_loaned_samples = Some(value);
                } else {
                    return Err(syn::Error::new(
                        ident.span(),
                        format!("unknown parameter `{ident}` for #[service]"),
                    ));
                }
            }

            if input.is_empty() {
                break;
            }
            input.parse::<syn::Token![,]>()?;
        }

        Ok(Self {
            logical_name,
            group,
            service_version,
            max_slice_len,
            max_loaned_samples,
            allocation,
            blocking,
            no_tracing,
            no_monitoring,
        })
    }
}

/// Which name a validation error is about, so the message can hint at the right
/// parameter.
#[derive(Clone, Copy)]
enum NameKind {
    Service,
    Group,
}

impl NameKind {
    /// The parameter to suggest when the name is wrong.
    const fn parameter(self) -> &'static str {
        match self {
            NameKind::Service => "Use #[service(\"ShortName\")] to specify a shorter name.",
            NameKind::Group => {
                "Use #[service(..., group = \"ShortName\")], or a path to a &'static str constant."
            }
        }
    }

    /// How the name is called in the messages.
    const fn label(self) -> &'static str {
        match self {
            NameKind::Service => "Service name",
            NameKind::Group => "Channel name",
        }
    }

    /// Length limit, shared with the wire framing.
    const fn max_len(self) -> usize {
        // Part of the iceoryx2 service name: same limit as a service name.
        SERVICE_NAME_LEN
    }
}

/// Validates a service or channel name.
///
/// One implementation for both roles: they become parts of the same iceoryx2
/// service names, so they accept exactly the same characters.
fn validate_name(kind: NameKind, name: &str, span: Span) -> syn::Result<()> {
    let max = kind.max_len();
    if name.len() > max {
        return Err(syn::Error::new(
            span,
            format!(
                "{} '{name}' too long ({} > {max} characters). {}",
                kind.label(),
                name.len(),
                kind.parameter()
            ),
        ));
    }

    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(syn::Error::new(
            span,
            format!(
                "Invalid {} '{name}': only ASCII alphanumeric characters, '_' and '-' are allowed.",
                kind.label().to_lowercase()
            ),
        ));
    }

    if let Some(first) = name.chars().next()
        && !first.is_ascii_alphanumeric()
    {
        return Err(syn::Error::new(
            span,
            format!(
                "Invalid {} '{name}': must start with a letter or a digit.",
                kind.label().to_lowercase()
            ),
        ));
    }

    Ok(())
}

/// One RPC method of a service trait, read once.
///
/// No `Debug`: it holds `syn` nodes, which do not implement it without the
/// `extra-traits` feature of `syn`.
pub struct RpcMethod {
    /// Method name, as written in the trait.
    pub fn_name: Ident,
    /// Name exposed as the method's key on the wire and in the JSON surface.
    ///
    /// Defaults to [`fn_name`](Self::fn_name); `#[name("…")]` overrides it so a
    /// service can follow another naming convention (`PascalCase`, a name with
    /// digits, …) without renaming the Rust method. The wire id is the FNV-1a of
    /// this string, and the JSON and monitoring surfaces dispatch on it, so it is
    /// the contract a caller sees.
    pub wire_name: String,
    /// Identifier of the method on the wire (FNV-1a of [`wire_name`](Self::wire_name)).
    ///
    /// Computed **once**, while the model is read, so every generator emits the
    /// same 4-byte constant and the collision check can compare values instead of
    /// re-reading names. `u32`, not a `u32` expression: the model needs the
    /// number, and `ToTokens` turns it back into a typed literal for the codegen.
    pub method_id: u32,
    /// Request-enum variant holding the arguments
    /// (`{Trait}Request::{Variant}`).
    pub var_name: Ident,
    /// Argument names, without the receiver.
    pub arg_names: Vec<Ident>,
    /// Argument types, in the same order as [`RpcMethod::arg_names`].
    pub arg_types: Vec<Type>,
    /// Declared return type (`Observable<T, E>`), `()` for a one-way method.
    pub output_type: Type,
    /// `T` of the declared return type, `()` for a one-way method.
    pub ok_type: Type,
    /// `E` of the declared return type, `()` for a one-way method.
    pub err_type: Type,
    /// Whether the method is a **notification**.
    ///
    /// The signature is the marker: no return type is a one-way call, published
    /// without a handler and never answered. A return type must be
    /// `Observable<T, E>`, which is what keeps the two vocabularies from being
    /// confused — a value-producing body cannot compile without its type.
    pub oneway: bool,
}

/// Everything the generators need about one `#[service]` trait.
pub struct ServiceModel {
    /// The annotated trait.
    pub trait_name: Ident,
    /// Visibility inherited from the trait; the generated types reuse it.
    pub visibility: Visibility,
    /// Logical service name (`#[service("Name")]`, or the trait name lowercased).
    pub logical_name: String,
    /// Channel shared by the services of the same group.
    pub group: ChannelName,
    /// Service interface version carried in the RPC header.
    pub service_version: u16,
    /// Initial slice length of the channel's publishers, when declared.
    pub max_slice_len: Option<usize>,
    /// Maximum samples a publisher may loan in parallel, when declared.
    pub max_loaned_samples: Option<usize>,
    /// How the channel's publishers grow when a payload exceeds `max_slice_len`.
    pub allocation: AllocationPolicy,
    /// `{Trait}Request`.
    pub req_enum_name: Ident,
    /// `{Trait}Proxy`.
    pub proxy_name: Ident,
    /// `{Trait}Mode`.
    pub mode_name: Ident,
    /// `__{Trait}ServiceInitDefault`.
    pub init_default_name: Ident,
    /// The methods, in declaration order, with their variant discriminants.
    pub methods: Vec<RpcMethod>,
}

/// Reads the optional `#[name("…")]` override of a method's exposed name.
///
/// Accepts both the list form (`#[name("GetName")]`) and the name-value form
/// (`#[name = "GetName"]`). Returns `None` when the attribute is absent, so the
/// caller falls back to the Rust method name. The attribute is consumed here and
/// stripped from the trait before it is re-emitted (see
/// [`strip_method_name_attrs`](crate::service::strip_method_name_attrs)), so the compiler
/// never sees it.
fn read_wire_name(method: &syn::TraitItemFn) -> syn::Result<Option<String>> {
    let mut found: Option<String> = None;
    for attr in &method.attrs {
        if !attr.path().is_ident("name") {
            continue;
        }
        let lit: LitStr = match &attr.meta {
            syn::Meta::List(list) => syn::parse2(list.tokens.clone()).map_err(|_| {
                syn::Error::new_spanned(
                    attr,
                    "expected `#[name(\"MethodName\")]` with a single string literal",
                )
            })?,
            syn::Meta::NameValue(name_value) => match &name_value.value {
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(lit),
                    ..
                }) => lit.clone(),
                _ => {
                    return Err(syn::Error::new_spanned(
                        attr,
                        "expected `#[name = \"MethodName\"]` with a string literal",
                    ));
                }
            },
            syn::Meta::Path(_) => {
                return Err(syn::Error::new_spanned(
                    attr,
                    "expected `#[name(\"MethodName\")]` on the method",
                ));
            }
        };
        if lit.value().is_empty() {
            return Err(syn::Error::new_spanned(
                attr,
                "method name must not be empty",
            ));
        }
        if found.is_some() {
            return Err(syn::Error::new_spanned(
                attr,
                "duplicate `#[name(..)]` attribute on the same method",
            ));
        }
        found = Some(lit.value());
    }
    Ok(found)
}

impl ServiceModel {
    /// Reads and validates the annotated trait.
    ///
    /// This is the only place where the trait is walked: the generators receive
    /// this model or a narrow view built from it, and cannot disagree about what
    /// the trait declares.
    ///
    /// # Errors
    /// Returns a [`syn::Error`] spanned on the offending item: an invalid service
    /// or channel name, a method name over the wire limit, or a method whose
    /// signature is not `-> Observable<T, E>`.
    pub fn read(attr: &ServiceAttr, trait_item: &ItemTrait) -> syn::Result<Self> {
        let trait_name = trait_item.ident.clone();
        let visibility = trait_item.vis.clone();

        let logical_name = attr
            .logical_name
            .clone()
            .unwrap_or_else(|| trait_name.to_string().to_lowercase());
        validate_name(NameKind::Service, &logical_name, trait_name.span())?;

        // No group: the service is alone in its channel, named after itself.
        let group = attr
            .group
            .clone()
            .unwrap_or_else(|| ChannelName::Literal(logical_name.clone()));
        // Only a literal can be read here: a path names a constant the macro
        // cannot evaluate, checked by the generated code instead.
        if let Some(name) = group.literal() {
            validate_name(NameKind::Group, name, trait_name.span())?;
        }

        let methods = trait_item
            .items
            .iter()
            .filter_map(|item| match item {
                TraitItem::Fn(method) => Some(Self::read_method(method)),
                _ => None,
            })
            .collect::<syn::Result<Vec<_>>>()?;

        // A duplicated exposed name is the same key spelled twice: the JSON
        // surface and the monitoring decoder would keep the last arm, making one
        // method unreachable. Report it here, where both Rust methods are still
        // known, rather than as an opaque id collision below.
        for (index, method) in methods.iter().enumerate() {
            if let Some(previous) = methods[..index]
                .iter()
                .find(|earlier| earlier.wire_name == method.wire_name)
            {
                return Err(syn::Error::new(
                    method.fn_name.span(),
                    format!(
                        "duplicate method name '{}': '{}' and '{}' expose the same \
                         key; give one of them a distinct `#[name(..)]`",
                        method.wire_name, previous.fn_name, method.fn_name
                    ),
                ));
            }
        }

        // Two distinct names can hash to the same 4-byte id, and the wire has no
        // second field to tell them apart: the dispatcher would silently keep the
        // last handler registered and the other method would become unreachable.
        // Refusing the collision here, on the second method, is the only point
        // where both names are still known — a runtime check could only report
        // the two ids.
        for (index, method) in methods.iter().enumerate() {
            let Some(previous) = methods[..index]
                .iter()
                .find(|earlier| earlier.method_id == method.method_id)
            else {
                continue;
            };
            return Err(syn::Error::new(
                method.fn_name.span(),
                format!(
                    "method id collision: '{}' and '{}' both hash to {:#010x}; \
                     rename one of them",
                    previous.wire_name, method.wire_name, method.method_id
                ),
            ));
        }

        Ok(Self {
            trait_name: trait_name.clone(),
            visibility,
            logical_name,
            group,
            service_version: attr.service_version,
            max_slice_len: attr.max_slice_len,
            max_loaned_samples: attr.max_loaned_samples,
            allocation: attr.allocation,
            req_enum_name: Ident::new(&format!("{trait_name}Request"), trait_name.span()),
            proxy_name: Ident::new(&format!("{trait_name}Proxy"), trait_name.span()),
            mode_name: Ident::new(&format!("{trait_name}Mode"), trait_name.span()),
            init_default_name: Ident::new(
                &format!("__{trait_name}ServiceInitDefault"),
                trait_name.span(),
            ),
            methods,
        })
    }

    /// Reads one method: name, arguments and return types.
    fn read_method(method: &syn::TraitItemFn) -> syn::Result<RpcMethod> {
        let fn_name = method.sig.ident.clone();
        let fn_name_str = fn_name.to_string();
        // The exposed name defaults to the Rust method name; `#[name("…")]`
        // overrides it so a service can follow another naming convention on the
        // wire and in the JSON surface without renaming the method.
        let wire_name = read_wire_name(method)?.unwrap_or_else(|| fn_name_str.clone());
        // No length limit: the wire carries the id, not the name. The id hashes
        // the exposed name and is computed here, once, so every generator and the
        // collision check below read the same value.
        let method_id = method_id_of(&wire_name);

        let mut arg_names = Vec::new();
        let mut arg_types = Vec::new();
        for arg in method.sig.inputs.iter().skip(1) {
            if let syn::FnArg::Typed(pat_type) = arg
                && let syn::Pat::Ident(pat_ident) = &*pat_type.pat
            {
                arg_names.push(pat_ident.ident.clone());
                arg_types.push((*pat_type.ty).clone());
            }
        }

        // The signature is the marker: no return type means one-way; anything else
        // must be an `Observable<T, E>`, so the two cases cannot be confused.
        let (oneway, output_type, ok_type, err_type) = match &method.sig.output {
            syn::ReturnType::Type(_, ty) => {
                let output_type = (**ty).clone();
                // `-> ()` is rejected with the alternative that works.
                if is_unit_type(&output_type) {
                    return Err(syn::Error::new_spanned(
                        &method.sig.output,
                        "`-> ()` is not an RPC return type: remove the return type (`;`) to \
                         declare a one-way notification, or return `Observable<(), E>` to \
                         answer with no value",
                    ));
                }
                let (ok_type, err_type) = extract_rpc_result_types(&output_type)?;
                (false, output_type, (*ok_type).clone(), (*err_type).clone())
            }
            // No return type: nothing is answered; unit types keep generators generic.
            syn::ReturnType::Default => (
                true,
                syn::parse_quote! { () },
                syn::parse_quote! { () },
                syn::parse_quote! { () },
            ),
        };

        Ok(RpcMethod {
            var_name: Ident::new(&g_variant_name(&fn_name_str), fn_name.span()),
            fn_name,
            wire_name,
            method_id,
            arg_names,
            arg_types,
            output_type,
            ok_type,
            err_type,
            oneway,
        })
    }

    /// The methods in declaration order, paired with their request-enum
    /// discriminant: the position in the trait is the discriminant, so the
    /// provider and the consumer agree without any explicit numbering.
    pub fn numbered_methods(&self) -> impl Iterator<Item = (u8, &RpcMethod)> {
        self.methods
            .iter()
            .enumerate()
            .map(|(index, method)| (index as u8, method))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::quote;

    fn model(attr: proc_macro2::TokenStream, trait_item: proc_macro2::TokenStream) -> ServiceModel {
        let attr: ServiceAttr = syn::parse2(attr).expect("attribute should parse");
        let item: ItemTrait = syn::parse2(trait_item).expect("trait should parse");
        ServiceModel::read(&attr, &item).expect("model should be read")
    }

    #[test]
    fn the_logical_name_defaults_to_the_lowercased_trait_name() {
        let model = model(quote! {}, quote! { trait MyService { } });
        assert_eq!(model.logical_name, "myservice");
        // With no group, the service is alone in its channel.
        assert_eq!(model.group.literal(), Some("myservice"));
    }

    #[test]
    fn the_loan_limit_is_optional() {
        let attr: ServiceAttr = syn::parse2(quote! {}).expect("attribute should parse");
        assert_eq!(attr.max_loaned_samples, None);

        let attr: ServiceAttr =
            syn::parse2(quote! { max_loaned_samples = 8 }).expect("attribute should parse");
        assert_eq!(attr.max_loaned_samples, Some(8));
    }

    #[test]
    fn a_zero_loan_limit_is_refused() {
        let err = syn::parse2::<ServiceAttr>(quote! { max_loaned_samples = 0 })
            .expect_err("zero loans must be refused");
        assert!(err.to_string().contains("greater than 0"), "{err}");
    }

    #[test]
    fn the_allocation_policy_defaults_to_grow() {
        let attr: ServiceAttr = syn::parse2(quote! {}).expect("attribute should parse");
        assert_eq!(attr.allocation, AllocationPolicy::Grow);
    }

    #[test]
    fn the_allocation_policy_accepts_fixed() {
        let attr: ServiceAttr =
            syn::parse2(quote! { allocation = "fixed" }).expect("attribute should parse");
        assert_eq!(attr.allocation, AllocationPolicy::Fixed);
    }

    #[test]
    fn an_invalid_allocation_policy_is_refused() {
        let err = syn::parse2::<ServiceAttr>(quote! { allocation = "best-fit" })
            .expect_err("an unknown policy must be refused");
        assert!(err.to_string().contains("\"grow\" or \"fixed\""), "{err}");
    }

    #[test]
    fn the_group_keeps_a_literal_verbatim() {
        let model = model(quote! { group = "db" }, quote! { trait Db { } });
        assert_eq!(model.group.literal(), Some("db"));
    }

    #[test]
    fn the_group_accepts_a_shared_constant_path() {
        let model = model(
            quote! { group = common::SHARED_CHANNEL },
            quote! { trait Db { } },
        );
        // The macro cannot read a constant, so it keeps the path for codegen.
        assert_eq!(model.group.literal(), None);
        assert_eq!(
            model.group.to_tokens().to_string(),
            quote!(common::SHARED_CHANNEL).to_string()
        );
    }

    #[test]
    fn an_invalid_group_literal_is_refused_at_expansion() {
        let attr: ServiceAttr =
            syn::parse2(quote! { group = "Bad.Name" }).expect("attribute should parse");
        let item: ItemTrait = syn::parse2(quote! { trait Db { } }).expect("trait should parse");
        let err = match ServiceModel::read(&attr, &item) {
            Ok(_) => panic!("an invalid group literal must be refused"),
            Err(err) => err,
        };
        assert!(
            err.to_string().to_lowercase().contains("channel name"),
            "{err}"
        );
    }

    #[test]
    fn the_generated_type_names_derive_from_the_trait() {
        let model = model(quote! { "Db" }, quote! { trait GetPerson { } });
        assert_eq!(model.req_enum_name.to_string(), "GetPersonRequest");
        assert_eq!(model.proxy_name.to_string(), "GetPersonProxy");
        assert_eq!(model.mode_name.to_string(), "GetPersonMode");
    }

    #[test]
    fn a_method_carries_its_variant_arguments_and_result_types() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    async fn get_age(&self, name: String, retry: u8) -> Observable<i32, MyError>;
                }
            },
        );

        assert_eq!(model.methods.len(), 1);
        let method = &model.methods[0];
        assert_eq!(method.fn_name.to_string(), "get_age");
        assert_eq!(method.var_name.to_string(), "GetAge");
        // The receiver is not an argument of the request.
        let names: Vec<String> = method.arg_names.iter().map(|a| a.to_string()).collect();
        assert_eq!(names, vec!["name", "retry"]);
        assert_eq!(method.arg_types.len(), 2);
        assert_eq!(method.ok_type.to_token_stream_string(), "i32");
        assert_eq!(method.err_type.to_token_stream_string(), "MyError");
    }

    #[test]
    fn the_exposed_name_defaults_to_the_rust_method_name() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    async fn get_age(&self) -> Observable<i32, MyError>;
                }
            },
        );
        assert_eq!(model.methods[0].wire_name, "get_age");
        assert_eq!(model.methods[0].method_id, method_id_of("get_age"));
    }

    #[test]
    fn a_name_attribute_overrides_the_exposed_name() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    #[name("GetAgeV2")]
                    async fn get_age(&self) -> Observable<i32, MyError>;
                }
            },
        );
        let method = &model.methods[0];
        // The Rust name is untouched: the variant still derives from `get_age`.
        assert_eq!(method.fn_name.to_string(), "get_age");
        assert_eq!(method.var_name.to_string(), "GetAge");
        assert_eq!(method.wire_name, "GetAgeV2");
        // The wire id follows the exposed name, not the Rust one.
        assert_eq!(method.method_id, method_id_of("GetAgeV2"));
        assert_ne!(method.method_id, method_id_of("get_age"));
    }

    #[test]
    fn the_name_value_form_is_accepted() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    #[name = "Read2"]
                    async fn read(&self) -> Observable<i32, MyError>;
                }
            },
        );
        assert_eq!(model.methods[0].wire_name, "Read2");
    }

    #[test]
    fn a_duplicate_exposed_name_is_refused() {
        let attr: ServiceAttr = syn::parse2(quote! {}).expect("attribute should parse");
        let item: ItemTrait = syn::parse2(quote! {
            trait Db {
                #[name("Same")]
                async fn first(&self) -> Observable<i32, E>;
                #[name("Same")]
                async fn second(&self) -> Observable<i32, E>;
            }
        })
        .expect("trait should parse");
        let err = match ServiceModel::read(&attr, &item) {
            Ok(_) => panic!("two methods exposing the same name must be refused"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("duplicate method name"), "{err}");
    }

    #[test]
    fn an_empty_name_is_refused() {
        let attr: ServiceAttr = syn::parse2(quote! {}).expect("attribute should parse");
        let item: ItemTrait = syn::parse2(quote! {
            trait Db {
                #[name("")]
                async fn read(&self) -> Observable<i32, E>;
            }
        })
        .expect("trait should parse");
        let err = match ServiceModel::read(&attr, &item) {
            Ok(_) => panic!("an empty exposed name must be refused"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("must not be empty"), "{err}");
    }

    #[test]
    fn methods_are_numbered_from_zero_in_declaration_order() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    async fn first(&self) -> Observable<i32, E>;
                    async fn second(&self) -> Observable<i32, E>;
                }
            },
        );
        let numbered: Vec<(u8, String)> = model
            .numbered_methods()
            .map(|(index, method)| (index, method.fn_name.to_string()))
            .collect();
        assert_eq!(
            numbered,
            vec![(0, "first".to_string()), (1, "second".to_string())]
        );
    }

    #[test]
    fn a_method_carries_its_wire_id() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    async fn get_user_age(&self) -> Observable<i32, E>;
                }
            },
        );
        // The value `ice-rpc`'s `method_id_of` pins for the same name.
        assert_eq!(model.methods[0].method_id, 0xebb6_86ef);
    }

    /// The wire has one 4-byte id per method: two names sharing it would leave one
    /// of them unreachable, so the model refuses the pair while both are known.
    #[test]
    fn colliding_method_names_are_refused() {
        // A real FNV-1a 32-bit collision (0xe9cfad21).
        let attr: ServiceAttr = syn::parse2(quote! {}).expect("attribute should parse");
        let item: ItemTrait = syn::parse2(quote! {
            trait Colliding {
                async fn m763399(&self) -> Observable<u8, String>;
                async fn m1109514(&self) -> Observable<u8, String>;
            }
        })
        .expect("trait should parse");

        let err = match ServiceModel::read(&attr, &item) {
            Ok(_) => panic!("two names sharing one wire id must be refused"),
            Err(err) => err,
        };
        let message = err.to_string();
        assert!(message.contains("m763399"), "{message}");
        assert!(message.contains("m1109514"), "{message}");
        assert!(message.contains("0xe9cfad21"), "{message}");
    }

    #[test]
    fn a_name_over_the_limit_is_refused_for_both_roles() {
        let long = "A".repeat(SERVICE_NAME_LEN + 1);

        let err = validate_name(NameKind::Service, &long, Span::call_site()).unwrap_err();
        assert!(err.to_string().contains("Service name"), "{err}");

        let err = validate_name(NameKind::Group, &long, Span::call_site()).unwrap_err();
        let message = err.to_string();
        assert!(message.contains("Channel name"), "{message}");
        assert!(message.contains("group = "), "{message}");
    }

    #[test]
    fn an_invalid_character_is_refused_for_both_roles() {
        assert!(validate_name(NameKind::Service, "Bad.Name", Span::call_site()).is_err());
        assert!(validate_name(NameKind::Group, "Bad/Group", Span::call_site()).is_err());
        // A hyphen and an underscore stay legal on both sides.
        assert!(validate_name(NameKind::Service, "Good-Name_1", Span::call_site()).is_ok());
        assert!(validate_name(NameKind::Group, "Good-Name_1", Span::call_site()).is_ok());
    }

    #[test]
    fn a_name_that_does_not_start_alphanumerically_is_refused() {
        assert!(validate_name(NameKind::Service, "_Hidden", Span::call_site()).is_err());
        assert!(validate_name(NameKind::Group, "-dash", Span::call_site()).is_err());
    }

    /// The signature is the marker: no return type means one-way.
    #[test]
    fn a_method_without_a_return_type_is_a_one_way_notification() {
        let model = model(
            quote! {},
            quote! {
                trait Db {
                    async fn notify(&self, message: String);
                    async fn get(&self) -> Observable<String, String>;
                }
            },
        );

        assert!(model.methods[0].oneway, "no return type: one-way");
        // Unit types keep request-only generators generic; nothing renders them.
        assert_eq!(model.methods[0].ok_type.to_token_stream_string(), "()");
        assert_eq!(model.methods[0].err_type.to_token_stream_string(), "()");
        assert!(!model.methods[1].oneway, "an Observable answers");
    }

    /// `-> ()` is the shape a developer writes *thinking* it means "nothing comes
    /// back". It is refused, and the message names the two forms that do work.
    #[test]
    fn an_explicit_unit_return_type_is_refused_with_the_two_alternatives() {
        let attr: ServiceAttr = syn::parse2(quote! {}).unwrap();
        let item: ItemTrait = syn::parse2(quote! {
            trait Db {
                async fn broken(&self) -> ();
            }
        })
        .unwrap();

        let err = match ServiceModel::read(&attr, &item) {
            Ok(_) => panic!("an explicit `-> ()` must be refused"),
            Err(e) => e,
        };
        let message = err.to_string();
        assert!(message.contains("one-way notification"), "{message}");
        assert!(message.contains("Observable<(), E>"), "{message}");
    }

    #[test]
    fn an_unknown_attribute_parameter_is_refused() {
        let err = syn::parse2::<ServiceAttr>(quote! { unknown = 1 }).unwrap_err();
        assert!(err.to_string().contains("unknown parameter"), "{err}");
    }

    /// Small helper so the assertions read like the type they check.
    trait TokenStreamString {
        fn to_token_stream_string(&self) -> String;
    }

    impl TokenStreamString for Type {
        fn to_token_stream_string(&self) -> String {
            quote!(#self).to_string().replace(' ', "")
        }
    }
}
