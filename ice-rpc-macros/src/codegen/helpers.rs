//! Helpers for manipulating names and types for code generation.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{GenericArgument, PathArguments, Type};

/// Prefixes every top-level item of `tokens` with `#[allow(missing_docs)]`.
///
/// The generated surface mechanically mirrors the user's `#[service]` trait, so
/// a consumer crate that opts into the `missing_docs` lint would receive dozens
/// of warnings on items it can neither rename nor document.
///
/// The user's trait is deliberately *not* routed through this helper.
pub(crate) fn allow_missing_docs(tokens: TokenStream) -> TokenStream {
    let file: syn::File = match syn::parse2(tokens.clone()) {
        Ok(file) => file,
        // If parsing ever failed, emitting the tokens unchanged is better.
        Err(_) => return tokens,
    };
    let mut out = TokenStream::new();
    for item in file.items {
        out.extend(quote! {
            #[allow(missing_docs)]
            #item
        });
    }
    out
}

/// Converts a `snake_case` method name into `PascalCase` for the enum variants.
///
/// # Examples
/// ```ignore
/// assert_eq!(g_variant_name("get_user_name"), "GetUserName");
/// ```
pub(crate) fn g_variant_name(s: &str) -> String {
    let mut result = String::new();
    let mut capitalize_next = true;
    for c in s.chars() {
        if c == '_' {
            capitalize_next = true;
        } else if capitalize_next {
            result.push(c.to_ascii_uppercase());
            capitalize_next = false;
        } else {
            result.push(c);
        }
    }
    result
}

/// Returns `true` for the unit type `()`.
///
/// The generated decoder formats the success value with `Display`, which `()`
/// does not implement; the unit case therefore takes a dedicated code path.
///
/// Not gated by `cfg`: only the decoder calls it, the decoder module is compiled
/// in every build, and whether the decoder is *generated* is decided by
/// [`crate::features::Features`] rather than by a Cargo feature.
pub(crate) fn is_unit_type(ty: &Type) -> bool {
    matches!(ty, Type::Tuple(tuple) if tuple.elems.is_empty())
}

/// Extracts the `(OkType, ErrType)` types from the return type of an RPC method.
///
/// The only supported form is `Observable<T, E>`; `Observable` may be written
/// through any path (`ice_rpc::Observable<T, E>`), matched on its last segment.
///
/// # Returns
/// Tuple `(OkType, ErrType)` as `Box<Type>`.
///
/// # Errors
/// Returns a [`syn::Error`] spanned on the offending type when the shape is not
/// `Observable<T, E>`. The caller turns it into a `compile_error!` pointing at
/// the method, instead of panicking inside the macro.
pub fn extract_rpc_result_types(ty: &Type) -> syn::Result<(Box<Type>, Box<Type>)> {
    let invalid =
        || syn::Error::new_spanned(ty, "invalid RPC return type: expected `Observable<T, E>`");

    let Type::Path(type_path) = ty else {
        return Err(invalid());
    };
    let Some(last_segment) = type_path.path.segments.last() else {
        return Err(invalid());
    };
    if last_segment.ident != "Observable" {
        return Err(invalid());
    }
    let PathArguments::AngleBracketed(arguments) = &last_segment.arguments else {
        return Err(invalid());
    };
    if arguments.args.len() != 2 {
        return Err(invalid());
    }
    let mut args = arguments.args.iter();
    let (Some(GenericArgument::Type(ok_type)), Some(GenericArgument::Type(err_type))) =
        (args.next(), args.next())
    else {
        return Err(invalid());
    };
    Ok((Box::new(ok_type.clone()), Box::new(err_type.clone())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn variant_name_simple() {
        assert_eq!(g_variant_name("hello"), "Hello");
    }

    #[test]
    fn variant_name_snake_case() {
        assert_eq!(g_variant_name("get_user_name"), "GetUserName");
    }

    #[test]
    fn variant_name_single_word() {
        assert_eq!(g_variant_name("name"), "Name");
    }

    #[test]
    fn variant_name_already_pascal() {
        assert_eq!(g_variant_name("UserName"), "UserName");
    }

    #[test]
    fn variant_name_empty() {
        assert_eq!(g_variant_name(""), "");
    }

    #[test]
    fn variant_name_multiple_underscores() {
        assert_eq!(g_variant_name("get__user___name"), "GetUserName");
    }

    #[test]
    fn variant_name_trailing_underscore() {
        assert_eq!(g_variant_name("get_name_"), "GetName");
    }

    #[test]
    fn variant_name_leading_underscore() {
        assert_eq!(g_variant_name("_private"), "Private");
    }

    #[test]
    fn extract_rpc_types_from_observable() {
        let ty: syn::Type = parse_quote! { crate::Observable<i32, String> };
        let (ok_type, err_type) = extract_rpc_result_types(&ty).unwrap();
        let ok_str = quote::quote! { #ok_type }.to_string();
        let err_str = quote::quote! { #err_type }.to_string();
        assert_eq!(ok_str, "i32");
        assert_eq!(err_str, "String");
    }

    #[test]
    fn extract_rpc_types_from_a_bare_observable() {
        let ty: syn::Type = parse_quote! { Observable<(), Error> };
        let (ok_type, err_type) = extract_rpc_result_types(&ty).unwrap();
        assert_eq!(quote::quote! { #ok_type }.to_string(), "()");
        assert_eq!(quote::quote! { #err_type }.to_string(), "Error");
    }

    #[test]
    fn extract_rpc_types_refuses_a_non_observable_type() {
        let ty: syn::Type = parse_quote! { Result<i32, String> };
        let error = match extract_rpc_result_types(&ty) {
            Ok(_) => panic!("a non-Observable return type must be refused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("expected `Observable<T, E>`"));
    }

    #[test]
    fn extract_rpc_types_refuses_a_wrong_arity() {
        let ty: syn::Type = parse_quote! { Observable<i32> };
        let error = match extract_rpc_result_types(&ty) {
            Ok(_) => panic!("an Observable with one parameter must be refused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("expected `Observable<T, E>`"));
    }
}
