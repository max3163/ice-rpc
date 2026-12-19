//! Codegen: sub-modules specialized by role (server, proxy, etc.).

use proc_macro2::TokenStream;
use syn::{Ident, Visibility};

// Compiled whatever the build asks for: a generator is called according to
// `Features`, never to `cfg!` — see `crate::features`.
#[cfg_attr(not(feature = "monitoring"), allow(dead_code))]
pub mod channel;
pub mod decoder;
pub mod helpers;
pub mod json;
pub mod lifecycle;
pub mod proxy;
pub mod server;

/// Per-service tokens shared by every generator.
///
/// Built once by the `#[service]` expansion, so the proxy, lifecycle and
/// per-method generators read the same names, channel configuration and flags
/// instead of receiving duplicate copies of them.
#[derive(Clone, Copy)]
pub struct ServiceGenContext<'a> {
    /// Annotated trait name (`DatabaseService`).
    pub trait_name: &'a Ident,
    /// Generated request enum (`{Trait}Request`).
    pub req_enum_name: &'a Ident,
    /// Generated proxy struct (`{Trait}Proxy`).
    pub proxy_name: &'a Ident,
    /// Generated mode enum (`{Trait}Mode`).
    pub mode_name: &'a Ident,
    /// Generated default init-hook wrapper (`__{Trait}ServiceInitDefault`).
    pub init_default_name: &'a Ident,
    /// Visibility inherited from the trait.
    pub visibility: &'a Visibility,
    /// Logical service name.
    pub logical_name: &'a str,
    /// Interface version carried in the RPC header.
    pub service_version: u16,
    /// Channel tokens (`group`, literal or shared constant).
    pub group: &'a TokenStream,
    /// Initial slice length tokens (explicit value or runtime default).
    pub max_slice_len: &'a TokenStream,
    /// Publisher loan limit tokens (explicit value or runtime default).
    pub max_loaned_samples: &'a TokenStream,
    /// Allocation policy tokens (explicit value or runtime default).
    pub allocation_policy: &'a TokenStream,
    /// `<Proxy>::SERVICE` constant tokens.
    pub service_ref: &'a TokenStream,
    /// `<Proxy>::SERVICE_NAME` constant tokens.
    pub service_name: &'a TokenStream,
    /// Whether the JSON provider block belongs to the expansion.
    pub json_provider: bool,
    /// Whether this service opts out of emitting spans.
    pub no_tracing: bool,
}
