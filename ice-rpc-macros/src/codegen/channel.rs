//! Codegen: the channel configuration declaration.

use proc_macro2::TokenStream;
use quote::quote;

use super::ServiceGenContext;

/// Emits the single runtime call that declares the channel configuration.
///
/// Both the consumer proxy and the provider registration declare the channel
/// from the same tokens, so the two sides cannot drift apart.
pub(crate) fn gen_channel_declaration(context: &ServiceGenContext<'_>) -> TokenStream {
    let ServiceGenContext {
        group,
        max_slice_len,
        max_loaned_samples,
        allocation_policy,
        ..
    } = *context;
    quote! {
        ice_rpc::codegen::declare_channel(
            #group,
            ice_rpc::codegen::ChannelConfig::new(
                #max_slice_len,
                #max_loaned_samples,
                #allocation_policy,
            ),
        );
    }
}
