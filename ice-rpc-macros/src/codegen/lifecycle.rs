//! Codegen: `ServiceLifecycle`, `ServiceInit` and `ServiceNamed`
//! implementations for the proxy.

use proc_macro2::TokenStream;
use quote::quote;
use syn::Ident;

/// Generation parameters of the lifecycle code.
pub struct LifecycleGenInput<'a> {
    pub trait_name: &'a Ident,
    pub proxy_name: &'a Ident,
    pub mode_name: &'a Ident,
    pub logical_name_lit: &'a str,
    /// Interface version declared by `#[service(..., version = N)]`.
    pub service_version: u16,
    /// Channel the service is registered on (the `group` of `#[service]`), as
    /// tokens: a literal or a path to a shared constant.
    pub group: &'a TokenStream,
    /// Expression of the initial slice length of the channel's publishers
    /// (`#[service(max_slice_len = N)]`, or the runtime default).
    pub max_slice_len: &'a TokenStream,
    /// Expression of the channel's publisher loan limit
    /// (`#[service(max_loaned_samples = N)]`, or the runtime default).
    pub max_loaned_samples: &'a TokenStream,
    /// Expression of the channel's allocation policy
    /// (`#[service(allocation = "grow" | "fixed")]`, or the runtime default).
    pub allocation_policy: &'a TokenStream,
    /// Whether the `ProviderJson` branch belongs to the expansion (the
    /// `json` block).
    ///
    /// The branch itself names no JSON symbol: `provide_json()` built the
    /// dispatcher and stored it in the variant, so this arm only hands an opaque
    /// value to the transport. That is what keeps the JSON host out of every
    /// binary that never constructs that proxy.
    pub json_provider: bool,
}

/// Generates the [`ServiceLifecycle`](ice_rpc), `ServiceInit` and
/// `ServiceNamed` implementations for the proxy.
pub fn gen_lifecycle(input: &LifecycleGenInput<'_>) -> TokenStream {
    let LifecycleGenInput {
        trait_name,
        proxy_name,
        mode_name,
        logical_name_lit,
        service_version,
        group,
        max_slice_len,
        max_loaned_samples,
        allocation_policy,
        json_provider,
    } = input;

    // Without the feature the variant does not exist: the arm cannot compile.
    let json_provider_arm = if *json_provider {
        quote! {
            #mode_name::ProviderJson { dispatcher } => {
                // Hands the built dispatcher over; names no JSON symbol.
                let Some(dispatcher) = dispatcher.take()
                else {
                    ice_rpc::codegen::log::error!(
                        "[{}] the JSON dispatcher was already registered",
                        #logical_name_lit
                    );
                    return false;
                };
                // Registered on the channel, whose publishers are sized and
                // configured from these declarations; the thread starts once
                // every provider registered.
                ice_rpc::codegen::declare_channel_max_slice_len(#group, #max_slice_len);
                ice_rpc::codegen::declare_channel_max_loaned_samples(
                    #group,
                    #max_loaned_samples,
                );
                ice_rpc::codegen::declare_channel_allocation_policy(
                    #group,
                    #allocation_policy,
                );
                if let Err(e) = ice_rpc::codegen::register_native_service(
                    #group,
                    #logical_name_lit,
                    *dispatcher,
                ) {
                    ice_rpc::codegen::log::error!(
                        "[{}] channel registration failed: {e:?}",
                        #logical_name_lit
                    );
                    return false;
                }
                ice_rpc::codegen::log::info!(
                    "[{}] JSON provider registered on channel '{}'.",
                    #logical_name_lit,
                    #group
                );
                true
            }
        }
    } else {
        quote! {}
    };

    // The JSON branch observes the opaque dispatcher: `Some` before `init()`,
    // `None` once it was handed to the transport.
    let readiness_json_arm = if *json_provider {
        quote! {
            #mode_name::ProviderJson { dispatcher } => {
                ice_rpc::codegen::provider_readiness(dispatcher.is_none(), #group)
            },
        }
    } else {
        quote! {}
    };
    let consumer_readiness_call = quote! {
        ice_rpc::codegen::consumer_readiness(#group, #logical_name_lit, #service_version)
    };

    quote! {
        #[ice_rpc::codegen::async_trait::async_trait]
        impl ice_rpc::codegen::ServiceLifecycle for #proxy_name {
            async fn init(&self) -> bool {
                let mut mode = self.mode.write().await;
                match &mut *mode {
                    #json_provider_arm
                    #mode_name::Provider { local_impl, init_hook, server_started } => {
                        if !*server_started {
                            if !init_hook.on_init().await {
                                ice_rpc::codegen::log::warn!("[{}] on_init() failed, retrying...",
                                    stringify!(#trait_name));
                                return false;
                            }

                            // Registered: the thread starts in `initialize_all`.
                            let dispatcher = #proxy_name::native_dispatcher(local_impl.clone());
                            ice_rpc::codegen::declare_channel_max_slice_len(#group, #max_slice_len);
                            ice_rpc::codegen::declare_channel_max_loaned_samples(
                                #group,
                                #max_loaned_samples,
                            );
                            ice_rpc::codegen::declare_channel_allocation_policy(
                                #group,
                                #allocation_policy,
                            );
                            if let Err(e) = ice_rpc::codegen::register_native_service(
                                #group,
                                #logical_name_lit,
                                dispatcher,
                            ) {
                                ice_rpc::codegen::log::error!(
                                    "[{}] channel registration failed: {e:?}",
                                    stringify!(#trait_name)
                                );
                                return false;
                            }

                            *server_started = true;
                            ice_rpc::codegen::log::info!(
                                "[{}] native service registered on channel '{}'.",
                                stringify!(#trait_name),
                                #group
                            );
                        }
                        true
                    },
                    #mode_name::Consumer => true,
                }
            }
        }

        impl ice_rpc::codegen::ServiceNamed for #proxy_name {
            const SERVICE_NAME: &'static str = #logical_name_lit;
        }

        #[ice_rpc::codegen::async_trait::async_trait]
        impl ice_rpc::ServiceReadiness for #proxy_name {
            async fn readiness(&self) -> Result<ice_rpc::ServiceState, ice_rpc::RpcError> {
                let mode = self.mode.read().await;
                match &*mode {
                    #mode_name::Provider { server_started, .. } => {
                        ice_rpc::codegen::provider_readiness(*server_started, #group)
                    }
                    #mode_name::Consumer => #consumer_readiness_call,
                    #readiness_json_arm
                }
            }
        }

        #[ice_rpc::codegen::async_trait::async_trait]
        impl ice_rpc::ServiceInit for #proxy_name {
            async fn on_init(&self) -> bool {
                ice_rpc::codegen::ServiceLifecycle::init(self).await
            }
            fn dependencies(&self) -> Vec<&'static str> {
                self.deps.clone()
            }
        }
    }
}
