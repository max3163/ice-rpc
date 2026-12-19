//! Codegen: `ServiceLifecycle`, `ServiceInit` and `ServiceNamed`
//! implementations for the proxy.

use proc_macro2::TokenStream;
use quote::quote;

use super::ServiceGenContext;
use super::channel::gen_channel_declaration;

/// Generates the [`ServiceLifecycle`](ice_rpc), `ServiceInit` and
/// `ServiceNamed` implementations for the proxy.
pub fn gen_lifecycle(context: &ServiceGenContext<'_>) -> TokenStream {
    let ServiceGenContext {
        trait_name,
        proxy_name,
        mode_name,
        logical_name,
        service_version,
        group,
        json_provider,
        ..
    } = *context;
    let channel_declaration = gen_channel_declaration(context);

    // Without the feature the variant does not exist: the arm cannot compile.
    let json_provider_arm = if json_provider {
        quote! {
            #mode_name::ProviderJson { dispatcher } => {
                // Hands the built dispatcher over; names no JSON symbol.
                let Some(dispatcher) = dispatcher.take()
                else {
                    ice_rpc::codegen::log::error!(
                        "[{}] the JSON dispatcher was already registered",
                        #logical_name
                    );
                    return false;
                };
                // Registered on the channel, whose publishers are sized and
                // configured from these declarations; the thread starts once
                // every provider registered.
                #channel_declaration
                if let Err(e) = ice_rpc::codegen::register_native_service(
                    #group,
                    #logical_name,
                    *dispatcher,
                ) {
                    ice_rpc::codegen::log::error!(
                        "[{}] channel registration failed: {e:?}",
                        #logical_name
                    );
                    return false;
                }
                ice_rpc::codegen::log::info!(
                    "[{}] JSON provider registered on channel '{}'.",
                    #logical_name,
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
    let readiness_json_arm = if json_provider {
        quote! {
            #mode_name::ProviderJson { dispatcher } => {
                ice_rpc::codegen::provider_readiness(dispatcher.is_none(), #group)
            },
        }
    } else {
        quote! {}
    };
    let consumer_readiness_call = quote! {
        ice_rpc::codegen::consumer_readiness(#group, #logical_name, #service_version)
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
                            #channel_declaration
                            if let Err(e) = ice_rpc::codegen::register_native_service(
                                #group,
                                #logical_name,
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
            const SERVICE_NAME: &'static str = #logical_name;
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
