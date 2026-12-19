//! The channel manifest: a provider publishes its actual services (name and
//! interface version) in the response service attributes, and a consumer reads
//! them so readiness is a per-service verdict even when a group is shared.
//!
//! Dedicated binary: `initialize_all` seals the provider channel registry.

#![allow(missing_docs)]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use ice_rpc::{Event, Observable, ReadinessError, ServiceReadiness, ServiceState, service};

/// Boots ice-rpc once for the whole test binary.
fn init_global() {
    static GUARD: std::sync::OnceLock<ice_rpc::codegen::ShutdownGuard> = std::sync::OnceLock::new();
    GUARD.get_or_init(ice_rpc::codegen::init_without_ctrl_c);
}

#[service("ManifestAlpha", group = "manifestgroup")]
#[async_trait::async_trait]
pub trait ManifestAlpha: Send + Sync + 'static {
    async fn ping(&self) -> Observable<i32, String>;
}

struct AlphaImpl;

#[async_trait::async_trait]
impl ManifestAlpha for AlphaImpl {
    async fn ping(&self) -> Observable<i32, String> {
        Observable::from_events([Event::Next(1), Event::Complete])
    }
}

#[service("ManifestBeta", group = "manifestgroup")]
#[async_trait::async_trait]
pub trait ManifestBeta: Send + Sync + 'static {
    async fn ping(&self) -> Observable<i32, String>;
}

struct BetaImpl;

#[async_trait::async_trait]
impl ManifestBeta for BetaImpl {
    async fn ping(&self) -> Observable<i32, String> {
        Observable::from_events([Event::Next(2), Event::Complete])
    }
}

/// Declared on the same group, never provided: the manifest must not list it.
#[service("ManifestGamma", group = "manifestgroup")]
#[async_trait::async_trait]
pub trait ManifestGamma: Send + Sync + 'static {
    async fn ping(&self) -> Observable<i32, String>;
}

#[service("ManifestVersioned", group = "manifestversion", version = 2)]
#[async_trait::async_trait]
pub trait ManifestVersioned: Send + Sync + 'static {
    async fn ping(&self) -> Observable<i32, String>;
}

struct VersionedImpl;

#[async_trait::async_trait]
impl ManifestVersioned for VersionedImpl {
    async fn ping(&self) -> Observable<i32, String> {
        Observable::from_events([Event::Next(2), Event::Complete])
    }
}

/// The manifest of a shared group lists the provided services only, and the
/// version carried by each entry gates readiness.
#[test]
fn the_manifest_gives_a_verdict_per_service_and_version() {
    init_global();
    let locator = ice_rpc::locator();
    ice_rpc::rt::block_on(async {
        locator
            .register(ManifestAlphaProxy::provide(AlphaImpl))
            .await;
        locator.register(ManifestBetaProxy::provide(BetaImpl)).await;
        locator
            .register(ManifestVersionedProxy::provide(VersionedImpl))
            .await;
        locator.initialize_all().await.expect("initialize_all");
    });

    // Provided services become ready once their channel exists.
    let alpha_state = ice_rpc::rt::block_on(
        locator.wait_until_ready::<ManifestAlphaProxy>(Duration::from_secs(2)),
    )
    .expect("ManifestAlpha becomes ready");
    assert_eq!(alpha_state, ServiceState::Ready);

    let beta_state = ice_rpc::rt::block_on(
        locator.wait_until_ready::<ManifestBetaProxy>(Duration::from_secs(2)),
    )
    .expect("ManifestBeta becomes ready");
    assert_eq!(beta_state, ServiceState::Ready);

    // The group channel is alive, yet the undeclared service is not served.
    assert!(
        ice_rpc::is_provider_connected("manifestgroup").expect("probe answers"),
        "the shared channel must exist"
    );
    let gamma = ManifestGammaProxy::consume();
    let gamma_state = ice_rpc::rt::block_on(gamma.readiness()).expect("probe answers");
    assert_eq!(
        gamma_state,
        ServiceState::Unregistered,
        "the manifest must not list a service the provider never registered"
    );
    let gamma_error = ice_rpc::rt::block_on(
        locator.wait_until_ready::<ManifestGammaProxy>(Duration::from_millis(50)),
    )
    .expect_err("an unregistered service never becomes ready");
    assert!(
        matches!(
            gamma_error,
            ReadinessError::Timeout {
                last: ServiceState::Unregistered,
                ..
            }
        ),
        "unexpected error: {gamma_error}"
    );

    // Version 2 is ready; the same logical service at version 1 is not.
    let versioned_state = ice_rpc::rt::block_on(
        locator.wait_until_ready::<ManifestVersionedProxy>(Duration::from_secs(2)),
    )
    .expect("ManifestVersioned becomes ready");
    assert_eq!(versioned_state, ServiceState::Ready);

    let wrong_version =
        ice_rpc::codegen::consumer_readiness("manifestversion", "ManifestVersioned", 1)
            .expect("probe answers");
    assert_eq!(wrong_version, ServiceState::Unregistered);

    let right_version =
        ice_rpc::codegen::consumer_readiness("manifestversion", "ManifestVersioned", 2)
            .expect("probe answers");
    assert_eq!(right_version, ServiceState::Ready);
}
