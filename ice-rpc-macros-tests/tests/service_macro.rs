#![allow(missing_docs)] // test/example target: documented by Readme.md, not part of a published API
#![allow(clippy::unwrap_used)] // tests/examples/benches may panic
#![allow(unexpected_cfgs)]
// Integration tests for the `#[service]` procedural macro.
//
// `#[service]` MUST be placed before `#[async_trait::async_trait]`, and the
// trait MUST have `Send + Sync + 'static` as supertraits.

use ice_rpc::codegen::ServiceNamed;
use ice_rpc::{self, Observable, ServiceInit};
use ice_rpc_macros::service;

// Test 1: macro without parameter (name = the trait name in lowercase)

#[service]
#[async_trait::async_trait]
pub trait Calculator: Send + Sync + 'static {
    async fn add(&self, a: i32, b: i32) -> Observable<i32, String>;
}

#[test]
fn test_generated_types_exist() {
    let _proxy = CalculatorProxy::consume();
    assert_eq!(_proxy.service_name(), "calculator");
}

#[test]
fn test_request_enum_has_variant() {
    let req = CalculatorRequest::Add { a: 1, b: 2 };
    match req {
        CalculatorRequest::Add { a, b } => {
            assert_eq!(a, 1);
            assert_eq!(b, 2);
        }
    }
}

// Test 2: macro with an explicit name

#[service("CustomName")]
#[async_trait::async_trait]
pub trait NamedService: Send + Sync + 'static {
    async fn ping(&self) -> Observable<(), String>;
}

#[test]
fn test_custom_service_name() {
    let proxy = NamedServiceProxy::consume();
    assert_eq!(proxy.service_name(), "CustomName");
}

#[test]
fn test_custom_name_request_enum() {
    let req = NamedServiceRequest::Ping {};
    match req {
        NamedServiceRequest::Ping {} => {} // OK
    }
}

// Test 3: the proxy implements ServiceInit and ServiceNamed

#[test]
fn test_proxy_implements_service_init() {
    fn _assert_service_init<T: ServiceInit + ServiceNamed + Send + Sync + 'static>(_t: &T) {}
    let proxy = CalculatorProxy::consume();
    _assert_service_init(&*proxy);
}

// Test 4: Provider mode with provide()

struct CalcImpl;

#[async_trait::async_trait]
impl Calculator for CalcImpl {
    async fn add(&self, a: i32, b: i32) -> Observable<i32, String> {
        // Channel-free single-value response.
        ice_rpc::Observable::from_events([ice_rpc::Event::Next(a + b), ice_rpc::Event::Complete])
    }
}

#[test]
fn test_proxy_provide_creates_provider() {
    let _proxy = CalculatorProxy::provide(CalcImpl);
}

#[test]
fn test_proxy_provide_with_init_creates_provider_with_deps() {
    struct CalcWithInit(CalcImpl);

    #[async_trait::async_trait]
    impl Calculator for CalcWithInit {
        async fn add(&self, a: i32, b: i32) -> Observable<i32, String> {
            self.0.add(a, b).await
        }
    }

    #[async_trait::async_trait]
    impl ServiceInit for CalcWithInit {
        fn dependencies(&self) -> Vec<&'static str> {
            vec!["OtherService"]
        }
    }

    let _proxy = CalculatorProxy::provide_with_init(CalcWithInit(CalcImpl));
}

// Test 5: the proxy struct is Send + Sync

#[test]
fn test_proxy_struct_is_send_sync() {
    let proxy = CalculatorProxy::consume();
    let _: &dyn Send = &proxy;
    let _: &dyn Sync = &proxy;
}

// Test 7: a service name of exactly 64 bytes (= SERVICE_NAME_LEN) is accepted

/// Exactly 64 bytes: the maximum the macro accepts, and the capacity of the
/// `RpcHeader` `StaticString<64>`. A name at the limit must survive verbatim.
#[service("MaxLenServiceAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")]
#[async_trait::async_trait]
pub trait MaxLenNameService: Send + Sync + 'static {
    async fn ping(&self) -> Observable<(), String>;
}

#[test]
fn test_service_name_at_max_length_is_accepted_verbatim() {
    assert_eq!(
        <MaxLenNameServiceProxy as ServiceNamed>::SERVICE_NAME.len(),
        64,
        "a 64-byte service name must be accepted without truncation"
    );
    assert_eq!(MaxLenNameServiceProxy::consume().service_name().len(), 64);
}

// Test 8: `#[service(version = N)]`

#[service(version = 2)]
#[async_trait::async_trait]
pub trait VersionedService: Send + Sync + 'static {
    async fn ping(&self) -> Observable<(), String>;
}

#[test]
fn test_versioned_service_compiles() {
    let proxy = VersionedServiceProxy::consume();
    let _ = &proxy;
}

// Test 9: several `#[service]` parameters at once

#[service(
    "AllParamsService",
    version = 3,
    group = "allparams",
    max_slice_len = 4096,
    max_loaned_samples = 8,
    allocation = "fixed"
)]
#[async_trait::async_trait]
pub trait AllParamsService: Send + Sync + 'static {
    async fn ping(&self) -> Observable<(), String>;
}

#[test]
fn test_all_service_parameters_compile() {
    let proxy = AllParamsServiceProxy::consume();
    let _ = &proxy;
}

// Test 10: a method with no return type is a one-way notification

#[service("NotifyService", group = "notify")]
#[async_trait::async_trait]
pub trait NotifyService: Send + Sync + 'static {
    /// No return type: nothing comes back.
    async fn notify(&self, message: String);
}

/// The generated caller is **synchronous** and answers the emitter's own
/// question — was the sample taken — instead of a result that cannot exist.
#[test]
fn test_one_way_caller_is_synchronous_and_returns_delivery() {
    fn caller(proxy: &NotifyServiceProxy, message: String) -> Result<bool, ice_rpc::RpcError> {
        proxy.notify(message)
    }

    // The trait keeps the notification shape, which is what `dyn Trait` and the
    // gateway use.
    fn _trait_shape(service: &dyn NotifyService) {
        std::mem::drop(service.notify(String::new()));
    }

    let _ = caller;
}

// Test 11: the liveness probe generated on every proxy

/// `{Proxy}::is_provider_connected()` needs no proxy instance and, above all,
/// answers instead of failing when the channel was never created: that is what
/// makes it usable as a readiness check *before* a provider is started.
#[test]
fn test_proxy_reports_whether_a_provider_is_connected() {
    // The `group` of `AllParamsService`: no test process serves it.
    let connected = AllParamsServiceProxy::is_provider_connected()
        .expect("an unknown channel must answer, not fail");
    assert!(
        !connected,
        "no provider serves this channel in the test process"
    );
}

// Test 12: `group` accepts a shared `&'static str` constant

/// Channel shared by the service below, as a `common` crate would expose it.
pub const SHARED_CHANNEL: &str = "shared-const-channel";

/// A second shared name, reached through a module path.
pub mod channel_names {
    /// Channel of the service declared below.
    pub const DB: &str = "const-db";
}

#[service("SharedConstA", group = SHARED_CHANNEL)]
#[async_trait::async_trait]
pub trait SharedConstA: Send + Sync + 'static {
    async fn ping(&self) -> Observable<(), String>;
}

#[service("SharedConstB", group = channel_names::DB)]
#[async_trait::async_trait]
pub trait SharedConstB: Send + Sync + 'static {
    async fn ping(&self) -> Observable<(), String>;
}

/// The generated constant is the shared one, so a caller reads the channel from
/// `GROUP` and no service repeats the literal.
#[test]
fn test_group_accepts_a_shared_constant() {
    assert_eq!(SharedConstAProxy::GROUP, SHARED_CHANNEL);
    assert_eq!(SharedConstBProxy::GROUP, channel_names::DB);
}

// Test 13: `#[name(..)]` renames the exposed method key without renaming the
// Rust method. The JSON surface (and the wire id) follow the override, which is
// what lets a service adopt another naming convention — `PascalCase`, a name with
// digits — while the Rust method keeps its idiomatic name.

#[service("RenamedService")]
#[async_trait::async_trait]
pub trait RenamedService: Send + Sync + 'static {
    /// Renamed to `PascalCase` on the wire and in the JSON surface.
    #[name("GetName")]
    async fn get_name(&self, key: String) -> Observable<String, String>;

    /// A versioned name carrying digits, still `read_v2` in Rust.
    #[name("read_v2_0")]
    async fn read_v2(&self) -> Observable<i32, String>;
}

/// The trait keeps its Rust method names, which is what `dyn Trait` and the
/// provider call through.
struct RenamedImpl;

#[async_trait::async_trait]
impl RenamedService for RenamedImpl {
    async fn get_name(&self, key: String) -> Observable<String, String> {
        ice_rpc::Observable::from_events([ice_rpc::Event::Next(key), ice_rpc::Event::Complete])
    }

    async fn read_v2(&self) -> Observable<i32, String> {
        ice_rpc::Observable::from_events([ice_rpc::Event::Next(2), ice_rpc::Event::Complete])
    }
}

#[test]
fn test_name_attribute_renames_the_json_surface() {
    use ice_rpc::codegen::JsonInvoker;

    let proxy = RenamedServiceProxy::consume();
    let names: Vec<&str> = proxy.methods().iter().map(|method| method.name).collect();
    assert_eq!(
        names,
        vec!["GetName", "read_v2_0"],
        "the JSON surface must expose the `#[name(..)]` keys"
    );

    // The Rust methods keep their names: the proxy still implements the trait,
    // which is what lets it stand in for the implementation.
    fn _trait_shape(service: &dyn RenamedService) {
        std::mem::drop(service.get_name(String::new()));
        std::mem::drop(service.read_v2());
    }
    let _ = &proxy;
    let _ = RenamedImpl;
}

// Test 14: the readiness probe generated on every proxy

/// The generated probe observes the channel without waiting: a consumer proxy
/// answers `Unregistered` when no provider serves its channel, and a provider
/// proxy answers `Registered` before its `init()` ran.
#[test]
fn test_proxy_reports_readiness() {
    use ice_rpc::{ServiceReadiness, ServiceState};

    fn _assert_readiness<T: ServiceReadiness>(_t: &T) {}

    let consumer = AllParamsServiceProxy::consume();
    _assert_readiness(&*consumer);
    let state = ice_rpc::rt::block_on(consumer.readiness()).expect("the probe answers");
    assert_eq!(state, ServiceState::Unregistered);

    let provider = CalculatorProxy::provide(CalcImpl);
    let state = ice_rpc::rt::block_on(provider.readiness()).expect("the probe answers");
    assert_eq!(state, ServiceState::Registered);
}
