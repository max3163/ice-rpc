//! Unit tests of the service locator.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

/// Guards the **process-global** locator, which only [`initialize_all`]
/// touches: it starts the registered transport channels, which is global
/// state and cannot run on a per-test instance. Every other test builds its
/// own [`ServiceLocator::new_for_test`] and needs no lock.
fn locator_lock() -> &'static Mutex<()> {
    static LOCK: Mutex<()> = Mutex::new(());
    &LOCK
}

/// What a mock provider remembers: how it answers, and who observed it.
struct MockState {
    init_result: bool,
    dependencies: Vec<&'static str>,
    init_calls: Arc<AtomicUsize>,
    init_order: Arc<Mutex<Vec<&'static str>>>,
}

impl Default for MockState {
    fn default() -> Self {
        Self {
            init_result: true,
            dependencies: Vec::new(),
            init_calls: Arc::new(AtomicUsize::new(0)),
            init_order: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

/// Declares a provider mock. `SERVICE_NAME` is a constant, so two names need
/// two types; every instance shares the same [`MockState`] shape.
macro_rules! provider_mock {
    ($name:ident, $service:literal) => {
        struct $name(MockState);

        impl ServiceNamed for $name {
            const SERVICE_NAME: &'static str = $service;
        }

        #[async_trait::async_trait]
        impl ServiceInit for $name {
            fn dependencies(&self) -> Vec<&'static str> {
                self.0.dependencies.clone()
            }
        }

        #[async_trait::async_trait]
        impl ServiceLifecycle for $name {
            async fn init(&self) -> bool {
                self.0.init_calls.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut order) = self.0.init_order.lock() {
                    order.push($service);
                }
                self.0.init_result
            }
        }
    };
}

// A provider that is its own consumer: `get::<T>` returns the instance, no proxy.
provider_mock!(EchoService, "LocatorEcho");

impl ServiceConsumer for EchoService {
    // A static constructor cannot read a per-instance counter: the tests check
    // `Arc::ptr_eq` with the registered provider instead.
    fn consume_proxy() -> Arc<Self> {
        Arc::new(EchoService(MockState::default()))
    }
}

// A consumer-only service: `get::<T>` must build it lazily, once.
struct ConfigService;

impl ServiceNamed for ConfigService {
    const SERVICE_NAME: &'static str = "LocatorConfig";
}

impl ServiceConsumer for ConfigService {
    fn consume_proxy() -> Arc<Self> {
        Arc::new(ConfigService)
    }
}

// A name shared by a provider and an unrelated consumer type.
provider_mock!(NamesakeProvider, "LocatorNamesake");

struct NamesakeConsumer;

impl ServiceNamed for NamesakeConsumer {
    const SERVICE_NAME: &'static str = "LocatorNamesake";
}

impl ServiceConsumer for NamesakeConsumer {
    fn consume_proxy() -> Arc<Self> {
        Arc::new(NamesakeConsumer)
    }
}

#[async_trait::async_trait]
impl ServiceReadiness for NamesakeConsumer {
    async fn readiness(&self) -> Result<ServiceState, crate::RpcError> {
        Ok(ServiceState::Unregistered)
    }
}

/// Readiness mock: the test chooses what the probe answers and whether the
/// initialization succeeds.
struct ReadyMock {
    state: Mutex<ServiceState>,
    init_ok: bool,
}

impl ReadyMock {
    fn new(state: ServiceState) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(state),
            init_ok: true,
        })
    }

    fn failing() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ServiceState::Registered),
            init_ok: false,
        })
    }
}

impl ServiceNamed for ReadyMock {
    const SERVICE_NAME: &'static str = "LocatorReady";
}

#[async_trait::async_trait]
impl ServiceInit for ReadyMock {
    async fn on_init(&self) -> bool {
        self.init_ok
    }
}

#[async_trait::async_trait]
impl ServiceLifecycle for ReadyMock {
    async fn init(&self) -> bool {
        self.init_ok
    }
}

impl ServiceConsumer for ReadyMock {
    fn consume_proxy() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ServiceState::Registered),
            init_ok: true,
        })
    }
}

#[async_trait::async_trait]
impl ServiceReadiness for ReadyMock {
    async fn readiness(&self) -> Result<ServiceState, crate::RpcError> {
        Ok(*self.state.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

provider_mock!(FirstService, "LocatorFirst");
provider_mock!(SecondService, "LocatorSecond");
provider_mock!(BrokenService, "LocatorBroken");

#[test]
fn a_registered_provider_is_handed_back_without_a_proxy() {
    let locator = ServiceLocator::new_for_test();

    let state = MockState {
        init_result: true,
        ..MockState::default()
    };
    let init_calls = state.init_calls.clone();
    let provider = Arc::new(EchoService(state));

    assert!(
        !pollster::block_on(locator.register(provider.clone())),
        "a fresh name is an addition, not a replacement"
    );
    // Absolute, not a delta: the registry is private to this test.
    assert_eq!(locator.service_count(), 1, "one name, one entry");
    assert!(locator.service_names().contains(&"LocatorEcho"));

    // Fast-path 1: the same instance back proves no proxy was built.
    let fetched = pollster::block_on(locator.get::<EchoService>())
        .expect("a registered provider is returned");
    assert!(
        Arc::ptr_eq(&fetched, &provider),
        "the very same instance must come back"
    );
    assert_eq!(
        init_calls.load(Ordering::Relaxed),
        0,
        "registering a service runs no initialization hook"
    );
}

/// Re-registering a name **replaces** the previous entry: the count does not
/// grow, and `register` says so. This is the regression guard for the
/// order-dependent test that assumed a fresh registry.
#[test]
fn registering_the_same_name_twice_replaces_the_entry() {
    let locator = ServiceLocator::new_for_test();

    let first = pollster::block_on(locator.register(Arc::new(EchoService(MockState::default()))));
    let second = pollster::block_on(locator.register(Arc::new(EchoService(MockState::default()))));

    assert!(!first, "the name was new");
    assert!(second, "the second registration replaces the first");
    assert_eq!(locator.service_count(), 1, "one name maps to one entry");
}

#[test]
fn an_unregistered_service_is_built_once_and_cached() {
    let locator = ServiceLocator::new_for_test();

    // Slow path: the proxy is built, then cached (fast-path 2 answers next).
    let first = pollster::block_on(locator.get::<ConfigService>()).expect("a proxy is built");
    let second = pollster::block_on(locator.get::<ConfigService>()).expect("the cache answers");

    // The same `Arc` twice is what "built once" means: a second build would
    // hand back a different allocation.
    assert!(Arc::ptr_eq(&first, &second), "the cached proxy is reused");
    assert_eq!(first.service_name(), "LocatorConfig");
    // A lazily built proxy is not a registered provider.
    assert!(!locator.service_names().contains(&"LocatorConfig"));
}

#[test]
fn a_name_registered_under_another_type_is_not_returned() {
    let locator = ServiceLocator::new_for_test();
    pollster::block_on(locator.register(Arc::new(NamesakeProvider(MockState::default()))));

    // Registered under another type: `None` rather than a foreign instance.
    assert!(pollster::block_on(locator.get::<NamesakeConsumer>()).is_none());
}

#[test]
fn initialize_all_orders_dependencies_and_reports_a_failure() {
    // `initialize_all` starts global transport channels: process-wide locator.
    let _guard = locator_lock().lock().unwrap_or_else(|e| e.into_inner());
    let locator = ServiceLocator::global();

    let init_order: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let second = Arc::new(SecondService(MockState {
        init_order: init_order.clone(),
        ..MockState::default()
    }));
    // `First` depends on `Second`, registered first: the sort must reorder.
    let first = Arc::new(FirstService(MockState {
        dependencies: vec!["LocatorSecond"],
        init_order: init_order.clone(),
        ..MockState::default()
    }));
    pollster::block_on(locator.register(first.clone()));
    pollster::block_on(locator.register(second.clone()));

    pollster::block_on(locator.initialize_all()).expect("every service initializes");

    let recorded = init_order.lock().expect("init order").clone();
    let first_at = recorded
        .iter()
        .position(|name| *name == "LocatorFirst")
        .expect("First was initialized");
    let second_at = recorded
        .iter()
        .position(|name| *name == "LocatorSecond")
        .expect("Second was initialized");
    assert!(
        second_at < first_at,
        "a dependency must initialize first: {recorded:?}"
    );
    assert_eq!(first.0.init_calls.load(Ordering::Relaxed), 1);
    assert_eq!(second.0.init_calls.load(Ordering::Relaxed), 1);

    // A provider that refuses to initialize aborts the pass, and names itself.
    let broken = Arc::new(BrokenService(MockState {
        init_result: false,
        ..MockState::default()
    }));
    pollster::block_on(locator.register(broken));
    let error = pollster::block_on(locator.initialize_all()).expect_err("the pass fails");
    assert!(error.contains("LocatorBroken"), "{error}");
}

#[test]
fn shutdown_handles_are_registered_on_the_locator() {
    let locator = ServiceLocator::new_for_test();
    // Both handles complete immediately, so taking ownership of them is the
    // whole behaviour under test.
    locator.register_shutdown_handle(crate::rt::spawn_blocking(|| {}));
    locator.register_shutdown_thread(std::thread::spawn(|| {}));
}

#[test]
fn topological_order_respects_dependencies_and_ignores_external_ones() {
    // `DatabaseService` depends on `ConfigService`, registered after it.
    assert_eq!(
        topological_order(
            &["DatabaseService", "ConfigService"],
            &[vec!["ConfigService"], vec![]]
        ),
        vec![1, 0]
    );
    // Independent services keep the registration order.
    assert_eq!(
        topological_order(&["A", "B", "C"], &[vec![], vec![], vec![]]),
        vec![0, 1, 2]
    );
    // A dependency provided by another process never holds the pass up.
    assert_eq!(
        topological_order(&["LocatorFirst"], &[vec!["LocatorSecond"]]),
        vec![0]
    );
    // Chained dependencies are fully ordered.
    assert_eq!(
        topological_order(&["C", "B", "A"], &[vec!["B"], vec!["A"], vec![]]),
        vec![2, 1, 0]
    );
}

#[test]
fn topological_order_survives_cycles_and_empty_inputs() {
    let order = topological_order(&["A", "B"], &[vec!["B"], vec!["A"]]);
    assert_eq!(order.len(), 2);
    assert!(order.contains(&0) && order.contains(&1));

    // The fallback returns the remaining indices rather than looping forever.
    assert_eq!(topological_order(&["A"], &[vec!["A"]]), vec![0]);
    assert!(topological_order(&[], &[]).is_empty());
}

/// The blocking twin returns the very same registered instance, without
/// entering a runtime.
#[test]
fn get_blocking_hands_back_the_registered_provider() {
    let locator = ServiceLocator::new_for_test();

    let provider = Arc::new(EchoService(MockState::default()));
    pollster::block_on(locator.register(provider.clone()));

    let fetched = locator
        .get_blocking::<EchoService>()
        .expect("a registered provider is returned");
    assert!(Arc::ptr_eq(&fetched, &provider));
}

/// The blocking twin builds a consumer proxy lazily, then serves it from the
/// cache — a lazily built proxy is never a registered provider.
#[test]
fn get_blocking_builds_and_caches_a_consumer_proxy() {
    let locator = ServiceLocator::new_for_test();

    let first = locator
        .get_blocking::<ConfigService>()
        .expect("a proxy is built");
    let second = locator
        .get_blocking::<ConfigService>()
        .expect("the cache answers");

    assert!(Arc::ptr_eq(&first, &second), "the cached proxy is reused");
    assert_eq!(first.service_name(), "LocatorConfig");
    assert!(!locator.service_names().contains(&"LocatorConfig"));
}

// ── Readiness ─────────────────────────────────────────────────────

#[test]
fn state_of_tracks_the_initialization_pass() {
    let _guard = locator_lock().lock().unwrap_or_else(|e| e.into_inner());
    let locator = ServiceLocator::new_for_test();

    assert_eq!(
        pollster::block_on(locator.state_of("LocatorReady")),
        ServiceState::Unregistered,
        "an unknown name has no recorded state"
    );

    pollster::block_on(locator.register(ReadyMock::new(ServiceState::Unregistered)));
    assert_eq!(
        pollster::block_on(locator.state_of("LocatorReady")),
        ServiceState::Registered,
        "registration records the entry"
    );

    pollster::block_on(locator.initialize_all()).expect("the service initializes");
    assert_eq!(
        pollster::block_on(locator.state_of("LocatorReady")),
        ServiceState::Ready,
        "a successful init() moves the state to Ready"
    );

    pollster::block_on(locator.register(ReadyMock::failing()));
    let error = pollster::block_on(locator.initialize_all()).expect_err("the pass fails");
    assert!(error.contains("LocatorReady"), "{error}");
    assert_eq!(
        pollster::block_on(locator.state_of("LocatorReady")),
        ServiceState::Failed,
        "a failed init() moves the state to Failed"
    );
}

#[test]
fn wait_until_ready_returns_the_probe_state_when_ready() {
    let locator = ServiceLocator::new_for_test();
    let mock = ReadyMock::new(ServiceState::Ready);
    pollster::block_on(locator.register(mock));

    // `test_block_on`, not `pollster::block_on`: the readiness backoff sleeps
    // through `rt::sleep`, which under the `tokio` facade needs an active
    // runtime — exactly what the test helper supplies.
    let state =
        crate::rt::test_block_on(locator.wait_until_ready::<ReadyMock>(Duration::from_millis(50)))
            .expect("the probe already reports a ready state");
    assert_eq!(state, ServiceState::Ready);
}

#[test]
fn wait_until_ready_times_out_with_the_last_state() {
    let locator = ServiceLocator::new_for_test();
    let mock = ReadyMock::new(ServiceState::Unregistered);
    pollster::block_on(locator.register(mock));

    let error =
        crate::rt::test_block_on(locator.wait_until_ready::<ReadyMock>(Duration::from_millis(20)))
            .expect_err("nothing makes the mock ready");
    assert!(
        matches!(
            error,
            ReadinessError::Timeout {
                service: "LocatorReady",
                last: ServiceState::Unregistered
            }
        ),
        "unexpected error: {error}"
    );
}

#[test]
fn a_zero_timeout_probes_once_and_times_out() {
    let locator = ServiceLocator::new_for_test();
    let mock = ReadyMock::new(ServiceState::Registered);
    pollster::block_on(locator.register(mock));

    let error = crate::rt::test_block_on(locator.wait_until_ready::<ReadyMock>(Duration::ZERO))
        .expect_err("a zero timeout never waits");
    assert!(
        matches!(
            error,
            ReadinessError::Timeout {
                last: ServiceState::Registered,
                ..
            }
        ),
        "unexpected error: {error}"
    );
}

#[test]
fn wait_until_ready_fails_fast_on_a_failed_init() {
    let _guard = locator_lock().lock().unwrap_or_else(|e| e.into_inner());
    let locator = ServiceLocator::new_for_test();
    pollster::block_on(locator.register(ReadyMock::failing()));
    pollster::block_on(locator.initialize_all()).expect_err("the pass fails");

    let start = Instant::now();
    let error =
        crate::rt::test_block_on(locator.wait_until_ready::<ReadyMock>(Duration::from_secs(30)))
            .expect_err("a failed init is deterministic");
    assert!(
        matches!(
            error,
            ReadinessError::Failed {
                service: "LocatorReady",
                ..
            }
        ),
        "unexpected error: {error}"
    );
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "a failed init must not wait for the deadline"
    );
}

#[test]
fn wait_until_ready_reports_an_unknown_service() {
    let locator = ServiceLocator::new_for_test();
    pollster::block_on(locator.register(Arc::new(NamesakeProvider(MockState::default()))));

    let error = crate::rt::test_block_on(
        locator.wait_until_ready::<NamesakeConsumer>(Duration::from_millis(10)),
    )
    .expect_err("the registered name belongs to another type");
    assert!(
        matches!(error, ReadinessError::UnknownService("LocatorNamesake")),
        "unexpected error: {error}"
    );
}

#[test]
fn wait_until_ready_blocking_returns_the_probe_state() {
    let locator = ServiceLocator::new_for_test();
    let mock = ReadyMock::new(ServiceState::Ready);
    pollster::block_on(locator.register(mock));

    let state = locator
        .wait_until_ready_blocking::<ReadyMock>(Duration::from_millis(50))
        .expect("the probe already reports a ready state");
    assert_eq!(state, ServiceState::Ready);
}
