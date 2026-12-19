//! Central service registry (Service Locator pattern).
//!
//! Providers call [`ServiceLocator::register`] (via `run_provider!`); consumers
//! are instantiated lazily on the first [`ServiceLocator::get`]. Service
//! discovery and the transport itself are handled by iceoryx2.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_lock::RwLock;

use crate::global::Global;
#[cfg(feature = "json")]
use crate::json::{
    JsonCallError, JsonEventSink, JsonFallback, JsonInvoker, JsonMethodInfo, JsonResult,
};
use crate::readiness::{
    READINESS_BACKOFF_MAX, READINESS_BACKOFF_START, ReadinessError, ServiceReadiness, ServiceState,
};
use crate::service_traits::{ServiceConsumer, ServiceInit, ServiceLifecycle, ServiceNamed};
#[cfg(feature = "json")]
use serde_json::Value;

/// Groups the facets of a registered service.
#[derive(Clone)]
struct ServiceEntry {
    instance: Arc<dyn Any + Send + Sync>,
    lifecycle: Arc<dyn ServiceLifecycle>,
    init: Arc<dyn ServiceInit>,
    /// State recorded by [`ServiceLocator::initialize_all`]: `Registered`
    /// until `init()` succeeds, then `Ready`, or `Failed` when it fails.
    ///
    /// An `Arc` so the initialization pass can update it from its snapshot
    /// without holding the registry's lock.
    state: Arc<AtomicU8>,
}

/// The resolved view, method and arguments of one JSON call.
#[cfg(feature = "json")]
struct JsonTarget {
    view: Arc<dyn JsonInvoker>,
    method: String,
    args: Value,
}

/// Central registry of the application services (Service Locator pattern).
pub struct ServiceLocator {
    /// Services explicitly registered via [`register`](Self::register)
    /// (Providers). Only these are initialized by
    /// [`initialize_all`](Self::initialize_all).
    entries: RwLock<HashMap<&'static str, ServiceEntry>>,
    /// Number of entries in `entries`, kept in step with the map under its
    /// write guard so [`service_count`](Self::service_count) never has to take
    /// the lock and never mistakes contention for an empty registry.
    count: AtomicUsize,
    /// Cache of Consumer proxies instantiated lazily via
    /// [`get`](Self::get).
    lazy_cache: RwLock<HashMap<&'static str, Arc<dyn Any + Send + Sync>>>,
    /// Cache of the JSON views resolved by name via [`Self::json_view`].
    ///
    /// Kept apart from `lazy_cache` because the value is an erased
    /// [`JsonInvoker`], not the concrete proxy a typed `get::<T>()` returns.
    #[cfg(feature = "json")]
    json_cache: RwLock<HashMap<&'static str, Arc<dyn JsonInvoker>>>,
    /// The service and method that answer a JSON call the locator cannot route.
    #[cfg(feature = "json")]
    json_fallback: RwLock<Option<JsonFallback>>,
    /// Blocking IPC thread handles joined at shutdown.
    shutdown_registry: crate::shutdown::ShutdownRegistry,
}

impl ServiceLocator {
    /// Builds an empty registry.
    fn empty() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            count: AtomicUsize::new(0),
            lazy_cache: RwLock::new(HashMap::new()),
            #[cfg(feature = "json")]
            json_cache: RwLock::new(HashMap::new()),
            #[cfg(feature = "json")]
            json_fallback: RwLock::new(None),
            shutdown_registry: crate::shutdown::ShutdownRegistry::new(),
        }
    }

    /// Returns the unique global instance of the [`ServiceLocator`] (singleton).
    pub fn global() -> &'static Self {
        static INSTANCE: Global<ServiceLocator> = Global::new();
        INSTANCE.get_or_init(Self::empty)
    }

    /// Builds a **fresh, empty** registry, independent of the process-wide
    /// singleton.
    ///
    /// Test-only: it lets a test assert absolute counts and identities without
    /// observing what another test registered. Production code always goes
    /// through [`global`](Self::global).
    #[cfg(test)]
    pub(crate) fn new_for_test() -> Self {
        Self::empty()
    }

    /// Returns the number of currently registered services.
    ///
    /// Reads a counter maintained alongside the registry: it is lock-free and
    /// always exact, so a concurrent registration can never be misread as an
    /// empty registry. A re-registration under an existing name replaces the
    /// entry and leaves the count unchanged.
    pub fn service_count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    /// Returns the logical names of all the registered local services.
    pub fn service_names(&self) -> Vec<&'static str> {
        self.entries
            .try_read()
            .map(|e| e.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Registers a blocking IPC thread handle in the shutdown registry.
    pub fn register_shutdown_handle(&self, handle: crate::rt::BlockingHandle) {
        self.shutdown_registry.register(handle);
    }

    /// Registers a dispatch thread owning iceoryx2 ports in the shutdown registry.
    ///
    /// The ports are dropped when the thread returns, and dropping them is what
    /// unlinks the shared-memory files of the services it created. A process that
    /// exits without waiting for these threads therefore leaves its services
    /// behind — on a clean shutdown, not only after a kill.
    pub fn register_shutdown_thread(&self, handle: std::thread::JoinHandle<()>) {
        self.shutdown_registry.register_thread(handle);
    }

    /// Waits for the registered blocking threads and releases the node.
    pub async fn release_node(&self) {
        self.shutdown_registry.join_all().await;
    }

    /// Waits for the registered IPC threads, **blocking the current thread**.
    ///
    /// Synchronous twin of [`release_node`](Self::release_node), for a consumer
    /// that runs no async runtime: it joins the dispatch threads at exit so the
    /// iceoryx2 ports are dropped and their shared-memory files unlinked.
    pub fn release_node_blocking(&self) {
        crate::rt::block_on(self.release_node());
    }

    /// Retrieves a proxy by its **type** and returns it ready to use.
    ///
    /// If the proxy is not yet cached, it is instantiated via
    /// [`ServiceConsumer::consume_proxy`] (generated by `#[service]`), cached,
    /// then returned.
    pub async fn get<T: ServiceConsumer>(&self) -> Option<Arc<T>> {
        let name = T::SERVICE_NAME;

        // Fast-path 1: already registered as a Provider.
        {
            let entries = self.entries.read().await;
            if let Some(entry) = entries.get(name) {
                return entry.instance.clone().downcast::<T>().ok();
            }
        }

        // Fast-path 2: already in the lazy cache.
        {
            let cache = self.lazy_cache.read().await;
            if let Some(instance) = cache.get(name) {
                return instance.clone().downcast::<T>().ok();
            }
        }

        // Slow-path: instantiate the Consumer proxy and cache it.
        let proxy: Arc<T> = T::consume_proxy();
        self.lazy_cache
            .write()
            .await
            .entry(name)
            .or_insert_with(|| proxy.clone() as Arc<dyn Any + Send + Sync>);

        Some(proxy)
    }

    /// Retrieves a proxy by its **type**, **blocking the current thread**.
    ///
    /// Synchronous twin of [`get`](Self::get): it drives the same lookup to
    /// completion on the calling thread, with the same two fast paths (registered
    /// provider, then lazy cache) and the same lazy build through
    /// [`ServiceConsumer::consume_proxy`].
    ///
    /// Blocks the calling thread, so call it from a synchronous entry point (a
    /// `fn main` with no runtime) rather than from inside an async task.
    pub fn get_blocking<T: ServiceConsumer>(&self) -> Option<Arc<T>> {
        crate::rt::block_on(self.get::<T>())
    }

    /// Returns the JSON view of `service_name`, resolving it by **name**.
    ///
    /// A provider registered in this process is returned first — its view
    /// answers in-process, through `local_call_scoped`, with no bus round-trip.
    /// Otherwise the linked factory builds the generated `consume()` proxy, so
    /// the service is reachable without a local provider and the first call then
    /// waits for one like any consumer. The name is matched against the views
    /// linked into this binary ([`JSON_VIEWS`](crate::json::JSON_VIEWS)), which
    /// `#[service]` fills; a service that is not linked here is `None`.
    ///
    /// The view is cached per name, so two consumers asking for the same service
    /// share one proxy, exactly as [`get`](Self::get) shares its consumer cache.
    #[cfg(feature = "json")]
    pub async fn json_view(&self, service_name: &str) -> Option<Arc<dyn JsonInvoker>> {
        if let Some(view) = self.json_cache.read().await.get(service_name) {
            return Some(view.clone());
        }

        let registration = crate::json::linked_json_view(service_name)?;
        let view = (registration.factory)();
        self.json_cache
            .write()
            .await
            .entry(registration.service_name)
            .or_insert_with(|| view.clone());
        Some(view)
    }

    /// Synchronous twin of [`Self::json_view`].
    ///
    /// Drives the same lookup on the calling thread; call it from a synchronous
    /// entry point rather than from inside an async task.
    #[cfg(feature = "json")]
    pub fn json_view_blocking(&self, service_name: &str) -> Option<Arc<dyn JsonInvoker>> {
        crate::rt::block_on(self.json_view(service_name))
    }

    /// Caches the JSON view of a provider registered in this process.
    ///
    /// Called by `run_provider!` once a provider is registered: a native
    /// `Provider` proxy answers in-process, so [`Self::json_view`] returns it
    /// instead of building a consumer that crosses the bus. Consumers and
    /// `ProviderJson` hosts are ignored — they have no local view.
    ///
    /// The cache entry is **replaced**, not kept, so a provider registered after
    /// a consumer was resolved takes precedence for every later call.
    #[cfg(feature = "json")]
    pub async fn cache_json_view<T: ServiceConsumer>(&self, service: Arc<T>) {
        let Some(view) = service.local_json_view() else {
            return;
        };
        self.json_cache.write().await.insert(T::SERVICE_NAME, view);
    }

    /// Returns the declared surface of `service_name`, without building a view.
    ///
    /// This is the `name → type` mapping a generic JSON consumer needs: each
    /// entry names a method, its arguments and their Rust types, and its success
    /// and error payload types. `None` when the service is not linked here.
    #[cfg(feature = "json")]
    #[must_use]
    pub fn json_methods(&self, service_name: &str) -> Option<&'static [JsonMethodInfo]> {
        crate::json::linked_json_view(service_name).map(|registration| registration.methods)
    }

    /// Returns one declared method of `service_name`.
    ///
    /// This is the `(service, method) → type` lookup: the descriptor carries the
    /// argument names and Rust types and the success/error payload types. `None`
    /// when the service is not linked here or the method is not declared.
    #[cfg(feature = "json")]
    #[must_use]
    pub fn json_method(&self, service_name: &str, method: &str) -> Option<&'static JsonMethodInfo> {
        crate::json::linked_json_method(service_name, method)
    }

    /// Configures the service and method that answer a JSON call the locator
    /// cannot route.
    ///
    /// `None` disables the catch-all. The configuration is read only when a
    /// service or a method is unknown; a normal call never consults it.
    #[cfg(feature = "json")]
    pub async fn set_json_fallback(&self, fallback: Option<JsonFallback>) {
        *self.json_fallback.write().await = fallback;
    }

    /// Returns the configured JSON fallback, if any.
    #[cfg(feature = "json")]
    pub async fn json_fallback(&self) -> Option<JsonFallback> {
        *self.json_fallback.read().await
    }

    /// Resolves the JSON view, method and arguments that answer one call.
    ///
    /// A linked `(service, method)` uses the generated view directly. Otherwise
    /// a configured [`JsonFallback`] receives the raw envelope; a fallback whose
    /// service or method is not linked is reported as a transport failure.
    /// Returns `None` when the call cannot be routed at all.
    #[cfg(feature = "json")]
    async fn resolve_json_target(
        &self,
        service_name: &str,
        method: &str,
        args: Value,
    ) -> Option<Result<JsonTarget, JsonCallError>> {
        if crate::json::linked_json_method(service_name, method).is_some() {
            let view = self.json_view(service_name).await?;
            return Some(Ok(JsonTarget {
                view,
                method: method.to_owned(),
                args,
            }));
        }

        let fallback = self.json_fallback().await?;
        let Some(view) = self.json_view(fallback.service()).await else {
            return Some(Err(JsonCallError::Transport(format!(
                "the JSON fallback service '{}' is not linked",
                fallback.service()
            ))));
        };
        if crate::json::linked_json_method(fallback.service(), fallback.method()).is_none() {
            return Some(Err(JsonCallError::Transport(format!(
                "the JSON fallback service '{}' does not expose method '{}'",
                fallback.service(),
                fallback.method()
            ))));
        }
        let envelope = JsonFallback::envelope(service_name, method, args);
        Some(Ok(JsonTarget {
            view,
            method: fallback.method().to_owned(),
            args: Value::String(envelope),
        }))
    }

    /// Invokes one JSON method by name, falling back when it cannot be routed.
    ///
    /// The regular path builds the linked view and calls
    /// [`first_json`](crate::json::first_json), so the first value — or the
    /// completion, the accepted notification, or the failure — is returned.
    ///
    /// When the service or the method is not linked, a configured
    /// [`JsonFallback`] receives one `String`: the envelope
    /// `{"service": …, "method": …, "args": …}`. Without a fallback the call is
    /// reported as `None`, exactly as `first_json` reports an unknown method.
    /// A fallback that is configured but not linked is a transport failure, not
    /// an unknown method.
    #[cfg(feature = "json")]
    pub async fn invoke_json(
        &self,
        service_name: &str,
        method: &str,
        args: Value,
    ) -> Option<JsonResult> {
        match self.resolve_json_target(service_name, method, args).await? {
            Ok(target) => {
                crate::json::first_json(target.view.as_ref(), &target.method, target.args).await
            }
            Err(error) => Some(Err(error)),
        }
    }

    /// Streams one JSON call by name, with the same fallback policy as
    /// [`Self::invoke_json`].
    ///
    /// `None` when the service and the method are unknown and no fallback is
    /// configured; otherwise every event is written into `sink`, including the
    /// terminal one.
    #[cfg(feature = "json")]
    pub async fn invoke_json_stream(
        &self,
        service_name: &str,
        method: &str,
        args: Value,
        sink: JsonEventSink,
    ) -> Option<()> {
        let target = match self.resolve_json_target(service_name, method, args).await? {
            Ok(target) => target,
            Err(error) => {
                let _ = sink.fail(error).await;
                return Some(());
            }
        };
        target
            .view
            .invoke_json_stream(&target.method, target.args, sink)
            .await
    }

    /// Registers a Provider service, storing its instance and lifecycle.
    ///
    /// Registration is keyed by the service's **logical name**: registering a
    /// name that is already present **replaces** the previous entry instead of
    /// adding a second one, so [`service_count`](Self::service_count) does not
    /// grow on a re-registration.
    ///
    /// # Returns
    /// - `true` when an entry under the same name was replaced;
    /// - `false` when the name was new and the entry was added.
    ///
    /// A registration (or a re-registration) resets the service's
    /// [`ServiceState`] to `Registered`.
    pub async fn register<T>(&self, service: Arc<T>) -> bool
    where
        T: ServiceLifecycle + ServiceNamed + ServiceInit + Any + Send + Sync + 'static,
    {
        let name: &'static str = T::SERVICE_NAME;
        let instance = service.clone() as Arc<dyn Any + Send + Sync>;
        let init = service.clone() as Arc<dyn ServiceInit>;
        let lifecycle = service as Arc<dyn ServiceLifecycle>;
        let state = Arc::new(AtomicU8::new(ServiceState::Registered.to_u8()));
        let mut entries = self.entries.write().await;
        let replaced = entries
            .insert(
                name,
                ServiceEntry {
                    instance,
                    lifecycle,
                    init,
                    state,
                },
            )
            .is_some();
        if !replaced {
            // Updated under the write guard so the count follows the map's
            // mutations in order; Release pairs with the Acquire load.
            self.count.fetch_add(1, Ordering::Release);
        }
        drop(entries);
        replaced
    }

    /// Initializes all the registered services, **in dependency order**.
    ///
    /// The order comes from [`ServiceInit::dependencies`],
    /// and it only concerns the services registered in **this** process: a
    /// dependency that is not registered locally is treated as **external and
    /// never blocks** — it is ignored by the sort, with no discovery, no
    /// connection and no wait. A cyclic graph falls back to the registration
    /// order.
    ///
    /// A service whose `init()` returns `false` aborts the whole startup: the
    /// first failure is returned as `Err` and the remaining services are **not**
    /// initialized. There is no automatic retry.
    pub async fn initialize_all(&self) -> Result<(), String> {
        /// One service captured for the initialization pass, so the pass never
        /// holds the registry lock while `init()` runs.
        struct InitSnapshot {
            name: &'static str,
            lifecycle: Arc<dyn ServiceLifecycle>,
            dependencies: Vec<&'static str>,
            state: Arc<AtomicU8>,
        }

        let snapshot: Vec<InitSnapshot> = {
            let entries = self.entries.read().await;
            entries
                .iter()
                .map(|(name, entry)| InitSnapshot {
                    name,
                    lifecycle: entry.lifecycle.clone(),
                    dependencies: entry.init.dependencies(),
                    state: Arc::clone(&entry.state),
                })
                .collect()
        };

        let names: Vec<&'static str> = snapshot.iter().map(|entry| entry.name).collect();
        let deps: Vec<Vec<&'static str>> = snapshot
            .iter()
            .map(|entry| entry.dependencies.clone())
            .collect();

        for i in topological_order(&names, &deps) {
            let entry = &snapshot[i];
            if !entry.lifecycle.init().await {
                entry
                    .state
                    .store(ServiceState::Failed.to_u8(), Ordering::Release);
                let name = entry.name;
                log::error!("[ServiceLocator] service '{name}' failed to initialize");
                return Err(format!("service '{name}' failed to initialize"));
            }
            entry
                .state
                .store(ServiceState::Ready.to_u8(), Ordering::Release);
        }

        // Every provider has registered its channel: verify the manifests and
        // start the channel threads.
        crate::transport::start_registered_channels()?;
        Ok(())
    }

    /// Returns the state recorded for `service_name` in this process, or
    /// [`ServiceState::Unregistered`] when the name is not registered locally.
    ///
    /// [`initialize_all`](Self::initialize_all) moves a service from
    /// `Registered` to `Ready` (or `Failed`). The channel observation is folded
    /// in by the proxy probe — see [`ServiceReadiness::readiness`].
    pub async fn state_of(&self, service_name: &str) -> ServiceState {
        let entries = self.entries.read().await;
        Self::state_from_entries(&entries, service_name)
    }

    /// Reads a service's recorded state from an entries map.
    fn state_from_entries(
        entries: &HashMap<&'static str, ServiceEntry>,
        service_name: &str,
    ) -> ServiceState {
        entries
            .get(service_name)
            .map(|entry| ServiceState::from_u8(entry.state.load(Ordering::Acquire)))
            .unwrap_or(ServiceState::Unregistered)
    }

    /// Waits until the service is ready, up to `timeout`.
    ///
    /// A service is ready when its probe answers [`ServiceState::Ready`] — see
    /// [`ServiceReadiness`]. The proxy is resolved through [`get`](Self::get),
    /// so the wait also covers a service linked into this binary but served by
    /// another process: the probe then observes the channel, not the remote
    /// process's internals.
    ///
    /// The probe runs with a bounded exponential backoff (10 ms, doubling,
    /// capped at 100 ms); a zero `timeout` therefore performs exactly one probe.
    /// A local `init()` failure is reported immediately as
    /// [`ReadinessError::Failed`], without waiting for the deadline.
    ///
    /// The backoff awaits the execution facade's timer (`rt::sleep`), so under
    /// the `tokio` facade the call must run inside a tokio runtime, like any
    /// timer-based API of the facade. [`Self::wait_until_ready_blocking`] is the
    /// twin that needs no runtime.
    ///
    /// # Errors
    ///
    /// - [`ReadinessError::UnknownService`]: no view of `T` is linked here;
    /// - [`ReadinessError::Failed`]: the local initialization failed;
    /// - [`ReadinessError::Timeout`]: the deadline elapsed, carrying the last
    ///   observed state;
    /// - [`ReadinessError::Probe`]: the channel exists but cannot be opened.
    pub async fn wait_until_ready<T>(
        &self,
        timeout: Duration,
    ) -> Result<ServiceState, ReadinessError>
    where
        T: ServiceConsumer + ServiceReadiness,
    {
        let service = T::SERVICE_NAME;
        let proxy = self
            .get::<T>()
            .await
            .ok_or(ReadinessError::UnknownService(service))?;

        let start = Instant::now();
        let mut backoff = READINESS_BACKOFF_START;

        loop {
            if matches!(self.state_of(service).await, ServiceState::Failed) {
                return Err(failed_initialization(service));
            }

            let state = proxy.readiness().await.map_err(ReadinessError::Probe)?;
            match readiness_action(service, timeout, start, backoff, state) {
                ReadinessAction::Done(result) => return result,
                ReadinessAction::Retry {
                    step,
                    backoff: next,
                } => {
                    readiness_sleep(step).await;
                    backoff = next;
                }
            }
        }
    }

    /// Synchronous twin of [`Self::wait_until_ready`], for a consumer that runs
    /// no async runtime.
    ///
    /// Sleeps the calling thread between probes instead of awaiting a timer, so
    /// it needs no runtime under any mode. Call it from a synchronous entry
    /// point, not from inside an async task.
    pub fn wait_until_ready_blocking<T>(
        &self,
        timeout: Duration,
    ) -> Result<ServiceState, ReadinessError>
    where
        T: ServiceConsumer + ServiceReadiness,
    {
        let service = T::SERVICE_NAME;
        let proxy = self
            .get_blocking::<T>()
            .ok_or(ReadinessError::UnknownService(service))?;

        let start = Instant::now();
        let mut backoff = READINESS_BACKOFF_START;

        loop {
            if matches!(
                crate::rt::block_on(self.state_of(service)),
                ServiceState::Failed
            ) {
                return Err(failed_initialization(service));
            }

            let state = crate::rt::block_on(proxy.readiness()).map_err(ReadinessError::Probe)?;
            match readiness_action(service, timeout, start, backoff, state) {
                ReadinessAction::Done(result) => return result,
                ReadinessAction::Retry {
                    step,
                    backoff: next,
                } => {
                    std::thread::sleep(step);
                    backoff = next;
                }
            }
        }
    }
}

/// The next step of a readiness wait after one probe.
enum ReadinessAction {
    /// The wait is over: a ready state or a terminal error.
    Done(Result<ServiceState, ReadinessError>),
    /// The probe must run again after `step`, with the next backoff duration.
    Retry { step: Duration, backoff: Duration },
}

/// Decides whether the readiness wait continues after `state`.
fn readiness_action(
    service: &'static str,
    timeout: Duration,
    start: Instant,
    backoff: Duration,
    state: ServiceState,
) -> ReadinessAction {
    if state.is_ready() {
        return ReadinessAction::Done(Ok(state));
    }

    let elapsed = start.elapsed();
    if elapsed >= timeout {
        return ReadinessAction::Done(Err(ReadinessError::Timeout {
            service,
            last: state,
        }));
    }

    let step = backoff.min(timeout - elapsed);
    ReadinessAction::Retry {
        step,
        backoff: backoff.saturating_mul(2).min(READINESS_BACKOFF_MAX),
    }
}

/// The error of a local initialization that returned `false`.
fn failed_initialization(service: &'static str) -> ReadinessError {
    ReadinessError::Failed {
        service,
        reason: "init() returned false".to_string(),
    }
}

/// Sleeps between two readiness probes.
///
/// Uses the execution facade's timer when the build has one. Under `rt-none`
/// there is no timer and the caller is a blocking entry point driven by
/// `block_on`, so a plain thread sleep is the right wait.
#[cfg(any(feature = "tokio", feature = "smol", feature = "rt-async"))]
async fn readiness_sleep(duration: Duration) {
    crate::rt::sleep(duration).await;
}

#[cfg(all(
    not(feature = "tokio"),
    not(feature = "smol"),
    not(feature = "rt-async")
))]
async fn readiness_sleep(duration: Duration) {
    std::thread::sleep(duration);
}

/// Returns the initialization indices in dependency order (Kahn's algorithm).
///
/// A dependency that is not in `names` is treated as **external** (provided by
/// another process) and never blocks. A dependency cycle falls back to the
/// registration order instead of dead-locking the process.
fn topological_order(names: &[&'static str], deps: &[Vec<&'static str>]) -> Vec<usize> {
    let registered: HashSet<&'static str> = names.iter().copied().collect();

    let mut remaining: Vec<usize> = (0..names.len()).collect();
    let mut done: HashSet<&'static str> = HashSet::with_capacity(names.len());
    let mut order: Vec<usize> = Vec::with_capacity(names.len());

    while !remaining.is_empty() {
        let mut next_remaining = Vec::new();
        let mut progressed = false;
        for &i in &remaining {
            let ready = deps[i]
                .iter()
                .all(|dep| done.contains(dep) || !registered.contains(dep));
            if ready {
                order.push(i);
                done.insert(names[i]);
                progressed = true;
            } else {
                next_remaining.push(i);
            }
        }
        remaining = next_remaining;
        if !progressed {
            log::warn!(
                "[ServiceLocator] dependency cycle among {:?}; using registration order",
                remaining.iter().map(|&i| names[i]).collect::<Vec<_>>()
            );
            order.append(&mut remaining);
        }
    }
    order
}

#[cfg(test)]
mod tests;
