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
    /// Returns the unique global instance of the [`ServiceLocator`] (singleton).
    pub fn global() -> &'static Self {
        static INSTANCE: Global<ServiceLocator> = Global::new();
        INSTANCE.get_or_init(|| Self {
            entries: RwLock::new(HashMap::new()),
            count: AtomicUsize::new(0),
            lazy_cache: RwLock::new(HashMap::new()),
            #[cfg(feature = "json")]
            json_cache: RwLock::new(HashMap::new()),
            #[cfg(feature = "json")]
            json_fallback: RwLock::new(None),
            shutdown_registry: crate::shutdown::ShutdownRegistry::new(),
        })
    }

    /// Builds a **fresh, empty** registry, independent of the process-wide
    /// singleton.
    ///
    /// Test-only: it lets a test assert absolute counts and identities without
    /// observing what another test registered. Production code always goes
    /// through [`global`](Self::global).
    #[cfg(test)]
    pub(crate) fn new_for_test() -> Self {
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
    /// Synchronous twin of [`get`](Self::get): the same two fast paths (registered
    /// provider, then lazy cache) and the same lazy build through
    /// [`ServiceConsumer::consume_proxy`], with
    /// [`async_lock::RwLock::read_blocking`] / `write_blocking` in place of the
    /// awaited guards.
    ///
    /// Blocks on the locator's lock, so call it from a synchronous entry point (a
    /// `fn main` with no runtime) rather than from inside an async task.
    pub fn get_blocking<T: ServiceConsumer>(&self) -> Option<Arc<T>> {
        let name = T::SERVICE_NAME;

        // Fast-path 1: already registered as a Provider.
        {
            let entries = self.entries.read_blocking();
            if let Some(entry) = entries.get(name) {
                return entry.instance.clone().downcast::<T>().ok();
            }
        }

        // Fast-path 2: already in the lazy cache.
        {
            let cache = self.lazy_cache.read_blocking();
            if let Some(instance) = cache.get(name) {
                return instance.clone().downcast::<T>().ok();
            }
        }

        // Slow-path: instantiate the Consumer proxy and cache it.
        let proxy: Arc<T> = T::consume_proxy();
        self.lazy_cache
            .write_blocking()
            .entry(name)
            .or_insert_with(|| proxy.clone() as Arc<dyn Any + Send + Sync>);

        Some(proxy)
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
    /// Blocks on the locator's lock, so call it from a synchronous entry point
    /// rather than from inside an async task.
    #[cfg(feature = "json")]
    pub fn json_view_blocking(&self, service_name: &str) -> Option<Arc<dyn JsonInvoker>> {
        if let Some(view) = self.json_cache.read_blocking().get(service_name) {
            return Some(view.clone());
        }

        let registration = crate::json::linked_json_view(service_name)?;
        let view = (registration.factory)();
        self.json_cache
            .write_blocking()
            .entry(registration.service_name)
            .or_insert_with(|| view.clone());
        Some(view)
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
        if crate::json::linked_json_method(service_name, method).is_some() {
            let view = self.json_view(service_name).await?;
            return crate::json::first_json(view.as_ref(), method, args).await;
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
        crate::json::first_json(view.as_ref(), fallback.method(), Value::String(envelope)).await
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
        if crate::json::linked_json_method(service_name, method).is_some() {
            let view = self.json_view(service_name).await?;
            return view.invoke_json_stream(method, args, sink).await;
        }

        let fallback = self.json_fallback().await?;
        let Some(view) = self.json_view(fallback.service()).await else {
            let _ = sink
                .fail(JsonCallError::Transport(format!(
                    "the JSON fallback service '{}' is not linked",
                    fallback.service()
                )))
                .await;
            return Some(());
        };
        if crate::json::linked_json_method(fallback.service(), fallback.method()).is_none() {
            let _ = sink
                .fail(JsonCallError::Transport(format!(
                    "the JSON fallback service '{}' does not expose method '{}'",
                    fallback.service(),
                    fallback.method()
                )))
                .await;
            return Some(());
        }
        let envelope = JsonFallback::envelope(service_name, method, args);
        view.invoke_json_stream(fallback.method(), Value::String(envelope), sink)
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
        entries
            .get(service_name)
            .map(|entry| ServiceState::from_u8(entry.state.load(Ordering::Acquire)))
            .unwrap_or(ServiceState::Unregistered)
    }

    /// Synchronous twin of [`Self::state_of`], used by the blocking wait.
    fn state_of_blocking(&self, service_name: &str) -> ServiceState {
        let entries = self.entries.read_blocking();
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
                return Err(ReadinessError::Failed {
                    service,
                    reason: "init() returned false".to_string(),
                });
            }

            let state = proxy.readiness().await.map_err(ReadinessError::Probe)?;
            if state.is_ready() {
                return Ok(state);
            }

            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Err(ReadinessError::Timeout {
                    service,
                    last: state,
                });
            }

            let step = backoff.min(timeout - elapsed);
            readiness_sleep(step).await;
            backoff = backoff.saturating_mul(2).min(READINESS_BACKOFF_MAX);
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
            if matches!(self.state_of_blocking(service), ServiceState::Failed) {
                return Err(ReadinessError::Failed {
                    service,
                    reason: "init() returned false".to_string(),
                });
            }

            let state = crate::rt::block_on(proxy.readiness()).map_err(ReadinessError::Probe)?;
            if state.is_ready() {
                return Ok(state);
            }

            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Err(ReadinessError::Timeout {
                    service,
                    last: state,
                });
            }

            let step = backoff.min(timeout - elapsed);
            std::thread::sleep(step);
            backoff = backoff.saturating_mul(2).min(READINESS_BACKOFF_MAX);
        }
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
mod tests {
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

        let first =
            pollster::block_on(locator.register(Arc::new(EchoService(MockState::default()))));
        let second =
            pollster::block_on(locator.register(Arc::new(EchoService(MockState::default()))));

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
    fn dependencies_come_first() {
        // `DatabaseService` depends on `ConfigService`, registered after it.
        let names = ["DatabaseService", "ConfigService"];
        let deps = [vec!["ConfigService"], vec![]];
        assert_eq!(topological_order(&names, &deps), vec![1, 0]);
    }

    #[test]
    fn independent_services_keep_the_registration_order() {
        let names = ["A", "B", "C"];
        let deps = [vec![], vec![], vec![]];
        assert_eq!(topological_order(&names, &deps), vec![0, 1, 2]);
    }

    #[test]
    fn external_dependencies_do_not_block() {
        // `A` depends on a service provided by another process.
        let names = ["A"];
        let deps = [vec!["RemoteService"]];
        assert_eq!(topological_order(&names, &deps), vec![0]);
    }

    #[test]
    fn a_cycle_falls_back_to_the_registration_order() {
        let names = ["A", "B"];
        let deps = [vec!["B"], vec!["A"]];
        let order = topological_order(&names, &deps);
        assert_eq!(order.len(), 2);
        assert!(order.contains(&0) && order.contains(&1));
    }

    #[test]
    fn chained_dependencies_are_fully_ordered() {
        let names = ["C", "B", "A"];
        let deps = [vec!["B"], vec!["A"], vec![]];
        assert_eq!(topological_order(&names, &deps), vec![2, 1, 0]);
    }

    #[test]
    fn a_dependency_registered_by_another_process_is_external() {
        // The dependency belongs to another process and must not hold the pass up.
        let names = ["LocatorFirst"];
        let deps = [vec!["LocatorSecond"]];
        assert_eq!(topological_order(&names, &deps), vec![0]);
    }

    #[test]
    fn a_self_dependency_is_a_cycle() {
        let names = ["A"];
        let deps = [vec!["A"]];
        // The fallback returns the remaining indices rather than looping forever.
        assert_eq!(topological_order(&names, &deps), vec![0]);
    }

    #[test]
    fn an_empty_registry_orders_nothing() {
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
        let state = crate::rt::test_block_on(
            locator.wait_until_ready::<ReadyMock>(Duration::from_millis(50)),
        )
        .expect("the probe already reports a ready state");
        assert_eq!(state, ServiceState::Ready);
    }

    #[test]
    fn wait_until_ready_times_out_with_the_last_state() {
        let locator = ServiceLocator::new_for_test();
        let mock = ReadyMock::new(ServiceState::Unregistered);
        pollster::block_on(locator.register(mock));

        let error = crate::rt::test_block_on(
            locator.wait_until_ready::<ReadyMock>(Duration::from_millis(20)),
        )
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
        let error = crate::rt::test_block_on(
            locator.wait_until_ready::<ReadyMock>(Duration::from_secs(30)),
        )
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
}
