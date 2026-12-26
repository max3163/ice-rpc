//! Registry of blocking IPC threads for an orderly shutdown.
//!
//! All IPC threads (dispatch loop, NODE_REGISTRY listener, monitoring,
//! etc.) register their handle here. During shutdown,
//! [`ShutdownRegistry::join_all`] waits for all threads to finish before
//! dropping the iceoryx2 node.

use std::any::Any;
use std::sync::Mutex;

use crate::global::Locked;

/// Registry of blocking IPC thread handles.
///
/// Allows explicitly waiting for all IPC threads to finish before
/// releasing the iceoryx2 resources.
pub(crate) struct ShutdownRegistry {
    handles: Mutex<Vec<crate::rt::BlockingHandle>>,
    /// Dispatch loops, which own the iceoryx2 ports.
    ///
    /// Distinct from `handles` because they are OS threads, not runtime tasks:
    /// joining one blocks, whereas awaiting a [`crate::rt::BlockingHandle`] yields.
    /// They must be joined all the same — dropping their ports is what unlinks the
    /// shared-memory files, so a process that exits without waiting leaves its
    /// services (and their `*.shm_state` markers) behind on a *clean* shutdown.
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl ShutdownRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self {
            handles: Mutex::new(Vec::new()),
            threads: Mutex::new(Vec::new()),
        }
    }

    /// Registers the handle of a blocking IPC thread.
    pub fn register(&self, handle: crate::rt::BlockingHandle) {
        crate::sync::lock(&self.handles).push(handle);
    }

    /// Registers the handle of a dispatch thread owning iceoryx2 ports.
    pub fn register_thread(&self, handle: std::thread::JoinHandle<()>) {
        crate::sync::lock(&self.threads).push(handle);
    }

    /// Waits for all registered threads to finish, then clears the registry.
    ///
    /// The joins are **bounded**: cancelling the stop token notifies a
    /// `UserTrigger` attached to each dispatch `WaitSet`, so a parked loop wakes
    /// at once instead of on a timeout. Blocking here is deliberate — this is the
    /// shutdown path, and the alternative is a process that exits before its
    /// ports are dropped.
    ///
    /// # Returns
    /// Number of threads awaited.
    pub async fn join_all(&self) -> usize {
        // The guards are dropped before anything is awaited or joined.
        let handles = {
            let mut guard = crate::sync::lock(&self.handles);
            std::mem::take(&mut *guard)
        };
        let threads = {
            let mut guard = crate::sync::lock(&self.threads);
            std::mem::take(&mut *guard)
        };

        let count = handles.len() + threads.len();
        if count > 0 {
            log::info!(
                "[ShutdownRegistry] Waiting for {} IPC thread(s) to finish...",
                count
            );
            for handle in handles {
                handle.await;
            }
            for thread in threads {
                let _ = thread.join();
            }
            log::info!("[ShutdownRegistry] All IPC threads terminated.");
        }
        count
    }
}

// ---------------------------------------------------------------------------
// Process-lifetime IPC resources
// ---------------------------------------------------------------------------

static IPC_CLEANUP_RESOURCES: Locked<Vec<Box<dyn Any + Send>>> = Locked::new();

/// Registers an iceoryx2 resource (port, writer, notifier, ...) that must be
/// dropped during shutdown, so that iceoryx2 cleans up its backing files.
pub fn register_ipc_cleanup(resource: Box<dyn Any + Send>) {
    IPC_CLEANUP_RESOURCES.with(|resources| resources.push(resource));
}

/// Drops all resources registered via [`register_ipc_cleanup`].
pub fn clear_ipc_cleanup() {
    let count = IPC_CLEANUP_RESOURCES.with(|resources| {
        let count = resources.len();
        resources.clear();
        count
    });

    if count > 0 {
        log::info!("[ice-rpc] dropped {count} registered IPC resource(s).");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_registry_join_returns_zero() {
        let registry = ShutdownRegistry::new();
        let count = pollster::block_on(registry.join_all());
        assert_eq!(count, 0);
    }

    #[test]
    fn register_and_join_single_handle() {
        let registry = ShutdownRegistry::new();
        let handle = crate::rt::spawn_blocking(|| {});
        registry.register(handle);
        let count = pollster::block_on(registry.join_all());
        assert_eq!(count, 1);
    }

    #[test]
    fn register_and_join_multiple_handles() {
        let registry = ShutdownRegistry::new();
        for _ in 0..3 {
            let handle = crate::rt::spawn_blocking(|| {});
            registry.register(handle);
        }
        let count = pollster::block_on(registry.join_all());
        assert_eq!(count, 3);
    }

    #[test]
    fn join_all_clears_registry() {
        let registry = ShutdownRegistry::new();
        let handle = crate::rt::spawn_blocking(|| {});
        registry.register(handle);
        pollster::block_on(registry.join_all());

        // A second join must return 0 (the registry was cleared).
        let count = pollster::block_on(registry.join_all());
        assert_eq!(count, 0);
    }

    #[test]
    fn handles_terminate_before_join_completes() {
        let registry = ShutdownRegistry::new();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = crate::rt::spawn_blocking(move || {
            let _ = tx.send(());
        });
        registry.register(handle);
        // Wait for the thread to finish
        rx.recv().unwrap();
        let count = pollster::block_on(registry.join_all());
        assert_eq!(count, 1);
    }

    /// The process-lifetime resources are released **by being dropped**: dropping
    /// an iceoryx2 port is what unlinks the shared memory behind it, so a
    /// registered resource that is merely forgotten would leak its segment.
    #[test]
    fn the_registered_ipc_resources_are_dropped_by_the_cleanup() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct Marker(Arc<AtomicBool>);

        impl Drop for Marker {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        register_ipc_cleanup(Box::new(Marker(Arc::clone(&dropped))));
        clear_ipc_cleanup();

        assert!(
            dropped.load(Ordering::Relaxed),
            "the cleanup must drop what was registered with it"
        );

        // Clearing an empty registry is not an error either.
        clear_ipc_cleanup();
    }
}
