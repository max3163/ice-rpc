//! Process-wide iceoryx2 node and cleanup helpers.

use std::sync::Arc;

use iceoryx2::prelude::*;

use super::{Iox, IoxNode};
use crate::global::Locked;
use crate::types::RpcError;

/// The cell holding the process-wide iceoryx2 node.
///
/// A `Locked<Option<..>>` rather than a `Global`: a node owns state on the bus —
/// its `nodes/<id>/` directory and the `node_monitor*` files beside it — that
/// iceoryx2 removes when the node is dropped, and a cell nothing can empty would
/// hold that state until the process dies. See [`release_shared_node`].
fn node_slot() -> &'static Locked<Option<Result<Arc<IoxNode>, String>>> {
    static SLOT: Locked<Option<Result<Arc<IoxNode>, String>>> = Locked::new();
    &SLOT
}

/// Returns the **process-wide** iceoryx2 node, created on first use.
pub(crate) fn shared_node() -> Result<Arc<IoxNode>, RpcError> {
    node_slot()
        .with(|slot| {
            slot.get_or_insert_with(|| {
                let config = crate::config::build_iceoryx2_config();
                NodeBuilder::new()
                    .config(&config)
                    .create::<Iox>()
                    .map(Arc::new)
                    .map_err(|e| format!("{e:?}"))
            })
            .clone()
        })
        .map_err(|e| RpcError::TransportError(format!("node creation: {e}")))
}

/// Drops the process-wide node, releasing the state it owns on the bus.
///
/// Called at shutdown, **after** the dispatch threads are joined and the cached
/// ports released: a node that outlives its ports cannot be released, and
/// iceoryx2 removes `nodes/<id>/` and its `node_monitor*` files only when the
/// last reference to the node goes away. Without this, every clean exit left one
/// node behind per run — state that the *next* process reaps, and that no
/// unprivileged one could even delete before the DACL fix.
///
/// Idempotent. A later `shared_node` would create a fresh node, which is
/// deliberate: the cell is a cache, not a lease.
///
/// Returns whether a node was actually released.
pub fn release_shared_node() -> bool {
    node_slot().with(|slot| slot.take().is_some())
}

/// Reaps the resources iceoryx2 left behind by processes that are gone.
pub fn cleanup_dead_nodes() -> u64 {
    let mut config = crate::config::build_iceoryx2_config();
    config.global.node.cleanup_dead_nodes_on_creation = false;

    let Ok(node) = iceoryx2::node::NodeBuilder::new()
        .config(&config)
        .create::<Iox>()
    else {
        return 0;
    };
    let state = node.try_cleanup_dead_nodes();

    if state.failed_cleanups > 0 {
        log::warn!(
            "[ice-rpc] {} dead node(s) could not be reaped, {} reaped \
             (insufficient permissions, or another process is on it)",
            state.failed_cleanups,
            state.cleanups
        );
    }

    state.cleanups
}

/// Reaps the `iox2_*.shm_state` markers iceoryx2 left behind on this machine.
///
/// `iceoryx2-pal-posix` emulates `shm_open` with memory-mapped files and keeps
/// one `<segment>.shm_state` marker per segment. The marker is deleted by
/// `shm_unlink` when a process releases its last reference, which is why a
/// process that is **killed** rather than exiting leaves it behind: the segment
/// is gone, the marker stays. [`cleanup_dead_nodes`] cannot reach those markers —
/// it removes the *service and port tags* of a dead node, never the dynamic
/// storage of an event service — and nothing ages them out, so they accumulate,
/// one per event service and per killed run.
///
/// This sweep is the missing half. `SharedMemory::list()` enumerates the markers
/// and `SharedMemory::does_exist()` answers, for each name, whether its segment is
/// still mapped. On Windows that call **is** the test: `shm_open` unlinks a name
/// it cannot open, which is exactly the orphan case — "the segment is gone, the
/// marker stays". Elsewhere it is a harmless no-op.
///
/// The primitive is iceoryx2's own, so it carries the assumption iceoryx2 makes
/// elsewhere: the state belongs to the current user, and a mapping owned by
/// another account may fail to open and lose its marker with it. That is why the
/// sweep runs at provider startup rather than in a shared or privileged context,
/// and why it is a one-shot before anything is created — the only race left is
/// another process that has written its marker but not yet its mapping.
///
/// # Returns
/// Number of markers removed.
pub fn sweep_orphan_shm_markers() -> usize {
    use iceoryx2_bb_posix::shared_memory::SharedMemory;

    let names = SharedMemory::list();
    let before = names.len();

    for name in &names {
        // Ignored on purpose: the wanted effect is the unlink done by `does_exist`.
        let _ = SharedMemory::does_exist(name);
    }

    before.saturating_sub(SharedMemory::list().len())
}
