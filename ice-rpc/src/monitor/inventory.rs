//! Inventory of the machine: the iceoryx2 nodes, services and file layout.
//!
//! Everything an observer can learn **without** touching a payload: the nodes
//! and their liveness, the services and their role in a channel, and the
//! filesystem layout iceoryx2 uses for its segments. The decoding of payloads
//! lives in [`super::decode`], so a monitor that only wants statistics never
//! carries the rendering code.

use iceoryx2::node::{NodeState as IoxNodeState, NodeView};
use iceoryx2::prelude::*;
use iceoryx2::service::ServiceDetails;
use iceoryx2::service::static_config::messaging_pattern::MessagingPattern;

use crate::labels::impl_labels;
use crate::types::RpcError;

/// Concrete iceoryx2 flavour used by the transport and the observers.
type Iox = iceoryx2::service::ipc_threadsafe::Service;

// ── Node inventory ──────────────────────────────────────────────────

/// Health state of an iceoryx2 node, as reported by the native monitoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeHealth {
    /// The owning process is alive.
    Alive,
    /// The process died without cleaning up: the node is a crash candidate.
    Dead,
    /// The process lacks the permissions to tell.
    Inaccessible,
    /// Inconsistent node resources.
    Undefined,
}

impl NodeHealth {}

// The states an observer exports (`state="dead"`).
impl_labels!(NodeHealth {
    NodeHealth::Alive => "alive",
    NodeHealth::Dead => "dead",
    NodeHealth::Inaccessible => "inaccessible",
    NodeHealth::Undefined => "undefined",
});

/// One iceoryx2 node registered on the machine.
#[derive(Debug, Clone)]
pub struct NodeInfo {
    /// Process id owning the node.
    pub pid: u32,
    /// Native liveness state.
    pub health: NodeHealth,
    /// Executable name, when the process has the permissions to read it.
    pub executable: Option<String>,
    /// Node name (`None` when the details are inaccessible, empty when unnamed).
    pub name: Option<String>,
}

/// Lists every iceoryx2 node of the machine.
///
/// Returns `None` when the scan itself fails, so callers never mistake a failed
/// scan for "no node at all".
pub fn list_nodes() -> Option<Vec<NodeInfo>> {
    let config = crate::config::build_iceoryx2_config();
    let mut nodes = Vec::new();

    let result = Node::<Iox>::list(&config, |state| {
        let pid = crate::types::node_pid_to_u32(state.node_id().pid::<Iox>());
        let (health, details) = match &state {
            IoxNodeState::Alive(view) => (NodeHealth::Alive, view.details()),
            IoxNodeState::Dead(view) => (NodeHealth::Dead, view.details()),
            IoxNodeState::Inaccessible(_) => (NodeHealth::Inaccessible, &None),
            IoxNodeState::Undefined(_) => (NodeHealth::Undefined, &None),
        };
        let (executable, name) = match details {
            Some(details) => (
                Some(String::from_utf8_lossy(details.executable().as_bytes()).into_owned()),
                Some(String::from_utf8_lossy(details.name().as_bytes()).into_owned()),
            ),
            None => (None, None),
        };
        nodes.push(NodeInfo {
            pid,
            health,
            executable,
            name,
        });
        CallbackProgression::Continue
    });

    match result {
        Ok(()) => Some(nodes),
        Err(e) => {
            log::debug!("[monitor] Node::list failed: {e:?}");
            None
        }
    }
}

// ── Service inventory ───────────────────────────────────────────────

/// Role of an iceoryx2 service inside an ice-rpc channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceRole {
    /// `{channel}_req`: consumer to provider requests.
    Request,
    /// `{channel}_resp`: provider to consumer responses.
    Response,
    /// `{channel}_req_notify`: wake-up signal of the request direction.
    RequestNotify,
    /// `{channel}_resp_notify`: wake-up signal of the response direction.
    ResponseNotify,
    /// Any other iceoryx2 service of the machine.
    Other,
}

impl ServiceRole {}

// The roles an observer exports (`role="req"`).
impl_labels!(ServiceRole {
    ServiceRole::Request => "req",
    ServiceRole::Response => "resp",
    ServiceRole::RequestNotify => "req_notify",
    ServiceRole::ResponseNotify => "resp_notify",
    ServiceRole::Other => "other",
});

/// One iceoryx2 service registered on the machine.
#[derive(Debug, Clone)]
pub struct ServiceInfo {
    /// iceoryx2 service name (e.g. `DatabaseService_req`).
    pub name: String,
    /// Messaging pattern, as a stable label.
    pub pattern: &'static str,
    /// ice-rpc role deduced from the name.
    pub role: ServiceRole,
    /// Number of nodes currently registered on the service.
    pub participants: usize,
}

/// Deduces the ice-rpc role of a service from its name.
///
/// The notification services end with their direction suffix + `_notify`, so
/// they must be tested before the plain direction suffixes.
fn role_of(name: &str) -> ServiceRole {
    if name.ends_with("_req_notify") {
        ServiceRole::RequestNotify
    } else if name.ends_with("_resp_notify") {
        ServiceRole::ResponseNotify
    } else if name.ends_with("_req") {
        ServiceRole::Request
    } else if name.ends_with("_resp") {
        ServiceRole::Response
    } else {
        ServiceRole::Other
    }
}

/// Lists every iceoryx2 service of the machine.
///
/// # Errors
/// Returns a [`RpcError`] when the service listing itself fails.
pub fn list_services() -> Result<Vec<ServiceInfo>, RpcError> {
    let config = crate::config::build_iceoryx2_config();
    let mut services = Vec::new();

    <Iox as Service>::list(&config, |details: ServiceDetails<Iox>| {
        let name = details.static_details.name().as_str().to_owned();
        let pattern = match details.static_details.messaging_pattern() {
            MessagingPattern::PublishSubscribe(_) => "PublishSubscribe",
            MessagingPattern::Event(_) => "Event",
            MessagingPattern::RequestResponse(_) => "RequestResponse",
            MessagingPattern::Blackboard(_) => "Blackboard",
            _ => "Other",
        };
        let participants = details
            .dynamic_details
            .as_ref()
            .map(|details| details.nodes.len())
            .unwrap_or(0);
        let role = role_of(&name);
        services.push(ServiceInfo {
            name,
            pattern,
            role,
            participants,
        });
        CallbackProgression::Continue
    })
    .map_err(|e| RpcError::TransportError(format!("service inventory: {e:?}")))?;

    Ok(services)
}

// ── Shared-memory layout ────────────────────────────────────────────

/// Filesystem layout iceoryx2 uses for its segments and configuration files.
///
/// The observer needs it to *measure* the shared-memory footprint on disk: the
/// segments are named concepts (`prefix + name + data_segment_suffix`) created
/// under [`Iceoryx2Layout::root_path`] (and, on Linux, possibly `/dev/shm`).
/// iceoryx2 0.11 lays them out in subdirectories of the root path
/// (`data-segments/`, `events/`, ...); the observer's walk recurses, so the
/// measurement is unaffected.
#[derive(Debug, Clone)]
pub struct Iceoryx2Layout {
    /// Root directory of the iceoryx2 resources.
    pub root_path: String,
    /// Directory holding the service files.
    pub service_dir: String,
    /// Directory holding the node files.
    pub node_dir: String,
    /// Prefix of every created file (default `iox2_`).
    pub prefix: String,
    /// Suffix of the port data segments (default `.data`).
    pub data_segment_suffix: String,
}

/// Returns the filesystem layout currently used by iceoryx2.
///
/// Since iceoryx2 0.11 the resource directories and file suffixes are no longer
/// fields of [`Config`](iceoryx2::config::Config); they are exposed through the
/// `config::internal` helpers that the engine itself uses. The layout keeps the
/// same shape (`root/nodes`, `root/services`, the `.data` segment suffix) so the
/// observer's footprint measurement stays unchanged.
pub fn iceoryx2_layout() -> Iceoryx2Layout {
    let config = crate::config::build_iceoryx2_config();
    let global = &config.global;
    let node_dir = iceoryx2::config::internal::dirs::node_dir_hint(&config);
    let service_dir = iceoryx2::config::internal::dirs::service_static_config_dir_hint(&config);
    Iceoryx2Layout {
        root_path: String::from_utf8_lossy(global.root_path().as_bytes()).into_owned(),
        service_dir: String::from_utf8_lossy(service_dir.as_bytes()).into_owned(),
        node_dir: String::from_utf8_lossy(node_dir.as_bytes()).into_owned(),
        prefix: String::from_utf8_lossy(global.prefix.as_bytes()).into_owned(),
        data_segment_suffix: String::from_utf8_lossy(
            iceoryx2::config::internal::suffix::DATA_SEGMENT.as_bytes(),
        )
        .into_owned(),
    }
}

// ── Opt-outs of automatic observation ───────────────────────────────

/// One channel a linked service opted out of automatic observation.
///
/// `#[service(..., no_monitoring)]` submits one of these per service at link
/// time, in place of the decoder registration. `discover_channels` reads the
/// slice back, so a channel declared unobservable is not attached to by default —
/// an operator can still name it explicitly in the observer's configuration.
#[cfg(feature = "monitoring")]
pub struct HiddenChannelRegistration {
    /// Channel whose automatic observation is off: the `group` of the service, or
    /// its logical name when it declares no group.
    pub channel: &'static str,
}

/// Every channel a linked service opted out of automatic observation.
///
/// The order across crates is **not** specified; the slice is only ever read
/// through [`is_hidden_channel`].
#[cfg(feature = "monitoring")]
#[linkme::distributed_slice]
pub static HIDDEN_CHANNELS: [HiddenChannelRegistration] = [..];

/// Whether a linked service declared `#[service(..., no_monitoring)]` on
/// `channel`.
///
/// The answer is channel-wide: every service sharing a `group` shares its
/// channel, so one opted-out service hides the channel for all of them.
#[cfg(feature = "monitoring")]
pub fn is_hidden_channel(channel: &str) -> bool {
    HIDDEN_CHANNELS
        .iter()
        .any(|registration| registration.channel == channel)
}

/// Without the `monitoring` feature no declaration can opt out, so no channel is
/// hidden.
#[cfg(not(feature = "monitoring"))]
pub fn is_hidden_channel(_channel: &str) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_role_is_deduced_from_the_service_name() {
        assert_eq!(role_of("Db_req"), ServiceRole::Request);
        assert_eq!(role_of("Db_resp"), ServiceRole::Response);
        // The notification suffixes carry the direction one, so they must win.
        assert_eq!(role_of("Db_req_notify"), ServiceRole::RequestNotify);
        assert_eq!(role_of("Db_resp_notify"), ServiceRole::ResponseNotify);
        assert_eq!(role_of("something_else"), ServiceRole::Other);
    }

    #[test]
    fn the_labels_are_stable() {
        assert_eq!(NodeHealth::Alive.label(), "alive");
        assert_eq!(NodeHealth::Dead.label(), "dead");
        assert_eq!(ServiceRole::Request.label(), "req");
        assert_eq!(ServiceRole::ResponseNotify.label(), "resp_notify");
    }

    #[test]
    fn the_layout_exposes_the_paths_iceoryx2_uses() {
        let layout = iceoryx2_layout();
        assert!(!layout.root_path.is_empty());
        assert!(!layout.prefix.is_empty());
        assert!(layout.data_segment_suffix.starts_with('.'));
    }

    /// Lays the bus out the way a provider does before it serves anything.
    ///
    /// The scans below enumerate iceoryx2's directories, and `Node::list` fails
    /// with "the system cannot find the path specified" on a machine that never
    /// ran a provider — a clean CI checkout, where the compiled-in root path
    /// (`C:\Temp\iceoryx2` on Windows, `/tmp/iceoryx2` elsewhere) does not exist
    /// yet. Creating this process's node creates them; the explicit walk is the
    /// belt to that pair of braces, and it asks iceoryx2 for the paths instead of
    /// guessing at them.
    fn lay_out_the_bus() {
        let _ = crate::transport::shared_node();
        let layout = iceoryx2_layout();
        for dir in [&layout.root_path, &layout.node_dir, &layout.service_dir] {
            if dir.starts_with(&layout.root_path) {
                let _ = std::fs::create_dir_all(dir);
            }
        }
    }

    #[test]
    fn the_node_inventory_scans_without_failing() {
        lay_out_the_bus();
        // A quiet machine lists no node: the scan must still report a result.
        assert!(
            list_nodes().is_some(),
            "the native node scan must not fail once the bus is laid out"
        );
    }

    #[test]
    fn the_service_inventory_scans_without_failing() {
        lay_out_the_bus();
        let services = list_services().expect("the service scan must not fail");
        // Whatever the machine runs, every entry carries a role and a pattern.
        for service in &services {
            assert!(
                matches!(
                    service.role,
                    ServiceRole::Request
                        | ServiceRole::Response
                        | ServiceRole::RequestNotify
                        | ServiceRole::ResponseNotify
                        | ServiceRole::Other
                ),
                "{:?} has an unknown role",
                service
            );
            assert!(!service.pattern.is_empty(), "{service:?} has no pattern");
        }
    }
}
