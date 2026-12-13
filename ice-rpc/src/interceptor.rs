//! One optional interception hook for every call, on either side of the wire.
//!
//! The hook is **one trait** with two default no-op methods, installed once per
//! process for the server and for the client:
//!
//! - [`Interceptor::before`] runs before the request is decoded (server) or
//!   published (client). Returning an [`RpcError`] rejects the call at once, with
//!   no payload decoded — the cheap path for authentication, authorization and
//!   rate limiting.
//! - [`Interceptor::after`] runs once when the call ends, with whether it finished
//!   successfully. It is where logging and metrics of the completed call belong.
//!
//! # Cost
//!
//! With no interceptor installed (the default) the whole mechanism is a single
//! `OnceLock` load and a predictable branch per call: no allocation, no dynamic
//! dispatch, nothing added to the hot path. With one installed it is one virtual
//! call in `before` and one in `after` — never one per sample.
//!
//! # What it cannot do
//!
//! The wire header has no free-form metadata (see [`crate::types::RpcHeader`]), so
//! the hook sees the **service id, method id, names when the transport knows them
//! from a constant, and the correlation id** — not user tokens or arbitrary
//! metadata. Authentication that needs an identity beyond the local process must
//! be handled at the network boundary (the Node.js / HTTP gateway).
//!
//! # Threading
//!
//! The server `before`/`after` run on the channel's dispatch thread (the
//! synchronous part of the handler). They must therefore be **cheap and
//! non-blocking** — an in-memory check, an atomic counter, a read-lock lookup. A
//! blocking authentication (a database, a network call) would serialize the whole
//! channel.

use std::sync::{Arc, OnceLock};

use crate::types::{CORRELATION_ID_LEN, RpcError};

/// Which side of the wire the call is running on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// The caller that publishes the request.
    Client,
    /// The provider that serves it.
    Server,
}

/// What an [`Interceptor`] learns about one call.
///
/// `service` and `method` are the logical names when the transport knows them —
/// always on the server, where the generated handler carries them as constants;
/// empty on the client when the call went through the low-level entry point that
/// only has ids. The ids are always present.
#[derive(Debug, Clone, Copy)]
pub struct CallInfo {
    /// Which side is calling the hook.
    pub side: Side,
    /// Logical service name, or `""` when only the id is known.
    pub service: &'static str,
    /// Identifier of the service inside its channel.
    pub service_id: u32,
    /// Logical method name, or `""` when only the id is known.
    pub method: &'static str,
    /// Identifier of the method inside its service.
    pub method_id: u32,
    /// Correlation id of the call, shared by its request and its responses.
    pub correlation_id: [u8; CORRELATION_ID_LEN],
    /// Emission timestamp of the request, in nanoseconds; `0` on the client.
    pub received_at_ns: u64,
}

impl CallInfo {
    /// Builds the info of a **server** call, named by the generated handler.
    pub(crate) fn server(
        service: &'static str,
        method: &'static str,
        header: &crate::types::RpcHeader,
    ) -> Self {
        Self {
            side: Side::Server,
            service,
            service_id: header.service_id,
            method,
            method_id: header.method_id(),
            correlation_id: header.correlation_id,
            received_at_ns: header.timestamp_ns,
        }
    }

    /// Builds the info of a **client** call, which knows only the ids.
    pub(crate) fn client(header: &crate::types::RpcHeader) -> Self {
        Self {
            side: Side::Client,
            service: "",
            service_id: header.service_id,
            method: "",
            method_id: header.method_id(),
            correlation_id: header.correlation_id,
            received_at_ns: 0,
        }
    }
}

/// How one call ended, for [`Interceptor::after`].
#[derive(Debug, Clone, Copy)]
pub struct CallOutcome {
    /// `true` when the call finished successfully; `false` on an error or when the
    /// task was dropped before completing (an abandoned or cancelled call).
    pub ok: bool,
}

/// The single interception seam, on both sides of the transport.
///
/// Both methods have default no-op bodies, so an implementation overrides only
/// what it needs (an authenticator only `before`, a metrics recorder only `after`).
pub trait Interceptor: Send + Sync {
    /// Runs before the request is decoded (server) or published (client).
    ///
    /// Returning `Err` rejects the call:
    /// - **server**: the provider answers the [`RpcError`] without decoding the
    ///   payload, and the method is never invoked;
    /// - **client**: nothing is published and the caller receives the error.
    fn before(&self, call: &CallInfo) -> Result<(), RpcError> {
        let _ = call;
        Ok(())
    }

    /// Runs once when the call ends. `outcome.ok` is `true` for a call that
    /// completed successfully, `false` for an error or an abandoned call.
    fn after(&self, call: &CallInfo, outcome: &CallOutcome) {
        let _ = (call, outcome);
    }
}

static SERVER: OnceLock<Arc<dyn Interceptor>> = OnceLock::new();
static CLIENT: OnceLock<Arc<dyn Interceptor>> = OnceLock::new();

/// Installs the process-wide **server** interceptor.
///
/// # Errors
/// Returns the value back when one is already installed: the hook is a process
/// property, set once, like the other process-wide registries.
pub fn set_server_interceptor(
    interceptor: Arc<dyn Interceptor>,
) -> Result<(), Arc<dyn Interceptor>> {
    SERVER.set(interceptor)
}

/// Installs the process-wide **client** interceptor.
///
/// # Errors
/// Returns the value back when one is already installed.
pub fn set_client_interceptor(
    interceptor: Arc<dyn Interceptor>,
) -> Result<(), Arc<dyn Interceptor>> {
    CLIENT.set(interceptor)
}

/// The installed server interceptor, if any.
#[inline]
pub(crate) fn server() -> Option<&'static Arc<dyn Interceptor>> {
    SERVER.get()
}

/// The installed client interceptor, if any.
#[inline]
pub(crate) fn client() -> Option<&'static Arc<dyn Interceptor>> {
    CLIENT.get()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{RpcHeader, method_id_of};

    #[test]
    fn a_server_call_info_carries_the_names_ids_and_timestamp() {
        let header = RpcHeader::request(method_id_of("serve"), 7, 1);
        let info = CallInfo::server("TestService", "serve", &header);

        assert_eq!(info.side, Side::Server);
        assert_eq!(info.service, "TestService");
        assert_eq!(info.service_id, 7);
        assert_eq!(info.method, "serve");
        assert_eq!(info.method_id, method_id_of("serve"));
        assert_eq!(info.correlation_id, header.correlation_id);
        assert_eq!(info.received_at_ns, header.timestamp_ns);
    }

    #[test]
    fn a_client_call_info_has_no_names_and_no_timestamp() {
        let header = RpcHeader::request(method_id_of("serve"), 7, 1);
        let info = CallInfo::client(&header);

        assert_eq!(info.side, Side::Client);
        assert_eq!(info.service, "");
        assert_eq!(info.service_id, 7);
        assert_eq!(info.method, "");
        assert_eq!(info.method_id, method_id_of("serve"));
        assert_eq!(info.correlation_id, header.correlation_id);
        assert_eq!(info.received_at_ns, 0);
    }

    #[test]
    fn the_default_hooks_accept_and_do_nothing() {
        struct Noop;
        impl Interceptor for Noop {}

        let header = RpcHeader::default();
        let info = CallInfo::client(&header);
        assert!(Noop.before(&info).is_ok());
        Noop.after(&info, &CallOutcome { ok: false });
    }
}
