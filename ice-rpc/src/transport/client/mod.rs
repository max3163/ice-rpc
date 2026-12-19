//! Consumer side: request publication and response routing.
//!
//! [`call`] holds the public entry points of a call — blocking, async and
//! one-way — and the thread-local request scratch they share. [`ports`] owns the
//! ports of each consumed channel and their process-wide cache. [`dispatch`]
//! routes the responses back to the call that waits for them and publishes the
//! remote Cancel of an abandoned one.

use crate::types::{CallContext, TraceContext, next_span_id};

mod call;
mod dispatch;
mod ports;

#[cfg(test)]
mod tests;

pub use call::{
    native_call, send_one_way, serialize_and_call, serialize_and_call_async,
    serialize_and_send_one_way,
};
pub(crate) use ports::{ChannelProbe, probe_channel};
pub(in crate::transport) use ports::{cached_provider_connected, release_consumer_ports};

/// Trace to send on a call emitted from this thread.
///
/// Outside a handler the installed collector is asked for the caller's span, and
/// with no collector the call opens a trace of its own — the behaviour every build
/// had before the hook existed.
///
/// Inside a handler the ambient call context already carries the trace to
/// continue, and it also supplies the hop's span id. The collector's context wins
/// over it only when it carries that same trace: the span id it reports is then
/// the one its own export contains, which is what the next hop must parent on. A
/// collector span sitting in another trace belongs to the application around the
/// call, not to the call, and must not make the chain jump.
///
/// `inject` is a parameter rather than a direct call so the precedence rules are
/// testable without installing process-wide state.
pub fn outgoing_trace_with(inject: impl FnOnce() -> Option<TraceContext>) -> TraceContext {
    let injected = inject();

    if let Some(ctx) = CallContext::current() {
        return match injected.filter(|trace| trace.trace_id == ctx.trace().trace_id) {
            Some(trace) => trace,
            None => ctx.child_trace(),
        };
    }

    injected.unwrap_or_else(|| TraceContext::new_root().continued_or_root(next_span_id()))
}

/// [`outgoing_trace_with`] against the hooks installed for this process.
pub fn outgoing_trace() -> TraceContext {
    #[cfg(feature = "tracing")]
    {
        outgoing_trace_with(crate::trace::inject)
    }
    #[cfg(not(feature = "tracing"))]
    {
        outgoing_trace_with(|| None)
    }
}
