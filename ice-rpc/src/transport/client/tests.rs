//! Tests of the trace precedence rules of an outgoing call.

use super::*;

/// A context the injected hook could report, distinct from any minted one.
fn injected() -> TraceContext {
    TraceContext {
        trace_id: [4u8; 16],
        parent_span_id: 0xfeed,
        flags: 1,
    }
}

/// Inside a handler, a collector span in another trace is around the call, not
/// part of it: the ambient context is what the hop continues.
#[test]
fn the_ambient_context_wins_when_the_collector_is_in_another_trace() {
    let header =
        crate::types::RpcHeader::request("method", 1, 1).with_trace(TraceContext::new_root());
    let ctx = CallContext::new(&header, "Svc", "method");
    let _scope = ctx.enter_ambient();

    let trace = outgoing_trace_with(|| Some(injected()));

    assert_eq!(
        trace.trace_id,
        ctx.trace().trace_id,
        "the call must not jump to the collector's trace"
    );
    assert_eq!(
        trace.parent_span_id,
        ctx.span_id(),
        "the hop is parented on the served call"
    );
}

/// Inside a handler, a collector that adopted the served trace owns the span id
/// of the hop, because that is the id its own export contains.
#[test]
fn the_collector_of_the_served_trace_supplies_the_hop_span_id() {
    let header =
        crate::types::RpcHeader::request("method", 1, 1).with_trace(TraceContext::new_root());
    let ctx = CallContext::new(&header, "Svc", "method");
    let _scope = ctx.enter_ambient();

    let current = TraceContext {
        trace_id: ctx.trace().trace_id,
        parent_span_id: 0x4242,
        flags: 1,
    };
    assert_eq!(
        outgoing_trace_with(|| Some(current)),
        current,
        "the collector's span id becomes the parent-id of the next hop"
    );
}

/// Outside a handler, the collector's context travels unchanged, ids included.
#[test]
fn the_hook_supplies_the_trace_outside_a_handler() {
    assert_eq!(
        outgoing_trace_with(|| Some(injected())),
        injected(),
        "the injected ids are copied to the header as-is"
    );
}

/// With no collector, a call still opens a valid trace of its own.
#[test]
fn no_hook_starts_a_root_trace() {
    let trace = outgoing_trace_with(|| None);

    assert!(
        trace.is_present(),
        "a call always opens or continues a trace"
    );
    assert_ne!(
        trace.parent_span_id, 0,
        "a traceparent parent-id is never zero"
    );
}
