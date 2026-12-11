//! Tests of the request routing, the version rejection and the bare rejection.

use super::*;
use crate::transport::{CollectEmitter, ResponseEmitter};
use crate::types::{ServiceRef, method_id_of};
use std::collections::HashMap;
use std::sync::Mutex;

/// A [`ResponseEmitter`] whose samples survive the task that emitted them.
///
/// A handler now owns its emitter, so a test cannot inspect it after the
/// fact: it has to be reachable from both sides.
#[derive(Clone, Default)]
struct SharedCollector(Arc<Mutex<CollectEmitter>>);

impl SharedCollector {
    fn take(&self) -> Vec<(EventKind, Vec<u8>)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

impl ResponseEmitter for SharedCollector {
    fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .emit(kind, payload)
    }
}

#[test]
fn a_channel_table_routes_by_service_id() {
    let mut first = ServiceDispatcher::new(ServiceRef::new(7, 1));
    first.method(method_id_of("echo"), |_header, payload, mut emitter| {
        // Emitted synchronously: the borrowed payload must not enter the
        // 'static future.
        emitter.emit(EventKind::Next, payload);
        Box::pin(async {})
    });
    let mut second = ServiceDispatcher::new(ServiceRef::new(9, 1));
    second.method(method_id_of("ping"), |_header, _payload, _emitter| {
        Box::pin(async {})
    });

    let table: HashMap<u32, ServiceDispatcher> =
        vec![(7, first), (9, second)].into_iter().collect();
    let header = RpcHeader::request(method_id_of("echo"), 7, 1);

    let sink = SharedCollector::default();
    let dispatched = table
        .get(&7)
        .unwrap()
        .dispatch(method_id_of("echo"), header, b"x", Box::new(sink.clone()))
        .expect("the first dispatcher has `echo`");
    assert!(
        dispatched.expects_response,
        "a method registered with `method` answers"
    );
    crate::rt::block_on(dispatched.task);
    assert_eq!(sink.take().len(), 1);

    // No `echo` on the second dispatcher.
    assert!(
        table
            .get(&9)
            .unwrap()
            .dispatch(method_id_of("echo"), header, b"x", Box::new(sink.clone()))
            .is_none()
    );
    assert!(sink.take().is_empty());

    assert!(!table.contains_key(&11));
}

/// A transport-level rejection is framed as a bare `RpcError`, so it needs
/// neither the service types nor even a registered handler.
#[test]
fn a_rejection_is_framed_as_a_bare_rpc_error() {
    let mut emitter = CollectEmitter::new();
    assert!(crate::transport::emit_rpc_error(
        RpcError::UnknownMethod("nope".to_owned()),
        &mut emitter
    ));

    let samples = emitter.take();
    assert_eq!(
        samples.len(),
        1,
        "the rejection is a single terminal sample"
    );
    assert_eq!(samples[0].0, EventKind::RpcError);
    assert!(samples[0].0.is_terminal());

    // The payload is the `RpcError` alone, decodable without the service types.
    let decoded: RpcError =
        crate::transport::decode_aligned(&samples[0].1).expect("decode the error sample");
    assert_eq!(decoded, RpcError::UnknownMethod("nope".to_owned()));
}

/// Dispatch reports whether the method exists, with a single lookup: that
/// absence is what turns an unknown method into an immediate error.
#[test]
fn dispatch_builds_a_task_only_for_a_known_method() {
    let mut dispatcher = ServiceDispatcher::new(ServiceRef::new(7, 1));
    dispatcher.method(method_id_of("echo"), |_header, _payload, _emitter| {
        Box::pin(async {})
    });

    let header = RpcHeader::request(method_id_of("echo"), 7, 1);
    assert!(
        dispatcher
            .dispatch(
                method_id_of("echo"),
                header,
                b"x",
                Box::new(CollectEmitter::new())
            )
            .is_some()
    );
    assert!(
        dispatcher
            .dispatch(
                method_id_of("missing"),
                header,
                b"x",
                Box::new(CollectEmitter::new())
            )
            .is_none()
    );
}

/// The same lookup that finds the handler says whether the call expects an
/// answer: the transport needs no second probe to classify a request.
#[test]
fn dispatch_reports_whether_the_method_expects_a_response() {
    let mut dispatcher = ServiceDispatcher::new(ServiceRef::new(7, 1));
    dispatcher.method(method_id_of("echo"), |_header, _payload, _emitter| {
        Box::pin(async {})
    });
    dispatcher.oneway_method(method_id_of("notify"), |_header, _payload, _emitter| {
        Box::pin(async {})
    });

    let header = RpcHeader::request(method_id_of("echo"), 7, 1);
    let answered = dispatcher
        .dispatch(
            method_id_of("echo"),
            header,
            b"x",
            Box::new(CollectEmitter::new()),
        )
        .expect("`echo` is registered");
    assert!(answered.expects_response);

    let notification = dispatcher
        .dispatch(
            method_id_of("notify"),
            header,
            b"x",
            Box::new(CollectEmitter::new()),
        )
        .expect("`notify` is registered, one-way or not");
    assert!(
        !notification.expects_response,
        "a one-way method is registered so it can be run, not because it answers"
    );
}

/// A peer whose framing differs must be rejected, not dispatched: the rest of
/// its header cannot be trusted.
#[test]
fn an_incompatible_protocol_is_rejected_before_dispatch() {
    let dispatcher = ServiceDispatcher::new(ServiceRef::new(7, 1));
    let mut header = RpcHeader::request(method_id_of("echo"), 7, 1);
    header.protocol_version = PROTOCOL_VERSION.wrapping_add(1);

    let rejection = RequestRejection::classify(&dispatcher, &header).expect("rejected");
    assert_eq!(
        rejection,
        RequestRejection::Protocol {
            actual: PROTOCOL_VERSION.wrapping_add(1)
        }
    );
    assert!(matches!(
        rejection.rpc_error(),
        RpcError::ProtocolMismatch(_)
    ));
}

/// The interface version is classified with both values, for the caller.
#[test]
fn an_incompatible_service_version_is_classified() {
    let dispatcher = ServiceDispatcher::new(ServiceRef::new(7, 2));
    let header = RpcHeader::request(method_id_of("echo"), 7, 1);

    let rejection = RequestRejection::classify(&dispatcher, &header).expect("rejected");
    assert_eq!(
        rejection,
        RequestRejection::ServiceVersion {
            expected: 2,
            actual: 1
        }
    );
    assert_eq!(
        rejection.rpc_error(),
        RpcError::IncompatibleVersion {
            expected: 2,
            actual: 1
        }
    );
}

/// A header that agrees on both versions is admitted.
#[test]
fn a_matching_header_is_never_rejected() {
    let dispatcher = ServiceDispatcher::new(ServiceRef::new(7, 2));
    let header = RpcHeader::request(method_id_of("echo"), 7, 2);
    assert_eq!(RequestRejection::classify(&dispatcher, &header), None);
}
