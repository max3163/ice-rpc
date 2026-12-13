//! Tests of the shared provider-side handlers.
//!
//! The process-wide interceptor is exercised end-to-end in
//! `tests/interceptor_hooks.rs`; these tests cover the handler paths that need
//! no global installation: the stream fold, the decode failures, the one-way
//! variants, and the `AfterGuard`/`CountingEmitter` pair directly.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};

use super::*;
use crate::ObservableError;
use crate::rt;
use crate::transport::{CollectEmitter, ResponseEmitter, decode_aligned};
use crate::types::{Event, RpcError, RpcHeader, WireEvent, channel, method_id_of};

/// A [`ResponseEmitter`] whose samples survive the task that emitted them.
#[derive(Clone, Default)]
struct SharedCollector(Arc<Mutex<CollectEmitter>>);

impl SharedCollector {
    fn take(&self) -> Vec<(EventKind, Vec<u8>)> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

impl ResponseEmitter for SharedCollector {
    fn emit(&mut self, kind: EventKind, payload: &[u8]) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .emit(kind, payload)
    }
}

/// Records every hook, so a test can assert on the outcome without installing
/// the process-wide interceptor.
#[derive(Default)]
struct RecordingInterceptor {
    after_ok: AtomicUsize,
    after_err: AtomicUsize,
}

impl Interceptor for RecordingInterceptor {
    fn after(&self, _call: &CallInfo, outcome: &CallOutcome) {
        if outcome.ok {
            self.after_ok.fetch_add(1, Ordering::SeqCst);
        } else {
            self.after_err.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// The request header named like the generated handler builds it.
fn header() -> RpcHeader {
    RpcHeader::request(method_id_of("serve"), 7, 1)
}

/// Encodes one `i32` request argument, the shape a generated handler passes.
fn request(value: i32) -> Vec<u8> {
    rkyv::to_bytes::<rkyv::rancor::Error>(&value)
        .expect("encode the request")
        .to_vec()
}

/// Decodes one `i32` request argument.
fn decode_i32(payload: &[u8]) -> Result<i32, DecodeFailure> {
    decode_aligned::<i32>(payload).map_err(|error| DecodeFailure::Invalid(format!("{error:?}")))
}

/// The kinds of the collected samples, in emission order.
fn sample_kinds(samples: &[(EventKind, Vec<u8>)]) -> Vec<EventKind> {
    samples.iter().map(|(kind, _)| *kind).collect()
}

#[test]
fn a_native_handler_serves_a_stream() {
    let sink = SharedCollector::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let task = native_handler::<i32, i32, String, _, _, _>(
        "TestService",
        "serve",
        header(),
        &request(7),
        Box::new(sink.clone()),
        decode_i32,
        {
            let runs = Arc::clone(&runs);
            move |request: i32| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Observable::<i32, String>::from_events([
                        Event::Next(request * 2),
                        Event::Complete,
                    ])
                }
            }
        },
    );
    rt::block_on(task);

    assert_eq!(runs.load(Ordering::SeqCst), 1, "the method ran once");
    let samples = sink.take();
    assert_eq!(sample_kinds(&samples), vec![EventKind::Complete]);
    let decoded =
        decode_aligned::<WireEvent<i32, String>>(&samples[0].1).expect("the response decodes");
    assert_eq!(decoded, WireEvent::CompleteWith(14));
}

#[test]
fn an_untraced_native_handler_serves_the_same_stream() {
    let sink = SharedCollector::default();
    let task = native_handler_untraced::<i32, i32, String, _, _, _>(
        "TestService",
        "serve",
        header(),
        &request(3),
        Box::new(sink.clone()),
        decode_i32,
        |request: i32| async move {
            Observable::<i32, String>::from_events([Event::Next(request + 1), Event::Complete])
        },
    );
    rt::block_on(task);

    let samples = sink.take();
    assert_eq!(sample_kinds(&samples), vec![EventKind::Complete]);
    let decoded =
        decode_aligned::<WireEvent<i32, String>>(&samples[0].1).expect("the response decodes");
    assert_eq!(decoded, WireEvent::CompleteWith(4));
}

#[test]
fn a_decode_failure_answers_without_calling_the_method() {
    let sink = SharedCollector::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let task = native_handler::<i32, i32, String, _, _, _>(
        "TestService",
        "serve",
        header(),
        b"not an i32",
        Box::new(sink.clone()),
        |_payload| Err(DecodeFailure::Invalid("bad payload".to_owned())),
        {
            let runs = Arc::clone(&runs);
            move |_request: i32| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Observable::<i32, String>::from_events([Event::Complete])
                }
            }
        },
    );
    rt::block_on(task);

    assert_eq!(runs.load(Ordering::SeqCst), 0, "the method never ran");
    let samples = sink.take();
    assert_eq!(sample_kinds(&samples), vec![EventKind::RpcError]);
    let error = decode_aligned::<RpcError>(&samples[0].1).expect("the error decodes");
    assert_eq!(error, RpcError::SerializationError);
}

#[test]
fn a_oneway_handler_runs_its_method() {
    let runs = Arc::new(AtomicUsize::new(0));
    let task = native_oneway_handler::<i32, _, _, _>(
        "TestService",
        "push",
        header(),
        &request(5),
        decode_i32,
        {
            let runs = Arc::clone(&runs);
            move |_request: i32| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                }
            }
        },
    );
    rt::block_on(task);

    assert_eq!(runs.load(Ordering::SeqCst), 1, "the notification ran once");
}

#[test]
fn an_untraced_oneway_handler_runs_its_method() {
    let runs = Arc::new(AtomicUsize::new(0));
    let task = native_oneway_handler_untraced::<i32, _, _, _>(
        "TestService",
        "push",
        header(),
        &request(5),
        decode_i32,
        {
            let runs = Arc::clone(&runs);
            move |_request: i32| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                }
            }
        },
    );
    rt::block_on(task);

    assert_eq!(runs.load(Ordering::SeqCst), 1, "the notification ran once");
}

#[test]
fn a_oneway_decode_failure_never_calls_the_method() {
    let runs = Arc::new(AtomicUsize::new(0));
    let task = native_oneway_handler::<i32, _, _, _>(
        "TestService",
        "push",
        header(),
        b"not an i32",
        |_payload| Err(DecodeFailure::WrongVariant),
        {
            let runs = Arc::clone(&runs);
            move |_request: i32| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                }
            }
        },
    );
    rt::block_on(task);

    assert_eq!(
        runs.load(Ordering::SeqCst),
        0,
        "a rejected notification never runs"
    );
}

#[test]
fn an_after_guard_reports_failure_when_dropped_before_success() {
    let recorder = Arc::new(RecordingInterceptor::default());
    let interceptor: Arc<dyn Interceptor> = recorder.clone();
    let guard = AfterGuard::new(
        interceptor,
        CallInfo::server("TestService", "serve", &header()),
    );
    drop(guard);

    assert_eq!(recorder.after_err.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.after_ok.load(Ordering::SeqCst), 0);
}

#[test]
fn an_after_guard_reports_success_when_marked_ok() {
    let recorder = Arc::new(RecordingInterceptor::default());
    let interceptor: Arc<dyn Interceptor> = recorder.clone();
    let guard = AfterGuard::new(
        interceptor,
        CallInfo::server("TestService", "serve", &header()),
    );
    guard.ok.store(true, Ordering::Relaxed);
    drop(guard);

    assert_eq!(recorder.after_ok.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.after_err.load(Ordering::SeqCst), 0);
}

#[test]
fn a_counting_emitter_counts_next_and_tracks_the_terminal() {
    let mut inner = CollectEmitter::new();
    let samples = AtomicU32::new(0);
    let ok = AtomicBool::new(false);
    {
        let mut counting = CountingEmitter {
            inner: &mut inner,
            samples: &samples,
            ok: &ok,
        };
        assert!(counting.emit(EventKind::Next, b"a"));
        assert_eq!(samples.load(Ordering::Relaxed), 1);
        assert!(!ok.load(Ordering::Relaxed));

        assert!(counting.emit(EventKind::Complete, b""));
        assert!(ok.load(Ordering::Relaxed));

        assert!(counting.emit(EventKind::Next, b"b"));
        assert_eq!(samples.load(Ordering::Relaxed), 2);
        assert!(
            ok.load(Ordering::Relaxed),
            "a later Next does not undo success"
        );

        assert!(counting.emit(EventKind::Error, b""));
        assert!(!ok.load(Ordering::Relaxed));
        assert!(counting.emit(EventKind::RpcError, b""));
        assert!(!ok.load(Ordering::Relaxed));

        assert!(counting.emit(EventKind::Request, b""));
        assert!(counting.emit(EventKind::Cancel, b""));
        assert_eq!(
            samples.load(Ordering::Relaxed),
            2,
            "only Next counts as a sample"
        );
        assert!(
            !ok.load(Ordering::Relaxed),
            "Request and Cancel do not change the outcome"
        );
    }
    assert_eq!(inner.take().len(), 7, "every sample was forwarded");
}

#[test]
fn a_successful_stream_reports_success_through_the_guard() {
    let recorder = Arc::new(RecordingInterceptor::default());
    let interceptor: Arc<dyn Interceptor> = recorder.clone();
    let guard = AfterGuard::new(
        interceptor,
        CallInfo::server("TestService", "serve", &header()),
    );
    let sink = SharedCollector::default();
    let stream = Observable::<i32, String>::from_events([Event::Next(1), Event::Complete]);

    rt::block_on(native_body(
        Box::new(sink.clone()),
        7,
        move |_request| async move { stream },
        Some(guard),
    ));

    assert_eq!(recorder.after_ok.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.after_err.load(Ordering::SeqCst), 0);
    assert_eq!(sample_kinds(&sink.take()), vec![EventKind::Complete]);
}

#[test]
fn a_business_error_reports_failure_through_the_guard() {
    let recorder = Arc::new(RecordingInterceptor::default());
    let interceptor: Arc<dyn Interceptor> = recorder.clone();
    let guard = AfterGuard::new(
        interceptor,
        CallInfo::server("TestService", "serve", &header()),
    );
    let sink = SharedCollector::default();
    let stream = Observable::<i32, String>::from_events([Event::Error(ObservableError::Business(
        "boom".to_owned(),
    ))]);

    rt::block_on(native_body(
        Box::new(sink.clone()),
        7,
        move |_request| async move { stream },
        Some(guard),
    ));

    assert_eq!(recorder.after_err.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.after_ok.load(Ordering::SeqCst), 0);
    assert_eq!(sample_kinds(&sink.take()), vec![EventKind::Error]);
}

#[test]
fn a_technical_error_reports_failure_through_the_guard() {
    let recorder = Arc::new(RecordingInterceptor::default());
    let interceptor: Arc<dyn Interceptor> = recorder.clone();
    let guard = AfterGuard::new(
        interceptor,
        CallInfo::server("TestService", "serve", &header()),
    );
    let sink = SharedCollector::default();
    let stream = Observable::<i32, String>::from_events([Event::Error(
        ObservableError::Technical(RpcError::Timeout),
    )]);

    rt::block_on(native_body(
        Box::new(sink.clone()),
        7,
        move |_request| async move { stream },
        Some(guard),
    ));

    assert_eq!(recorder.after_err.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.after_ok.load(Ordering::SeqCst), 0);
    assert_eq!(sample_kinds(&sink.take()), vec![EventKind::RpcError]);
}

#[test]
fn dropping_the_body_before_polling_reports_failure_once() {
    let recorder = Arc::new(RecordingInterceptor::default());
    let interceptor: Arc<dyn Interceptor> = recorder.clone();
    let guard = AfterGuard::new(
        interceptor,
        CallInfo::server("TestService", "hang", &header()),
    );
    let (sender, stream) = channel::<i32, String>(1);
    let body = native_body(
        Box::new(SharedCollector::default()),
        7,
        move |_request| async move { stream },
        Some(guard),
    );
    let body = Box::pin(body);
    drop(body);

    assert_eq!(
        recorder.after_err.load(Ordering::SeqCst),
        1,
        "after fires once when the task is dropped"
    );
    assert_eq!(recorder.after_ok.load(Ordering::SeqCst), 0);
    drop(sender);
    assert_eq!(
        recorder.after_err.load(Ordering::SeqCst),
        1,
        "the guard is not reported twice"
    );
}
