//! End-to-end tests of the minimal interceptor hooks (server *and* client).
//!
//! The hooks are process-wide ([`ice_rpc::interceptor`]): one server slot and one
//! client slot per process, installable once. All scenarios therefore live in a
//! **single** test, so the one installation is deterministic — the provider and the
//! caller are two threads of this process, and the same interceptor sees both sides
//! thanks to [`Side`].
//!
//! What is proven here, against the real iceoryx2 transport:
//!
//! - a **server** `before` refusal answers the caller with
//!   [`RpcError::Unauthorized`] **without invoking the method** (its body never
//!   runs) and without decoding the payload;
//! - a **client** `before` refusal never reaches the bus — the caller gets the
//!   error straight from `native_call`, and the provider is never asked;
//! - `after` reports `ok = true` for a successful call and `ok = false` for a
//!   refused or abandoned one;
//! - dropping a call's stream in flight fires `after` **exactly once**.

#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ice_rpc::codegen::{
    DecodeFailure, ServiceDispatcher, ServiceRef, channel, decode_aligned, method_id_of,
    native_handler, rkyv, service_id_of,
};
use ice_rpc::interceptor::{
    CallInfo, CallOutcome, Interceptor, Side, set_client_interceptor, set_server_interceptor,
};
use ice_rpc::transport::{native_call, spawn_native_service};
use ice_rpc::{CancellationToken, Event, Observable, ObservableError, RpcError};

/// Logical name carried to the generated handler; only labels the span/log.
const SERVICE: &str = "InterceptorService";

/// Sentinel meaning "this side denies nothing".
const ALLOW: u32 = u32::MAX;

/// Per-side call counters the interceptor records.
#[derive(Default)]
struct Counters {
    server_before: AtomicUsize,
    server_after_ok: AtomicUsize,
    server_after_err: AtomicUsize,
    client_before: AtomicUsize,
    client_after_ok: AtomicUsize,
    client_after_err: AtomicUsize,
}

/// Which method id each side refuses, `ALLOW` for none.
#[derive(Default)]
struct Config {
    deny_server: AtomicU32,
    deny_client: AtomicU32,
}

/// The single interceptor installed on both slots: it decides by [`Side`] and by
/// the method id, and records every hook so the assertions can read counts.
struct TestInterceptor {
    config: Arc<Config>,
    counters: Arc<Counters>,
}

impl Interceptor for TestInterceptor {
    fn before(&self, call: &CallInfo) -> Result<(), RpcError> {
        match call.side {
            Side::Server => {
                self.counters.server_before.fetch_add(1, Ordering::SeqCst);
                if call.method_id == self.config.deny_server.load(Ordering::SeqCst) {
                    return Err(RpcError::Unauthorized("server denied".into()));
                }
            }
            Side::Client => {
                self.counters.client_before.fetch_add(1, Ordering::SeqCst);
                if call.method_id == self.config.deny_client.load(Ordering::SeqCst) {
                    return Err(RpcError::Unauthorized("client denied".into()));
                }
            }
        }
        Ok(())
    }

    fn after(&self, call: &CallInfo, outcome: &CallOutcome) {
        let (ok, err) = match call.side {
            Side::Server => (
                &self.counters.server_after_ok,
                &self.counters.server_after_err,
            ),
            Side::Client => (
                &self.counters.client_after_ok,
                &self.counters.client_after_err,
            ),
        };
        if outcome.ok {
            ok.fetch_add(1, Ordering::SeqCst);
        } else {
            err.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Decodes the single `i32` request argument, the shape a generated handler uses.
fn decode_i32(payload: &[u8]) -> Result<i32, DecodeFailure> {
    decode_aligned::<i32>(payload).map_err(|e| DecodeFailure::Invalid(format!("{e:?}")))
}

/// A provider of `serve`: doubles the request, then completes. `runs` counts how
/// many times the **method body** actually executed — zero when a hook refuses.
fn serve_dispatcher(service_id: u32, runs: Arc<AtomicUsize>) -> ServiceDispatcher {
    let mut dispatcher = ServiceDispatcher::new(ServiceRef::new(service_id, 1));
    dispatcher.method("serve", move |header, payload, emitter| {
        let runs = Arc::clone(&runs);
        native_handler::<i32, i32, String, _, _, _>(
            SERVICE,
            "serve",
            header,
            payload,
            emitter,
            decode_i32,
            move |request: i32| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Observable::<i32, String>::from_events([
                        Event::Next(request * 2),
                        Event::Complete,
                    ])
                }
            },
        )
    });
    dispatcher
}

/// A provider of `hang`: returns a stream that never terminates, so the caller's
/// stream stays in flight until it is dropped — the abandon case.
fn hang_dispatcher(service_id: u32) -> ServiceDispatcher {
    let mut dispatcher = ServiceDispatcher::new(ServiceRef::new(service_id, 1));
    dispatcher.method("hang", move |header, payload, emitter| {
        native_handler::<i32, i32, String, _, _, _>(
            SERVICE,
            "hang",
            header,
            payload,
            emitter,
            decode_i32,
            move |_request: i32| async move {
                // `tx` is leaked on purpose: the channel never closes, so the
                // response stream has no terminal until the call is cancelled.
                let (tx, rx) = channel::<i32, String>(1);
                std::mem::forget(tx);
                rx
            },
        )
    });
    dispatcher
}

/// Encodes an `i32` request payload.
fn request(value: i32) -> Vec<u8> {
    rkyv::to_bytes::<rkyv::rancor::Error>(&value)
        .expect("encode request")
        .to_vec()
}

/// Polls `condition` until it holds, or panics after a bounded wait.
fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for {what}");
}

/// Runs the whole scenario suite under one interceptor installation.
#[test]
fn interceptor_rejects_and_reports_on_both_sides() {
    let config = Arc::new(Config {
        deny_server: AtomicU32::new(ALLOW),
        deny_client: AtomicU32::new(ALLOW),
    });
    let counters = Arc::new(Counters::default());

    let interceptor: Arc<dyn Interceptor> = Arc::new(TestInterceptor {
        config: Arc::clone(&config),
        counters: Arc::clone(&counters),
    });
    set_server_interceptor(Arc::clone(&interceptor))
        .map_err(|_| ())
        .expect("server interceptor is installed exactly once");
    set_client_interceptor(Arc::clone(&interceptor))
        .map_err(|_| ())
        .expect("client interceptor is installed exactly once");

    let serve_id = method_id_of("serve");

    // ── Scenario A: allowed call — the method runs and `after` reports success ──
    {
        let pid = std::process::id();
        let chan = format!("IceRpcInterceptorServe{pid}");
        let service_id = service_id_of(&chan);
        let runs = Arc::new(AtomicUsize::new(0));
        let stop = CancellationToken::new();
        let server = spawn_native_service(
            &chan,
            vec![serve_dispatcher(service_id, Arc::clone(&runs))],
            stop.clone(),
        );
        std::thread::sleep(Duration::from_millis(300));

        let server_ok_before = counters.server_after_ok.load(Ordering::SeqCst);
        let client_ok_before = counters.client_after_ok.load(Ordering::SeqCst);

        let stream =
            native_call::<i32, String>(&chan, ServiceRef::new(service_id, 1), "serve", &request(7))
                .expect("the allowed call is published");
        let values = pollster::block_on(stream.collect()).expect("the call succeeds");
        assert_eq!(values, vec![14], "the method body produced its response");
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the method ran once");

        wait_until("server after(ok)", || {
            counters.server_after_ok.load(Ordering::SeqCst) == server_ok_before + 1
        });
        wait_until("client after(ok)", || {
            counters.client_after_ok.load(Ordering::SeqCst) == client_ok_before + 1
        });
        assert_eq!(
            counters.client_after_err.load(Ordering::SeqCst),
            0,
            "a successful call never reports a client failure"
        );

        stop.cancel();
        let _ = server.join();
    }

    // ── Scenario B: the server refuses — answered without running the method ────
    {
        config.deny_server.store(serve_id, Ordering::SeqCst);

        let pid = std::process::id();
        let chan = format!("IceRpcInterceptorServerDeny{pid}");
        let service_id = service_id_of(&chan);
        let runs = Arc::new(AtomicUsize::new(0));
        let stop = CancellationToken::new();
        let server = spawn_native_service(
            &chan,
            vec![serve_dispatcher(service_id, Arc::clone(&runs))],
            stop.clone(),
        );
        std::thread::sleep(Duration::from_millis(300));

        let server_err_before = counters.server_after_err.load(Ordering::SeqCst);

        let stream =
            native_call::<i32, String>(&chan, ServiceRef::new(service_id, 1), "serve", &request(7))
                .expect("the request is published; the refusal comes back as a response");
        match pollster::block_on(stream.collect()) {
            Err(ObservableError::Technical(RpcError::Unauthorized(_))) => {}
            other => panic!("expected a server Unauthorized refusal, got {other:?}"),
        }
        assert_eq!(
            runs.load(Ordering::SeqCst),
            0,
            "a refusal must never invoke the method body"
        );
        wait_until("server after(refused)", || {
            counters.server_after_err.load(Ordering::SeqCst) == server_err_before + 1
        });

        stop.cancel();
        let _ = server.join();
        config.deny_server.store(ALLOW, Ordering::SeqCst);
    }

    // ── Scenario C: the client refuses — the provider is never asked ────────────
    {
        config.deny_client.store(serve_id, Ordering::SeqCst);

        let pid = std::process::id();
        let chan = format!("IceRpcInterceptorClientDeny{pid}");
        let service_id = service_id_of(&chan);
        let runs = Arc::new(AtomicUsize::new(0));
        let stop = CancellationToken::new();
        let server = spawn_native_service(
            &chan,
            vec![serve_dispatcher(service_id, Arc::clone(&runs))],
            stop.clone(),
        );
        std::thread::sleep(Duration::from_millis(300));

        let server_before = counters.server_before.load(Ordering::SeqCst);

        let outcome =
            native_call::<i32, String>(&chan, ServiceRef::new(service_id, 1), "serve", &request(7));
        assert!(
            matches!(outcome, Err(RpcError::Unauthorized(_))),
            "expected a client Unauthorized refusal"
        );
        // Give a wrongly-published request a chance to reach the provider: it must not.
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(
            runs.load(Ordering::SeqCst),
            0,
            "a client refusal must never reach the provider"
        );
        assert_eq!(
            counters.server_before.load(Ordering::SeqCst),
            server_before,
            "a refused call is never published, so the server hook never runs"
        );

        stop.cancel();
        let _ = server.join();
        config.deny_client.store(ALLOW, Ordering::SeqCst);
    }

    // ── Scenario D: an abandoned call fires `after(false)` exactly once ─────────
    {
        let pid = std::process::id();
        let chan = format!("IceRpcInterceptorAbandon{pid}");
        let service_id = service_id_of(&chan);
        let stop = CancellationToken::new();
        let server = spawn_native_service(&chan, vec![hang_dispatcher(service_id)], stop.clone());
        std::thread::sleep(Duration::from_millis(300));

        let client_err_before = counters.client_after_err.load(Ordering::SeqCst);
        let client_ok_before = counters.client_after_ok.load(Ordering::SeqCst);

        let stream =
            native_call::<i32, String>(&chan, ServiceRef::new(service_id, 1), "hang", &request(1))
                .expect("the call is in flight");
        // Never read it: drop the stream while the call is still pending.
        drop(stream);

        wait_until("client after(abandoned)", || {
            counters.client_after_err.load(Ordering::SeqCst) == client_err_before + 1
        });
        // Exactly once: no second firing from a late path.
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(
            counters.client_after_err.load(Ordering::SeqCst),
            client_err_before + 1,
            "after must fire exactly once for an abandoned call"
        );
        assert_eq!(
            counters.client_after_ok.load(Ordering::SeqCst),
            client_ok_before,
            "an abandoned call is not a success"
        );

        stop.cancel();
        let _ = server.join();
    }
}
