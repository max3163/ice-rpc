//! End-to-end provider ↔ consumer round-trip through the generated code and the
//! native iceoryx2 request/response transport (single process).

#![allow(missing_docs)]
#![allow(clippy::unwrap_used)]

use std::sync::Mutex;
use std::time::Duration;

use ice_rpc::{Event, Observable, service};

/// Boots ice-rpc once for the whole test binary.
///
/// A per-test `ShutdownGuard` would cancel the global token when the first test
/// ends, stopping the transport threads of every following test.
fn init_global() {
    static GUARD: std::sync::OnceLock<ice_rpc::codegen::ShutdownGuard> = std::sync::OnceLock::new();
    GUARD.get_or_init(ice_rpc::codegen::init_without_ctrl_c);
}

/// Serializes the **process-global** initialization of the test binary.
///
/// `register` and `initialize_all` act on the singleton locator and on the
/// process-wide channel registry, so two tests must not interleave them: one
/// test's `initialize_all` seal could otherwise race another's registration.
/// Only the initialization is serialized; the call phases of the tests stay
/// concurrent, which is what they exercise.
fn init_lock() -> &'static Mutex<()> {
    static LOCK: Mutex<()> = Mutex::new(());
    &LOCK
}

/// Upper bound of the provider-readiness wait, in 50 ms polls (15 s).
const READINESS_POLLS: u32 = 300;

/// Registers a provider, initializes the locator, then waits for its channel.
///
/// `connected` is the service's generated `is_provider_connected`, which reads the
/// publisher count of the channel's response direction: it turns `true` only once
/// the channel thread has opened every port, the request subscriber included. A
/// fixed sleep used to stand here, which is a guess; the probe waits exactly as
/// long as the channel thread needs, and fails with a named cause instead of a
/// 30 s publication timeout when the provider never becomes reachable.
fn start_provider(register: impl FnOnce(), connected: impl Fn() -> bool) {
    {
        let _init = init_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        register();
        ice_rpc::rt::block_on(ice_rpc::locator().initialize_all()).expect("initialize_all");
    }

    for _ in 0..READINESS_POLLS {
        if connected() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "the provider's channel never accepted a provider within {} ms",
        READINESS_POLLS * 50
    );
}

#[service("RoundtripService", max_loaned_samples = 64)]
#[async_trait::async_trait]
pub trait RoundtripService: Send + Sync + 'static {
    async fn echo(&self, value: i32) -> Observable<i32, String>;
}

struct Impl;

#[async_trait::async_trait]
impl RoundtripService for Impl {
    async fn echo(&self, value: i32) -> Observable<i32, String> {
        Observable::from_events([Event::Next(value + 1), Event::Complete])
    }
}

#[test]
fn provider_consumer_roundtrip() {
    init_global();

    let provider = RoundtripServiceProxy::provide(Impl);
    start_provider(
        || {
            ice_rpc::rt::block_on(ice_rpc::locator().register(provider));
        },
        || RoundtripServiceProxy::is_provider_connected().unwrap_or(false),
    );

    let consumer = RoundtripServiceProxy::consume();

    // Warm-up: creates the cached client (one-off cost) and connects it.
    let stream = ice_rpc::rt::block_on(consumer.echo(0));
    let values = ice_rpc::rt::block_on(stream.collect()).expect("collect");
    assert_eq!(values, vec![1]);

    // Steady state: 200 sequential round-trips through the cached client.
    const ITERS: usize = 200;
    let t0 = std::time::Instant::now();
    for i in 0..ITERS {
        let stream = ice_rpc::rt::block_on(consumer.echo(i as i32));
        let values = ice_rpc::rt::block_on(stream.collect()).expect("collect");
        assert_eq!(values, vec![i as i32 + 1]);
    }
    let elapsed = t0.elapsed();
    let per_call = elapsed.as_secs_f64() * 1000.0 / ITERS as f64;
    eprintln!(
        "[roundtrip] {ITERS} calls in {:?} -> {:.3} ms/call ({:.0} req/s)",
        elapsed,
        per_call,
        ITERS as f64 / elapsed.as_secs_f64()
    );

    // Sparse traffic: let both dispatch threads fall back to their idle state
    // (WaitSet), then measure a lone call.
    let mut sparse_worst = std::time::Duration::ZERO;
    let mut sparse_total = std::time::Duration::ZERO;
    for i in 0..20 {
        std::thread::sleep(std::time::Duration::from_millis(50));
        let t = std::time::Instant::now();
        let stream = ice_rpc::rt::block_on(consumer.echo(i));
        let values = ice_rpc::rt::block_on(stream.collect()).expect("collect");
        let d = t.elapsed();
        assert_eq!(values, vec![i + 1]);
        sparse_total += d;
        sparse_worst = sparse_worst.max(d);
    }
    eprintln!(
        "[roundtrip] sparse traffic: avg {:.3} ms, worst {:.3} ms",
        sparse_total.as_secs_f64() * 1000.0 / 20.0,
        sparse_worst.as_secs_f64() * 1000.0
    );

    // Concurrency probe: 8 threads, 100 calls each. Reports the first error.
    let consumer = std::sync::Arc::new(consumer);
    let mut handles = Vec::new();
    for w in 0..8usize {
        let consumer = consumer.clone();
        handles.push(std::thread::spawn(move || {
            let mut errs = 0usize;
            for i in 0..100i32 {
                let stream = ice_rpc::rt::block_on(consumer.echo(i));
                match ice_rpc::rt::block_on(stream.collect()) {
                    Ok(v) if v == vec![i + 1] => {}
                    Ok(other) => {
                        if errs == 0 {
                            eprintln!("[conc {w}] unexpected {other:?}");
                        }
                        errs += 1;
                    }
                    Err(e) => {
                        if errs == 0 {
                            eprintln!("[conc {w}] error: {e}");
                        }
                        errs += 1;
                    }
                }
            }
            errs
        }));
    }
    let total_errs: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
    eprintln!("[roundtrip] concurrent errors: {total_errs}/800");
}

// ---------------------------------------------------------------------------
// Consumer started BEFORE the provider
// ---------------------------------------------------------------------------

#[service("LateProviderService")]
#[async_trait::async_trait]
pub trait LateProviderService: Send + Sync + 'static {
    async fn ping(&self, value: i32) -> Observable<i32, String>;
}

struct LateImpl;

#[async_trait::async_trait]
impl LateProviderService for LateImpl {
    async fn ping(&self, value: i32) -> Observable<i32, String> {
        Observable::from_events([Event::Next(value * 2), Event::Complete])
    }
}

/// A pub/sub send with no connected subscriber is silently lost: the call must
/// wait for the provider instead of hanging (or failing) when the consumer
/// started first.
#[test]
fn consumer_started_before_provider_still_delivers() {
    init_global();

    let consumer = std::sync::Arc::new(LateProviderServiceProxy::consume());

    // The call starts first, then blocks waiting for a provider.
    let caller = {
        let consumer = consumer.clone();
        std::thread::spawn(move || {
            let stream = ice_rpc::rt::block_on(consumer.ping(21));
            ice_rpc::rt::block_on(stream.collect())
        })
    };

    // The provider appears ~500 ms later.
    std::thread::sleep(Duration::from_millis(500));
    let provider = LateProviderServiceProxy::provide(LateImpl);
    start_provider(
        || {
            ice_rpc::rt::block_on(ice_rpc::locator().register(provider));
        },
        || LateProviderServiceProxy::is_provider_connected().unwrap_or(false),
    );

    let values = caller.join().expect("caller panicked").expect("collect");
    assert_eq!(values, vec![42], "the late provider must answer the call");
}

// ---------------------------------------------------------------------------
// A payload larger than the initial slice length
// ---------------------------------------------------------------------------

#[service("LargePayloadService", group = "largepayload")]
#[async_trait::async_trait]
pub trait LargePayloadService: Send + Sync + 'static {
    async fn echo(&self, body: Vec<u8>) -> Observable<Vec<u8>, String>;
}

struct LargeImpl;

#[async_trait::async_trait]
impl LargePayloadService for LargeImpl {
    async fn echo(&self, body: Vec<u8>) -> Observable<Vec<u8>, String> {
        Observable::from_events([Event::Next(body), Event::Complete])
    }
}

/// A payload larger than `DEFAULT_MAX_SLICE_LEN` must travel without a
/// configuration file: the channel's default allocation policy is `Grow`, so
/// both publishers extend their data segment instead of refusing the loan.
#[test]
fn a_large_payload_travels_without_a_configuration_override() {
    init_global();

    let provider = LargePayloadServiceProxy::provide(LargeImpl);
    start_provider(
        || {
            ice_rpc::rt::block_on(ice_rpc::locator().register(provider));
        },
        || LargePayloadServiceProxy::is_provider_connected().unwrap_or(false),
    );

    let consumer = LargePayloadServiceProxy::consume();
    // 4 KiB: above the 256-byte default initial slice, so the publisher must grow.
    let body = vec![0x5a; 4096];
    let stream = ice_rpc::rt::block_on(consumer.echo(body.clone()));
    let echoed = ice_rpc::rt::block_on(stream.collect()).expect("collect");
    assert_eq!(
        echoed,
        vec![body],
        "the response must carry the whole payload"
    );
}
