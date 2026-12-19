//! A call must never wait for its provider inside the future's `poll`.
//!
//! The provider wait is a retry loop that sleeps between attempts and can run for
//! thirty seconds by default. Running it on the thread that polls would hold an
//! executor worker for the whole deadline — the entire process under `tokio`'s
//! `current_thread` or `smol`'s default of one thread. The async entry point
//! therefore makes one inline attempt and offloads what that attempt could not
//! deliver; these assertions pin both halves: the first poll yields instead of
//! waiting, and the call still ends with the same error after the same budget.
//!
//! This test runs in its own binary: it sets `ICE_RPC_PROVIDER_WAIT_MS` and
//! cancels the process-wide shutdown token, neither of which may leak into another
//! test of the same process.

#![allow(clippy::unwrap_used)] // tests/examples/benches may panic

use std::time::{Duration, Instant};

use ice_rpc::RpcError;
use ice_rpc::codegen::{ServiceRef, futures_lite, global_cancel_token, serialize_and_call_async};
// `test_block_on`, not `block_on`: the provider wait sleeps through `rt::sleep`,
// which under the `tokio` facade needs an active runtime — exactly what the test
// helper supplies.
use ice_rpc::rt::test_block_on;

/// The provider wait this test gives the call: short enough to keep the suite
/// fast, long enough that a blocking poll would be visible.
const WAIT_MS: u64 = 50;

/// A channel nobody serves, unique to this process so an unrelated peer cannot
/// subscribe to it.
fn absent_channel() -> String {
    format!("IceRpcAsyncNoProvider{}", std::process::id())
}

/// Builds the call under test: a request on a channel no provider answers.
fn call_with_no_provider(
    channel: &str,
) -> impl std::future::Future<Output = Result<ice_rpc::Observable<i32, String>, RpcError>> {
    serialize_and_call_async::<i32, String, Vec<u8>>(
        channel,
        ServiceRef::new(0xDEAD_BEEF, 1),
        "ping",
        b"go".to_vec(),
    )
}

#[test]
fn a_call_never_waits_for_its_provider_inside_a_poll() {
    // SAFETY: this test binary is the only user of the process environment, and
    // the variable is written before the first call reads it.
    unsafe {
        std::env::set_var("ICE_RPC_PROVIDER_WAIT_MS", WAIT_MS.to_string());
    }

    let channel = absent_channel();

    // One poll must yield. A blocking implementation would stay here for the whole
    // deadline and come back `Ready` with a transport error instead.
    let mut call = Box::pin(call_with_no_provider(&channel));
    let first = test_block_on(futures_lite::future::poll_once(call.as_mut()));
    assert!(
        first.is_none(),
        "the first poll waited for the provider instead of yielding"
    );
    // Dropping a future that is waiting must release its handler; the next phase
    // observes the call from scratch, on a fresh correlation id.
    drop(call);

    // The wait still happens, with the deadline and the error the blocking path
    // documents — offloading it may not change what the caller sees.
    let started = Instant::now();
    let outcome = test_block_on(call_with_no_provider(&channel));
    let elapsed = started.elapsed();

    let message = match outcome {
        Ok(_) => panic!("a channel with no provider cannot deliver"),
        Err(RpcError::TransportError(message)) => message,
        Err(other) => panic!("expected a transport error, got {other:?}"),
    };
    assert!(
        message.contains("provider channel") && message.contains("was not created"),
        "the provider wait must name the missing response channel, got {message}"
    );
    assert!(
        elapsed >= Duration::from_millis(WAIT_MS - 20),
        "the call returned in {elapsed:?}, before its provider wait elapsed"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "the provider wait ignored its deadline: {elapsed:?}"
    );

    // Ends the publication thread the first call left waiting.
    global_cancel_token().cancel();
}
