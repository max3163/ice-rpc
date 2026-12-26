//! Event-driven wait shared by both dispatch threads.

use iceoryx2::prelude::*;
use iceoryx2::waitset::WaitSetRunResult;

use super::{Iox, IoxListener, WAITSET_SIGNAL_POLL};

/// Blocks on `waitset` until the data listener or the cancellation trigger fires.
///
/// Returns `true` when the wake-up came from the attached data listener, which
/// tells "data is probably available" from "still idle" or "cancelled".
///
/// Both notifications are **consumed** here. They are level-triggered: as long
/// as an attachment has a pending event its ready edge stays set, so the
/// `WaitSet` would return immediately on every iteration and the dispatch loop
/// would busy-spin (`yield_now` in a tight loop) instead of blocking. Draining
/// the listener and resetting the trigger clears the edges; the samples
/// themselves are drained by the caller through the subscriber.
///
/// Cancellation arrives through the [`UserTrigger`], so a cancelled process
/// wakes at once. The wait keeps a **deadline** anyway, [`WAITSET_SIGNAL_POLL`]:
/// a termination signal is delivered to one arbitrary thread of the process, so
/// the flag its handler sets is only seen when this wait is *entered*
/// ([`WaitSet::wait_and_process_once_with_timeout`] reads it there) or when the
/// signal interrupts this very thread. Re-entering is therefore the reliable
/// path, and this deadline is what bounds its latency.
pub(super) fn wait_for_wakeup(
    waitset: &WaitSet<Iox>,
    guard: &WaitSetGuard<'_, '_, Iox>,
    trigger: &UserTrigger<Iox>,
    listener: &IoxListener,
) -> bool {
    let mut notified = false;
    let result = waitset.wait_and_process_once_with_timeout(
        |attachment_id| {
            if attachment_id.has_event_from(guard) {
                notified = true;
            }
            CallbackProgression::Continue
        },
        WAITSET_SIGNAL_POLL,
    );

    // Clear the readiness edges, or a stale notification keeps the port ready forever.
    let _ = listener.try_wait(|_activation| {});
    let _ = trigger.reset();

    // iceoryx2 reports SIGINT/SIGTERM here instead of killing the process.
    if matches!(
        result,
        Ok(WaitSetRunResult::TerminationRequest) | Ok(WaitSetRunResult::Interrupt)
    ) {
        crate::request_shutdown();
        return true;
    }

    notified
}
