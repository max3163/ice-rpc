//! The receive loop shared by the two dispatch threads.
//!
//! A dispatch thread (provider side of a channel, consumer side of a channel)
//! does exactly the same thing: spin briefly, block on a `WaitSet` attached to
//! its wake-up listener, and hand every sample to a callback. Keeping that
//! control flow in one place is what makes the arbitration between "poll",
//! "block" and "terminate" readable — and testable by reading, since both
//! threads now share the same code path.

use std::sync::Arc;

use iceoryx2_bb_posix::signal::SignalHandler;

use super::waitset::wait_for_wakeup;
use super::{Direction, IDLE_SPINS, IoxListener, IoxSubscriber, SIGNAL_CHECK_SAMPLES};
use crate::CancellationToken;
use crate::types::RpcHeader;

/// Drains `subscriber` until `stop` is cancelled or the process is asked to
/// terminate, calling `handle` with the header and payload of every sample.
///
/// `channel` and `direction` only label the logs, so one log line still
/// identifies the thread it came from.
pub(super) fn run_receive_loop(
    channel: &str,
    direction: Direction,
    subscriber: &IoxSubscriber,
    listener: &IoxListener,
    stop: &CancellationToken,
    mut handle: impl FnMut(&RpcHeader, &[u8]),
) {
    // Setup is an I/O step: the integration suite exercises these returns.
    // iceoryx2 0.11 binds a `WaitSet` to the node's clock, so the builder is
    // obtained from the process node instead of a free-standing constructor.
    let Ok(node) = super::shared_node() else {
        log::error!("[transport] '{channel}': process node unavailable for waitset");
        return;
    };
    let Ok(waitset) = node
        .waitset_builder()
        .signal_handling_mode(crate::waitset_signal_handling_mode())
        .create()
    else {
        log::error!("[transport] '{channel}': waitset creation failed");
        return;
    };

    // The data listener and the cancellation trigger are the two wake-up sources
    // of an idle wait: with the trigger attached a cancelled token reaches this
    // thread at once, instead of on a timeout (`UserTrigger` is new in iceoryx2
    // 0.11 and is exactly this process-local wake-up). The wait still carries a
    // coarse deadline, `WAITSET_SIGNAL_POLL`: a termination signal wakes one
    // arbitrary thread of the process, so the dispatch thread only sees it when
    // it re-enters the wait.
    let Ok(trigger) = node.create_user_trigger() else {
        log::error!("[transport] '{channel}': user trigger creation failed");
        return;
    };
    let trigger = Arc::new(trigger);
    // Attached plainly: as a deadline a listener would fire on every expiry and
    // defeat the idle path.
    let Ok(guard) = waitset.attach_notification(listener) else {
        log::error!("[transport] '{channel}': waitset attach failed");
        return;
    };
    // Kept alive for the whole loop: dropping the guard detaches the trigger.
    let Ok(_trigger_guard) = waitset.attach_notification(trigger.as_ref()) else {
        log::error!("[transport] '{channel}': waitset trigger attach failed");
        return;
    };

    // The hook runs on whichever thread calls `cancel()`, and the trigger is
    // process-local, so it reaches this thread's `WaitSet`. Registering after the
    // attach means an already-cancelled token notifies the trigger at once and
    // the loop below never parks.
    {
        let trigger = Arc::clone(&trigger);
        stop.on_cancel(move || {
            let _ = trigger.notify();
        });
    }

    let mut idle_spins: u32 = 0;
    let mut signal_ticks: u32 = 0;

    while !stop.is_cancelled() {
        match subscriber.receive() {
            Ok(Some(sample)) => {
                idle_spins = 0;
                // A saturated channel never reaches the blocking path that reports
                // termination.
                signal_ticks = signal_ticks.wrapping_add(1);
                if signal_ticks & (SIGNAL_CHECK_SAMPLES - 1) == 0
                    && SignalHandler::termination_requested()
                {
                    crate::request_shutdown();
                    break;
                }
                handle(sample.user_header(), &sample);
            }
            Ok(None) => {
                if idle_spins < IDLE_SPINS {
                    idle_spins += 1;
                    std::thread::yield_now();
                } else {
                    let notified = wait_for_wakeup(&waitset, &guard, &trigger, listener);
                    // Only a notification means something to poll.
                    idle_spins = if notified { 0 } else { IDLE_SPINS };
                }
            }
            // Receive failure: report it, then yield so a persistent error cannot
            // turn the loop into a busy spin.
            Err(e) => {
                log::warn!(
                    "[transport] '{channel}': {} receive error: {e:?}",
                    direction.label()
                );
                idle_spins = 0;
                std::thread::yield_now();
            }
        }
    }
}
