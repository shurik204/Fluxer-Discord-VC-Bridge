//! Cooperative shutdown signalling.
//!
//! A `watch` channel of "should we stop?" is threaded from `main` down into the
//! bridge loop. On Ctrl-C / console-window close we set it and let the loop break
//! and run its normal teardown (send the voice-leave op, close the LiveKit rooms)
//! rather than being cancelled mid-await — which is what leaves ghost bots behind
//! for minutes (Discord) or hours (Fluxer's LiveKit room timeout).

use tokio::sync::watch;

/// A shutdown listener. Clone freely; every clone observes the same signal.
pub type Signal = watch::Receiver<bool>;

/// The sender half — send `true` (once) to request shutdown.
pub type Trigger = watch::Sender<bool>;

/// Create a shutdown channel (initially "keep running").
pub fn channel() -> (Trigger, Signal) {
    watch::channel(false)
}

/// Resolve once shutdown has been requested (or the trigger was dropped). Safe to
/// call repeatedly, e.g. as a `tokio::select!` branch inside a loop.
pub async fn cancelled(signal: &mut Signal) {
    while !*signal.borrow_and_update() {
        if signal.changed().await.is_err() {
            break; // trigger gone → treat as shutdown
        }
    }
}
