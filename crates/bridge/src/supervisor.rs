//! Keeps the bridge alive across disconnects by reconnecting with backoff.

use std::time::Duration;

use tracing::{error, info, warn};

use crate::config::Config;

/// Run the coordinator forever, reconnecting whenever the gateways drop, until
/// `signal` requests shutdown.
pub async fn run(cfg: &Config, mut signal: crate::shutdown::Signal) {
    let mut attempt: u32 = 0;
    loop {
        if *signal.borrow() {
            return;
        }
        match crate::coordinator::run(cfg, signal.clone()).await {
            Ok(()) => {
                attempt = 0; // a clean exit resets the backoff
                warn!("coordinator exited");
            }
            Err(e) => error!(error = %e, "coordinator failed"),
        }
        // The coordinator returns on shutdown (after tearing the bridge down).
        if *signal.borrow() {
            return;
        }

        attempt += 1;
        let wait = backoff(attempt);
        warn!(attempt, wait_secs = wait.as_secs(), "reconnecting gateways after backoff");
        // Wait out the backoff, but wake immediately if asked to shut down.
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = crate::shutdown::cancelled(&mut signal) => return,
        }
    }
}

/// Delay before the next reconnect attempt.
///
/// ── DECISION POINT (yours to shape) ─────────────────────────────────────────
/// How aggressively should the bridge retry? The default is exponential
/// (2ⁿ seconds) capped at 30s. Alternatives worth considering:
///   • add jitter so many bridges don't reconnect in lockstep (thundering herd);
///   • a gentler linear ramp; or a shorter cap for a low-latency relay.
/// TODO(you): tune the policy.
pub fn backoff(attempt: u32) -> Duration {
    let secs = 2u64.saturating_pow(attempt.min(5)); // 2, 4, 8, 16, 32 → capped
    Duration::from_secs(secs.min(30))
}

/// Log a one-line summary once at start-up.
pub fn announce() {
    info!("supervisor: reconnecting with exponential backoff (max 30s)");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_then_caps() {
        assert!(backoff(1) <= backoff(2));
        assert_eq!(backoff(10), Duration::from_secs(30)); // capped
        assert!(backoff(1) >= Duration::from_secs(1));
    }
}
