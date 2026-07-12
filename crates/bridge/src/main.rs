//! Discord ⇆ Fluxer voice bridge — entry point.
//!
//! Today this loads configuration, initialises structured logging (console +
//! rolling file), and runs a **preflight** that reports which credentials are
//! set. The voice edges (Songbird for Discord, LiveKit for Fluxer) are wired in
//! subsequent phases; until then `--selftest` and the live bridge report that
//! they are pending.

mod config;
mod coordinator;
mod nick;
mod per_user;
mod pool;
mod shutdown;
mod supervisor;

use std::time::Duration;

use config::Config;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

fn main() -> anyhow::Result<()> {
    // LiveKit/WebRTC build very large async futures, and the Windows main thread
    // only gets a 1 MB stack — driving those with block_on there overflows it.
    // Run everything on a thread with a generous stack instead.
    std::thread::Builder::new()
        .name("bridge".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(run_app)
        .expect("failed to spawn bridge thread")
        .join()
        .expect("bridge thread panicked")
}

fn run_app() -> anyhow::Result<()> {
    // Load .env if present; ignore "not found" so env-only setups still work.
    let _ = dotenvy::dotenv();

    let cfg = Config::from_env();
    let _log_guard = init_logging(&cfg.log_dir)?;

    match Mode::from_args() {
        Mode::Check => {
            preflight(&cfg);
            return Ok(());
        }
        Mode::Help => {
            print_help();
            return Ok(());
        }
        Mode::SelfTest => {
            preflight(&cfg);
            tracing::warn!("--selftest (test-tone injection) is not implemented yet");
            return Ok(());
        }
        Mode::Run => {}
    }

    preflight(&cfg);
    let missing = cfg.missing_required();
    if !missing.is_empty() {
        tracing::error!(?missing, "cannot start: required config missing — fill in .env");
        return Ok(());
    }

    // Worker threads also get a large stack (media legs run there).
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(16 * 1024 * 1024)
        .build()?;

    runtime.block_on(async {
        supervisor::announce();
        let (trigger, signal) = shutdown::channel();
        let supervisor = supervisor::run(&cfg, signal);
        tokio::pin!(supervisor);
        tokio::select! {
            // Supervisor exited on its own (shouldn't normally happen).
            _ = &mut supervisor => {}
            // OS asked us to stop: request a graceful teardown and wait for it,
            // bounded — a hung leg must not block exit, and on a console-window
            // close Windows only grants a few seconds before it force-kills.
            _ = shutdown_signal() => {
                tracing::info!("shutdown requested — leaving voice channels…");
                let _ = trigger.send(true);
                match tokio::time::timeout(SHUTDOWN_GRACE, supervisor).await {
                    Ok(()) => tracing::info!("left voice cleanly; exiting"),
                    Err(_) => tracing::warn!("clean shutdown timed out; exiting anyway"),
                }
            }
        }
    });
    Ok(())
}

/// How long to wait for a graceful teardown before exiting regardless. Kept
/// under Windows' ~5 s console-close grace so we exit before it force-kills.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(4);

/// Resolve when the OS asks the process to stop. On Windows this covers Ctrl-C
/// **and** the console window closing / logoff / system shutdown — `ctrl_c`
/// alone does not catch a window close, which is why bots used to linger.
#[cfg(windows)]
async fn shutdown_signal() {
    use tokio::signal::windows;
    let mut close = windows::ctrl_close().expect("install ctrl_close handler");
    let mut logoff = windows::ctrl_logoff().expect("install ctrl_logoff handler");
    let mut sd = windows::ctrl_shutdown().expect("install ctrl_shutdown handler");
    let mut brk = windows::ctrl_break().expect("install ctrl_break handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = close.recv() => {}
        _ = logoff.recv() => {}
        _ = sd.recv() => {}
        _ = brk.recv() => {}
    }
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

enum Mode {
    /// Connect and bridge (default).
    Run,
    /// Preflight only — check .env and exit.
    Check,
    SelfTest,
    Help,
}

impl Mode {
    fn from_args() -> Self {
        match std::env::args().nth(1).as_deref() {
            Some("--check") => Mode::Check,
            Some("--selftest") => Mode::SelfTest,
            Some("-h") | Some("--help") => Mode::Help,
            _ => Mode::Run,
        }
    }
}

/// Console + daily-rolling-file logging, filtered by `RUST_LOG` (default info).
/// Returns a guard that must be held for the process lifetime so the background
/// file writer is flushed on exit.
fn init_logging(log_dir: &str) -> anyhow::Result<tracing_appender::non_blocking::WorkerGuard> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,bridge=debug"))
        // Silence Songbird's per-packet Opus decode errors regardless of RUST_LOG.
        // Discord sends packets on phantom/DAVE-E2EE SSRCs that aren't real
        // speakers (absent from the ssrc→user map); they can't be Opus-decoded and
        // would otherwise flood the log many times per second. Real audio is
        // unaffected.
        .add_directive(
            "songbird::driver::tasks::udp_rx=off".parse().expect("valid log directive"),
        );

    let file_appender = tracing_appender::rolling::daily(log_dir, "bridge.log");
    let (file_writer, guard) = tracing_appender::non_blocking(file_appender);

    tracing_subscriber::registry()
        .with(filter)
        // Human-readable console output.
        .with(tracing_subscriber::fmt::layer().with_target(true))
        // Structured file output (no ANSI colour codes in the file).
        .with(tracing_subscriber::fmt::layer().with_ansi(false).with_writer(file_writer))
        .init();

    tracing::info!(dir = %log_dir, "logging initialised (console + rolling file)");
    Ok(guard)
}

/// Report configuration status so an operator can see exactly what's set.
fn preflight(cfg: &Config) {
    tracing::info!("── bridge preflight ─────────────────────────────");
    for f in &cfg.fields {
        let mark = if f.value.is_some() { "✓" } else if f.required { "✗" } else { "·" };
        tracing::info!("  {mark} {:<24} {}", f.key, f.display());
    }

    if let Some(raw) = &cfg.mix_strategy_raw {
        if bridge_core::MixStrategy::parse(raw).is_none() {
            tracing::warn!(value = %raw, "unknown BRIDGE_MIX_STRATEGY, using default");
        }
    }
    tracing::info!(
        strategy = cfg.mix_strategy.as_str(),
        jitter_frames = cfg.jitter_frames,
        "audio settings"
    );

    let (discord_pool, fluxer_pool) = (cfg.discord_pool().len(), cfg.fluxer_pool().len());
    if discord_pool > 0 || fluxer_pool > 0 {
        tracing::info!(discord_pool, fluxer_pool, "per-user pool bots configured");
    }

    let missing = cfg.missing_required();
    if missing.is_empty() {
        tracing::info!("✓ all required fields present — connecting");
    } else {
        tracing::warn!(
            count = missing.len(),
            missing = ?missing,
            "not ready: fill these in .env (see .env.example)"
        );
    }
}

fn print_help() {
    println!(
        "bridge — Discord ⇆ Fluxer voice bridge\n\n\
         USAGE:\n  bridge            Connect and bridge voice (default); reconnects on drop\n  \
         bridge --check    Preflight only: check .env credentials and exit\n  \
         bridge --selftest Preflight + (later) play a test tone into both sides\n  \
         bridge --help     Show this help\n\n\
         Configuration is read from .env (copy .env.example). See README.md."
    );
}
