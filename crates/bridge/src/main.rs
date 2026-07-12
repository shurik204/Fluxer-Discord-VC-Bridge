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
mod supervisor;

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
        // Run until Ctrl-C; the supervisor otherwise reconnects forever.
        tokio::select! {
            _ = supervisor::run(&cfg) => {}
            _ = tokio::signal::ctrl_c() => tracing::info!("shutdown requested; exiting"),
        }
    });
    Ok(())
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
