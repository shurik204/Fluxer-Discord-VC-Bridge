//! Discord ⇆ Fluxer voice bridge — entry point.
//!
//! Today this loads configuration, initialises structured logging (console +
//! rolling file), and runs a **preflight** that reports which credentials are
//! set. The voice edges (Songbird for Discord, LiveKit for Fluxer) are wired in
//! subsequent phases; until then `--selftest` and the live bridge report that
//! they are pending.

mod config;

use config::Config;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

fn main() -> anyhow::Result<()> {
    // Load .env if present; ignore "not found" so env-only setups still work.
    let _ = dotenvy::dotenv();

    let cfg = Config::from_env();
    let _log_guard = init_logging(&cfg.log_dir)?;

    match Mode::from_args() {
        Mode::Preflight => preflight(&cfg),
        Mode::SelfTest => {
            preflight(&cfg);
            tracing::warn!(
                "--selftest is not wired yet: the Discord/Fluxer voice edges arrive in a later phase"
            );
        }
        Mode::Help => print_help(),
    }
    Ok(())
}

enum Mode {
    Preflight,
    SelfTest,
    Help,
}

impl Mode {
    fn from_args() -> Self {
        match std::env::args().nth(1).as_deref() {
            Some("--selftest") => Mode::SelfTest,
            Some("-h") | Some("--help") => Mode::Help,
            _ => Mode::Preflight,
        }
    }
}

/// Console + daily-rolling-file logging, filtered by `RUST_LOG` (default info).
/// Returns a guard that must be held for the process lifetime so the background
/// file writer is flushed on exit.
fn init_logging(log_dir: &str) -> anyhow::Result<tracing_appender::non_blocking::WorkerGuard> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,bridge=debug"));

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

    let missing = cfg.missing_required();
    if missing.is_empty() {
        tracing::info!("✓ all required fields present — ready to connect (voice edges land next phase)");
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
         USAGE:\n  bridge            Run preflight (checks .env credentials)\n  \
         bridge --selftest Preflight + (later) play a test tone into both sides\n  \
         bridge --help     Show this help\n\n\
         Configuration is read from .env (copy .env.example). See README.md."
    );
}
