//! Auto-discovery coordinator.
//!
//! Keeps a long-lived gateway open to each server, watches their voice channels,
//! and — for the first channel **name that exists on both sides with a human on
//! either** — joins both and bridges audio, cloning each speaker onto the other
//! platform so people there see someone is present even before anyone on their own
//! side joins. When **both** sides empty (or a leg dies), it tears the bridge down
//! and returns to watching. Only one pair is bridged at a time, since a bot can
//! occupy just one voice channel per server.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use discord_voice::{DiscordVoice, Receive};
use fluxer_gateway::{FluxerEndpoints, Gateway, GatewayConfig};
use fluxer_voice::FluxerVoice;
use tracing::{error, info};

use crate::config::Config;

const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
/// Re-evaluation cadence when nothing else wakes us.
const EVAL_INTERVAL: Duration = Duration::from_millis(1500);

/// Connect both gateways and run the watch/bridge loop until a gateway drops or
/// shutdown is requested.
pub async fn run(cfg: &Config, mut signal: crate::shutdown::Signal) -> Result<()> {
    let d_url = cfg.value("DISCORD_GATEWAY_URL").unwrap_or_else(|| DISCORD_GATEWAY_DEFAULT.into());
    let d_token = cfg.value("DISCORD_BOT_TOKEN").context("DISCORD_BOT_TOKEN is required")?;
    let d_guild = cfg.value("DISCORD_GUILD_ID").context("DISCORD_GUILD_ID is required")?;
    let f_host = cfg.value("FLUXER_HOST").context("FLUXER_HOST is required")?;
    let f_token = cfg.value("FLUXER_BOT_TOKEN").context("FLUXER_BOT_TOKEN is required")?;
    let f_guild = cfg.value("FLUXER_GUILD_ID").context("FLUXER_GUILD_ID is required")?;
    let endpoints = FluxerEndpoints::discover(&f_host).await?;

    // Seed each bot's own user id (== application id) so it's excluded from
    // head-counts even if READY carries no user object (Fluxer).
    let mut d_cfg = GatewayConfig::new(d_url, d_token);
    d_cfg.bot_user_id = cfg.value("DISCORD_APPLICATION_ID");
    let mut f_cfg = GatewayConfig::new(&endpoints.gateway, f_token);
    f_cfg.bot_user_id = cfg.value("FLUXER_APPLICATION_ID");

    let discord = Gateway::connect(d_cfg).await.context("Discord gateway")?;
    let fluxer = Gateway::connect(f_cfg).await.context("Fluxer gateway")?;

    info!("waiting for both guild snapshots…");
    discord.wait_ready().await;
    fluxer.wait_ready().await;
    if discord.is_closed() || fluxer.is_closed() {
        bail!("a gateway closed before its guild snapshot arrived");
    }
    // Per-user mode (each remote speaker re-voiced by their own pool bot) is
    // enabled whenever any pool bots are configured; otherwise each side is
    // mixed down to one relay identity.
    let per_user_mode = !cfg.discord_pool().is_empty() || !cfg.fluxer_pool().is_empty();
    info!(
        per_user_mode,
        "both guilds ready — watching for name-matched, populated voice channels"
    );

    loop {
        if discord.is_closed() || fluxer.is_closed() {
            bail!("a gateway disconnected");
        }
        match find_active_pair(&discord, &d_guild, &fluxer, &f_guild) {
            Some(pair) => {
                info!(
                    name = %pair.name,
                    discord_channel = %pair.discord_channel,
                    fluxer_channel = %pair.fluxer_channel,
                    "matched channel populated on at least one side — bridging"
                );
                let session = if per_user_mode {
                    crate::per_user::bridge_pair_per_user(
                        cfg, &endpoints, &discord, &d_guild, &fluxer, &f_guild, &pair, signal.clone(),
                    )
                    .await
                } else {
                    bridge_pair(cfg, &discord, &d_guild, &fluxer, &f_guild, &pair, signal.clone())
                        .await
                };
                if let Err(e) = session {
                    error!(error = %e, name = %pair.name, "bridge session error");
                }
                // A shutdown request ends the session; stop rather than re-watch.
                if *signal.borrow() {
                    return Ok(());
                }
                info!(name = %pair.name, "bridge ended — back to watching");
                // Brief cooldown so a persistently-failing leg can't hot-loop.
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            None => {
                // Sleep until something changes or the interval elapses.
                tokio::select! {
                    _ = discord.changed() => {}
                    _ = fluxer.changed() => {}
                    _ = tokio::time::sleep(EVAL_INTERVAL) => {}
                    _ = crate::shutdown::cancelled(&mut signal) => return Ok(()),
                }
            }
        }
    }
}

/// A name-matched pair of voice channels to bridge.
pub(crate) struct Pair {
    pub(crate) name: String,
    pub(crate) discord_channel: String,
    pub(crate) fluxer_channel: String,
}

/// Case-insensitive, whitespace-trimmed name key.
fn normalize(name: &str) -> String {
    name.trim().to_lowercase()
}

/// First voice-channel **name that exists on both platforms** with ≥1 human on
/// **either** side. The name must exist on both (we need a real channel to clone
/// into), but only one side needs a person: we bridge proactively so that person
/// is cloned onto the other platform and shows as present there.
fn find_active_pair(discord: &Gateway, d_guild: &str, fluxer: &Gateway, f_guild: &str) -> Option<Pair> {
    let fluxer_channels = fluxer.voice_channels(f_guild);
    let fluxer_by_name: HashMap<String, &_> =
        fluxer_channels.iter().map(|c| (normalize(&c.name), c)).collect();

    for d in discord.voice_channels(d_guild) {
        if let Some(f) = fluxer_by_name.get(&normalize(&d.name)) {
            if d.humans > 0 || f.humans > 0 {
                return Some(Pair {
                    name: d.name.clone(),
                    discord_channel: d.id.clone(),
                    fluxer_channel: f.id.clone(),
                });
            }
        }
    }
    None
}

/// Join both channels, bridge audio, and return once either side empties, a leg
/// ends, or a gateway drops.
async fn bridge_pair(
    cfg: &Config,
    discord_gw: &Gateway,
    d_guild: &str,
    fluxer_gw: &Gateway,
    f_guild: &str,
    pair: &Pair,
    mut signal: crate::shutdown::Signal,
) -> Result<()> {
    let strategy = cfg.mix_strategy;

    // ── Discord leg ─────────────────────────────────────────────────────────
    let dvc = discord_gw
        .join_and_get_server(d_guild, &pair.discord_channel)
        .await
        .context("joining Discord voice")?;
    let session_id = dvc.session_id.clone().context("Discord voice had no session_id")?;
    let user_id = dvc
        .user_id
        .clone()
        .or_else(|| cfg.value("DISCORD_APPLICATION_ID"))
        .context("need bot user id: READY had none and DISCORD_APPLICATION_ID is unset")?
        .parse::<u64>()
        .context("bot user id must be numeric")?;
    let mut discord = DiscordVoice::connect(
        &dvc.endpoint,
        &dvc.token,
        &session_id,
        d_guild.parse().context("DISCORD_GUILD_ID must be numeric")?,
        pair.discord_channel.parse().context("Discord channel id must be numeric")?,
        user_id,
        // Mixed mode has no pool siblings; Songbird never feeds our own playback back.
        Vec::new(),
        Receive::Mixed(strategy),
    )
    .await?;

    // ── Fluxer leg ──────────────────────────────────────────────────────────
    let fvc = fluxer_gw
        .join_and_get_server(f_guild, &pair.fluxer_channel)
        .await
        .context("joining Fluxer voice")?;
    let mut fluxer = FluxerVoice::connect(
        &fvc.endpoint,
        &fvc.token,
        // Just our own id — enough to skip our own/ghost participant in mixed mode.
        cfg.value("FLUXER_APPLICATION_ID").into_iter().collect(),
        fluxer_voice::Receive::Mixed { strategy, jitter_frames: cfg.jitter_frames },
    )
    .await?;

    info!("both sides joined — audio bridging live");

    // Pump audio inline (not spawned) so we can tear down gracefully. A steady
    // tick drives the occupancy check between frames.
    let mut check = tokio::time::interval(EVAL_INTERVAL);
    check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let result = loop {
        tokio::select! {
            from_discord = discord.recv_frame() => match from_discord {
                Some(frame) => fluxer.send_frame(frame).await,
                None => break Ok(()),
            },
            from_fluxer = fluxer.recv_frame() => match from_fluxer {
                Some(frame) => discord.send_frame(frame),
                None => break Ok(()),
            },
            _ = crate::shutdown::cancelled(&mut signal) => {
                info!("shutdown — tearing down bridge");
                break Ok(());
            }
            _ = check.tick() => {
                if discord_gw.is_closed() || fluxer_gw.is_closed() {
                    break Err(anyhow!("gateway disconnected during bridge"));
                }
                let d_humans = humans_in(discord_gw, d_guild, &pair.discord_channel);
                let f_humans = humans_in(fluxer_gw, f_guild, &pair.fluxer_channel);
                if d_humans == 0 && f_humans == 0 {
                    info!(d_humans, f_humans, "both sides empty — ending bridge");
                    break Ok(());
                }
            }
        }
    };

    // Graceful teardown: leave both gateways and explicitly close the LiveKit
    // room so the bot doesn't linger as a ghost participant. `discord` drops at
    // the end of scope, so Songbird leaves the Discord channel.
    let _ = discord_gw.leave_voice(d_guild);
    let _ = fluxer_gw.leave_voice(f_guild);
    fluxer.close().await;
    result
}

pub(crate) fn humans_in(gw: &Gateway, guild: &str, channel: &str) -> usize {
    gw.voice_channels(guild).into_iter().find(|c| c.id == channel).map_or(0, |c| c.humans)
}
