//! Connecting both sides and crossing their audio.
//!
//! Each side follows the same handshake: open a Discord-compatible gateway,
//! wait for READY, request a voice join, and collect the `VOICE_SERVER_UPDATE`
//! (endpoint + token). Discord additionally needs the voice `session_id` and the
//! bot's `user_id`; Fluxer needs only the LiveKit endpoint + token. Each side's
//! values are then handed to its media leg, and [`Session::run`] pumps frames
//! between them.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use bridge_core::MixStrategy;
use discord_voice::DiscordVoice;
use fluxer_gateway::{Gateway, GatewayConfig, GatewayEvent, VoiceServerInfo};
use fluxer_voice::FluxerVoice;
use tracing::{info, warn};

use crate::config::Config;

/// Discord's public gateway, used when `DISCORD_GATEWAY_URL` is unset.
const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
/// How long to wait for each side's voice handshake before giving up.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);

/// One live bridge session. Dropping it disconnects both gateways and legs.
pub struct Session {
    discord: DiscordVoice,
    fluxer: FluxerVoice,
    // Held only to keep the gateways connected for the session's lifetime.
    _discord_gw: Gateway,
    _fluxer_gw: Gateway,
}

impl Session {
    /// Connect both sides (Discord first, then Fluxer).
    pub async fn connect(cfg: &Config) -> Result<Self> {
        let strategy = cfg.mix_strategy;

        info!(side = "discord", "connecting…");
        let (discord_gw, discord) = connect_discord(cfg, strategy).await?;

        info!(side = "fluxer", "connecting…");
        let (fluxer_gw, fluxer) = connect_fluxer(cfg, strategy, cfg.jitter_frames).await?;

        info!("both sides connected — bridging voice");
        Ok(Self { discord, fluxer, _discord_gw: discord_gw, _fluxer_gw: fluxer_gw })
    }

    /// Pump audio both ways until one side ends.
    pub async fn run(mut self) -> Result<()> {
        let discord = &mut self.discord;
        let fluxer = &mut self.fluxer;
        loop {
            tokio::select! {
                from_discord = discord.recv_frame() => match from_discord {
                    Some(frame) => fluxer.send_frame(frame).await,
                    None => { warn!(side = "discord", "voice stream ended"); break; }
                },
                from_fluxer = fluxer.recv_frame() => match from_fluxer {
                    Some(frame) => discord.send_frame(frame),
                    None => { warn!(side = "fluxer", "voice stream ended"); break; }
                },
            }
        }
        Ok(())
    }
}

async fn connect_discord(cfg: &Config, strategy: MixStrategy) -> Result<(Gateway, DiscordVoice)> {
    let url = cfg
        .value("DISCORD_GATEWAY_URL")
        .unwrap_or_else(|| DISCORD_GATEWAY_DEFAULT.to_string());
    let token = cfg.value("DISCORD_BOT_TOKEN").context("DISCORD_BOT_TOKEN is required")?;
    let guild = parse_id(cfg, "DISCORD_GUILD_ID")?;
    let channel = parse_id(cfg, "DISCORD_VOICE_CHANNEL_ID")?;

    let mut gw = Gateway::connect(GatewayConfig::new(url, token)).await?;
    let voice = await_voice(&mut gw, &guild.to_string(), &channel.to_string()).await?;

    let session_id = voice.session_id.context("Discord never sent a voice session_id")?;
    // A bot's user id equals its application id; prefer READY, fall back to config.
    let user_id = voice
        .user_id
        .or_else(|| cfg.value("DISCORD_APPLICATION_ID"))
        .context("need the bot's user id: READY had none and DISCORD_APPLICATION_ID is unset")?
        .parse::<u64>()
        .context("bot user id must be numeric")?;
    let endpoint = voice.server.endpoint.context("Discord VOICE_SERVER_UPDATE had no endpoint")?;

    let discord = DiscordVoice::connect(
        &endpoint,
        &voice.server.token,
        &session_id,
        guild,
        channel,
        user_id,
        strategy,
    )
    .await?;
    Ok((gw, discord))
}

async fn connect_fluxer(
    cfg: &Config,
    strategy: MixStrategy,
    jitter_frames: usize,
) -> Result<(Gateway, FluxerVoice)> {
    let url = cfg.value("FLUXER_GATEWAY_URL").context("FLUXER_GATEWAY_URL is required")?;
    let token = cfg.value("FLUXER_BOT_TOKEN").context("FLUXER_BOT_TOKEN is required")?;
    let guild = cfg.value("FLUXER_GUILD_ID").context("FLUXER_GUILD_ID is required")?;
    let channel = cfg.value("FLUXER_VOICE_CHANNEL_ID").context("FLUXER_VOICE_CHANNEL_ID is required")?;

    let mut gw = Gateway::connect(GatewayConfig::new(url, token)).await?;
    let voice = await_voice(&mut gw, &guild, &channel).await?;

    // Fluxer's endpoint is the LiveKit wss URL; token is the LiveKit JWT.
    let endpoint = voice
        .server
        .endpoint
        .context("Fluxer VOICE_SERVER_UPDATE had no endpoint (LiveKit URL)")?;
    let fluxer = FluxerVoice::connect(&endpoint, &voice.server.token, strategy, jitter_frames).await?;
    Ok((gw, fluxer))
}

/// What a completed voice handshake yields.
struct VoiceHandshake {
    server: VoiceServerInfo,
    session_id: Option<String>,
    user_id: Option<String>,
}

/// Join the voice channel and collect the pieces needed to connect the media leg.
async fn await_voice(gw: &mut Gateway, guild: &str, channel: &str) -> Result<VoiceHandshake> {
    let collect = async {
        let mut session_id = None;
        let mut user_id = None;
        let mut server: Option<VoiceServerInfo> = None;

        while let Some(event) = gw.next_event().await {
            match event {
                GatewayEvent::Ready { user_id: uid, .. } => {
                    user_id = uid;
                    gw.join_voice(guild, channel, false, false)?;
                }
                GatewayEvent::VoiceState { session_id: sid, .. } => {
                    if sid.is_some() {
                        session_id = sid;
                    }
                }
                GatewayEvent::VoiceServer(info) => server = Some(info),
                GatewayEvent::Disconnected => bail!("gateway disconnected during voice setup"),
                GatewayEvent::Dispatch { .. } => {}
            }

            // Ready once we have an endpoint. (session_id is required only by the
            // Discord caller, which checks for it afterwards.)
            if let Some(s) = &server {
                if s.endpoint.is_some() {
                    return Ok::<_, anyhow::Error>(VoiceHandshake {
                        server: s.clone(),
                        session_id,
                        user_id,
                    });
                }
            }
        }
        bail!("gateway closed before returning a voice server");
    };

    tokio::time::timeout(HANDSHAKE_TIMEOUT, collect)
        .await
        .context("timed out waiting for voice server (check token, intents, and channel id)")?
}

fn parse_id(cfg: &Config, key: &'static str) -> Result<u64> {
    cfg.value(key)
        .with_context(|| format!("{key} is required"))?
        .parse::<u64>()
        .with_context(|| format!("{key} must be a numeric snowflake"))
}
