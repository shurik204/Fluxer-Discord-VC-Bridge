//! Pool bots: extra bot accounts, each representing **one** remote user on the
//! other platform — carrying that user's nickname and publishing/playing only
//! their audio. A Fluxer pool bot shows a Discord speaker inside Fluxer; a
//! Discord pool bot shows a Fluxer speaker inside Discord.

use anyhow::{Context, Result};
use bridge_core::AudioFrame;
use discord_voice::{DiscordVoice, Receive as DiscordReceive};
use fluxer_gateway::{Gateway, GatewayConfig};
use fluxer_voice::{FluxerVoice, Receive as FluxerReceive};

use crate::config::PoolBot;
use crate::nick;

/// A connected pool bot representing one remote user on one platform.
pub enum PoolMember {
    /// Publishes one Discord user's audio into Fluxer (shows as that user).
    Fluxer { voice: FluxerVoice, _gw: Gateway, token: String, app_id: String, guild: String },
    /// Plays one Fluxer user's audio into Discord (shows as that user).
    Discord { voice: DiscordVoice, _gw: Gateway, token: String, app_id: String, guild: String },
}

impl PoolMember {
    /// Send one 20 ms frame of the represented user's audio.
    pub async fn send_frame(&self, frame: AudioFrame) {
        match self {
            PoolMember::Fluxer { voice, .. } => voice.send_frame(frame).await,
            PoolMember::Discord { voice, .. } => voice.send_frame(frame),
        }
    }

    /// `(api_base, token, guild, bot_user_id)` needed to PATCH this bot's own
    /// nickname — cloned so the caller can set it from a spawned task without
    /// holding the `PoolMember`.
    pub fn nick_target(&self) -> (&'static str, String, String, String) {
        match self {
            PoolMember::Fluxer { token, app_id, guild, .. } => {
                (nick::FLUXER_API, token.clone(), guild.clone(), app_id.clone())
            }
            PoolMember::Discord { token, app_id, guild, .. } => {
                (nick::DISCORD_API, token.clone(), guild.clone(), app_id.clone())
            }
        }
    }

    /// Whether the underlying voice connection is still up.
    pub fn is_connected(&self) -> bool {
        match self {
            PoolMember::Fluxer { voice, .. } => voice.is_connected(),
            PoolMember::Discord { voice, .. } => voice.is_connected(),
        }
    }

    /// Leave voice cleanly (so the bot doesn't linger).
    pub async fn close(&self) {
        match self {
            PoolMember::Fluxer { voice, _gw, guild, .. } => {
                let _ = _gw.leave_voice(guild);
                voice.close().await;
            }
            PoolMember::Discord { _gw, guild, .. } => {
                let _ = _gw.leave_voice(guild);
            }
        }
    }
}

/// Connect a Fluxer pool bot to `channel`. `receive` is `None` for the usual
/// publish-only bot, or `PerSource(tx)` to also make it the side's *receiver*
/// (forwarding Fluxer speakers to `tx`). `own_ids` are all of our bots on this
/// side, whose tracks a receiver must not read (self-feedback / sibling relays).
pub async fn connect_fluxer_pool(
    bot: &PoolBot,
    gateway_url: &str,
    guild: &str,
    channel: &str,
    own_ids: Vec<String>,
    receive: FluxerReceive,
) -> Result<PoolMember> {
    let mut cfg = GatewayConfig::new(gateway_url, bot.token.clone());
    cfg.bot_user_id = Some(bot.user_id.clone());
    let gw = Gateway::connect(cfg).await?;
    gw.wait_ready().await;
    let vc = gw.join_and_get_server(guild, channel).await.context("Fluxer pool bot join")?;
    let voice = FluxerVoice::connect(&vc.endpoint, &vc.token, own_ids, receive).await?;
    Ok(PoolMember::Fluxer {
        voice,
        _gw: gw,
        token: bot.token.clone(),
        app_id: bot.user_id.clone(),
        guild: guild.to_string(),
    })
}

/// Connect a Discord pool bot to `channel`. `receive` is `None` for the usual
/// play-only bot, or `PerSource(tx)` to also make it the side's *receiver*
/// (forwarding Discord speakers to `tx`). `own_ids` are all of our bots in this
/// channel, whose audio a receiver must not re-forward (self / sibling relays).
pub async fn connect_discord_pool(
    bot: &PoolBot,
    gateway_url: &str,
    guild: &str,
    channel: &str,
    own_ids: Vec<String>,
    receive: DiscordReceive,
) -> Result<PoolMember> {
    let mut cfg = GatewayConfig::new(gateway_url, bot.token.clone());
    cfg.bot_user_id = Some(bot.user_id.clone());
    let gw = Gateway::connect(cfg).await?;
    gw.wait_ready().await;
    let vc = gw.join_and_get_server(guild, channel).await.context("Discord pool bot join")?;
    let session_id = vc.session_id.clone().context("Discord pool bot voice had no session_id")?;
    let voice = DiscordVoice::connect(
        &vc.endpoint,
        &vc.token,
        &session_id,
        guild.parse().context("guild id must be numeric")?,
        channel.parse().context("channel id must be numeric")?,
        bot.user_id.parse().context("pool bot user id must be numeric")?,
        own_ids,
        receive,
    )
    .await?;
    Ok(PoolMember::Discord {
        voice,
        _gw: gw,
        token: bot.token.clone(),
        app_id: bot.user_id.clone(),
        guild: guild.to_string(),
    })
}
