//! Per-user bridging mode (active when pool bots are configured).
//!
//! Instead of collapsing each side to one relay identity, the primary bots
//! *receive per speaker* and each remote speaker is re-voiced by a dedicated
//! **pool bot** wearing that speaker's name. A Discord speaker is published into
//! Fluxer by a Fluxer pool bot; a Fluxer speaker is played into Discord by a
//! Discord pool bot. When the pool is exhausted, the extra speaker falls back to
//! the primary bot (a shared voice) so no audio is lost.
//!
//! ```text
//! Discord speakers ─PerSource→ [D→F assigner] → Fluxer pool bots (as each user)
//!                                       └ overflow → primary Fluxer bot
//! Fluxer speakers  ─PerSource→ [F→D assigner] → Discord pool bots (as each user)
//!                                       └ overflow → primary Discord bot
//! ```

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use bridge_core::AudioFrame;
use discord_voice::{DiscordVoice, Receive as DiscordReceive};
use fluxer_gateway::Gateway;
use fluxer_voice::{FluxerVoice, Receive as FluxerReceive};
use tracing::{info, warn};

use crate::config::{Config, PoolBot};
use crate::coordinator::{humans_in, Pair};
use crate::nick;
use crate::pool::{self, PoolMember};

const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const EVAL_INTERVAL: Duration = Duration::from_millis(1500);
/// Cap on how long one pool bot may take to connect, so a single stuck join
/// (e.g. a missing `VOICE_SERVER_UPDATE`) can't wedge the whole bridge start.
const POOL_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// Routes one platform's per-speaker audio onto pool bots, one bot per speaker,
/// falling back to `overflow` when the pool is spent. Owned by the bridge loop
/// (single task), so no locking is needed.
struct Assigner {
    /// Connected-but-unassigned pool bots.
    available: VecDeque<PoolMember>,
    /// Speaker id → the pool bot currently voicing them.
    assigned: HashMap<String, PoolMember>,
    /// REST client for name lookups + nickname sets.
    client: reqwest::Client,
    /// API base + token used to look up the *speaker's* display name (the source
    /// platform: Discord for D→F, Fluxer for F→D).
    fetch_api: &'static str,
    fetch_token: String,
}

impl Assigner {
    fn new(
        available: Vec<PoolMember>,
        client: reqwest::Client,
        fetch_api: &'static str,
        fetch_token: String,
    ) -> Self {
        Self {
            available: available.into(),
            assigned: HashMap::new(),
            client,
            fetch_api,
            fetch_token,
        }
    }

    /// Send one frame as `user`. Returns `Some(frame)` if the pool is exhausted
    /// and the caller should route it to the shared fallback bot instead.
    async fn route(&mut self, user: &str, frame: AudioFrame) -> Option<AudioFrame> {
        if let Some(bot) = self.assigned.get(user) {
            bot.send_frame(frame).await;
            return None;
        }
        let Some(bot) = self.available.pop_front() else {
            return Some(frame); // overflow → fallback
        };
        self.spawn_rename(user, &bot);
        bot.send_frame(frame).await;
        self.assigned.insert(user.to_string(), bot);
        None
    }

    /// Look up the speaker's name and set the pool bot's nickname to it, off the
    /// hot path. Best-effort: a failure just leaves the bot's account name.
    fn spawn_rename(&self, user: &str, bot: &PoolMember) {
        let (api, token, guild, bot_id) = bot.nick_target();
        let (client, fetch_api, fetch_token, uid) =
            (self.client.clone(), self.fetch_api, self.fetch_token.clone(), user.to_string());
        tokio::spawn(async move {
            let name = match nick::fetch_username(&client, fetch_api, &fetch_token, &uid).await {
                Ok(name) => name,
                Err(e) => {
                    warn!(user = %uid, error = %e, "could not fetch speaker name; leaving bot name");
                    return;
                }
            };
            match nick::set_nickname(&client, api, &token, &guild, &bot_id, &name).await {
                Ok(()) => info!(user = %uid, %name, "pool bot now voicing user"),
                Err(e) => warn!(user = %uid, %name, error = %e, "could not set pool bot nickname"),
            }
        });
    }

    /// Return to the pool any bot whose speaker is no longer in the channel, so
    /// their slot (and name) can be reused. Also drops stale keys that never map
    /// to a present user (e.g. transient `ssrc:<n>` tags). The freed bot stays
    /// connected and silent until reassigned — its nickname is reset on reuse.
    fn release_absent(&mut self, present: &HashSet<String>) {
        let gone: Vec<String> =
            self.assigned.keys().filter(|u| !present.contains(*u)).cloned().collect();
        for user in gone {
            if let Some(bot) = self.assigned.remove(&user) {
                info!(%user, "speaker left — returning pool bot to the pool");
                self.available.push_back(bot);
            }
        }
    }

    /// Leave voice on every bot this assigner owns.
    async fn close_all(self) {
        for (_, bot) in self.assigned {
            bot.close().await;
        }
        for bot in self.available {
            bot.close().await;
        }
    }
}

/// Connect a set of pool bots to a channel, best-effort. Bots that fail to
/// connect are logged and skipped; the caller degrades to the shared fallback.
async fn connect_pool<F, Fut>(bots: &[PoolBot], side: &str, connect: F) -> Vec<PoolMember>
where
    F: Fn(PoolBot) -> Fut,
    Fut: std::future::Future<Output = Result<PoolMember>>,
{
    let mut connected = Vec::new();
    for bot in bots {
        match tokio::time::timeout(POOL_CONNECT_TIMEOUT, connect(bot.clone())).await {
            Ok(Ok(member)) => connected.push(member),
            Ok(Err(e)) => warn!(side, id = %bot.user_id, error = %e, "pool bot failed to join; skipping"),
            Err(_) => warn!(side, id = %bot.user_id, "pool bot join timed out; skipping"),
        }
    }
    info!(side, connected = connected.len(), configured = bots.len(), "pool bots ready");
    connected
}

/// Per-user variant of `bridge_pair`: primaries receive per-speaker and pool
/// bots re-voice each remote speaker. Returns when a side empties or a leg ends.
pub async fn bridge_pair_per_user(
    cfg: &Config,
    discord_gw: &Gateway,
    d_guild: &str,
    fluxer_gw: &Gateway,
    f_guild: &str,
    pair: &Pair,
) -> Result<()> {
    let d_url = cfg.value("DISCORD_GATEWAY_URL").unwrap_or_else(|| DISCORD_GATEWAY_DEFAULT.into());
    let f_url = cfg.value("FLUXER_GATEWAY_URL").context("FLUXER_GATEWAY_URL is required")?;
    let d_token = cfg.value("DISCORD_BOT_TOKEN").context("DISCORD_BOT_TOKEN is required")?;
    let f_token = cfg.value("FLUXER_BOT_TOKEN").context("FLUXER_BOT_TOKEN is required")?;
    let client = reqwest::Client::new();

    // ── Primary Discord leg (receives per speaker; plays F→D overflow) ────────
    let dvc = discord_gw
        .join_and_get_server(d_guild, &pair.discord_channel)
        .await
        .context("joining Discord voice")?;
    let session_id = dvc.session_id.clone().context("Discord voice had no session_id")?;
    let d_user_id = dvc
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
        d_user_id,
        DiscordReceive::PerSource,
    )
    .await?;

    // ── Primary Fluxer leg (receives per speaker; publishes D→F overflow) ─────
    let fvc = fluxer_gw
        .join_and_get_server(f_guild, &pair.fluxer_channel)
        .await
        .context("joining Fluxer voice")?;
    let mut fluxer = FluxerVoice::connect(
        &fvc.endpoint,
        &fvc.token,
        cfg.value("FLUXER_APPLICATION_ID"),
        FluxerReceive::PerSource,
    )
    .await?;

    // ── Pool bots ─────────────────────────────────────────────────────────────
    let (fluxer_bots, discord_bots) = (cfg.fluxer_pool(), cfg.discord_pool());
    // Pool bots publish/play *into* the same channels the primaries receive from,
    // so the primaries would otherwise hear them and loop the audio straight back.
    // Exclude every pool bot's own id from each primary's per-source reception.
    let f_pool_ids: HashSet<String> = fluxer_bots.iter().map(|b| b.user_id.clone()).collect();
    let d_pool_ids: HashSet<String> = discord_bots.iter().map(|b| b.user_id.clone()).collect();
    // Pool bots sit in the channel too; keep them out of the human head-count or
    // the bridge would never see a side "empty" and never tear down.
    discord_gw.exclude_from_headcount(d_pool_ids.iter().cloned());
    fluxer_gw.exclude_from_headcount(f_pool_ids.iter().cloned());

    let (d_channel, f_channel) = (pair.discord_channel.clone(), pair.fluxer_channel.clone());
    let fluxer_pool = connect_pool(&fluxer_bots, "fluxer", |bot| {
        let (url, guild, channel) = (f_url.clone(), f_guild.to_string(), f_channel.clone());
        async move { pool::connect_fluxer_pool(&bot, &url, &guild, &channel).await }
    })
    .await;
    let discord_pool = connect_pool(&discord_bots, "discord", |bot| {
        let (url, guild, channel) = (d_url.clone(), d_guild.to_string(), d_channel.clone());
        async move { pool::connect_discord_pool(&bot, &url, &guild, &channel).await }
    })
    .await;

    // D→F: Discord speakers voiced by Fluxer pool bots (names looked up on Discord).
    let mut df = Assigner::new(fluxer_pool, client.clone(), nick::DISCORD_API, d_token);
    // F→D: Fluxer speakers voiced by Discord pool bots (names looked up on Fluxer).
    let mut fd = Assigner::new(discord_pool, client.clone(), nick::FLUXER_API, f_token);

    info!("per-user bridge live — remote speakers appear under their own names");

    let mut check = tokio::time::interval(EVAL_INTERVAL);
    check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let result = loop {
        tokio::select! {
            from_discord = discord.recv_source() => match from_discord {
                // Skip our own Discord pool bots (they're replaying Fluxer audio;
                // routing them back into Fluxer would echo).
                Some((user, _)) if d_pool_ids.contains(&user) => {}
                // SSRC not yet mapped to a user id — don't spin up a mis-keyed pool
                // bot (and a doomed name lookup); relay via the shared fallback
                // until the speaking-state update arrives (usually within a tick).
                Some((user, frame)) if user.starts_with("ssrc:") => {
                    fluxer.send_frame(frame).await;
                }
                Some((user, frame)) => {
                    if let Some(overflow) = df.route(&user, frame).await {
                        fluxer.send_frame(overflow).await; // shared fallback into Fluxer
                    }
                }
                None => break Ok(()),
            },
            from_fluxer = fluxer.recv_source() => match from_fluxer {
                // Skip our own Fluxer pool bots (they're replaying Discord audio).
                Some((user, _)) if f_pool_ids.contains(&user) => {}
                Some((user, frame)) => {
                    if let Some(overflow) = fd.route(&user, frame).await {
                        discord.send_frame(overflow); // shared fallback into Discord
                    }
                }
                None => break Ok(()),
            },
            _ = check.tick() => {
                if discord_gw.is_closed() || fluxer_gw.is_closed() {
                    break Err(anyhow!("gateway disconnected during bridge"));
                }
                // Reclaim pool bots whose speaker has left, so their slot + name
                // can be reused by whoever talks next.
                let d_present: HashSet<String> =
                    discord_gw.channel_occupants(d_guild, &pair.discord_channel).into_iter().collect();
                let f_present: HashSet<String> =
                    fluxer_gw.channel_occupants(f_guild, &pair.fluxer_channel).into_iter().collect();
                df.release_absent(&d_present);
                fd.release_absent(&f_present);

                let d_humans = humans_in(discord_gw, d_guild, &pair.discord_channel);
                let f_humans = humans_in(fluxer_gw, f_guild, &pair.fluxer_channel);
                if d_humans == 0 || f_humans == 0 {
                    info!(d_humans, f_humans, "a side emptied — ending bridge");
                    break Ok(());
                }
            }
        }
    };

    // ── Teardown: every pool bot + both primaries leave cleanly ───────────────
    df.close_all().await;
    fd.close_all().await;
    let _ = discord_gw.leave_voice(d_guild);
    let _ = fluxer_gw.leave_voice(f_guild);
    fluxer.close().await;
    result
}
