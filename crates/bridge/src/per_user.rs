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
use bridge_core::{mix_into, AudioFrame, MixStrategy, SourceBuffer};
use discord_voice::{DiscordVoice, Receive as DiscordReceive};
use fluxer_gateway::Gateway;
use fluxer_voice::{FluxerVoice, Receive as FluxerReceive};
use tracing::{debug, info, warn};

use crate::config::{Config, PoolBot};
use crate::coordinator::{humans_in, Pair};
use crate::nick;
use crate::pool::{self, PoolMember};

const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const EVAL_INTERVAL: Duration = Duration::from_millis(1500);
/// Cap on how long one pool bot may take to connect, so a single stuck join
/// (e.g. a missing `VOICE_SERVER_UPDATE`) can't wedge the whole bridge start.
const POOL_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// One audio frame is 20 ms; the overflow mixer runs on that clock.
const FRAME: Duration = Duration::from_millis(20);
/// Drop an overflow speaker's buffer after this many idle mixer ticks (~100 ms
/// with no new frames) so stopped/departed speakers don't linger.
const OVERFLOW_IDLE_TICKS: u8 = 5;

/// Mixes the audio of speakers who overflowed the pool into one stream for the
/// shared fallback bot, on a steady 20 ms tick — so two overflow speakers don't
/// stomp each other on the single fallback voice.
struct OverflowMixer {
    /// Per overflow speaker: their jitter buffer + ticks since the last frame.
    buffers: HashMap<String, (SourceBuffer, u8)>,
    strategy: MixStrategy,
    jitter: usize,
}

impl OverflowMixer {
    fn new(strategy: MixStrategy, jitter: usize) -> Self {
        Self { buffers: HashMap::new(), strategy, jitter }
    }

    /// Buffer one overflow frame for `user`.
    fn push(&mut self, user: &str, frame: AudioFrame) {
        let jitter = self.jitter;
        let entry =
            self.buffers.entry(user.to_string()).or_insert_with(|| (SourceBuffer::new(jitter), 0));
        entry.0.push(frame);
        entry.1 = 0; // fresh audio → reset the idle counter
    }

    /// Pull + mix one frame across all overflow speakers. Returns `None` when
    /// there's nothing to play (no overflow, or only silence) so the caller can
    /// skip publishing. Buffers idle for a while are garbage-collected.
    fn pull_mixed(&mut self) -> Option<AudioFrame> {
        if self.buffers.is_empty() {
            return None;
        }
        let frames: Vec<AudioFrame> = self
            .buffers
            .values_mut()
            .map(|(buf, idle)| {
                *idle = idle.saturating_add(1);
                buf.pull()
            })
            .collect();
        self.buffers.retain(|_, (_, idle)| *idle < OVERFLOW_IDLE_TICKS);

        let slices: Vec<&[i16]> = frames.iter().map(|f| f.samples.as_slice()).collect();
        let mut out = AudioFrame::silence();
        mix_into(self.strategy, &slices, &mut out.samples);
        if out.is_silent() {
            None
        } else {
            Some(out)
        }
    }
}

/// Discord's nickname limit (Fluxer matches it).
const NICK_MAX: usize = 32;

/// `"Name (discord)"` / `"Name (fluxer)"`, clamped to the nickname limit by
/// trimming the name — never the label — so the platform tag always survives.
fn decorated_nick(name: &str, source_label: &str) -> String {
    let suffix = format!(" ({source_label})");
    let room = NICK_MAX.saturating_sub(suffix.chars().count());
    let base: String = name.chars().take(room).collect();
    format!("{base}{suffix}")
}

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
    /// The speaker's home platform (`"discord"`/`"fluxer"`), appended to the pool
    /// bot's nickname so viewers know which side the person is bridged from.
    source_label: &'static str,
}

impl Assigner {
    fn new(
        available: Vec<PoolMember>,
        client: reqwest::Client,
        fetch_api: &'static str,
        fetch_token: String,
        source_label: &'static str,
    ) -> Self {
        Self {
            available: available.into(),
            assigned: HashMap::new(),
            client,
            fetch_api,
            fetch_token,
            source_label,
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

    /// Dress the pool bot up as the speaker — nickname (always) and avatar
    /// (best-effort) — off the hot path. Failures just leave the bot's own
    /// identity; audio still flows.
    fn spawn_rename(&self, user: &str, bot: &PoolMember) {
        let (api, token, guild, bot_id) = bot.nick_target();
        let (client, fetch_api, fetch_token, uid, label) = (
            self.client.clone(),
            self.fetch_api,
            self.fetch_token.clone(),
            user.to_string(),
            self.source_label,
        );
        tokio::spawn(async move {
            let profile = match nick::fetch_user_profile(&client, fetch_api, &fetch_token, &uid).await {
                Ok(p) => p,
                Err(e) => {
                    warn!(user = %uid, error = %e, "could not fetch speaker profile; leaving bot identity");
                    return;
                }
            };
            let nickname = decorated_nick(&profile.name, label);
            match nick::set_nickname(&client, api, &token, &guild, &bot_id, &nickname).await {
                Ok(()) => info!(user = %uid, nick = %nickname, "pool bot now voicing user"),
                Err(e) => {
                    warn!(user = %uid, nick = %nickname, error = %e, "could not set pool bot nickname")
                }
            }
            // Avatar needs the @me member route; Discord supports it for bots,
            // Fluxer is unverified — so this is strictly best-effort.
            if let Some(hash) = profile.avatar_hash {
                match nick::set_guild_avatar_from(&client, fetch_api, api, &token, &guild, &uid, &hash)
                    .await
                {
                    Ok(()) => debug!(user = %uid, "pool bot avatar set to match user"),
                    Err(e) => debug!(user = %uid, error = %e, "avatar copy skipped (best-effort)"),
                }
            }
        });
    }

    /// Drop any pool bot whose voice connection has died — assigned bots (their
    /// speaker will reassign or fall back) and idle ones alike — so we never keep
    /// routing audio into a dead connection. The pool shrinks for the rest of the
    /// session; a full rebuild (on gateway drop) restores it.
    async fn prune_dead(&mut self) {
        let dead: Vec<String> =
            self.assigned.iter().filter(|(_, b)| !b.is_connected()).map(|(k, _)| k.clone()).collect();
        for user in dead {
            if let Some(bot) = self.assigned.remove(&user) {
                warn!(%user, "pool bot lost its connection — dropping");
                bot.close().await;
            }
        }
        let mut alive = VecDeque::with_capacity(self.available.len());
        while let Some(bot) = self.available.pop_front() {
            if bot.is_connected() {
                alive.push_back(bot);
            } else {
                warn!("idle pool bot lost its connection — dropping");
                bot.close().await;
            }
        }
        self.available = alive;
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
    let mut df = Assigner::new(fluxer_pool, client.clone(), nick::DISCORD_API, d_token, "discord");
    // F→D: Fluxer speakers voiced by Discord pool bots (names looked up on Fluxer).
    let mut fd = Assigner::new(discord_pool, client.clone(), nick::FLUXER_API, f_token, "fluxer");

    info!("per-user bridge live — remote speakers appear under their own names");

    // Overflow (more speakers than pool bots) is mixed into the shared fallback
    // bot on a 20 ms clock, so simultaneous overflow speakers don't overwrite
    // each other on the single fallback voice. Always soft-clip here regardless
    // of the configured strategy: this is a forced sum of several people onto one
    // voice, so it should never hard-clip.
    let mut overflow_to_fluxer = OverflowMixer::new(MixStrategy::SoftClip, cfg.jitter_frames);
    let mut overflow_to_discord = OverflowMixer::new(MixStrategy::SoftClip, cfg.jitter_frames);
    let mut mix_tick = tokio::time::interval(FRAME);
    mix_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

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
                    overflow_to_fluxer.push(&user, frame);
                }
                Some((user, frame)) => {
                    if let Some(overflow) = df.route(&user, frame).await {
                        overflow_to_fluxer.push(&user, overflow); // shared fallback into Fluxer
                    }
                }
                None => break Ok(()),
            },
            from_fluxer = fluxer.recv_source() => match from_fluxer {
                // Skip our own Fluxer pool bots (they're replaying Discord audio).
                Some((user, _)) if f_pool_ids.contains(&user) => {}
                Some((user, frame)) => {
                    if let Some(overflow) = fd.route(&user, frame).await {
                        overflow_to_discord.push(&user, overflow); // shared fallback into Discord
                    }
                }
                None => break Ok(()),
            },
            _ = mix_tick.tick() => {
                if let Some(frame) = overflow_to_fluxer.pull_mixed() {
                    fluxer.send_frame(frame).await;
                }
                if let Some(frame) = overflow_to_discord.pull_mixed() {
                    discord.send_frame(frame);
                }
            }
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
                // Drop any pool bots whose voice connection has died.
                df.prune_dead().await;
                fd.prune_dead().await;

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

#[cfg(test)]
mod tests {
    use super::*;
    use bridge_core::FRAME_LEN;

    fn tone(v: i16) -> AudioFrame {
        AudioFrame::from_stereo(&[v; FRAME_LEN])
    }

    #[test]
    fn decorated_nick_tags_source_and_clamps_length() {
        assert_eq!(decorated_nick("Rune", "discord"), "Rune (discord)");
        assert_eq!(decorated_nick("Nunchuk", "fluxer"), "Nunchuk (fluxer)");
        // A long name is trimmed so the whole nick fits 32 chars, tag intact.
        let long = "A".repeat(40);
        let got = decorated_nick(&long, "discord");
        assert_eq!(got.chars().count(), NICK_MAX);
        assert!(got.ends_with(" (discord)"));
    }

    #[test]
    fn empty_overflow_mixer_yields_nothing() {
        let mut m = OverflowMixer::new(MixStrategy::default(), 1);
        assert!(m.pull_mixed().is_none());
    }

    #[test]
    fn single_overflow_speaker_is_relayed() {
        let mut m = OverflowMixer::new(MixStrategy::default(), 1);
        m.push("u1", tone(100));
        let out = m.pull_mixed().expect("buffered frame should be relayed");
        assert_eq!(out.samples[0], 100);
    }

    #[test]
    fn two_overflow_speakers_are_mixed() {
        // saturating_sum: two speakers add together into the one fallback voice.
        let mut m = OverflowMixer::new(MixStrategy::default(), 1);
        m.push("u1", tone(100));
        m.push("u2", tone(30));
        let out = m.pull_mixed().expect("mix of two speakers");
        assert_eq!(out.samples[0], 130);
    }

    #[test]
    fn idle_overflow_speaker_is_garbage_collected() {
        let mut m = OverflowMixer::new(MixStrategy::default(), 1);
        m.push("u1", tone(100));
        // One pull drains the frame; further pulls underrun and age the buffer out.
        for _ in 0..=OVERFLOW_IDLE_TICKS {
            let _ = m.pull_mixed();
        }
        assert!(m.buffers.is_empty(), "a speaker who stopped should be dropped");
        assert!(m.pull_mixed().is_none());
    }
}
