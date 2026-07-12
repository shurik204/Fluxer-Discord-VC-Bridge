//! Per-user bridging mode (active when pool bots are configured).
//!
//! Instead of collapsing each side to one relay identity, the primary bots
//! *receive per speaker* and each remote speaker is re-voiced by a dedicated
//! **pool bot** wearing that speaker's name and avatar. Pool bots track *who is
//! in the channel*: one connects (named after the user) when a person joins, and
//! leaves when they do. Anyone past the pool size — or still mid-connect — falls
//! back to the primary "Bridge" bot, so no audio is lost.
//!
//! ```text
//! Discord speakers ─PerSource→ [D→F assigner] → Fluxer pool bots (as each user)
//!                                       └ overflow → primary Fluxer bot ("Bridge")
//! Fluxer speakers  ─PerSource→ [F→D assigner] → Discord pool bots (as each user)
//!                                       └ overflow → primary Discord bot ("Bridge")
//! ```

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use bridge_core::{mix_into, AudioFrame, MixStrategy, SourceBuffer};
use discord_voice::{DiscordVoice, Receive as DiscordReceive};
use fluxer_gateway::Gateway;
use fluxer_voice::{FluxerVoice, Receive as FluxerReceive};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::config::{Config, PoolBot};
use crate::coordinator::{humans_in, Pair};
use crate::nick;
use crate::pool::{self, PoolMember};

const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const EVAL_INTERVAL: Duration = Duration::from_millis(1500);
/// Cap on how long one pool bot may take to connect, so a stuck join (e.g. a
/// missing `VOICE_SERVER_UPDATE`) frees its credential instead of hanging.
const POOL_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// One audio frame is 20 ms; the overflow mixer runs on that clock.
const FRAME: Duration = Duration::from_millis(20);
/// Drop an overflow speaker's buffer after this many idle mixer ticks (~100 ms
/// with no new frames) so stopped/departed speakers don't linger.
const OVERFLOW_IDLE_TICKS: u8 = 5;
/// Nickname to give the always-present primary (receiver / shared-fallback) bots.
const PRIMARY_NAME: &str = "Bridge";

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

/// Which side's pool this manages (picks the connect routine).
#[derive(Clone, Copy)]
enum PoolKind {
    Fluxer,
    Discord,
}

/// Everything a background task needs to connect one pool bot and dress it up as
/// the user it will voice. Shared (`Arc`) across connect tasks.
struct PoolCtx {
    kind: PoolKind,
    gateway_url: String,
    guild: String,
    channel: String,
    client: reqwest::Client,
    /// Source-platform API + token, to look up the *speaker's* profile.
    fetch_api: &'static str,
    fetch_token: String,
    /// The speaker's home platform tag appended to the nickname.
    source_label: &'static str,
}

/// Result of a background connect attempt, delivered back to the bridge loop.
struct Ready {
    user: String,
    cred: PoolBot,
    /// `Some` on success; `None` if the connect failed (credential is reusable).
    member: Option<PoolMember>,
}

/// Connect one pool bot and set its nickname + avatar to match `user`. The
/// identity steps are best-effort — audio flows even if they fail.
async fn connect_and_dress(ctx: &PoolCtx, cred: &PoolBot, user: &str) -> Result<PoolMember> {
    let connect = async {
        match ctx.kind {
            PoolKind::Fluxer => {
                pool::connect_fluxer_pool(cred, &ctx.gateway_url, &ctx.guild, &ctx.channel).await
            }
            PoolKind::Discord => {
                pool::connect_discord_pool(cred, &ctx.gateway_url, &ctx.guild, &ctx.channel).await
            }
        }
    };
    let member = tokio::time::timeout(POOL_CONNECT_TIMEOUT, connect)
        .await
        .map_err(|_| anyhow!("pool bot join timed out"))??;

    match nick::fetch_user_profile(&ctx.client, ctx.fetch_api, &ctx.fetch_token, user).await {
        Ok(profile) => {
            let (api, token, guild, bot_id) = member.nick_target();
            let nickname = decorated_nick(&profile.name, ctx.source_label);
            match nick::set_nickname(&ctx.client, api, &token, &guild, &bot_id, &nickname).await {
                Ok(()) => info!(%user, nick = %nickname, "pool bot now voicing user"),
                Err(e) => warn!(%user, nick = %nickname, error = %e, "could not set pool bot nickname"),
            }
            // Avatar needs the @me member route; Discord supports it for bots,
            // Fluxer is unverified — strictly best-effort.
            if let Some(hash) = profile.avatar_hash {
                match nick::set_guild_avatar_from(&ctx.client, ctx.fetch_api, api, &token, &guild, user, &hash)
                    .await
                {
                    Ok(()) => debug!(%user, "pool bot avatar set to match user"),
                    Err(e) => debug!(%user, error = %e, "avatar copy skipped (best-effort)"),
                }
            }
        }
        Err(e) => warn!(%user, error = %e, "could not fetch speaker profile; leaving bot identity"),
    }
    Ok(member)
}

/// Keeps one side's pool bots in step with who is in the channel: a bot connects
/// (named after the user) when someone is present, and leaves when they do.
/// Owned by the bridge loop (single task), so no locking is needed.
struct Assigner {
    ctx: Arc<PoolCtx>,
    /// Unused credentials, available to connect.
    idle: VecDeque<PoolBot>,
    /// Present user → their connected pool bot (and the credential it uses).
    assigned: HashMap<String, (PoolMember, PoolBot)>,
    /// Users with a connect in flight (don't start a second).
    connecting: HashSet<String>,
    ready_tx: mpsc::Sender<Ready>,
    ready_rx: mpsc::Receiver<Ready>,
}

impl Assigner {
    fn new(creds: Vec<PoolBot>, ctx: PoolCtx) -> Self {
        let (ready_tx, ready_rx) = mpsc::channel(16);
        Self {
            ctx: Arc::new(ctx),
            idle: creds.into(),
            assigned: HashMap::new(),
            connecting: HashSet::new(),
            ready_tx,
            ready_rx,
        }
    }

    /// Reconcile the pool with who's in the channel: disconnect bots whose user
    /// left, and connect a bot for anyone newly present while credentials remain.
    fn sync_presence(&mut self, present: &HashSet<String>) {
        let gone: Vec<String> =
            self.assigned.keys().filter(|u| !present.contains(*u)).cloned().collect();
        for user in gone {
            if let Some((member, cred)) = self.assigned.remove(&user) {
                info!(%user, "user left the channel — pool bot leaving");
                tokio::spawn(async move { member.close().await });
                self.idle.push_back(cred);
            }
        }
        for user in present {
            if self.assigned.contains_key(user) || self.connecting.contains(user) {
                continue;
            }
            let Some(cred) = self.idle.pop_front() else { break }; // pool full
            self.connecting.insert(user.clone());
            self.spawn_connect(user.clone(), cred);
        }
    }

    fn spawn_connect(&self, user: String, cred: PoolBot) {
        let (ctx, tx) = (self.ctx.clone(), self.ready_tx.clone());
        tokio::spawn(async move {
            let member = match connect_and_dress(&ctx, &cred, &user).await {
                Ok(m) => Some(m),
                Err(e) => {
                    warn!(%user, error = %e, "pool bot failed to join; freeing its slot");
                    None
                }
            };
            let _ = tx.send(Ready { user, cred, member }).await;
        });
    }

    /// Take the result of a background connect.
    fn on_ready(&mut self, ready: Ready) {
        self.connecting.remove(&ready.user);
        match ready.member {
            Some(member) => {
                self.assigned.insert(ready.user, (member, ready.cred));
            }
            None => self.idle.push_back(ready.cred),
        }
    }

    /// Send one frame as `user`; `Some(frame)` back means route to the fallback
    /// (the user has no bot yet — mid-connect or pool full).
    async fn route(&self, user: &str, frame: AudioFrame) -> Option<AudioFrame> {
        match self.assigned.get(user) {
            Some((member, _)) => {
                member.send_frame(frame).await;
                None
            }
            None => Some(frame),
        }
    }

    /// Drop any assigned bot whose connection died; its credential returns to the
    /// pool and the next `sync_presence` reconnects it (the user is still there).
    async fn prune_dead(&mut self) {
        let dead: Vec<String> = self
            .assigned
            .iter()
            .filter(|(_, (m, _))| !m.is_connected())
            .map(|(u, _)| u.clone())
            .collect();
        for user in dead {
            if let Some((member, cred)) = self.assigned.remove(&user) {
                warn!(%user, "pool bot lost its connection — dropping");
                member.close().await;
                self.idle.push_back(cred);
            }
        }
    }

    /// Leave voice on every bot, including any that finished connecting after the
    /// loop ended (drained from the ready channel) so none linger as ghosts.
    /// Closes concurrently so teardown fits inside the shutdown grace window.
    async fn close_all(mut self) {
        let mut members: Vec<PoolMember> =
            self.assigned.drain().map(|(_, (member, _))| member).collect();
        self.ready_rx.close();
        while let Some(ready) = self.ready_rx.recv().await {
            if let Some(member) = ready.member {
                members.push(member);
            }
        }
        let handles: Vec<_> =
            members.into_iter().map(|m| tokio::spawn(async move { m.close().await })).collect();
        for handle in handles {
            let _ = handle.await;
        }
    }
}

/// Best-effort: give a primary bot the shared "Bridge" identity so it isn't a
/// bare account sitting in the channel.
async fn name_primary(client: &reqwest::Client, api: &str, token: &str, guild: &str, bot_id: &str) {
    if let Err(e) = nick::set_nickname(client, api, token, guild, bot_id, PRIMARY_NAME).await {
        debug!(error = %e, "could not name primary bot (best-effort)");
    }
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
    mut signal: crate::shutdown::Signal,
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
    let d_self_id = dvc
        .user_id
        .clone()
        .or_else(|| cfg.value("DISCORD_APPLICATION_ID"))
        .context("need bot user id: READY had none and DISCORD_APPLICATION_ID is unset")?;
    let d_user_id = d_self_id.parse::<u64>().context("bot user id must be numeric")?;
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
    let f_self_id = cfg.value("FLUXER_APPLICATION_ID").unwrap_or_default();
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

    // Name the always-present primaries so they read as the bridge, not a random
    // bot account (they carry the shared fallback voice).
    name_primary(&client, nick::DISCORD_API, &d_token, d_guild, &d_self_id).await;
    if !f_self_id.is_empty() {
        name_primary(&client, nick::FLUXER_API, &f_token, f_guild, &f_self_id).await;
    }

    // ── Pool credentials ──────────────────────────────────────────────────────
    let (fluxer_bots, discord_bots) = (cfg.fluxer_pool(), cfg.discord_pool());
    // Pool bots publish/play *into* the same channels the primaries receive from,
    // so the primaries would otherwise hear them and loop the audio straight back.
    let f_pool_ids: HashSet<String> = fluxer_bots.iter().map(|b| b.user_id.clone()).collect();
    let d_pool_ids: HashSet<String> = discord_bots.iter().map(|b| b.user_id.clone()).collect();
    // Pool bots sit in the channel too; keep them out of the human head-count or
    // the bridge would never see a side "empty" and never tear down.
    discord_gw.exclude_from_headcount(d_pool_ids.iter().cloned());
    fluxer_gw.exclude_from_headcount(f_pool_ids.iter().cloned());

    // Ids to strip from raw occupancy to get the *humans* who should get a bot:
    // every bot on that side (this side's primary + its pool bots).
    let mut d_exclude = d_pool_ids.clone();
    d_exclude.insert(d_self_id.clone());
    let mut f_exclude = f_pool_ids.clone();
    f_exclude.insert(f_self_id.clone());

    // D→F: Discord speakers voiced by Fluxer pool bots (names looked up on Discord).
    let mut df = Assigner::new(
        fluxer_bots,
        PoolCtx {
            kind: PoolKind::Fluxer,
            gateway_url: f_url.clone(),
            guild: f_guild.to_string(),
            channel: pair.fluxer_channel.clone(),
            client: client.clone(),
            fetch_api: nick::DISCORD_API,
            fetch_token: d_token,
            source_label: "discord",
        },
    );
    // F→D: Fluxer speakers voiced by Discord pool bots (names looked up on Fluxer).
    let mut fd = Assigner::new(
        discord_bots,
        PoolCtx {
            kind: PoolKind::Discord,
            gateway_url: d_url,
            guild: d_guild.to_string(),
            channel: pair.discord_channel.clone(),
            client: client.clone(),
            fetch_api: nick::FLUXER_API,
            fetch_token: f_token,
            source_label: "fluxer",
        },
    );

    info!("per-user bridge live — pool bots track who's in the channel");

    // Overflow (more speakers than pool bots, or still mid-connect) is mixed into
    // the shared fallback bot on a 20 ms clock so simultaneous overflow speakers
    // don't overwrite each other. Always soft-clip: it's a forced sum onto one
    // voice, so it should never hard-clip regardless of the configured strategy.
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
                // SSRC not yet mapped to a user id — relay via the shared fallback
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
            ready = df.ready_rx.recv() => {
                if let Some(r) = ready { df.on_ready(r); }
            }
            ready = fd.ready_rx.recv() => {
                if let Some(r) = ready { fd.on_ready(r); }
            }
            _ = crate::shutdown::cancelled(&mut signal) => {
                info!("shutdown — tearing down per-user bridge");
                break Ok(());
            }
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
                // Match the pools to who's actually in each channel: connect bots
                // for new arrivals, disconnect bots whose user left.
                let d_present: HashSet<String> = discord_gw
                    .channel_occupants(d_guild, &pair.discord_channel)
                    .into_iter()
                    .filter(|u| !d_exclude.contains(u))
                    .collect();
                let f_present: HashSet<String> = fluxer_gw
                    .channel_occupants(f_guild, &pair.fluxer_channel)
                    .into_iter()
                    .filter(|u| !f_exclude.contains(u))
                    .collect();
                df.prune_dead().await;
                fd.prune_dead().await;
                df.sync_presence(&d_present);
                fd.sync_presence(&f_present);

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
