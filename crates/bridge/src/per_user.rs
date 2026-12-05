//! Per-user bridging mode (active when pool bots are configured).
//!
//! Each linked speaker is re-voiced by a dedicated **pool bot** wearing their
//! name + avatar; pool bots track who's in the channel (connect on join, leave on
//! leave). **Every** pool bot also *listens*, forwarding what it hears into a
//! shared per-side channel (tagged with its bot id); the loop de-duplicates so
//! only one copy per speaker is relayed and reception can fail over to another
//! listener. A standalone **"Bridge"** bot joins in two cases:
//!
//! * **unmatched speakers** — the Bridge bot publishes/plays their mixed audio, or
//! * **no linked speakers present** — the Bridge bot listens on that side so its
//!   speakers can still be heard across the bridge.
//!
//! ```text
//! Discord speakers ─[all Discord-side bots listen]→ dedup → d_in ─→ Fluxer pool bots
//!                                                                      └ overflow → "Bridge"
//! Fluxer speakers  ─[all Fluxer-side bots listen]─→ dedup → f_in ─→ Discord pool bots
//!                                                                      └ overflow → "Bridge"
//! ```

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use bridge_core::{mix_into, AudioFrame, MixStrategy, SourceBuffer};
use discord_voice::Receive as DiscordReceive;
use fluxer_gateway::{FluxerEndpoints, Gateway};
use fluxer_voice::Receive as FluxerReceive;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::config::{Config, PoolBot};
use crate::coordinator::Pair;
use crate::nick;
use crate::pool::{self, PoolMember};

const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const EVAL_INTERVAL: Duration = Duration::from_millis(1500);
/// Cap on how long one bot may take to connect before falling back to the Bridge.
const POOL_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// One audio frame is 20 ms; the overflow mixer runs on that clock.
const FRAME: Duration = Duration::from_millis(20);
/// Drop an overflow speaker's buffer after this many idle mixer ticks (~100 ms).
const OVERFLOW_IDLE_TICKS: u8 = 5;
/// Nickname for the standalone shared/overflow bot.
const BRIDGE_NAME: &str = "Bridge";
/// Discord's nickname limit (Fluxer matches it).
const NICK_MAX: usize = 32;

/// Mixes the audio of speakers without a pool bot into one stream for the Bridge bot,
/// on a steady 20 ms tick, so simultaneous overflow speakers don't overwrite each
/// other on the single fallback voice.
struct OverflowMixer {
    buffers: HashMap<String, (SourceBuffer, u8)>,
    strategy: MixStrategy,
    jitter: usize,
}

impl OverflowMixer {
    fn new(strategy: MixStrategy, jitter: usize) -> Self {
        Self { buffers: HashMap::new(), strategy, jitter }
    }

    fn push(&mut self, user: &str, frame: AudioFrame) {
        let jitter = self.jitter;
        let entry =
            self.buffers.entry(user.to_string()).or_insert_with(|| (SourceBuffer::new(jitter), 0));
        entry.0.push(frame);
        entry.1 = 0;
    }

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

/// `"Name (discord)"` / `"Name (fluxer)"`, clamped to the nickname limit by
/// trimming the name — never the label — so the platform tag always survives.
fn decorated_nick(name: &str, source_label: &str) -> String {
    let suffix = format!(" ({source_label})");
    let room = NICK_MAX.saturating_sub(suffix.chars().count());
    let base: String = name.chars().take(room).collect();
    format!("{base}{suffix}")
}

/// Which side's channel a manager runs in (picks the connect routine + Receive).
#[derive(Clone, Copy)]
enum PoolKind {
    Fluxer,
    Discord,
}

/// Where a routed frame ended up (diagnostics for the receive→publish path).
#[derive(Default)]
struct RouteStats {
    pool: u32,
    overflow: u32,
    dropped: u32,
}

impl RouteStats {
    fn record(&mut self, r: Routed) {
        match r {
            Routed::Pool => self.pool += 1,
            Routed::Overflow => self.overflow += 1,
            Routed::Dropped => self.dropped += 1,
        }
    }

    fn is_empty(&self) -> bool {
        self.pool == 0 && self.overflow == 0 && self.dropped == 0
    }
}

enum Routed {
    Pool,
    Overflow,
    Dropped,
}

/// Connect one bot to the channel and forward speakers to the shared receiver.
async fn connect_bot(
    kind: PoolKind,
    cred: &PoolBot,
    url: &str,
    guild: &str,
    channel: &str,
    own_ids: Vec<String>,
    in_tx: mpsc::Sender<(String, AudioFrame)>,
) -> Result<PoolMember> {
    let member = match kind {
        PoolKind::Fluxer => {
            let recv = FluxerReceive::PerSource(in_tx);
            pool::connect_fluxer_pool(cred, url, guild, channel, own_ids, recv).await?
        }
        PoolKind::Discord => {
            let recv = DiscordReceive::PerSource(in_tx);
            pool::connect_discord_pool(cred, url, guild, channel, own_ids, recv).await?
        }
    };
    Ok(member)
}

/// Result of a background join or leave, delivered to the bridge loop.
enum Ready {
    Pool { user: String, member: Option<PoolMember> },
    PoolLeft { user: String },
    Bridge { member: Option<PoolMember> },
    BridgeLeft,
}

/// One received frame tagged with the bot that forwarded it, so duplicate copies
/// from redundant listeners can be deduplicated: `(source bot id, speaker, frame)`.
type SourceFrame = (String, String, AudioFrame);

/// Switch a speaker's audio to another listening bot if the active one goes quiet
/// for this long (i.e. its bot left the channel). Bounds the receive gap on a
/// listener leaving to ~this, instead of a full receiver reconnect (~1-2 s).
const RECEIVER_FAILOVER: Duration = Duration::from_millis(100);

/// De-duplicates a speaker's audio when several bots on a side are all listening
/// (redundant listeners): forward one "active" source per speaker and fail over
/// to another if the active source stops. Owned by the bridge loop (single task).
struct Dedup {
    active: HashMap<String, (String, std::time::Instant)>,
}

impl Dedup {
    fn new() -> Self {
        Self { active: HashMap::new() }
    }

    /// Whether to forward this copy (`true`) or drop it as a duplicate (`false`).
    fn accept(&mut self, source: &str, speaker: &str) -> bool {
        let now = std::time::Instant::now();
        match self.active.get_mut(speaker) {
            None => {
                self.active.insert(speaker.to_string(), (source.to_string(), now));
                true
            }
            Some((active, last)) => {
                if active == source {
                    *last = now;
                    true
                } else if now.duration_since(*last) > RECEIVER_FAILOVER {
                    // The active source went quiet — its bot left. Fail over.
                    *active = source.to_string();
                    *last = now;
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Forget speakers not heard for a while (they left).
    fn gc(&mut self) {
        let now = std::time::Instant::now();
        self.active.retain(|_, (_, last)| now.duration_since(*last) < Duration::from_secs(5));
    }
}

/// Wrap a per-bot per-source receiver onto the shared channel, tagging every
/// frame with `source` so the loop can dedupe redundant listeners. The forwarding
/// task ends when the bot's connection closes (its sender drops).
fn receiver_channel(
    source: String,
    shared: mpsc::Sender<SourceFrame>,
) -> mpsc::Sender<(String, AudioFrame)> {
    let (tx, mut rx) = mpsc::channel::<(String, AudioFrame)>(128);
    tokio::spawn(async move {
        while let Some((speaker, frame)) = rx.recv().await {
            let _ = shared.try_send((source.clone(), speaker, frame));
        }
    });
    tx
}

#[derive(Clone)]
struct SpeakerProfiles {
    api: String,
    avatar_source: nick::AvatarSource,
    token: String,
    platform: &'static str,
}

/// Manages every bot in **one** channel: per-user pool bots (all of which also
/// listen), and an on-demand standalone "Bridge" bot for unmatched speakers and
/// for listening when there are no pool bots in the channel.
struct SideManager {
    kind: PoolKind,
    gateway_url: String,
    guild: String,
    channel: String,
    /// Remote speaker ID → credentials. Failed joins are retired for the session.
    creds: HashMap<String, PoolBot>,
    /// Remote speaker ID → their connected pool bot.
    assigned: HashMap<String, PoolMember>,
    /// Speaker IDs with a bot joining or leaving. Wait for a leave before rejoining.
    pool_busy: HashSet<String>,
    /// The standalone Bridge bot's credentials (the primary account).
    bridge_cred: PoolBot,
    bridge: Option<PoolMember>,
    bridge_busy: bool,
    /// Every one of our bot ids on this side (all pool creds + the Bridge). Passed
    /// to each listener so it never reads a sibling's track — a sibling only relays
    /// the other platform's audio, so reading it is wasted decode/forward the loop
    /// would drop anyway (and reading our own track would be feedback).
    own_ids: Vec<String>,
    /// Shared channel every listener on this side forwards the speakers it hears
    /// into (tagged with the forwarding bot for dedup).
    in_tx: mpsc::Sender<SourceFrame>,
    overflow: OverflowMixer,
    client: reqwest::Client,
    profiles: SpeakerProfiles,
    /// REST API for updating bots on this side.
    bot_api: String,
    ready_tx: mpsc::Sender<Ready>,
    ready_rx: mpsc::Receiver<Ready>,
}

impl SideManager {
    #[allow(clippy::too_many_arguments)]
    fn new(
        kind: PoolKind,
        gateway_url: String,
        guild: &str,
        channel: &str,
        creds: HashMap<String, PoolBot>,
        bridge_cred: PoolBot,
        in_tx: mpsc::Sender<SourceFrame>,
        client: reqwest::Client,
        profiles: SpeakerProfiles,
        bot_api: String,
        jitter: usize,
    ) -> Self {
        let (ready_tx, ready_rx) = mpsc::channel(16);
        // Static for the session: every configured pool credential plus the Bridge.
        let mut own_ids: Vec<String> = creds.values().map(|c| c.user_id.clone()).collect();
        own_ids.push(bridge_cred.user_id.clone());
        Self {
            kind,
            gateway_url,
            guild: guild.to_string(),
            channel: channel.to_string(),
            creds,
            assigned: HashMap::new(),
            pool_busy: HashSet::new(),
            bridge_cred,
            bridge: None,
            bridge_busy: false,
            own_ids,
            in_tx,
            overflow: OverflowMixer::new(MixStrategy::SoftClip, jitter),
            client,
            profiles,
            bot_api,
            ready_tx,
            ready_rx,
        }
    }

    /// Reconcile all this side's bots with who is in the channel.
    fn sync(&mut self, present: &HashSet<String>) {
        // 1. Disconnect pool bots whose user left.
        let gone: Vec<String> =
            self.assigned.keys().filter(|u| !present.contains(*u)).cloned().collect();
        for user in gone {
            if let Some(member) = self.assigned.remove(&user) {
                info!(%user, "user left the channel — pool bot leaving");
                self.pool_busy.insert(user.clone());
                let tx = self.ready_tx.clone();
                tokio::spawn(async move {
                    member.close().await;
                    let _ = tx.send(Ready::PoolLeft { user }).await;
                });
            }
        }
        // 2. Connect each newly present speaker's linked pool bot.
        for user in present {
            if self.assigned.contains_key(user) || self.pool_busy.contains(user) {
                continue;
            }
            if let Some(cred) = self.creds.get(user) {
                self.spawn_connect_pool(user.clone(), cred.clone());
            }
        }
        // 3. The Bridge voices unmatched speakers and listens when there is no
        //    remote speaker whose linked bot can listen in this channel.
        let needs_bridge = self.needs_bridge(present);
        if needs_bridge && self.bridge.is_none() && !self.bridge_busy {
            self.spawn_connect_bridge();
        } else if !needs_bridge && !self.assigned.is_empty() {
            if let Some(member) = self.bridge.take() {
                info!("overflow cleared — Bridge bot leaving");
                self.bridge_busy = true;
                let tx = self.ready_tx.clone();
                tokio::spawn(async move {
                    member.close().await;
                    let _ = tx.send(Ready::BridgeLeft).await;
                });
            }
        }
    }

    fn needs_bridge(&self, present: &HashSet<String>) -> bool {
        present.is_empty()
            || present.iter().any(|user| !self.creds.contains_key(user))
            || self.overflow.buffers.keys().any(|user| !self.creds.contains_key(user))
    }

    fn spawn_connect_pool(&mut self, user: String, cred: PoolBot) {
        self.pool_busy.insert(user.clone());
        let (kind, url, guild, channel) =
            (self.kind, self.gateway_url.clone(), self.guild.clone(), self.channel.clone());
        // Every pool bot listens, tagging what it hears with its own id for dedup.
        let in_tx = receiver_channel(cred.user_id.clone(), self.in_tx.clone());
        let own_ids = self.own_ids.clone();
        let tx = self.ready_tx.clone();
        let (client, profiles, bot_api) =
            (self.client.clone(), self.profiles.clone(), self.bot_api.clone());
        tokio::spawn(async move {
            let member =
                match tokio::time::timeout(POOL_CONNECT_TIMEOUT, connect_bot(kind, &cred, &url, &guild, &channel, own_ids, in_tx)).await {
                    Ok(Ok(m)) => {
                        dress_as_user(&client, &profiles, &bot_api, &cred, &guild, &user).await;
                        Some(m)
                    }
                    Ok(Err(e)) => {
                        warn!(%user, error = %e, "linked pool bot failed to join; falling back to Bridge");
                        None
                    }
                    Err(_) => {
                        warn!(%user, "linked pool bot join timed out; falling back to Bridge");
                        None
                    }
                };
            if let Err(mpsc::error::SendError(Ready::Pool { member: Some(member), .. })) =
                tx.send(Ready::Pool { user, member }).await
            {
                member.close().await;
            }
        });
    }

    fn spawn_connect_bridge(&mut self) {
        self.bridge_busy = true;
        let (kind, url, guild, channel) =
            (self.kind, self.gateway_url.clone(), self.guild.clone(), self.channel.clone());
        // Every Bridge connection also listens so it can keep receiving when the
        // last linked bot leaves, without having to reconnect in a different mode.
        let in_tx = receiver_channel(self.bridge_cred.user_id.clone(), self.in_tx.clone());
        let own_ids = self.own_ids.clone();
        let (tx, cred, client) = (self.ready_tx.clone(), self.bridge_cred.clone(), self.client.clone());
        let bot_api = self.bot_api.clone();
        tokio::spawn(async move {
            let member =
                match tokio::time::timeout(POOL_CONNECT_TIMEOUT, connect_bot(kind, &cred, &url, &guild, &channel, own_ids, in_tx)).await {
                    Ok(Ok(m)) => {
                        name_bridge(&client, &bot_api, &cred, &guild).await;
                        info!("Bridge bot joined (overflow / shared voice)");
                        Some(m)
                    }
                    Ok(Err(e)) => {
                        warn!(error = %e, "Bridge bot failed to join");
                        None
                    }
                    Err(_) => {
                        warn!("Bridge bot join timed out");
                        None
                    }
                };
            if let Err(mpsc::error::SendError(Ready::Bridge { member: Some(member) })) =
                tx.send(Ready::Bridge { member }).await
            {
                member.close().await;
            }
        });
    }

    fn on_ready(&mut self, ready: Ready) {
        match ready {
            Ready::Pool { user, member } => {
                self.pool_busy.remove(&user);
                match member {
                    Some(m) => {
                        self.overflow.buffers.remove(&user);
                        self.assigned.insert(user, m);
                    }
                    None => {
                        self.creds.remove(&user);
                    }
                }
            }
            Ready::PoolLeft { user } => {
                self.pool_busy.remove(&user);
            }
            Ready::Bridge { member } => {
                self.bridge_busy = false;
                self.bridge = member;
            }
            Ready::BridgeLeft => self.bridge_busy = false,
        }
    }

    /// Publish/play one frame as `user` — via their pool bot, or the overflow
    /// mixer (→ Bridge bot) if they don't have one. Returns where it went (for
    /// diagnostics).
    async fn route(&mut self, user: &str, frame: AudioFrame) -> Routed {
        match self.assigned.get(user) {
            Some(member) => {
                member.send_frame(frame).await;
                Routed::Pool
            }
            None => {
                self.overflow.push(user, frame);
                // Overflow with no Bridge connected means the audio is dropped.
                if self.bridge.is_some() {
                    Routed::Overflow
                } else {
                    Routed::Dropped
                }
            }
        }
    }

    /// Push one mixed overflow frame to the Bridge bot (if connected).
    async fn pump_overflow(&mut self) {
        if let Some(frame) = self.overflow.pull_mixed() {
            if let Some(bridge) = &self.bridge {
                bridge.send_frame(frame).await;
            }
        }
    }

    /// Drop bots whose connection died; sync reconnects what's still needed.
    async fn prune_dead(&mut self) {
        let dead: Vec<String> = self
            .assigned
            .iter()
            .filter(|(_, m)| !m.is_connected())
            .map(|(u, _)| u.clone())
            .collect();
        for user in dead {
            if let Some(member) = self.assigned.remove(&user) {
                warn!(%user, "pool bot lost its connection — dropping");
                member.close().await;
            }
        }
        if self.bridge.as_ref().is_some_and(|b| !b.is_connected()) {
            warn!("Bridge bot lost its connection — dropping");
            if let Some(m) = self.bridge.take() {
                m.close().await;
            }
        }
    }

    /// Leave voice on connected bots. Pending joins close when delivery fails.
    async fn close_all(mut self) {
        let mut members: Vec<PoolMember> = self.assigned.into_values().collect();
        if let Some(b) = self.bridge.take() {
            members.push(b);
        }
        self.ready_rx.close();
        while let Some(ready) = self.ready_rx.recv().await {
            let m = match ready {
                Ready::Pool { member, .. } => member,
                Ready::Bridge { member } => member,
                Ready::PoolLeft { .. } | Ready::BridgeLeft => None,
            };
            if let Some(m) = m {
                members.push(m);
            }
        }
        let handles: Vec<_> =
            members.into_iter().map(|m| tokio::spawn(async move { m.close().await })).collect();
        for handle in handles {
            let _ = handle.await;
        }
    }
}

/// Set a pool bot's nickname + avatar to match the user it voices (best-effort).
async fn dress_as_user(
    client: &reqwest::Client,
    profiles: &SpeakerProfiles,
    bot_api: &str,
    bot: &PoolBot,
    guild: &str,
    user: &str,
) {
    let profile = match nick::fetch_user_profile(client, &profiles.api, &profiles.token, user).await {
        Ok(p) => p,
        Err(e) => {
            warn!(%user, platform = profiles.platform, api = %profiles.api, error = %e,
                "could not fetch speaker profile; leaving bot identity");
            return;
        }
    };
    let nickname = decorated_nick(&profile.name, profiles.platform);
    match nick::set_nickname(client, bot_api, &bot.token, guild, &bot.user_id, &nickname).await {
        Ok(()) => info!(%user, nick = %nickname, "pool bot now voicing user"),
        Err(e) => warn!(%user, nick = %nickname, error = %e, "could not set pool bot nickname"),
    }
    if let Some(hash) = profile.avatar_hash {
        match nick::set_guild_avatar_from(client, &profiles.avatar_source, bot_api, &bot.token, guild, user, &hash).await {
            Ok(()) => debug!(%user, "pool bot avatar set to match user"),
            Err(e) => debug!(%user, error = %e, "avatar copy skipped (best-effort)"),
        }
    }
}

/// Name the standalone bot "Bridge" (best-effort).
async fn name_bridge(client: &reqwest::Client, api: &str, bot: &PoolBot, guild: &str) {
    if let Err(e) = nick::set_nickname(client, api, &bot.token, guild, &bot.user_id, BRIDGE_NAME).await {
        debug!(error = %e, "could not name Bridge bot (best-effort)");
    }
}

/// Filter raw channel occupancy down to the humans (drop our own bots).
fn humans_present(gw: &Gateway, guild: &str, channel: &str, bots: &HashSet<String>) -> HashSet<String> {
    gw.channel_occupants(guild, channel).into_iter().filter(|u| !bots.contains(u)).collect()
}

/// Per-user variant of `bridge_pair`, with the Bridge bot as the shared fallback.
#[allow(clippy::too_many_arguments)]
pub async fn bridge_pair_per_user(
    cfg: &Config,
    endpoints: &FluxerEndpoints,
    discord_gw: &Gateway,
    d_guild: &str,
    fluxer_gw: &Gateway,
    f_guild: &str,
    pair: &Pair,
    mut signal: crate::shutdown::Signal,
) -> Result<()> {
    let d_url = cfg.value("DISCORD_GATEWAY_URL").unwrap_or_else(|| DISCORD_GATEWAY_DEFAULT.into());
    let d_token = cfg.value("DISCORD_BOT_TOKEN").context("DISCORD_BOT_TOKEN is required")?;
    let f_token = cfg.value("FLUXER_BOT_TOKEN").context("FLUXER_BOT_TOKEN is required")?;
    let d_app = cfg.value("DISCORD_APPLICATION_ID").context("DISCORD_APPLICATION_ID is required")?;
    let f_app = cfg.value("FLUXER_APPLICATION_ID").context("FLUXER_APPLICATION_ID is required")?;
    let client = reqwest::Client::new();

    let (fluxer_bots, discord_bots) = (cfg.fluxer_pool(), cfg.discord_pool());
    let f_pool_ids: HashSet<String> = fluxer_bots.values().map(|b| b.user_id.clone()).collect();
    let d_pool_ids: HashSet<String> = discord_bots.values().map(|b| b.user_id.clone()).collect();
    // Keep every bot out of the human head-count so the bridge can see a side empty.
    discord_gw.exclude_from_headcount(d_pool_ids.iter().cloned().chain([d_app.clone()]));
    fluxer_gw.exclude_from_headcount(f_pool_ids.iter().cloned().chain([f_app.clone()]));
    // Ids of our own bots per side (pool bots + the Bridge/primary account). Used
    // to strip them from occupancy (→ humans) and from received audio (→ no echo).
    let mut d_bot_ids = d_pool_ids.clone();
    d_bot_ids.insert(d_app.clone());
    let mut f_bot_ids = f_pool_ids.clone();
    f_bot_ids.insert(f_app.clone());

    // Shared receive channels: every listener on a side forwards here, tagged with
    // its bot id, and the loop dedups. Larger buffers since several listeners feed
    // each one. `(source bot, speaker, frame)`.
    let (f_in_tx, mut f_in_rx) = mpsc::channel::<SourceFrame>(512); // Fluxer speakers
    let (d_in_tx, mut d_in_rx) = mpsc::channel::<SourceFrame>(512); // Discord speakers

    // Fluxer channel: pool bots publish Discord users into Fluxer; the receiver
    // hears Fluxer speakers → f_in. Names looked up on Discord (its speakers).
    let mut fluxer_side = SideManager::new(
        PoolKind::Fluxer,
        endpoints.gateway.clone(),
        f_guild,
        &pair.fluxer_channel,
        fluxer_bots.clone(),
        PoolBot { token: f_token.clone(), user_id: f_app.clone() },
        f_in_tx,
        client.clone(),
        SpeakerProfiles {
            api: nick::DISCORD_API.into(),
            avatar_source: nick::AvatarSource::Discord,
            token: d_token.clone(),
            platform: "discord",
        },
        endpoints.api.clone(),
        cfg.jitter_frames,
    );
    // Discord channel: pool bots play Fluxer users into Discord; the receiver
    // hears Discord speakers → d_in. Names looked up on Fluxer.
    let mut discord_side = SideManager::new(
        PoolKind::Discord,
        d_url,
        d_guild,
        &pair.discord_channel,
        discord_bots.clone(),
        PoolBot { token: d_token, user_id: d_app },
        d_in_tx,
        client.clone(),
        SpeakerProfiles {
            api: endpoints.api.clone(),
            avatar_source: nick::AvatarSource::Fluxer(endpoints.media.clone()),
            token: f_token,
            platform: "fluxer",
        },
        nick::DISCORD_API.into(),
        cfg.jitter_frames,
    );

    // Kick off connections immediately (receivers, pool bots, any bridge) so audio
    // starts without waiting a full eval interval.
    let present_discord = humans_present(discord_gw, d_guild, &pair.discord_channel, &d_bot_ids);
    let present_fluxer = humans_present(fluxer_gw, f_guild, &pair.fluxer_channel, &f_bot_ids);
    fluxer_side.sync(&present_discord);
    discord_side.sync(&present_fluxer);

    info!("per-user bridge live — pool bots voice linked speakers; Bridge bot covers unmatched speakers");

    let mut mix_tick = tokio::time::interval(FRAME);
    mix_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut check = tokio::time::interval(EVAL_INTERVAL);
    check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // Per-speaker frame accounting for the receive→publish path. Logged each
    // check tick: ~75 frames per talking user per interval means 1:1 relay; a
    // low/choppy count for a continuously-talking user localises the loss.
    let mut d_stats: HashMap<String, RouteStats> = HashMap::new();
    let mut f_stats: HashMap<String, RouteStats> = HashMap::new();
    // Drop duplicate copies of a speaker heard by several listening bots.
    let mut d_dedup = Dedup::new();
    let mut f_dedup = Dedup::new();

    let result = loop {
        tokio::select! {
            // Discord speakers → publish into Fluxer. Skip our own bots (no echo),
            // and duplicate copies from redundant listeners (dedup).
            from_d = d_in_rx.recv() => match from_d {
                Some((source, speaker, frame)) => {
                    if !d_bot_ids.contains(&speaker) && d_dedup.accept(&source, &speaker) {
                        let r = fluxer_side.route(&speaker, frame).await;
                        d_stats.entry(speaker).or_default().record(r);
                    }
                }
                None => break Ok(()),
            },
            // Fluxer speakers → play into Discord.
            from_f = f_in_rx.recv() => match from_f {
                Some((source, speaker, frame)) => {
                    if !f_bot_ids.contains(&speaker) && f_dedup.accept(&source, &speaker) {
                        let r = discord_side.route(&speaker, frame).await;
                        f_stats.entry(speaker).or_default().record(r);
                    }
                }
                None => break Ok(()),
            },
            ready = fluxer_side.ready_rx.recv() => {
                if let Some(r) = ready { fluxer_side.on_ready(r); }
            }
            ready = discord_side.ready_rx.recv() => {
                if let Some(r) = ready { discord_side.on_ready(r); }
            }
            _ = crate::shutdown::cancelled(&mut signal) => {
                info!("shutdown — tearing down per-user bridge");
                break Ok(());
            }
            _ = mix_tick.tick() => {
                fluxer_side.pump_overflow().await;
                discord_side.pump_overflow().await;
            }
            _ = check.tick() => {
                if discord_gw.is_closed() || fluxer_gw.is_closed() {
                    break Err(anyhow!("gateway disconnected during bridge"));
                }
                let present_discord = humans_present(discord_gw, d_guild, &pair.discord_channel, &d_bot_ids);
                let present_fluxer = humans_present(fluxer_gw, f_guild, &pair.fluxer_channel, &f_bot_ids);
                fluxer_side.sync(&present_discord);
                discord_side.sync(&present_fluxer);
                fluxer_side.prune_dead().await;
                discord_side.prune_dead().await;
                d_dedup.gc();
                f_dedup.gc();

                // Per-speaker frame accounting since the last tick.
                for (user, s) in &d_stats {
                    if !s.is_empty() {
                        info!(target: "bridge::audit", %user, pool = s.pool, overflow = s.overflow, dropped = s.dropped, "discord→fluxer frames");
                    }
                }
                for (user, s) in &f_stats {
                    if !s.is_empty() {
                        info!(target: "bridge::audit", %user, pool = s.pool, overflow = s.overflow, dropped = s.dropped, "fluxer→discord frames");
                    }
                }
                d_stats.clear();
                f_stats.clear();

                if present_discord.is_empty() && present_fluxer.is_empty() {
                    info!(
                        d_humans = present_discord.len(),
                        f_humans = present_fluxer.len(),
                        "both sides empty — ending bridge"
                    );
                    break Ok(());
                }
            }
        }
    };

    // ── Teardown ──────────────────────────────────────────────────────────────
    // Every voice connection belongs to a pool bot or the Bridge (their own
    // gateways); `close_all` leaves + closes them. The coordinator's gateways here
    // only watch occupancy — they never join voice in per-user mode — so there's
    // nothing to leave on them.
    fluxer_side.close_all().await;
    discord_side.close_all().await;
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
    fn fallback_covers_unlinked_speakers_and_empty_channels() {
        let bot = PoolBot { token: "token".into(), user_id: "5555".into() };
        let (in_tx, _) = mpsc::channel(1);
        let mut side = SideManager::new(
            PoolKind::Fluxer,
            "wss://example.test/".into(),
            "1",
            "2",
            HashMap::from([("1234".into(), bot)]),
            PoolBot { token: "default-token".into(), user_id: "6666".into() },
            in_tx,
            reqwest::Client::new(),
            SpeakerProfiles {
                api: nick::DISCORD_API.into(),
                avatar_source: nick::AvatarSource::Discord,
                token: "token".into(),
                platform: "discord",
            },
            "https://example.test/api/v1".into(),
            1,
        );

        let linked = HashSet::from(["1234".into()]);
        assert!(!side.needs_bridge(&linked));
        assert!(side.needs_bridge(&HashSet::from(["9999".into()])));
        assert!(side.needs_bridge(&HashSet::from(["1234".into(), "9999".into()])));
        assert!(side.needs_bridge(&HashSet::new()));

        side.overflow.push("9999", tone(100));
        assert!(side.needs_bridge(&linked));
        side.overflow.buffers.clear();

        side.on_ready(Ready::Pool { user: "1234".into(), member: None });
        assert!(side.needs_bridge(&linked));
    }

    #[test]
    fn decorated_nick_tags_source_and_clamps_length() {
        assert_eq!(decorated_nick("Rune", "discord"), "Rune (discord)");
        assert_eq!(decorated_nick("Nunchuk", "fluxer"), "Nunchuk (fluxer)");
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
        assert_eq!(m.pull_mixed().expect("buffered frame").samples[0], 100);
    }

    #[test]
    fn two_overflow_speakers_are_mixed() {
        let mut m = OverflowMixer::new(MixStrategy::default(), 1);
        m.push("u1", tone(100));
        m.push("u2", tone(30));
        assert_eq!(m.pull_mixed().expect("mix").samples[0], 130);
    }

    #[test]
    fn idle_overflow_speaker_is_garbage_collected() {
        let mut m = OverflowMixer::new(MixStrategy::default(), 1);
        m.push("u1", tone(100));
        for _ in 0..=OVERFLOW_IDLE_TICKS {
            let _ = m.pull_mixed();
        }
        assert!(m.buffers.is_empty());
        assert!(m.pull_mixed().is_none());
    }
}
