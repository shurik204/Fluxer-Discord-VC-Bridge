//! Per-user bridging mode (active when pool bots are configured).
//!
//! Each remote speaker is re-voiced by a dedicated **pool bot** wearing their
//! name + avatar; pool bots track who's in the channel (connect on join, leave on
//! leave). **Every** pool bot also *listens*, forwarding what it hears into a
//! shared per-side channel (tagged with its bot id); the loop de-duplicates so
//! only one copy per speaker is relayed. Because listening is redundant, no idle
//! standalone bot is needed, and one bot leaving never pauses the receive — the
//! dedup fails over to another listener. A standalone **"Bridge"** bot only joins
//! when it's actually needed:
//!
//! * **overflow** — more people talk at once than there are pool bots; the Bridge
//!   bot publishes/plays their mixed audio, or
//! * **no pool bots on that side** — then the Bridge bot is the only ears + voice
//!   and stays for the session.
//!
//! ```text
//! Discord speakers ─[all Discord-side bots listen]→ dedup → d_in ─→ Fluxer pool bots
//!                                                                      └ overflow → "Bridge"
//! Fluxer speakers  ─[all Fluxer-side bots listen]─→ dedup → f_in ─→ Discord pool bots
//!                                                                      └ overflow → "Bridge"
//! ```

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use bridge_core::{mix_into, AudioFrame, MixStrategy, SourceBuffer};
use discord_voice::Receive as DiscordReceive;
use fluxer_gateway::Gateway;
use fluxer_voice::Receive as FluxerReceive;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::config::{Config, PoolBot};
use crate::coordinator::Pair;
use crate::nick;
use crate::pool::{self, PoolMember};

const DISCORD_GATEWAY_DEFAULT: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const EVAL_INTERVAL: Duration = Duration::from_millis(1500);
/// Cap on how long one bot may take to connect, so a stuck join frees its slot.
const POOL_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// One audio frame is 20 ms; the overflow mixer runs on that clock.
const FRAME: Duration = Duration::from_millis(20);
/// Drop an overflow speaker's buffer after this many idle mixer ticks (~100 ms).
const OVERFLOW_IDLE_TICKS: u8 = 5;
/// Nickname for the standalone shared/overflow bot.
const BRIDGE_NAME: &str = "Bridge";
/// Discord's nickname limit (Fluxer matches it).
const NICK_MAX: usize = 32;

/// Mixes the audio of speakers past the pool into one stream for the Bridge bot,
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

/// Connect one bot to the channel, optionally as the *receiver* (`in_tx` set), so
/// it forwards every speaker it hears into the shared per-side channel.
async fn connect_bot(
    kind: PoolKind,
    cred: &PoolBot,
    url: &str,
    guild: &str,
    channel: &str,
    own_ids: Vec<String>,
    in_tx: Option<mpsc::Sender<(String, AudioFrame)>>,
) -> Result<PoolMember> {
    let member = match kind {
        PoolKind::Fluxer => {
            let recv = in_tx.map_or(FluxerReceive::None, FluxerReceive::PerSource);
            pool::connect_fluxer_pool(cred, url, guild, channel, own_ids, recv).await?
        }
        PoolKind::Discord => {
            let recv = in_tx.map_or(DiscordReceive::None, DiscordReceive::PerSource);
            pool::connect_discord_pool(cred, url, guild, channel, own_ids, recv).await?
        }
    };
    Ok(member)
}

/// Result of a background connect, delivered to the bridge loop.
enum Ready {
    Pool { user: String, cred: PoolBot, member: Option<PoolMember> },
    Bridge { member: Option<PoolMember> },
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

/// Manages every bot in **one** channel: per-user pool bots (all of which also
/// listen), and an on-demand standalone "Bridge" bot for overflow (or, when the
/// side has no pool bots, as the sole ears + voice).
struct SideManager {
    kind: PoolKind,
    gateway_url: String,
    guild: String,
    channel: String,
    /// Number of configured pool credentials for this side.
    pool_count: usize,
    idle: VecDeque<PoolBot>,
    /// Credentials retired this session because their bot couldn't join (bad
    /// account, or a platform limit on bots-per-channel). Their slots are covered
    /// by the shared Bridge voice instead of dropped.
    dead: Vec<PoolBot>,
    /// remote user → (their pool bot, its credential). Every pool bot also
    /// listens (redundant listeners), so a bot leaving never pauses the receive.
    assigned: HashMap<String, (PoolMember, PoolBot)>,
    connecting: HashSet<String>,
    /// The standalone Bridge bot's credentials (the primary account).
    bridge_cred: PoolBot,
    bridge: Option<PoolMember>,
    bridge_connecting: bool,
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
    /// Source-platform API + token, to look up a speaker's profile.
    fetch_api: &'static str,
    fetch_token: String,
    source_label: &'static str,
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
        creds: Vec<PoolBot>,
        bridge_cred: PoolBot,
        in_tx: mpsc::Sender<SourceFrame>,
        client: reqwest::Client,
        fetch_api: &'static str,
        fetch_token: String,
        source_label: &'static str,
        jitter: usize,
    ) -> Self {
        let (ready_tx, ready_rx) = mpsc::channel(16);
        // Static for the session: every configured pool credential plus the Bridge.
        let mut own_ids: Vec<String> = creds.iter().map(|c| c.user_id.clone()).collect();
        own_ids.push(bridge_cred.user_id.clone());
        Self {
            kind,
            gateway_url,
            guild: guild.to_string(),
            channel: channel.to_string(),
            pool_count: creds.len(),
            idle: creds.into(),
            dead: Vec::new(),
            assigned: HashMap::new(),
            connecting: HashSet::new(),
            bridge_cred,
            bridge: None,
            bridge_connecting: false,
            own_ids,
            in_tx,
            overflow: OverflowMixer::new(MixStrategy::SoftClip, jitter),
            client,
            fetch_api,
            fetch_token,
            source_label,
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
            if let Some((member, cred)) = self.assigned.remove(&user) {
                info!(%user, "user left the channel — pool bot leaving");
                tokio::spawn(async move { member.close().await });
                self.idle.push_back(cred);
            }
        }
        // 2. Connect a pool bot for each newly-present user, while credentials last.
        //    Every pool bot also listens, so no single bot's departure pauses the
        //    receive — the dedup fails over to another listener.
        for user in present {
            if self.assigned.contains_key(user) || self.connecting.contains(user) {
                continue;
            }
            let Some(cred) = self.idle.pop_front() else { break };
            self.spawn_connect_pool(user.clone(), cred);
        }
        // 3. Standalone Bridge bot: needed as overflow voice for speakers the pool
        //    can't serve, or (no serviceable pool bots) as the sole ears + voice.
        //    Use the *effective* pool size — configured minus credentials that
        //    couldn't join — so a broken/blocked pool slot is covered, not dropped.
        let effective = self.pool_count.saturating_sub(self.dead.len());
        let needs_bridge = effective == 0 || present.len() > effective;
        if needs_bridge && self.bridge.is_none() && !self.bridge_connecting {
            self.spawn_connect_bridge(effective == 0);
        } else if !needs_bridge {
            if let Some(member) = self.bridge.take() {
                info!("overflow cleared — Bridge bot leaving");
                tokio::spawn(async move { member.close().await });
            }
        }
    }

    fn spawn_connect_pool(&mut self, user: String, cred: PoolBot) {
        self.connecting.insert(user.clone());
        let (kind, url, guild, channel) =
            (self.kind, self.gateway_url.clone(), self.guild.clone(), self.channel.clone());
        // Every pool bot listens, tagging what it hears with its own id for dedup.
        let in_tx = Some(receiver_channel(cred.user_id.clone(), self.in_tx.clone()));
        let own_ids = self.own_ids.clone();
        let tx = self.ready_tx.clone();
        let (client, fetch_api, fetch_token, label) =
            (self.client.clone(), self.fetch_api, self.fetch_token.clone(), self.source_label);
        tokio::spawn(async move {
            let member =
                match tokio::time::timeout(POOL_CONNECT_TIMEOUT, connect_bot(kind, &cred, &url, &guild, &channel, own_ids, in_tx)).await {
                    Ok(Ok(m)) => {
                        dress_as_user(&client, fetch_api, &fetch_token, label, &m, &user).await;
                        Some(m)
                    }
                    Ok(Err(e)) => {
                        warn!(%user, error = %e, "pool bot failed to join; freeing its slot");
                        None
                    }
                    Err(_) => {
                        warn!(%user, "pool bot join timed out; freeing its slot");
                        None
                    }
                };
            let _ = tx.send(Ready::Pool { user, cred, member }).await;
        });
    }

    fn spawn_connect_bridge(&mut self, receiver: bool) {
        self.bridge_connecting = true;
        let (kind, url, guild, channel) =
            (self.kind, self.gateway_url.clone(), self.guild.clone(), self.channel.clone());
        // As the sole listener (no pool bots on this side), the Bridge forwards
        // what it hears too — tagged with its own id, like any other listener.
        let in_tx = receiver.then(|| receiver_channel(self.bridge_cred.user_id.clone(), self.in_tx.clone()));
        let own_ids = self.own_ids.clone();
        let (tx, cred, client) = (self.ready_tx.clone(), self.bridge_cred.clone(), self.client.clone());
        tokio::spawn(async move {
            let member =
                match tokio::time::timeout(POOL_CONNECT_TIMEOUT, connect_bot(kind, &cred, &url, &guild, &channel, own_ids, in_tx)).await {
                    Ok(Ok(m)) => {
                        name_bridge(&client, &m).await;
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
            let _ = tx.send(Ready::Bridge { member }).await;
        });
    }

    fn on_ready(&mut self, ready: Ready) {
        match ready {
            Ready::Pool { user, cred, member } => {
                self.connecting.remove(&user);
                match member {
                    Some(m) => {
                        self.assigned.insert(user, (m, cred));
                    }
                    // Couldn't join. Retire the credential rather than spinning on
                    // it forever; the speaker falls back to the shared Bridge voice.
                    None => {
                        warn!(
                            bot = %cred.user_id, %user,
                            "pool bot couldn't join — retiring that slot; speaker uses the shared Bridge voice. \
                             Check that this bot is in the server with Connect/Speak, or whether the platform \
                             limits bots per channel."
                        );
                        self.dead.push(cred);
                    }
                }
            }
            Ready::Bridge { member } => {
                self.bridge_connecting = false;
                self.bridge = member;
            }
        }
    }

    /// Publish/play one frame as `user` — via their pool bot, or the overflow
    /// mixer (→ Bridge bot) if they don't have one. Returns where it went (for
    /// diagnostics).
    async fn route(&mut self, user: &str, frame: AudioFrame) -> Routed {
        match self.assigned.get(user) {
            Some((member, _)) => {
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
        if self.bridge.as_ref().is_some_and(|b| !b.is_connected()) {
            warn!("Bridge bot lost its connection — dropping");
            if let Some(m) = self.bridge.take() {
                m.close().await;
            }
        }
    }

    /// Leave voice on every bot, draining in-flight connects so none linger.
    async fn close_all(mut self) {
        let mut members: Vec<PoolMember> =
            self.assigned.drain().map(|(_, (m, _))| m).collect();
        if let Some(b) = self.bridge.take() {
            members.push(b);
        }
        self.ready_rx.close();
        while let Some(ready) = self.ready_rx.recv().await {
            let m = match ready {
                Ready::Pool { member, .. } => member,
                Ready::Bridge { member } => member,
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
    fetch_api: &str,
    fetch_token: &str,
    source_label: &str,
    member: &PoolMember,
    user: &str,
) {
    let profile = match nick::fetch_user_profile(client, fetch_api, fetch_token, user).await {
        Ok(p) => p,
        Err(e) => {
            warn!(%user, error = %e, "could not fetch speaker profile; leaving bot identity");
            return;
        }
    };
    let (api, token, guild, bot_id) = member.nick_target();
    let nickname = decorated_nick(&profile.name, source_label);
    match nick::set_nickname(client, api, &token, &guild, &bot_id, &nickname).await {
        Ok(()) => info!(%user, nick = %nickname, "pool bot now voicing user"),
        Err(e) => warn!(%user, nick = %nickname, error = %e, "could not set pool bot nickname"),
    }
    if let Some(hash) = profile.avatar_hash {
        match nick::set_guild_avatar_from(client, fetch_api, api, &token, &guild, user, &hash).await {
            Ok(()) => debug!(%user, "pool bot avatar set to match user"),
            Err(e) => debug!(%user, error = %e, "avatar copy skipped (best-effort)"),
        }
    }
}

/// Name the standalone bot "Bridge" (best-effort).
async fn name_bridge(client: &reqwest::Client, member: &PoolMember) {
    let (api, token, guild, bot_id) = member.nick_target();
    if let Err(e) = nick::set_nickname(client, api, &token, &guild, &bot_id, BRIDGE_NAME).await {
        debug!(error = %e, "could not name Bridge bot (best-effort)");
    }
}

/// Filter raw channel occupancy down to the humans (drop our own bots).
fn humans_present(gw: &Gateway, guild: &str, channel: &str, bots: &HashSet<String>) -> HashSet<String> {
    gw.channel_occupants(guild, channel).into_iter().filter(|u| !bots.contains(u)).collect()
}

/// Per-user variant of `bridge_pair`. The Bridge bot only joins for overflow (or
/// when a side has no pool bots); otherwise a pool bot does the listening.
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
    let d_app = cfg.value("DISCORD_APPLICATION_ID").context("DISCORD_APPLICATION_ID is required")?;
    let f_app = cfg.value("FLUXER_APPLICATION_ID").context("FLUXER_APPLICATION_ID is required")?;
    let client = reqwest::Client::new();

    let (fluxer_bots, discord_bots) = (cfg.fluxer_pool(), cfg.discord_pool());
    let f_pool_ids: HashSet<String> = fluxer_bots.iter().map(|b| b.user_id.clone()).collect();
    let d_pool_ids: HashSet<String> = discord_bots.iter().map(|b| b.user_id.clone()).collect();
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
        f_url.clone(),
        f_guild,
        &pair.fluxer_channel,
        fluxer_bots,
        PoolBot { token: f_token.clone(), user_id: f_app.clone() },
        f_in_tx,
        client.clone(),
        nick::DISCORD_API,
        d_token.clone(),
        "discord",
        cfg.jitter_frames,
    );
    // Discord channel: pool bots play Fluxer users into Discord; the receiver
    // hears Discord speakers → d_in. Names looked up on Fluxer.
    let mut discord_side = SideManager::new(
        PoolKind::Discord,
        d_url,
        d_guild,
        &pair.discord_channel,
        discord_bots,
        PoolBot { token: d_token, user_id: d_app },
        d_in_tx,
        client.clone(),
        nick::FLUXER_API,
        f_token,
        "fluxer",
        cfg.jitter_frames,
    );

    // Kick off connections immediately (receivers, pool bots, any bridge) so audio
    // starts without waiting a full eval interval.
    let present_discord = humans_present(discord_gw, d_guild, &pair.discord_channel, &d_bot_ids);
    let present_fluxer = humans_present(fluxer_gw, f_guild, &pair.fluxer_channel, &f_bot_ids);
    fluxer_side.sync(&present_discord);
    discord_side.sync(&present_fluxer);

    info!("per-user bridge live — pool bots listen; Bridge bot joins only for overflow");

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
