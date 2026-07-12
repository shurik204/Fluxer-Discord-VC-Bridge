//! The gateway connection.
//!
//! Beyond logging in, this now maintains a **live view of each guild's voice
//! channels and who is in them** (from `GUILD_CREATE` + `VOICE_STATE_UPDATE`), so
//! a coordinator can discover name-matched channels and their occupancy. It also
//! offers [`Gateway::join_and_get_server`], which moves the bot into a channel
//! and resolves once the `VOICE_SERVER_UPDATE` (endpoint + token) arrives.

use crate::protocol::*;
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

/// What the gateway needs to connect.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub url: String,
    pub token: String,
    pub intents: u64,
    /// The bot's own user id, if known up front (equals the application id).
    /// Used to exclude the bot from voice-channel head-counts even when READY
    /// carries no `user` object (as on Fluxer).
    pub bot_user_id: Option<String>,
}

impl GatewayConfig {
    pub fn new(url: impl Into<String>, token: impl Into<String>) -> Self {
        Self { url: url.into(), token: token.into(), intents: intents::DEFAULT, bot_user_id: None }
    }
}

/// The values a media leg needs after a voice join.
#[derive(Debug, Clone)]
pub struct VoiceConnect {
    /// LiveKit `wss://` URL (Fluxer) or Discord voice endpoint.
    pub endpoint: String,
    /// LiveKit JWT (Fluxer) or Discord voice token.
    pub token: String,
    /// Voice session id (needed by Discord/Songbird; absent for Fluxer).
    pub session_id: Option<String>,
    /// The bot's own user id (from READY).
    pub user_id: Option<String>,
}

/// One guild's voice channels and current occupancy.
#[derive(Default)]
struct GuildView {
    /// voice channel id → channel name.
    voice_channels: HashMap<String, String>,
    /// voice channel id → set of user ids currently in it.
    occupancy: HashMap<String, HashSet<String>>,
}

impl GuildView {
    /// Move `user` to `channel` (or out of voice entirely if `None`).
    fn move_user(&mut self, user: String, channel: Option<String>) {
        for set in self.occupancy.values_mut() {
            set.remove(&user);
        }
        if let Some(c) = channel {
            self.occupancy.entry(c).or_default().insert(user);
        }
    }
}

/// A single voice channel and how many humans are in it.
#[derive(Debug, Clone)]
pub struct ChannelOccupancy {
    pub id: String,
    pub name: String,
    pub humans: usize,
}

struct Shared {
    guilds: Mutex<HashMap<String, GuildView>>,
    bot_user_id: Mutex<Option<String>>,
    /// Extra user ids to exclude from human head-counts — e.g. pool bots that
    /// sit in a bridged channel. Without this, those bots keep a channel looking
    /// "occupied" after every human leaves, so a bridge would never tear down.
    extra_excludes: Mutex<HashSet<String>>,
    /// The bot's own voice session id, captured after a join.
    bot_session: Mutex<Option<String>>,
    /// Set while a `join_and_get_server` awaits its VOICE_SERVER_UPDATE.
    pending: Mutex<Option<oneshot::Sender<VoiceConnect>>>,
    /// Fired whenever channels/occupancy change.
    changed: Notify,
    /// Fired once the first GUILD_CREATE has been processed.
    ready: Notify,
    ready_flag: AtomicBool,
    closed: AtomicBool,
    seq: AtomicU64,
}

impl Shared {
    fn humans(&self, guild: &str, channel: &str) -> usize {
        // Clone both exclusion sources before locking `guilds` so we never hold
        // two of these locks at once (keeps lock order simple / deadlock-free).
        let bot = self.bot_user_id.lock().unwrap().clone();
        let excludes = self.extra_excludes.lock().unwrap().clone();
        self.guilds
            .lock()
            .unwrap()
            .get(guild)
            .and_then(|g| g.occupancy.get(channel))
            .map_or(0, |s| {
                s.iter()
                    .filter(|u| Some(u.as_str()) != bot.as_deref() && !excludes.contains(u.as_str()))
                    .count()
            })
    }
}

/// A live gateway connection.
pub struct Gateway {
    outgoing: mpsc::UnboundedSender<Message>,
    shared: Arc<Shared>,
}

impl Gateway {
    /// Connect, identify, and start tracking guild voice state.
    pub async fn connect(cfg: GatewayConfig) -> Result<Self> {
        install_crypto_provider();
        let url = normalize_ws_url(&cfg.url);
        let (ws, _resp) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .with_context(|| format!("connecting to gateway at {url}"))?;
        info!(%url, "gateway websocket connected");

        let (mut sink, mut stream) = ws.split();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
        let shared = Arc::new(Shared {
            guilds: Mutex::new(HashMap::new()),
            bot_user_id: Mutex::new(cfg.bot_user_id.clone()),
            extra_excludes: Mutex::new(HashSet::new()),
            bot_session: Mutex::new(None),
            pending: Mutex::new(None),
            changed: Notify::new(),
            ready: Notify::new(),
            ready_flag: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            seq: AtomicU64::new(0),
        });

        // Writer task: the only place that touches the sink.
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                if let Err(e) = sink.send(msg).await {
                    error!(error = %e, "gateway send failed; writer stopping");
                    break;
                }
            }
        });

        // Reader task: identify, heartbeat, and keep the guild view current.
        let reader_out = out_tx.clone();
        let reader_shared = shared.clone();
        tokio::spawn(async move {
            let mut heartbeat_started = false;
            while let Some(frame) = stream.next().await {
                let msg = match frame {
                    Ok(m) => m,
                    Err(e) => {
                        error!(error = %e, "gateway read error");
                        break;
                    }
                };
                let text = match msg {
                    Message::Text(t) => t.as_str().to_owned(),
                    Message::Binary(b) => match String::from_utf8(b.to_vec()) {
                        Ok(s) => s,
                        Err(_) => continue,
                    },
                    Message::Close(frame) => {
                        warn!(?frame, "gateway closed by server");
                        break;
                    }
                    _ => continue,
                };
                let inc: Incoming = match serde_json::from_str(&text) {
                    Ok(i) => i,
                    Err(e) => {
                        warn!(error = %e, raw = %text, "unparseable gateway frame");
                        continue;
                    }
                };
                if let Some(s) = inc.s {
                    reader_shared.seq.store(s, Ordering::Relaxed);
                }

                match inc.op {
                    opcode::HELLO => {
                        let interval =
                            parse::<Hello>(&inc.d).map(|h| h.heartbeat_interval).unwrap_or(30_000);
                        if !heartbeat_started {
                            spawn_heartbeat(reader_out.clone(), reader_shared.clone(), interval);
                            heartbeat_started = true;
                        }
                        let id = Outgoing {
                            op: opcode::IDENTIFY,
                            d: Identify {
                                token: cfg.token.clone(),
                                intents: cfg.intents,
                                properties: Properties::default(),
                            },
                        };
                        let _ = reader_out.send(json_msg(&id));
                    }
                    opcode::HEARTBEAT => {
                        let _ = reader_out.send(json_msg(&Outgoing {
                            op: opcode::HEARTBEAT,
                            d: seq_value(&reader_shared.seq),
                        }));
                    }
                    opcode::HEARTBEAT_ACK => {}
                    opcode::RECONNECT | opcode::INVALID_SESSION => {
                        warn!(op = inc.op, "gateway requested reconnect");
                        break;
                    }
                    opcode::DISPATCH => dispatch(&inc, &reader_shared),
                    _ => {}
                }
            }
            reader_shared.closed.store(true, Ordering::Release);
            reader_shared.changed.notify_waiters();
            reader_shared.ready.notify_waiters();
        });

        Ok(Self { outgoing: out_tx, shared })
    }

    /// Await until the first guild snapshot has arrived (channels are known).
    pub async fn wait_ready(&self) {
        loop {
            let notified = self.shared.ready.notified();
            if self.shared.ready_flag.load(Ordering::Acquire) || self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    /// Await the next channel/occupancy change (or a close).
    pub async fn changed(&self) {
        self.shared.changed.notified().await;
    }

    /// Whether the connection has dropped.
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// The bot's own user id, once READY has been seen.
    pub fn bot_user_id(&self) -> Option<String> {
        self.shared.bot_user_id.lock().unwrap().clone()
    }

    /// Exclude additional user ids (e.g. pool bots) from voice-channel human
    /// head-counts, so they don't keep a bridge "occupied" after the humans
    /// leave. Ids are always bots, so excluding them permanently is correct.
    pub fn exclude_from_headcount(&self, ids: impl IntoIterator<Item = String>) {
        self.shared.extra_excludes.lock().unwrap().extend(ids);
    }

    /// Snapshot of a guild's voice channels with per-channel human counts.
    pub fn voice_channels(&self, guild: &str) -> Vec<ChannelOccupancy> {
        let names: Vec<(String, String)> = {
            let guilds = self.shared.guilds.lock().unwrap();
            match guilds.get(guild) {
                Some(g) => g.voice_channels.iter().map(|(id, n)| (id.clone(), n.clone())).collect(),
                None => return Vec::new(),
            }
        };
        names
            .into_iter()
            .map(|(id, name)| {
                let humans = self.shared.humans(guild, &id);
                ChannelOccupancy { id, name, humans }
            })
            .collect()
    }

    /// Raw user ids currently in a voice channel (includes the bot). For diagnostics.
    pub fn channel_occupants(&self, guild: &str, channel: &str) -> Vec<String> {
        self.shared
            .guilds
            .lock()
            .unwrap()
            .get(guild)
            .and_then(|g| g.occupancy.get(channel))
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Move the bot into `channel` and resolve once its voice server arrives.
    pub async fn join_and_get_server(&self, guild: &str, channel: &str) -> Result<VoiceConnect> {
        let (tx, rx) = oneshot::channel();
        *self.shared.pending.lock().unwrap() = Some(tx);
        self.send(&Outgoing {
            op: opcode::VOICE_STATE_UPDATE,
            d: VoiceStateUpdate {
                guild_id: guild.to_owned(),
                channel_id: Some(channel.to_owned()),
                self_mute: false,
                self_deaf: false,
            },
        })?;
        tokio::time::timeout(Duration::from_secs(15), rx)
            .await
            .context("timed out waiting for VOICE_SERVER_UPDATE")?
            .context("gateway closed before the voice server arrived")
    }

    /// Disconnect the bot from voice in `guild`.
    pub fn leave_voice(&self, guild: &str) -> Result<()> {
        self.send(&Outgoing {
            op: opcode::VOICE_STATE_UPDATE,
            d: VoiceStateUpdate {
                guild_id: guild.to_owned(),
                channel_id: None,
                self_mute: false,
                self_deaf: false,
            },
        })
    }

    fn send<T: Serialize>(&self, payload: &T) -> Result<()> {
        self.outgoing.send(json_msg(payload)).context("gateway writer is gone")?;
        Ok(())
    }
}

/// Ensure the URL has an origin path before its query string. Some gateways
/// (Fluxer runs Caddy) reject `wss://host?query` with HTTP 400 because the
/// request target lacks a leading `/`; this rewrites it to `wss://host/?query`.
fn normalize_ws_url(url: &str) -> String {
    if let Some(q) = url.find('?') {
        if let Some(scheme) = url.find("://") {
            let authority = &url[scheme + 3..q];
            if !authority.contains('/') {
                return format!("{}/{}", &url[..q], &url[q..]);
            }
        }
    }
    url.to_string()
}

/// Install a process-wide rustls crypto provider exactly once. Required because
/// the dependency graph enables both `ring` and `aws-lc-rs`, leaving rustls
/// unable to pick a default on its own (it would panic on first TLS use).
fn install_crypto_provider() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn json_msg<T: Serialize>(value: &T) -> Message {
    Message::text(serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string()))
}

fn parse<T: serde::de::DeserializeOwned>(d: &Option<serde_json::Value>) -> Option<T> {
    d.as_ref().and_then(|v| serde_json::from_value(v.clone()).ok())
}

fn seq_value(seq: &AtomicU64) -> Option<u64> {
    match seq.load(Ordering::Relaxed) {
        0 => None,
        n => Some(n),
    }
}

fn spawn_heartbeat(out: mpsc::UnboundedSender<Message>, shared: Arc<Shared>, interval_ms: u64) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(1_000)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let hb = Outgoing { op: opcode::HEARTBEAT, d: seq_value(&shared.seq) };
            if out.send(json_msg(&hb)).is_err() {
                break;
            }
        }
    });
}

/// Apply a DISPATCH frame to the shared guild view.
fn dispatch(inc: &Incoming, shared: &Shared) {
    match inc.t.as_deref().unwrap_or_default() {
        "READY" => {
            if let Some(r) = parse::<Ready>(&inc.d) {
                // Only overwrite if READY actually carried a user; otherwise keep
                // the id seeded from config (Fluxer's READY has no user object).
                if let Some(user) = r.user {
                    *shared.bot_user_id.lock().unwrap() = Some(user.id);
                }
                debug!("gateway READY");
            }
        }
        "GUILD_CREATE" => {
            if let Some(gc) = parse::<GuildCreate>(&inc.d) {
                let mut view = GuildView::default();
                for ch in &gc.channels {
                    if ch.is_voice() {
                        if let Some(name) = &ch.name {
                            view.voice_channels.insert(ch.id.clone(), name.clone());
                        }
                    }
                }
                for vs in &gc.voice_states {
                    if let (Some(user), Some(channel)) = (&vs.user_id, &vs.channel_id) {
                        view.occupancy.entry(channel.clone()).or_default().insert(user.clone());
                    }
                }
                let voice = view.voice_channels.len();
                shared.guilds.lock().unwrap().insert(gc.id.clone(), view);
                info!(guild = %gc.id, voice_channels = voice, "guild snapshot received");
                shared.ready_flag.store(true, Ordering::Release);
                shared.ready.notify_waiters();
                shared.changed.notify_waiters();
            }
        }
        "VOICE_STATE_UPDATE" => {
            if let Some(v) = parse::<VoiceStateEvent>(&inc.d) {
                // The bot's own state carries the voice session id we need.
                let is_self = v.user_id.as_deref() == shared.bot_user_id.lock().unwrap().as_deref();
                if is_self {
                    if let Some(sid) = &v.session_id {
                        *shared.bot_session.lock().unwrap() = Some(sid.clone());
                    }
                }
                if let (Some(guild), Some(user)) = (&v.guild_id, &v.user_id) {
                    shared
                        .guilds
                        .lock()
                        .unwrap()
                        .entry(guild.clone())
                        .or_default()
                        .move_user(user.clone(), v.channel_id.clone());
                }
                shared.changed.notify_waiters();
            }
        }
        "VOICE_SERVER_UPDATE" => {
            if let Some(v) = parse::<VoiceServerUpdate>(&inc.d) {
                if let Some(endpoint) = v.endpoint {
                    if let Some(tx) = shared.pending.lock().unwrap().take() {
                        let _ = tx.send(VoiceConnect {
                            endpoint,
                            token: v.token,
                            session_id: shared.bot_session.lock().unwrap().clone(),
                            user_id: shared.bot_user_id.lock().unwrap().clone(),
                        });
                    }
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::normalize_ws_url;

    #[test]
    fn inserts_slash_before_query_when_missing() {
        assert_eq!(
            normalize_ws_url("wss://gateway.fluxer.app?v=1&encoding=json"),
            "wss://gateway.fluxer.app/?v=1&encoding=json"
        );
    }

    #[test]
    fn leaves_urls_with_a_path_untouched() {
        for url in [
            "wss://gateway.discord.gg/?v=10&encoding=json",
            "wss://gateway.fluxer.app/?v=1",
            "wss://gateway.fluxer.app", // no query at all
        ] {
            assert_eq!(normalize_ws_url(url), url);
        }
    }
}
