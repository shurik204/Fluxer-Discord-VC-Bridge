//! The gateway connection: connect → HELLO → heartbeat + IDENTIFY → dispatch.
//!
//! Runs two background tasks (a writer that owns the sink, a reader that owns
//! the stream) plus a heartbeat loop, communicating over channels. Consumers
//! drive it with [`Gateway::join_voice`] and pull [`GatewayEvent`]s with
//! [`Gateway::next_event`]. Reconnection/supervision is layered on top later.

use crate::protocol::*;
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

/// What the gateway needs to connect.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// `wss://` gateway URL (Fluxer's; from `FLUXER_GATEWAY_URL`).
    pub url: String,
    /// Bot token used in IDENTIFY.
    pub token: String,
    /// Gateway intents bitmask.
    pub intents: u64,
}

impl GatewayConfig {
    pub fn new(url: impl Into<String>, token: impl Into<String>) -> Self {
        Self { url: url.into(), token: token.into(), intents: intents::DEFAULT }
    }
}

/// The LiveKit connection info handed to us via VOICE_SERVER_UPDATE.
#[derive(Debug, Clone)]
pub struct VoiceServerInfo {
    /// LiveKit `wss://` endpoint (may be absent on the first, null, update).
    pub endpoint: Option<String>,
    /// LiveKit access JWT.
    pub token: String,
    pub guild_id: Option<String>,
}

/// Events surfaced to the consumer.
#[derive(Debug, Clone)]
pub enum GatewayEvent {
    /// Session established. `user_id` is the bot's own id (Discord needs it for
    /// the voice connection); may be absent if READY carried no user object.
    Ready { session_id: String, user_id: Option<String> },
    /// Our own voice state changed (carries the voice `session_id`).
    VoiceState {
        session_id: Option<String>,
        guild_id: Option<String>,
        channel_id: Option<String>,
    },
    /// LiveKit endpoint + token to connect the media leg.
    VoiceServer(VoiceServerInfo),
    /// Any other dispatch event, by name (useful while reverse-engineering).
    Dispatch { event: String },
    /// The socket closed; the consumer should reconnect.
    Disconnected,
}

/// A live gateway connection.
pub struct Gateway {
    outgoing: mpsc::UnboundedSender<Message>,
    events: mpsc::UnboundedReceiver<GatewayEvent>,
}

impl Gateway {
    /// Connect, then spawn the reader/writer/heartbeat tasks.
    pub async fn connect(cfg: GatewayConfig) -> Result<Self> {
        let (ws, _resp) = tokio_tungstenite::connect_async(cfg.url.as_str())
            .await
            .with_context(|| format!("connecting to Fluxer gateway at {}", cfg.url))?;
        info!(url = %cfg.url, "gateway websocket connected");

        let (mut sink, mut stream) = ws.split();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
        let (evt_tx, evt_rx) = mpsc::unbounded_channel::<GatewayEvent>();
        let seq = Arc::new(AtomicU64::new(0));

        // Writer task: the only place that touches the sink.
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                if let Err(e) = sink.send(msg).await {
                    error!(error = %e, "gateway send failed; writer stopping");
                    break;
                }
            }
        });

        // Reader task: drives HELLO → heartbeat + IDENTIFY, forwards dispatch.
        let reader_out = out_tx.clone();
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
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                };

                let inc: Incoming = match serde_json::from_str(&text) {
                    Ok(i) => i,
                    Err(e) => {
                        warn!(error = %e, raw = %text, "unparseable gateway frame");
                        continue;
                    }
                };
                if let Some(s) = inc.s {
                    seq.store(s, Ordering::Relaxed);
                }

                match inc.op {
                    opcode::HELLO => {
                        let interval = parse::<Hello>(&inc.d)
                            .map(|h| h.heartbeat_interval)
                            .unwrap_or(30_000);
                        if !heartbeat_started {
                            spawn_heartbeat(reader_out.clone(), seq.clone(), interval);
                            heartbeat_started = true;
                        }
                        // IDENTIFY right after HELLO.
                        let id = Outgoing {
                            op: opcode::IDENTIFY,
                            d: Identify {
                                token: cfg.token.clone(),
                                intents: cfg.intents,
                                properties: Properties::default(),
                            },
                        };
                        let _ = reader_out.send(json_msg(&id));
                        debug!(heartbeat_ms = interval, "HELLO received; identified");
                    }
                    opcode::HEARTBEAT => {
                        // Server asked for an immediate heartbeat.
                        let _ = reader_out.send(json_msg(&Outgoing {
                            op: opcode::HEARTBEAT,
                            d: seq_value(&seq),
                        }));
                    }
                    opcode::HEARTBEAT_ACK => debug!("heartbeat ack"),
                    opcode::RECONNECT | opcode::INVALID_SESSION => {
                        warn!(op = inc.op, "gateway requested reconnect");
                        break;
                    }
                    opcode::DISPATCH => dispatch(&inc, &evt_tx),
                    other => debug!(op = other, "unhandled opcode"),
                }
            }
            let _ = evt_tx.send(GatewayEvent::Disconnected);
        });

        Ok(Self { outgoing: out_tx, events: evt_rx })
    }

    /// Ask the gateway to move our bot into `channel_id`. The LiveKit token then
    /// arrives asynchronously as a [`GatewayEvent::VoiceServer`].
    pub fn join_voice(
        &self,
        guild_id: &str,
        channel_id: &str,
        self_mute: bool,
        self_deaf: bool,
    ) -> Result<()> {
        self.send(&Outgoing {
            op: opcode::VOICE_STATE_UPDATE,
            d: VoiceStateUpdate {
                guild_id: guild_id.to_owned(),
                channel_id: Some(channel_id.to_owned()),
                self_mute,
                self_deaf,
            },
        })
    }

    /// Disconnect the bot from voice in `guild_id`.
    pub fn leave_voice(&self, guild_id: &str) -> Result<()> {
        self.send(&Outgoing {
            op: opcode::VOICE_STATE_UPDATE,
            d: VoiceStateUpdate {
                guild_id: guild_id.to_owned(),
                channel_id: None,
                self_mute: false,
                self_deaf: false,
            },
        })
    }

    /// Await the next gateway event, or `None` once the connection is gone.
    pub async fn next_event(&mut self) -> Option<GatewayEvent> {
        self.events.recv().await
    }

    fn send<T: Serialize>(&self, payload: &T) -> Result<()> {
        self.outgoing.send(json_msg(payload)).context("gateway writer is gone")?;
        Ok(())
    }
}

/// Serialize to a text WebSocket frame. Our own types never fail to serialize.
fn json_msg<T: Serialize>(value: &T) -> Message {
    Message::text(serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string()))
}

/// Deserialize an optional dispatch payload, returning `None` on any mismatch.
fn parse<T: serde::de::DeserializeOwned>(d: &Option<serde_json::Value>) -> Option<T> {
    d.as_ref().and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// Heartbeat `d` is the last sequence number, or null if none seen yet.
fn seq_value(seq: &AtomicU64) -> Option<u64> {
    match seq.load(Ordering::Relaxed) {
        0 => None,
        n => Some(n),
    }
}

/// Send a heartbeat every `interval_ms` until the writer channel closes.
fn spawn_heartbeat(out: mpsc::UnboundedSender<Message>, seq: Arc<AtomicU64>, interval_ms: u64) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(1_000)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let hb = Outgoing { op: opcode::HEARTBEAT, d: seq_value(&seq) };
            if out.send(json_msg(&hb)).is_err() {
                break; // writer gone → connection over
            }
        }
    });
}

/// Turn a DISPATCH frame into a typed [`GatewayEvent`].
fn dispatch(inc: &Incoming, evt: &mpsc::UnboundedSender<GatewayEvent>) {
    match inc.t.as_deref().unwrap_or_default() {
        "READY" => {
            if let Some(r) = parse::<Ready>(&inc.d) {
                let _ = evt.send(GatewayEvent::Ready {
                    session_id: r.session_id,
                    user_id: r.user.map(|u| u.id),
                });
            }
        }
        "VOICE_STATE_UPDATE" => {
            if let Some(v) = parse::<VoiceStateEvent>(&inc.d) {
                let _ = evt.send(GatewayEvent::VoiceState {
                    session_id: v.session_id,
                    guild_id: v.guild_id,
                    channel_id: v.channel_id,
                });
            }
        }
        "VOICE_SERVER_UPDATE" => {
            if let Some(v) = parse::<VoiceServerUpdate>(&inc.d) {
                let _ = evt.send(GatewayEvent::VoiceServer(VoiceServerInfo {
                    endpoint: v.endpoint,
                    token: v.token,
                    guild_id: v.guild_id,
                }));
            } else {
                warn!(raw = ?inc.d, "VOICE_SERVER_UPDATE did not match expected shape");
            }
        }
        other => {
            let _ = evt.send(GatewayEvent::Dispatch { event: other.to_owned() });
        }
    }
}
