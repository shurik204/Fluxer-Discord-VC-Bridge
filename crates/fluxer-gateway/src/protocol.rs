//! Gateway wire types.
//!
//! Fluxer's gateway is **Discord-wire-compatible**, so these opcodes, intents,
//! and payload shapes follow Discord's documented gateway protocol. The exact
//! field names on Fluxer's voice events are unconfirmed (its docs are still
//! stubs), so the client logs raw payloads during the Phase-0 spike to verify
//! them against reality. Anything that doesn't deserialize is skipped, not fatal.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Gateway opcodes (the `op` field of every frame).
pub mod opcode {
    pub const DISPATCH: u8 = 0;
    pub const HEARTBEAT: u8 = 1;
    pub const IDENTIFY: u8 = 2;
    pub const VOICE_STATE_UPDATE: u8 = 4;
    pub const RESUME: u8 = 6;
    pub const RECONNECT: u8 = 7;
    pub const INVALID_SESSION: u8 = 9;
    pub const HELLO: u8 = 10;
    pub const HEARTBEAT_ACK: u8 = 11;
}

/// Gateway intents (bitflags). Voice needs guild context + voice states.
pub mod intents {
    pub const GUILDS: u64 = 1 << 0;
    pub const GUILD_VOICE_STATES: u64 = 1 << 7;
    /// The minimal set for a voice bridge.
    pub const DEFAULT: u64 = GUILDS | GUILD_VOICE_STATES;
}

/// A frame received from the gateway. `d`/`s`/`t` are optional per opcode.
#[derive(Debug, Deserialize)]
pub struct Incoming {
    pub op: u8,
    #[serde(default)]
    pub d: Option<Value>,
    #[serde(default)]
    pub s: Option<u64>,
    #[serde(default)]
    pub t: Option<String>,
}

/// A frame we send: opcode plus its data payload.
#[derive(Debug, Serialize)]
pub struct Outgoing<T: Serialize> {
    pub op: u8,
    pub d: T,
}

/// IDENTIFY (op 2) data.
#[derive(Debug, Serialize)]
pub struct Identify {
    pub token: String,
    pub intents: u64,
    pub properties: Properties,
}

/// Client properties sent in IDENTIFY. Discord requires the three keys.
#[derive(Debug, Serialize)]
pub struct Properties {
    pub os: String,
    pub browser: String,
    pub device: String,
}

impl Default for Properties {
    fn default() -> Self {
        Self {
            os: std::env::consts::OS.to_string(),
            browser: "fluxer-bridge".to_string(),
            device: "fluxer-bridge".to_string(),
        }
    }
}

/// VOICE_STATE_UPDATE (op 4) data — sent to join (channel set) or leave (null).
#[derive(Debug, Serialize)]
pub struct VoiceStateUpdate {
    pub guild_id: String,
    pub channel_id: Option<String>,
    pub self_mute: bool,
    pub self_deaf: bool,
}

/// HELLO (op 10) data.
#[derive(Debug, Deserialize)]
pub struct Hello {
    pub heartbeat_interval: u64,
}

/// READY dispatch — carries the gateway session id and the bot's own user.
#[derive(Debug, Deserialize)]
pub struct Ready {
    pub session_id: String,
    #[serde(default)]
    pub user: Option<ReadyUser>,
}

/// The `user` object inside READY; we only need the bot's id (for Discord's
/// voice `ConnectionInfo`).
#[derive(Debug, Deserialize)]
pub struct ReadyUser {
    pub id: String,
}

/// VOICE_STATE_UPDATE dispatch — our own state, carrying `session_id`.
#[derive(Debug, Deserialize)]
pub struct VoiceStateEvent {
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub guild_id: Option<String>,
    #[serde(default)]
    pub channel_id: Option<String>,
    #[serde(default)]
    pub user_id: Option<String>,
}

/// GUILD_CREATE dispatch — the initial snapshot of a guild: its channels and
/// who is currently in each voice channel.
#[derive(Debug, Deserialize)]
pub struct GuildCreate {
    pub id: String,
    #[serde(default)]
    pub channels: Vec<GuildChannel>,
    #[serde(default)]
    pub voice_states: Vec<VoiceStateEntry>,
}

/// A channel inside a guild. We only care about voice channels and their names.
#[derive(Debug, Deserialize)]
pub struct GuildChannel {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(rename = "type", default)]
    pub kind: u8,
}

impl GuildChannel {
    /// Discord channel types: 2 = guild voice, 13 = stage voice.
    pub fn is_voice(&self) -> bool {
        self.kind == 2 || self.kind == 13
    }
}

/// One entry of `GUILD_CREATE.voice_states`: a user currently in a voice channel.
#[derive(Debug, Deserialize)]
pub struct VoiceStateEntry {
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub channel_id: Option<String>,
}

/// VOICE_SERVER_UPDATE dispatch — the prize: a LiveKit `endpoint` + `token`.
#[derive(Debug, Deserialize)]
pub struct VoiceServerUpdate {
    pub token: String,
    #[serde(default)]
    pub guild_id: Option<String>,
    /// LiveKit `wss://` URL. Optional because Discord may send null first.
    #[serde(default)]
    pub endpoint: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identify_serializes_to_discord_shape() {
        let msg = Outgoing {
            op: opcode::IDENTIFY,
            d: Identify {
                token: "secret".into(),
                intents: intents::DEFAULT,
                properties: Properties {
                    os: "windows".into(),
                    browser: "b".into(),
                    device: "d".into(),
                },
            },
        };
        let v: Value = serde_json::to_value(&msg).unwrap();
        assert_eq!(v["op"], 2);
        assert_eq!(v["d"]["token"], "secret");
        assert_eq!(v["d"]["intents"], 129); // GUILDS | GUILD_VOICE_STATES
        assert_eq!(v["d"]["properties"]["os"], "windows");
    }

    #[test]
    fn voice_state_update_join_and_leave() {
        let join = Outgoing {
            op: opcode::VOICE_STATE_UPDATE,
            d: VoiceStateUpdate {
                guild_id: "g".into(),
                channel_id: Some("c".into()),
                self_mute: false,
                self_deaf: true,
            },
        };
        let v = serde_json::to_value(&join).unwrap();
        assert_eq!(v["op"], 4);
        assert_eq!(v["d"]["channel_id"], "c");
        assert_eq!(v["d"]["self_deaf"], true);

        // Leaving is the same op with channel_id = null.
        let leave = VoiceStateUpdate {
            guild_id: "g".into(),
            channel_id: None,
            self_mute: false,
            self_deaf: false,
        };
        assert!(serde_json::to_value(&leave).unwrap()["channel_id"].is_null());
    }

    #[test]
    fn parses_hello_and_voice_server_update() {
        let hello: Hello =
            serde_json::from_str(r#"{"heartbeat_interval":41250}"#).unwrap();
        assert_eq!(hello.heartbeat_interval, 41250);

        let vsu: VoiceServerUpdate = serde_json::from_str(
            r#"{"token":"lk.jwt.abc","guild_id":"123","endpoint":"wss://rtc.fluxer.app"}"#,
        )
        .unwrap();
        assert_eq!(vsu.token, "lk.jwt.abc");
        assert_eq!(vsu.endpoint.as_deref(), Some("wss://rtc.fluxer.app"));
    }

    #[test]
    fn incoming_tolerates_missing_optional_fields() {
        // A bare HELLO has no `s` or `t`.
        let inc: Incoming = serde_json::from_str(r#"{"op":10,"d":{"heartbeat_interval":1000}}"#).unwrap();
        assert_eq!(inc.op, 10);
        assert!(inc.s.is_none());
        assert!(inc.t.is_none());
    }
}
