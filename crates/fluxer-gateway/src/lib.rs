//! A minimal, Discord-wire-compatible gateway client for Fluxer.
//!
//! Its one job in the bridge: log in as a bot, move into a voice channel, and
//! surface the **LiveKit `endpoint` + `token`** that Fluxer returns via
//! `VOICE_SERVER_UPDATE`. The media leg (connecting to the LiveKit room) lives
//! in the separate `fluxer-voice` crate so this stays free of native deps.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use fluxer_gateway::{Gateway, GatewayConfig, GatewayEvent};
//! let mut gw = Gateway::connect(GatewayConfig::new("wss://gateway.fluxer.app", "TOKEN")).await?;
//! gw.join_voice("guild_id", "channel_id", false, false)?;
//! while let Some(ev) = gw.next_event().await {
//!     if let GatewayEvent::VoiceServer(info) = ev {
//!         println!("LiveKit endpoint = {:?}", info.endpoint);
//!         break;
//!     }
//! }
//! # Ok(()) }
//! ```

mod client;
pub mod protocol;

pub use client::{Gateway, GatewayConfig, GatewayEvent, VoiceServerInfo};
