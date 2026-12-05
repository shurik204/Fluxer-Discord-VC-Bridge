//! A minimal, Discord-wire-compatible gateway client for Fluxer.
//!
//! Its one job in the bridge: log in as a bot, move into a voice channel, and
//! surface the **LiveKit `endpoint` + `token`** that Fluxer returns via
//! `VOICE_SERVER_UPDATE`. The media leg (connecting to the LiveKit room) lives
//! in the separate `fluxer-voice` crate so this stays free of native deps.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use fluxer_gateway::{FluxerEndpoints, Gateway, GatewayConfig};
//! let endpoints = FluxerEndpoints::discover("fluxer.com").await?;
//! let gw = Gateway::connect(GatewayConfig::new(endpoints.gateway, "TOKEN")).await?;
//! gw.wait_ready().await; // channels are now known
//! for ch in gw.voice_channels("guild_id") {
//!     println!("{} has {} humans", ch.name, ch.humans);
//! }
//! let voice = gw.join_and_get_server("guild_id", "channel_id").await?;
//! println!("LiveKit endpoint = {}", voice.endpoint);
//! # Ok(()) }
//! ```

mod client;
mod discovery;
pub mod protocol;

pub use client::{ChannelOccupancy, Gateway, GatewayConfig, VoiceConnect};
pub use discovery::FluxerEndpoints;
