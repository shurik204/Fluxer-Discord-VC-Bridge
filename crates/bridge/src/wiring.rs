//! The audio pump: once both media legs are connected, cross their frames.

use anyhow::Result;
use discord_voice::DiscordVoice;
use fluxer_voice::FluxerVoice;
use tracing::warn;

/// Holds the two connected media legs and pumps audio between them.
pub struct Session {
    discord: DiscordVoice,
    fluxer: FluxerVoice,
}

impl Session {
    pub fn new(discord: DiscordVoice, fluxer: FluxerVoice) -> Self {
        Self { discord, fluxer }
    }

    /// Pump audio both ways until one side's stream ends. Dropping the returned
    /// future (e.g. via `JoinHandle::abort`) tears down both legs.
    pub async fn run(mut self) -> Result<()> {
        let discord = &mut self.discord;
        let fluxer = &mut self.fluxer;
        loop {
            tokio::select! {
                from_discord = discord.recv_frame() => match from_discord {
                    Some(frame) => fluxer.send_frame(frame).await,
                    None => { warn!(side = "discord", "voice stream ended"); break; }
                },
                from_fluxer = fluxer.recv_frame() => match from_fluxer {
                    Some(frame) => discord.send_frame(frame),
                    None => { warn!(side = "fluxer", "voice stream ended"); break; }
                },
            }
        }
        Ok(())
    }
}
