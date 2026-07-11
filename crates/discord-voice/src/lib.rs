//! The Discord voice **media leg**, via [Songbird].
//!
//! Given a Discord `ConnectionInfo` (endpoint/token/session/ids obtained from a
//! Discord-compatible gateway — the same `fluxer-gateway` client, pointed at
//! Discord), this connects Songbird's voice driver and bridges PCM both ways in
//! the canonical 20 ms / 48 kHz / stereo frame:
//!
//! * **Inbound** — Songbird decodes every speaker to PCM and fires `VoiceTick`
//!   every 20 ms with all speakers synchronised; we mix them there and expose
//!   the result via [`DiscordVoice::recv_frame`].
//! * **Outbound** — [`DiscordVoice::send_frame`] feeds a live PCM stream that
//!   Songbird plays into the channel (the mixed Fluxer audio).
//!
//! [Songbird]: https://docs.rs/songbird

use std::io::{Read, Seek, SeekFrom};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bridge_core::{mix_into, AudioFrame, MixStrategy, CHANNELS, FRAME_LEN, SAMPLE_RATE};
use songbird::{
    driver::{DecodeConfig, DecodeMode, Driver},
    events::{CoreEvent, Event, EventContext, EventHandler, TrackEvent},
    id::{ChannelId, GuildId, UserId},
    input::{Input, RawAdapter},
    Config, ConnectionInfo,
};
use symphonia_core::io::MediaSource;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// A connected Discord voice session.
pub struct DiscordVoice {
    /// Kept alive so the connection and playback stay up; dropping it leaves.
    _driver: Driver,
    /// Frames to play into Discord (the mixed audio from the Fluxer side).
    outgoing: flume::Sender<AudioFrame>,
    /// Mixed audio from Discord speakers (to publish into Fluxer).
    incoming: mpsc::Receiver<AudioFrame>,
    /// Count of dropped playback frames (for rate-limited logging).
    dropped: AtomicU64,
}

impl DiscordVoice {
    /// Connect using the values a gateway hands back for a Discord voice join.
    /// `guild_id`/`channel_id`/`user_id` are the raw Discord snowflakes.
    pub async fn connect(
        endpoint: &str,
        token: &str,
        session_id: &str,
        guild_id: u64,
        channel_id: u64,
        user_id: u64,
        strategy: MixStrategy,
    ) -> anyhow::Result<Self> {
        let info = ConnectionInfo {
            channel_id: ChannelId(nonzero(channel_id, "channel_id")?),
            endpoint: endpoint.to_string(),
            guild_id: GuildId(nonzero(guild_id, "guild_id")?),
            session_id: session_id.to_string(),
            token: token.to_string(),
            user_id: UserId(nonzero(user_id, "user_id")?),
        };

        // Fully decode incoming Opus to PCM so we can mix it.
        // Decode Opus → PCM. DecodeConfig defaults to 48 kHz stereo (our format).
        let mut driver =
            Driver::new(Config::default().decode_mode(DecodeMode::Decode(DecodeConfig::default())));

        // Inbound: mix all speakers on every 20 ms VoiceTick.
        let (in_tx, in_rx) = mpsc::channel::<AudioFrame>(64);
        driver.add_global_event(
            Event::Core(CoreEvent::VoiceTick),
            VoiceMixer { tx: in_tx, strategy },
        );
        // Surface why a playback track ends/errors (diagnostics).
        driver.add_global_event(Event::Track(TrackEvent::Error), TrackDiag);
        driver.add_global_event(Event::Track(TrackEvent::End), TrackDiag);

        driver
            .connect(info)
            .await
            .map_err(|e| anyhow::anyhow!("Discord voice connect failed: {e}"))?;
        info!(channel_id, "connected to Discord voice");

        // Outbound: play a never-ending live PCM stream fed by `outgoing`.
        let (out_tx, out_rx) = flume::bounded::<AudioFrame>(64);
        let input: Input =
            RawAdapter::new(PcmSource::new(out_rx), SAMPLE_RATE, CHANNELS as u32).into();
        driver.play_input(input);
        info!("playing bridge audio into Discord");

        Ok(Self { _driver: driver, outgoing: out_tx, incoming: in_rx, dropped: AtomicU64::new(0) })
    }

    /// Queue a frame to play into Discord (drops it if playback has fallen behind).
    pub fn send_frame(&self, frame: AudioFrame) {
        if self.outgoing.try_send(frame).is_err() {
            let n = self.dropped.fetch_add(1, Ordering::Relaxed);
            if n % 250 == 0 {
                warn!(dropped_total = n + 1, "discord playback queue full (playback track may have failed)");
            }
        }
    }

    /// Await the next mixed frame from Discord speakers.
    pub async fn recv_frame(&mut self) -> Option<AudioFrame> {
        self.incoming.recv().await
    }
}

fn nonzero(v: u64, what: &str) -> anyhow::Result<NonZeroU64> {
    NonZeroU64::new(v).ok_or_else(|| anyhow::anyhow!("{what} must be non-zero"))
}

/// Mixes all speaking users each 20 ms tick and forwards one frame.
struct VoiceMixer {
    tx: mpsc::Sender<AudioFrame>,
    strategy: MixStrategy,
}

#[async_trait]
impl EventHandler for VoiceMixer {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::VoiceTick(tick) = ctx {
            let frames: Vec<AudioFrame> = tick
                .speaking
                .values()
                .filter_map(|d| d.decoded_voice.as_ref())
                .map(|pcm| {
                    // Songbird decodes to 48 kHz stereo (1920 interleaved); guard anyway.
                    if pcm.len() >= FRAME_LEN {
                        AudioFrame::from_stereo(pcm)
                    } else {
                        AudioFrame::from_mono(pcm)
                    }
                })
                .collect();

            if !frames.is_empty() {
                let slices: Vec<&[i16]> = frames.iter().map(|f| f.samples.as_slice()).collect();
                let mut out = AudioFrame::silence();
                mix_into(self.strategy, &slices, &mut out.samples);
                let _ = self.tx.try_send(out); // drop under backpressure
            }
        }
        None
    }
}

/// Logs when the playback track ends or errors, so failures aren't silent.
struct TrackDiag;

#[async_trait]
impl EventHandler for TrackDiag {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::Track(list) = ctx {
            for (state, _handle) in *list {
                warn!(mode = ?state.playing, "discord playback track ended/errored");
            }
        }
        None
    }
}

/// A [`MediaSource`] that turns queued 20 ms frames into the interleaved **f32**
/// PCM byte stream `RawAdapter` expects. Never blocks and never ends while the
/// bridge runs: it emits silence when the queue is empty so playback stays live,
/// and only signals EOF once the sender is dropped.
struct PcmSource {
    rx: flume::Receiver<AudioFrame>,
    /// f32-LE bytes not yet handed to the reader.
    leftover: Vec<u8>,
}

impl PcmSource {
    fn new(rx: flume::Receiver<AudioFrame>) -> Self {
        Self { rx, leftover: Vec::new() }
    }

    /// Refill `leftover`. Returns false only when the sender is gone (EOF).
    fn refill(&mut self) -> bool {
        match self.rx.try_recv() {
            Ok(frame) => {
                self.leftover.clear();
                self.leftover.reserve(FRAME_LEN * 4);
                for &s in &frame.samples {
                    self.leftover.extend_from_slice(&(s as f32 / 32768.0).to_le_bytes());
                }
                true
            }
            // Nothing queued → a frame of silence keeps the stream flowing.
            Err(flume::TryRecvError::Empty) => {
                self.leftover = vec![0u8; FRAME_LEN * 4];
                true
            }
            Err(flume::TryRecvError::Disconnected) => false,
        }
    }
}

impl Read for PcmSource {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.leftover.is_empty() && !self.refill() {
            return Ok(0); // EOF: bridge is shutting down
        }
        let n = buf.len().min(self.leftover.len());
        buf[..n].copy_from_slice(&self.leftover[..n]);
        self.leftover.drain(..n);
        Ok(n)
    }
}

impl Seek for PcmSource {
    fn seek(&mut self, _: SeekFrom) -> std::io::Result<u64> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

impl MediaSource for PcmSource {
    fn is_seekable(&self) -> bool {
        false
    }
    fn byte_len(&self) -> Option<u64> {
        None // unknown-length live stream
    }
}

impl Drop for DiscordVoice {
    fn drop(&mut self) {
        debug!("DiscordVoice dropped; leaving voice");
    }
}
