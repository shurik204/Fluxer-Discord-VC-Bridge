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

use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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

/// How a connection delivers the audio it receives.
pub enum Receive {
    /// Mix all speakers into one stream (read via [`DiscordVoice::recv_frame`]).
    Mixed(MixStrategy),
    /// Forward one frame per speaker, tagged with the Discord user id, to the given
    /// channel. The caller owns the receiver, so the "listening" role can move
    /// between bots feeding one stable pipe.
    PerSource(mpsc::Sender<(String, AudioFrame)>),
    /// Don't receive at all — playback-only pool bots.
    None,
}

/// A connected Discord voice session.
pub struct DiscordVoice {
    /// Kept alive so the connection and playback stay up; dropping it leaves.
    _driver: Driver,
    /// Frames to play into Discord (audio from the Fluxer side).
    outgoing: flume::Sender<AudioFrame>,
    /// Mixed audio from Discord speakers (`Receive::Mixed`).
    incoming: Option<mpsc::Receiver<AudioFrame>>,
    /// False once Songbird's driver disconnects; lets the coordinator drop dead
    /// pool bots. Flips back to true if the driver reconnects.
    connected: Arc<AtomicBool>,
    /// Count of dropped playback frames (for rate-limited logging).
    dropped: AtomicU64,
}

impl DiscordVoice {
    /// Connect using the values a gateway hands back for a Discord voice join.
    /// `guild_id`/`channel_id`/`user_id` are the raw Discord snowflakes.
    ///
    /// `own_ids` are the user ids of *our* bots in this channel (this bot plus, in
    /// per-user mode, its sibling pool bots and the Bridge). A `PerSource` receiver
    /// skips forwarding their audio: a sibling that's playing the other side's
    /// audio would otherwise be re-forwarded as a "speaker" the loop only drops.
    pub async fn connect(
        endpoint: &str,
        token: &str,
        session_id: &str,
        guild_id: u64,
        channel_id: u64,
        user_id: u64,
        own_ids: Vec<String>,
        receive: Receive,
    ) -> anyhow::Result<Self> {
        let info = ConnectionInfo {
            channel_id: ChannelId(nonzero(channel_id, "channel_id")?),
            endpoint: endpoint.to_string(),
            guild_id: GuildId(nonzero(guild_id, "guild_id")?),
            session_id: session_id.to_string(),
            token: token.to_string(),
            user_id: UserId(nonzero(user_id, "user_id")?),
        };

        // Decode Opus → PCM. DecodeConfig defaults to 48 kHz stereo (our format).
        let mut driver =
            Driver::new(Config::default().decode_mode(DecodeMode::Decode(DecodeConfig::default())));

        // Inbound: set up receive per the requested mode.
        let mut incoming = None;
        match receive {
            Receive::Mixed(strategy) => {
                let (tx, rx) = mpsc::channel::<AudioFrame>(64);
                driver.add_global_event(Event::Core(CoreEvent::VoiceTick), VoiceMixer { tx, strategy });
                incoming = Some(rx);
            }
            Receive::PerSource(tx) => {
                let ssrc_map: Arc<Mutex<HashMap<u32, u64>>> = Arc::new(Mutex::new(HashMap::new()));
                // Our own bots' user ids, so we don't re-forward a sibling's relayed
                // audio (it'd be dropped downstream anyway — save the work).
                let own_ids: HashSet<u64> = own_ids.iter().filter_map(|s| s.parse().ok()).collect();
                driver.add_global_event(
                    Event::Core(CoreEvent::SpeakingStateUpdate),
                    SsrcMap(ssrc_map.clone()),
                );
                driver.add_global_event(
                    Event::Core(CoreEvent::VoiceTick),
                    PerSourceReceiver {
                        tx,
                        ssrc_map,
                        own_ids,
                        undecoded: AtomicU64::new(0),
                        dropped: AtomicU64::new(0),
                    },
                );
            }
            Receive::None => {}
        }
        // Surface why a playback track ends/errors (diagnostics).
        driver.add_global_event(Event::Track(TrackEvent::Error), TrackDiag);
        driver.add_global_event(Event::Track(TrackEvent::End), TrackDiag);

        // Track driver connection health so pool bots that drop can be reclaimed.
        let connected = Arc::new(AtomicBool::new(true));
        driver.add_global_event(Event::Core(CoreEvent::DriverConnect), ConnMonitor(connected.clone()));
        driver.add_global_event(Event::Core(CoreEvent::DriverReconnect), ConnMonitor(connected.clone()));
        driver.add_global_event(Event::Core(CoreEvent::DriverDisconnect), ConnMonitor(connected.clone()));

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

        Ok(Self {
            _driver: driver,
            outgoing: out_tx,
            incoming,
            connected,
            dropped: AtomicU64::new(0),
        })
    }

    /// Whether Songbird's voice driver is currently connected (for pool-bot
    /// health checks).
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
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

    /// Await the next mixed frame (`Receive::Mixed`). Never resolves in other modes.
    pub async fn recv_frame(&mut self) -> Option<AudioFrame> {
        match &mut self.incoming {
            Some(rx) => rx.recv().await,
            None => std::future::pending().await,
        }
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

/// Tracks the SSRC → Discord user-id mapping from speaking-state updates, so
/// per-source frames can be tagged with who is speaking.
struct SsrcMap(Arc<Mutex<HashMap<u32, u64>>>);

#[async_trait]
impl EventHandler for SsrcMap {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::SpeakingStateUpdate(s) = ctx {
            if let Some(uid) = s.user_id {
                self.0.lock().unwrap().insert(s.ssrc, uid.0);
            }
        }
        None
    }
}

/// Emits one frame per speaking user each tick, tagged with the user id (or
/// `ssrc:<n>` until it's mapped), for per-user routing.
struct PerSourceReceiver {
    tx: mpsc::Sender<(String, AudioFrame)>,
    ssrc_map: Arc<Mutex<HashMap<u32, u64>>>,
    /// Our own bots' user ids; their audio is skipped (a sibling relay we'd only
    /// drop downstream). Unmapped SSRCs still forward and are filtered by user id.
    own_ids: HashSet<u64>,
    /// Speakers who transmitted but whose frame couldn't be decoded (packet loss
    /// or E2EE/DAVE we can't decrypt) — a receive-side loss.
    undecoded: AtomicU64,
    /// Frames dropped because the forward channel was full (the loop fell behind).
    dropped: AtomicU64,
}

#[async_trait]
impl EventHandler for PerSourceReceiver {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::VoiceTick(tick) = ctx {
            let map = self.ssrc_map.lock().unwrap();
            for (ssrc, data) in &tick.speaking {
                let uid = map.get(ssrc).copied();
                // Skip our own bots (a sibling relaying the other side's audio):
                // decoding + forwarding it just to drop it downstream is wasted work
                // that scales with the pool size. Checked before decode.
                if uid.is_some_and(|u| self.own_ids.contains(&u)) {
                    continue;
                }
                let Some(pcm) = &data.decoded_voice else {
                    // In `speaking` (a packet arrived) but no PCM — decode failed.
                    let n = self.undecoded.fetch_add(1, Ordering::Relaxed);
                    if n % 250 == 0 {
                        warn!(undecoded_total = n + 1, ssrc, "discord: speaker transmitting but frame not decoded (packet loss or E2EE/DAVE)");
                    }
                    continue;
                };
                let frame = if pcm.len() >= FRAME_LEN {
                    AudioFrame::from_stereo(pcm)
                } else {
                    AudioFrame::from_mono(pcm)
                };
                let user = uid.map(|u| u.to_string()).unwrap_or_else(|| format!("ssrc:{ssrc}"));
                if self.tx.try_send((user, frame)).is_err() {
                    let n = self.dropped.fetch_add(1, Ordering::Relaxed);
                    if n % 250 == 0 {
                        warn!(dropped_total = n + 1, "discord per-source forward queue full — dropping");
                    }
                }
            }
        }
        None
    }
}

/// Tracks Songbird driver connection state into a shared flag, so the
/// coordinator can detect and reclaim a pool bot whose voice connection dropped.
struct ConnMonitor(Arc<AtomicBool>);

#[async_trait]
impl EventHandler for ConnMonitor {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        match ctx {
            EventContext::DriverConnect(_) | EventContext::DriverReconnect(_) => {
                self.0.store(true, Ordering::Relaxed);
            }
            EventContext::DriverDisconnect(_) => {
                self.0.store(false, Ordering::Relaxed);
                warn!("Discord voice driver disconnected");
            }
            _ => {}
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

/// Prebuffer this many 20 ms frames before playback starts (and again after an
/// underrun) so uneven frame-arrival timing doesn't insert silence gaps mid-word.
/// This is the playback jitter buffer the per-source path relies on; without it,
/// a single late frame makes Songbird read silence then the frame — audible as a
/// warbling, unsteady relay. ~60 ms of cushion.
const PLAYBACK_PREBUFFER: usize = 3;
/// Drop the oldest queued frames past this depth so clock drift / bursts can't
/// grow playback latency without bound (~240 ms).
const PLAYBACK_MAX_DEPTH: usize = 12;

/// A [`MediaSource`] that turns queued 20 ms frames into the interleaved **f32**
/// PCM byte stream `RawAdapter` expects, with a small jitter buffer so playback is
/// steady. Never blocks and never ends while the bridge runs (silence keeps the
/// stream flowing); only signals EOF once the sender is dropped.
struct PcmSource {
    rx: flume::Receiver<AudioFrame>,
    /// f32-LE bytes not yet handed to the reader.
    leftover: Vec<u8>,
    /// False while (re)building the prebuffer cushion after start or an underrun.
    playing: bool,
}

impl PcmSource {
    fn new(rx: flume::Receiver<AudioFrame>) -> Self {
        Self { rx, leftover: Vec::new(), playing: false }
    }

    fn load_silence(&mut self) {
        self.leftover = vec![0u8; FRAME_LEN * 4];
    }

    /// Refill `leftover`. Returns false only when the sender is gone (EOF).
    fn refill(&mut self) -> bool {
        // Bound latency: if the queue got too deep (a burst, or slow clock drift),
        // drop the oldest frames rather than let playback fall behind.
        while self.rx.len() > PLAYBACK_MAX_DEPTH {
            let _ = self.rx.try_recv();
        }
        // Hold at silence until a cushion has built up, so jittery arrivals don't
        // immediately underrun.
        if !self.playing {
            if self.rx.len() < PLAYBACK_PREBUFFER {
                self.load_silence();
                return true;
            }
            self.playing = true;
        }
        match self.rx.try_recv() {
            Ok(frame) => {
                self.leftover.clear();
                self.leftover.reserve(FRAME_LEN * 4);
                for &s in &frame.samples {
                    self.leftover.extend_from_slice(&(s as f32 / 32768.0).to_le_bytes());
                }
                true
            }
            // Ran dry → play silence and rebuild the cushion before resuming.
            Err(flume::TryRecvError::Empty) => {
                self.playing = false;
                self.load_silence();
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
