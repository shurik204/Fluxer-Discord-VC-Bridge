//! The Fluxer voice **media leg**.
//!
//! Given the LiveKit `endpoint` + `token` obtained from the gateway
//! (`fluxer-gateway`), this connects to the LiveKit room and bridges PCM in both
//! directions using the bridge's canonical 20 ms / 48 kHz / stereo frame:
//!
//! * **Outbound** — [`FluxerVoice::send_frame`] pushes a frame (the mixed
//!   Discord audio) into a single published LiveKit track that Fluxer users hear.
//! * **Inbound** — every remote participant's audio is re-framed, buffered, and
//!   mixed on a 20 ms tick; [`FluxerVoice::recv_frame`] yields that mix (to play
//!   into Discord).
//!
//! We never subscribe to our own track, so there is no feedback path.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bridge_core::{mix_into, AudioFrame, MixStrategy, SourceBuffer, CHANNELS, FRAME_LEN, SAMPLES_PER_CHANNEL, SAMPLE_RATE};
use futures_util::StreamExt;
use livekit::options::TrackPublishOptions;
use livekit::prelude::*;
use livekit::webrtc::audio_source::native::NativeAudioSource;
use livekit::webrtc::audio_source::RtcAudioSource;
use livekit::webrtc::audio_stream::native::NativeAudioStream;
use livekit::webrtc::prelude::{AudioFrame as LkAudioFrame, AudioSourceOptions};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Per-track jitter buffers, keyed by track SID, shared between the reader tasks
/// (which push) and the mix task (which pulls).
type Buffers = Arc<Mutex<HashMap<String, SourceBuffer>>>;

/// A connected Fluxer voice session.
pub struct FluxerVoice {
    /// Frames to publish into Fluxer (the mixed audio from the Discord side).
    outgoing: mpsc::Sender<AudioFrame>,
    /// Mixed audio coming from Fluxer participants (to play into Discord).
    incoming: mpsc::Receiver<AudioFrame>,
    /// The LiveKit room; kept alive, and closed explicitly on teardown so the
    /// bot doesn't linger as a ghost participant.
    room: Arc<Room>,
    /// Count of dropped publish frames (for rate-limited logging).
    dropped: AtomicU64,
}

impl FluxerVoice {
    /// Connect to the LiveKit room and start publishing + mixing.
    ///
    /// `endpoint`/`token` come straight from the gateway's `VOICE_SERVER_UPDATE`.
    /// `bot_user_id` (the bot's own id) lets us ignore our own/ghost participants.
    pub async fn connect(
        endpoint: &str,
        token: &str,
        strategy: MixStrategy,
        jitter_frames: usize,
        bot_user_id: Option<String>,
    ) -> anyhow::Result<Self> {
        let (room, room_events) = Room::connect(endpoint, token, RoomOptions::default()).await?;
        let room = Arc::new(room);
        info!(endpoint, "connected to LiveKit room");

        // ── Publish one track fed by `outgoing` frames ──────────────────────
        let source = NativeAudioSource::new(
            AudioSourceOptions::default(),
            SAMPLE_RATE,
            CHANNELS as u32,
            100, // internal queue (ms)
        );
        let track = LocalAudioTrack::create_audio_track(
            "bridge-discord",
            RtcAudioSource::Native(source.clone()),
        );
        room.local_participant()
            .publish_track(
                LocalTrack::Audio(track),
                TrackPublishOptions { source: TrackSource::Microphone, ..Default::default() },
            )
            .await?;
        info!("published bridge audio track to Fluxer");

        let (outgoing_tx, outgoing_rx) = mpsc::channel::<AudioFrame>(64);
        spawn_publisher(source, outgoing_rx);

        // ── Subscribe: re-frame + buffer + mix on a 20 ms tick ──────────────
        // `connected` flips to false if the room drops, which stops the mixer so
        // `recv_frame` returns None and the coordinator tears the bridge down
        // (and reconnects) instead of publishing into a dead room.
        let connected = Arc::new(AtomicBool::new(true));
        let buffers: Buffers = Arc::new(Mutex::new(HashMap::new()));
        spawn_subscriber(room_events, buffers.clone(), jitter_frames, bot_user_id, connected.clone());

        let (incoming_tx, incoming_rx) = mpsc::channel::<AudioFrame>(64);
        spawn_mixer(buffers, incoming_tx, strategy, connected);

        Ok(Self { outgoing: outgoing_tx, incoming: incoming_rx, room, dropped: AtomicU64::new(0) })
    }

    /// Set this bot's display name in the LiveKit room. Used by pool bots to
    /// appear as the remote user they represent.
    pub async fn set_name(&self, name: impl Into<String>) -> anyhow::Result<()> {
        self.room.local_participant().set_name(name.into()).await?;
        Ok(())
    }

    /// Cleanly disconnect from the LiveKit room. Without this, dropping the room
    /// can leave the bot as a lingering ("ghost") participant in the channel.
    pub async fn close(&self) {
        if let Err(e) = self.room.close().await {
            warn!(error = %e, "error closing LiveKit room");
        } else {
            info!("left Fluxer voice (LiveKit room closed)");
        }
    }

    /// Queue a frame to publish into Fluxer. Drops the frame (with a warning) if
    /// the publisher has fallen behind, rather than blocking the caller.
    pub async fn send_frame(&self, frame: AudioFrame) {
        if self.outgoing.try_send(frame).is_err() {
            let n = self.dropped.fetch_add(1, Ordering::Relaxed);
            if n % 250 == 0 {
                warn!(dropped_total = n + 1, "fluxer publish queue full — dropping frames");
            }
        }
    }

    /// Await the next mixed frame from Fluxer participants.
    pub async fn recv_frame(&mut self) -> Option<AudioFrame> {
        self.incoming.recv().await
    }
}

/// Push outgoing frames into the LiveKit source as fast as they arrive.
fn spawn_publisher(source: NativeAudioSource, mut rx: mpsc::Receiver<AudioFrame>) {
    tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            let lk = LkAudioFrame {
                data: std::borrow::Cow::Borrowed(&frame.samples),
                sample_rate: SAMPLE_RATE,
                num_channels: CHANNELS as u32,
                samples_per_channel: SAMPLES_PER_CHANNEL as u32,
            };
            if let Err(e) = source.capture_frame(&lk).await {
                error!(error = %e, "failed to publish audio frame to Fluxer");
            }
        }
        debug!("publisher task ended (outgoing channel closed)");
    });
}

/// Handle track subscribe/unsubscribe, spawning a reader per remote audio track.
fn spawn_subscriber(
    mut events: mpsc::UnboundedReceiver<RoomEvent>,
    buffers: Buffers,
    jitter_frames: usize,
    bot_user_id: Option<String>,
    connected: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                RoomEvent::TrackSubscribed { track, publication, participant } => {
                    let RemoteTrack::Audio(audio) = track else { continue };
                    let identity = participant.identity().0;
                    // Ignore our own/ghost participants (LiveKit identity embeds
                    // the user id as `user_<id>_<name>`) to avoid feedback.
                    if let Some(bot) = &bot_user_id {
                        if identity.contains(bot) {
                            debug!(%identity, "skipping own/ghost participant");
                            continue;
                        }
                    }
                    let key = publication.sid().to_string();
                    info!(participant = %identity, sid = %key, "subscribed to audio track");
                    buffers.lock().unwrap().insert(key.clone(), SourceBuffer::new(jitter_frames));
                    spawn_track_reader(audio, key, buffers.clone());
                }
                RoomEvent::TrackUnsubscribed { publication, .. } => {
                    let key = publication.sid().to_string();
                    buffers.lock().unwrap().remove(&key);
                    debug!(sid = %key, "unsubscribed audio track");
                }
                RoomEvent::Disconnected { reason } => {
                    warn!(?reason, "disconnected from LiveKit room");
                    connected.store(false, Ordering::Relaxed);
                    break;
                }
                _ => {}
            }
        }
        // Event stream ended (e.g. room closed) → make sure the mixer stops too.
        connected.store(false, Ordering::Relaxed);
    });
}

/// Read one track's PCM, re-chunk to 20 ms frames, push into its jitter buffer.
fn spawn_track_reader(audio: RemoteAudioTrack, key: String, buffers: Buffers) {
    tokio::spawn(async move {
        // Ask LiveKit for exactly our canonical format so no resampling is needed.
        let mut stream = NativeAudioStream::new(audio.rtc_track(), SAMPLE_RATE as i32, CHANNELS as i32);
        let mut acc: Vec<i16> = Vec::with_capacity(FRAME_LEN * 2);
        while let Some(frame) = stream.next().await {
            acc.extend_from_slice(&frame.data);
            while acc.len() >= FRAME_LEN {
                let chunk: Vec<i16> = acc.drain(..FRAME_LEN).collect();
                let af = AudioFrame::from_stereo(&chunk);
                match buffers.lock().unwrap().get_mut(&key) {
                    Some(buf) => buf.push(af),
                    None => return, // track was removed; stop reading
                }
            }
        }
        buffers.lock().unwrap().remove(&key);
        debug!(sid = %key, "track reader ended");
    });
}

/// Every 20 ms, pull one frame per active source and mix them into `incoming`.
/// Stops once `connected` goes false (room dropped), which closes `incoming`.
fn spawn_mixer(
    buffers: Buffers,
    tx: mpsc::Sender<AudioFrame>,
    strategy: MixStrategy,
    connected: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(20));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            if !connected.load(Ordering::Relaxed) {
                debug!("room disconnected — stopping mixer");
                break;
            }
            let frames: Vec<AudioFrame> = {
                let mut map = buffers.lock().unwrap();
                map.values_mut().map(|b| b.pull()).collect()
            };
            let slices: Vec<&[i16]> = frames.iter().map(|f| f.samples.as_slice()).collect();
            let mut out = AudioFrame::silence();
            mix_into(strategy, &slices, &mut out.samples);
            if tx.send(out).await.is_err() {
                break; // consumer gone
            }
        }
    });
}
