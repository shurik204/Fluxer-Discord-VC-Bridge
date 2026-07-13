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

use bridge_core::{mix_into, soft_limit_in_place, AudioFrame, MixStrategy, SourceBuffer, CHANNELS, FRAME_LEN, SAMPLES_PER_CHANNEL, SAMPLE_RATE};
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

/// How a connection delivers the audio it receives.
pub enum Receive {
    /// Mix all participants into one stream (read via [`FluxerVoice::recv_frame`]).
    Mixed { strategy: MixStrategy, jitter_frames: usize },
    /// Forward one frame per participant, tagged with their Fluxer user id, to the
    /// given channel. The caller owns the receiver, so the "listening" role can
    /// move between bots feeding one stable pipe.
    PerSource(mpsc::Sender<(String, AudioFrame)>),
    /// Don't process received audio — publish-only pool bots.
    None,
}

/// A connected Fluxer voice session.
pub struct FluxerVoice {
    /// Frames to publish into Fluxer (audio from the Discord side).
    outgoing: mpsc::Sender<AudioFrame>,
    /// Mixed audio from Fluxer participants (`Receive::Mixed`).
    incoming: Option<mpsc::Receiver<AudioFrame>>,
    /// The LiveKit room; kept alive, and closed explicitly on teardown so the
    /// bot doesn't linger as a ghost participant.
    room: Arc<Room>,
    /// False once the room drops; lets the coordinator check pool-bot health.
    connected: Arc<AtomicBool>,
    /// Count of dropped publish frames (for rate-limited logging).
    dropped: AtomicU64,
}

impl FluxerVoice {
    /// Connect to the LiveKit room and start publishing + mixing.
    ///
    /// `endpoint`/`token` come straight from the gateway's `VOICE_SERVER_UPDATE`.
    /// `own_ids` are the user ids of *our* bots on this side — this bot plus, in
    /// per-user mode, its sibling pool bots and the Bridge. We never read their
    /// tracks: a sibling is just relaying the other platform's audio, so reading it
    /// would decode + forward a copy the loop only drops (wasted work that scales
    /// with the pool size), and reading our own track would be feedback.
    pub async fn connect(
        endpoint: &str,
        token: &str,
        own_ids: Vec<String>,
        receive: Receive,
    ) -> anyhow::Result<Self> {
        let (room, room_events) = Room::connect(endpoint, token, RoomOptions::default()).await?;
        let room = Arc::new(room);
        info!(endpoint, "connected to LiveKit room");

        // ── Publish one track fed by `outgoing` frames ──────────────────────
        // Disable WebRTC's capture DSP. Echo cancellation / noise suppression /
        // auto gain control all assume a live microphone; on already-clean bridged
        // audio they cause artefacts — noise suppression chops the signal
        // ("glitchy"), and AGC rides the level so one speaker ducks under another.
        // We're a relay, so publish the audio exactly as received.
        let source = NativeAudioSource::new(
            AudioSourceOptions {
                echo_cancellation: false,
                noise_suppression: false,
                auto_gain_control: false,
            },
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
                // Disable DTX so our continuous silence is actually transmitted —
                // DTX would suppress silence packets and let the track go idle,
                // defeating the gap-free feed above.
                TrackPublishOptions { source: TrackSource::Microphone, dtx: false, ..Default::default() },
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
        let mut incoming = None;
        match receive {
            Receive::Mixed { strategy, jitter_frames } => {
                let buffers: Buffers = Arc::new(Mutex::new(HashMap::new()));
                spawn_subscriber(room_events, buffers.clone(), jitter_frames, own_ids, connected.clone());
                let (tx, rx) = mpsc::channel::<AudioFrame>(64);
                spawn_mixer(buffers, tx, strategy, connected.clone());
                incoming = Some(rx);
            }
            Receive::PerSource(tx) => {
                spawn_subscriber_per_source(room_events, tx, own_ids, connected.clone());
            }
            Receive::None => spawn_drainer(room_events, connected.clone()),
        }

        Ok(Self {
            outgoing: outgoing_tx,
            incoming,
            room,
            connected,
            dropped: AtomicU64::new(0),
        })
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

    /// Await the next mixed frame (`Receive::Mixed`). Never resolves in other modes.
    pub async fn recv_frame(&mut self) -> Option<AudioFrame> {
        match &mut self.incoming {
            Some(rx) => rx.recv().await,
            None => std::future::pending().await,
        }
    }

    /// Whether the LiveKit room is still connected (for pool-bot health checks).
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }
}

/// One 20 ms frame; the publisher's real-time floor.
const FRAME_TIME: Duration = Duration::from_millis(20);

/// Continuously feed the LiveKit source so the published track never goes idle:
/// real audio when a frame is queued, silence otherwise. An intermittently-fed
/// track makes the receiver's jitter buffer reset on every resume, which delays
/// and clips the start of speech and pops at silence↔speech boundaries. A steady,
/// gap-free stream keeps that buffer warm. `capture_frame` is blocking and paces
/// to real time; the elapsed-time floor guards against a busy-spin if it returns
/// early (e.g. while its own buffer still has room).
fn spawn_publisher(source: NativeAudioSource, mut rx: mpsc::Receiver<AudioFrame>) {
    tokio::spawn(async move {
        loop {
            let start = std::time::Instant::now();
            let mut frame = match rx.try_recv() {
                Ok(frame) => frame,
                Err(mpsc::error::TryRecvError::Empty) => AudioFrame::silence(),
                Err(mpsc::error::TryRecvError::Disconnected) => break,
            };
            // Peak-limit before publishing. This is the only output path without
            // limiting (Songbird soft-clips the Discord side): a single loud
            // speaker relayed by a pool bot, or the summed overflow fallback,
            // could otherwise clip. Transparent to normal speech.
            soft_limit_in_place(&mut frame.samples);
            let lk = LkAudioFrame {
                data: std::borrow::Cow::Borrowed(&frame.samples),
                sample_rate: SAMPLE_RATE,
                num_channels: CHANNELS as u32,
                samples_per_channel: SAMPLES_PER_CHANNEL as u32,
            };
            if let Err(e) = source.capture_frame(&lk).await {
                error!(error = %e, "failed to publish audio frame to Fluxer");
            }
            if let Some(rem) = FRAME_TIME.checked_sub(start.elapsed()) {
                tokio::time::sleep(rem).await;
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
    own_ids: Vec<String>,
    connected: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                RoomEvent::TrackSubscribed { track, publication, participant } => {
                    let RemoteTrack::Audio(audio) = track else { continue };
                    let identity = participant.identity().0;
                    // Skip our own bots' tracks (self, ghost, or a sibling relay) to
                    // avoid feedback and redundant decoding.
                    if is_own_participant(&identity, &own_ids) {
                        debug!(%identity, "skipping own/sibling bot participant");
                        continue;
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

/// Extract the Fluxer user id from a `user_<id>_<name>` LiveKit identity.
fn user_id_from_identity(identity: &str) -> Option<String> {
    identity
        .strip_prefix("user_")
        .and_then(|rest| rest.split_once('_').map(|(id, _)| id.to_string()))
}

/// Whether a participant identity belongs to one of *our* bots (this bot, a ghost
/// of it, or a sibling pool bot / the Bridge). Compares the extracted user id
/// exactly; falls back to a substring test only for identities that don't parse,
/// so a real user id can't be masked by another that contains it as a substring.
fn is_own_participant(identity: &str, own_ids: &[String]) -> bool {
    match user_id_from_identity(identity) {
        Some(id) => own_ids.iter().any(|o| *o == id),
        None => own_ids.iter().any(|o| identity.contains(o)),
    }
}

/// Per-source variant of the subscriber: emit `(user_id, frame)` per participant
/// instead of buffering + mixing. Used by the primary bot in per-user mode.
fn spawn_subscriber_per_source(
    mut events: mpsc::UnboundedReceiver<RoomEvent>,
    tx: mpsc::Sender<(String, AudioFrame)>,
    own_ids: Vec<String>,
    connected: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                RoomEvent::TrackSubscribed { track, participant, .. } => {
                    let RemoteTrack::Audio(audio) = track else { continue };
                    let identity = participant.identity().0;
                    // Don't read our own bots' tracks: a sibling pool bot is only
                    // relaying the other side's audio, so reading it would decode +
                    // forward a copy the loop just drops (waste that grows with the
                    // pool); our own track would be feedback.
                    if is_own_participant(&identity, &own_ids) {
                        continue;
                    }
                    let user = user_id_from_identity(&identity).unwrap_or_else(|| identity.clone());
                    info!(participant = %identity, %user, "per-source: reading participant audio");
                    spawn_track_reader_per_source(audio, user, tx.clone());
                }
                RoomEvent::Disconnected { reason } => {
                    warn!(?reason, "disconnected from LiveKit room");
                    connected.store(false, Ordering::Relaxed);
                    break;
                }
                _ => {}
            }
        }
        connected.store(false, Ordering::Relaxed);
    });
}

/// Re-frame one participant's track to 20 ms frames tagged with `user`.
fn spawn_track_reader_per_source(
    audio: RemoteAudioTrack,
    user: String,
    tx: mpsc::Sender<(String, AudioFrame)>,
) {
    tokio::spawn(async move {
        let mut stream = NativeAudioStream::new(audio.rtc_track(), SAMPLE_RATE as i32, CHANNELS as i32);
        let mut acc: Vec<i16> = Vec::with_capacity(FRAME_LEN * 2);
        while let Some(frame) = stream.next().await {
            acc.extend_from_slice(&frame.data);
            while acc.len() >= FRAME_LEN {
                let chunk: Vec<i16> = acc.drain(..FRAME_LEN).collect();
                let _ = tx.try_send((user.clone(), AudioFrame::from_stereo(&chunk)));
            }
        }
    });
}

/// Publish-only bots still drain room events so the queue doesn't back up, and
/// flip `connected` on disconnect.
fn spawn_drainer(mut events: mpsc::UnboundedReceiver<RoomEvent>, connected: Arc<AtomicBool>) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if let RoomEvent::Disconnected { reason } = event {
                warn!(?reason, "disconnected from LiveKit room (publish-only)");
                break;
            }
        }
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

#[cfg(test)]
mod tests {
    use super::{is_own_participant, user_id_from_identity};

    #[test]
    fn own_participant_matches_by_exact_id_not_substring() {
        let own = vec!["123".to_string(), "999".to_string()];
        // Our own / sibling bot — exact id match.
        assert!(is_own_participant("user_123_alice", &own));
        assert!(is_own_participant("user_999_bridge", &own));
        // A real user whose id merely *contains* one of ours must NOT be skipped.
        assert!(!is_own_participant("user_1234_bob", &own));
        assert!(!is_own_participant("user_9_carol", &own));
        // Unknown participant.
        assert!(!is_own_participant("user_555_dave", &own));
        // Empty set never skips.
        assert!(!is_own_participant("user_123_alice", &[]));
    }

    #[test]
    fn parses_user_id_from_livekit_identity() {
        // Fluxer identities look like `user_<id>_<random>`; we route + exclude by <id>.
        assert_eq!(user_id_from_identity("user_12345_abcdef"), Some("12345".into()));
        // A trailing separator with no suffix still yields the id.
        assert_eq!(user_id_from_identity("user_12345_"), Some("12345".into()));
        // Only the first segment after the prefix is the id; the rest is ignored.
        assert_eq!(user_id_from_identity("user_12345_ab_cd"), Some("12345".into()));
    }

    #[test]
    fn rejects_identities_without_the_expected_shape() {
        assert_eq!(user_id_from_identity("12345"), None); // no `user_` prefix
        assert_eq!(user_id_from_identity("user_12345"), None); // no second separator
        assert_eq!(user_id_from_identity(""), None);
    }
}
