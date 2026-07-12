//! A per-source jitter buffer.
//!
//! Audio arrives from the network in bursts and with uneven timing, but the
//! bridge consumes it on a steady 20 ms clock. Each remote source (one Discord
//! SSRC, or one LiveKit participant track) gets its own [`SourceBuffer`]: frames
//! are `push`ed as they arrive and `pull`ed once per tick.
//!
//! To smooth jitter, the buffer **prebuffers** a small cushion before it starts
//! yielding audio, and re-prebuffers after an underrun. Depth trades latency
//! against robustness: deeper = more delay but survives bigger network hiccups.

use crate::audio::AudioFrame;
use std::collections::VecDeque;

/// Ring buffer of decoded frames for a single speaker.
pub struct SourceBuffer {
    queue: VecDeque<AudioFrame>,
    /// Cushion (in frames) to accumulate before playback starts.
    target: usize,
    /// Hard cap on queued frames; bounds latency and memory under overrun.
    max: usize,
    /// False while (re)building the prebuffer cushion.
    playing: bool,
}

impl SourceBuffer {
    /// Create a buffer that prebuffers `target_frames` (e.g. 2–3 → 40–60 ms of
    /// cushion) before it begins yielding audio.
    pub fn new(target_frames: usize) -> Self {
        let target = target_frames.max(1);
        Self { queue: VecDeque::with_capacity(target * 4), target, max: target * 4, playing: false }
    }

    /// Enqueue a freshly-decoded frame. Oldest frames are dropped past `max` so
    /// a slow consumer or a burst can't grow latency without bound.
    pub fn push(&mut self, frame: AudioFrame) {
        self.queue.push_back(frame);
        while self.queue.len() > self.max {
            self.queue.pop_front();
        }
        if self.queue.len() >= self.target {
            self.playing = true;
        }
    }

    /// Number of frames currently queued (for logging/metrics).
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether no frames are queued.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Whether the buffer has passed prebuffering and is actively yielding.
    pub fn is_playing(&self) -> bool {
        self.playing
    }

    /// Pull exactly one frame for this tick. Always returns a full frame.
    pub fn pull(&mut self) -> AudioFrame {
        if self.playing {
            if let Some(frame) = self.queue.pop_front() {
                return frame;
            }
            // Ran dry while playing → underrun.
            self.playing = false;
        }

        // Either still prebuffering, or we just underran.
        // ── DECISION POINT (yours to shape) ─────────────────────────────────
        // What should a source emit when it has no frame ready?
        //   • silence (default) — safe, but the boundary can click.
        //   • hold / fade the last frame — smoother; keep a `last: AudioFrame`
        //     field, update it on each real pull, and return a fading copy here.
        //   • comfort noise — most natural under lossy links, most work.
        // TODO(you): choose the underrun behaviour.
        AudioFrame::silence()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tone(v: i16) -> AudioFrame {
        AudioFrame::from_stereo(&[v; crate::audio::FRAME_LEN])
    }

    #[test]
    fn prebuffers_before_playing() {
        let mut b = SourceBuffer::new(2);
        b.push(tone(10));
        // Only one frame queued, target is two → still prebuffering.
        assert!(!b.is_playing());
        assert!(b.pull().is_silent());
        b.push(tone(20));
        assert!(b.is_playing());
    }

    #[test]
    fn yields_frames_fifo_once_playing() {
        let mut b = SourceBuffer::new(2);
        b.push(tone(10));
        b.push(tone(20));
        assert_eq!(b.pull(), tone(10));
        assert_eq!(b.pull(), tone(20));
    }

    #[test]
    fn underrun_returns_silence_and_reprebuffers() {
        let mut b = SourceBuffer::new(1);
        b.push(tone(10));
        assert_eq!(b.pull(), tone(10)); // drains the single frame
        assert!(b.pull().is_silent()); // underrun → silence
        assert!(!b.is_playing()); // and back to prebuffering
    }

    #[test]
    fn caps_queue_to_bound_latency() {
        let mut b = SourceBuffer::new(2); // max = 8
        for i in 0..20 {
            b.push(tone(i));
        }
        assert!(b.len() <= 8);
        // Oldest were dropped: first pulled frame is not tone(0).
        assert_ne!(b.pull(), tone(0));
    }
}
