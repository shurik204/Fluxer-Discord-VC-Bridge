//! Pure audio core for the Discord ⇆ Fluxer voice bridge.
//!
//! Both voice stacks the bridge connects to (Discord via Songbird, Fluxer via
//! LiveKit) hand us **decoded PCM** at their edges. This crate defines the one
//! canonical format that PCM is normalised to — 48 kHz, stereo, interleaved
//! `i16`, in 20 ms frames — plus the two pieces of real-time plumbing that sit
//! between the edges:
//!
//! * [`mixer`] — combine several speakers' frames into one outgoing frame.
//! * [`jitter`] — a per-source ring buffer that absorbs network arrival jitter
//!   and always yields a full frame on demand.
//!
//! Nothing here does I/O, so all of it is exercised by fast unit tests.

pub mod audio;
pub mod jitter;
pub mod mixer;

pub use audio::{AudioFrame, CHANNELS, FRAME_LEN, FRAME_MS, SAMPLES_PER_CHANNEL, SAMPLE_RATE};
pub use jitter::SourceBuffer;
pub use mixer::{mix_into, soft_limit_in_place, MixStrategy};
