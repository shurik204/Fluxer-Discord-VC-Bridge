//! The bridge's canonical audio format and format-conversion helpers.
//!
//! Everything that crosses between the two voice stacks is normalised to this
//! one shape so the mixer never has to reason about sample rate or channel
//! count. Discord voice is already 48 kHz stereo; LiveKit frames are up/down
//! mixed into it at the edge.

/// Samples per second, per channel. Both Discord and LiveKit use 48 kHz.
pub const SAMPLE_RATE: u32 = 48_000;

/// Channel count of the canonical format (stereo, interleaved L,R,L,R…).
pub const CHANNELS: usize = 2;

/// Frame duration in milliseconds. Both stacks tick in 20 ms packets.
pub const FRAME_MS: usize = 20;

/// Samples **per channel** in one frame: 48_000 × 20 / 1000 = 960.
pub const SAMPLES_PER_CHANNEL: usize = SAMPLE_RATE as usize * FRAME_MS / 1000;

/// Total interleaved samples in one stereo frame: 960 × 2 = 1920.
pub const FRAME_LEN: usize = SAMPLES_PER_CHANNEL * CHANNELS;

/// One 20 ms stereo frame of interleaved `i16` PCM — the atomic unit of audio
/// that moves through the bridge.
#[derive(Clone, PartialEq, Eq)]
pub struct AudioFrame {
    /// Interleaved L,R,L,R… samples, always exactly [`FRAME_LEN`] long.
    pub samples: [i16; FRAME_LEN],
}

impl AudioFrame {
    /// A frame of digital silence.
    pub fn silence() -> Self {
        Self { samples: [0; FRAME_LEN] }
    }

    /// Build a frame from an interleaved-stereo slice, padding with silence if
    /// it is short and truncating if it is long. Real SDK callbacks rarely hand
    /// you exactly 1920 samples, so this is the safe ingest path.
    pub fn from_stereo(src: &[i16]) -> Self {
        let mut f = Self::silence();
        let n = src.len().min(FRAME_LEN);
        f.samples[..n].copy_from_slice(&src[..n]);
        f
    }

    /// Build a stereo frame from a **mono** slice by duplicating each sample to
    /// both channels. Extra input is dropped, missing input is silence.
    pub fn from_mono(src: &[i16]) -> Self {
        let mut f = Self::silence();
        let n = src.len().min(SAMPLES_PER_CHANNEL);
        for (i, &s) in src[..n].iter().enumerate() {
            f.samples[i * 2] = s;
            f.samples[i * 2 + 1] = s;
        }
        f
    }

    /// True if every sample is zero. Used to skip publishing pure silence.
    pub fn is_silent(&self) -> bool {
        self.samples.iter().all(|&s| s == 0)
    }

    /// Root-mean-square level (0..=32768-ish), handy for logging which sources
    /// actually carry signal when debugging a one-directional bridge.
    pub fn rms(&self) -> f32 {
        let sum: f64 = self.samples.iter().map(|&s| (s as f64) * (s as f64)).sum();
        (sum / FRAME_LEN as f64).sqrt() as f32
    }
}

impl std::fmt::Debug for AudioFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The full 1920-element array is useless in logs; summarise instead.
        write!(f, "AudioFrame {{ len: {}, rms: {:.1} }}", FRAME_LEN, self.rms())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_geometry_is_20ms_stereo_48k() {
        assert_eq!(SAMPLES_PER_CHANNEL, 960);
        assert_eq!(FRAME_LEN, 1920);
    }

    #[test]
    fn silence_is_silent() {
        assert!(AudioFrame::silence().is_silent());
        assert_eq!(AudioFrame::silence().rms(), 0.0);
    }

    #[test]
    fn from_stereo_pads_short_input() {
        let f = AudioFrame::from_stereo(&[100, -100]);
        assert_eq!(f.samples[0], 100);
        assert_eq!(f.samples[1], -100);
        assert_eq!(f.samples[2], 0); // padded
    }

    #[test]
    fn from_stereo_truncates_long_input() {
        let long = vec![7i16; FRAME_LEN + 500];
        let f = AudioFrame::from_stereo(&long);
        assert_eq!(f.samples.len(), FRAME_LEN);
        assert!(f.samples.iter().all(|&s| s == 7));
    }

    #[test]
    fn from_mono_duplicates_into_both_channels() {
        let f = AudioFrame::from_mono(&[500, -250]);
        assert_eq!(f.samples[0], 500); // L
        assert_eq!(f.samples[1], 500); // R
        assert_eq!(f.samples[2], -250);
        assert_eq!(f.samples[3], -250);
    }
}
