//! Mixing several speakers into one outgoing frame.
//!
//! On each side of the bridge, many people may talk at once (each Discord
//! speaker is a separate SSRC; each Fluxer participant is a separate LiveKit
//! track). The destination only wants **one** stream, so every 20 ms we take
//! one frame per active source and combine them here.
//!
//! Three strategies are provided so you can A/B them on a live channel via
//! `BRIDGE_MIX_STRATEGY` without recompiling. They differ only in how they
//! resolve overlapping speakers:
//!
//! | strategy        | loudness           | clipping        | feel                    |
//! |-----------------|--------------------|-----------------|-------------------------|
//! | `SaturatingSum` | loudest, faithful  | hard at rails   | default                 |
//! | `Average`       | quieter with N     | never           | auto-ducking            |
//! | `SoftClip`      | loud, transparent  | never (limited) | speech stays unity      |

/// How overlapping speakers are combined into one sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum MixStrategy {
    /// Sum all sources, clamping at ±full-scale. Faithful but N loud speakers
    /// can pin to the rails and distort. The default.
    #[default]
    SaturatingSum,
    /// Sum then divide by source count. Never clips, but the channel gets
    /// quieter the more people talk (feels like automatic ducking).
    Average,
    /// Sum then pass through a soft-knee limiter: unity below a threshold
    /// (speech is untouched) and a smooth approach to the ceiling above it, so
    /// it is both loud and clip-free.
    SoftClip,
}

impl MixStrategy {
    /// Parse from a config string; unknown values fall back to the default so a
    /// typo in `.env` never crashes the bridge (it logs and uses the default).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "saturating_sum" | "sum" | "saturating" => Some(Self::SaturatingSum),
            "average" | "avg" | "mean" => Some(Self::Average),
            "soft_clip" | "softclip" | "soft" | "limiter" => Some(Self::SoftClip),
            _ => None,
        }
    }

    /// Canonical config string (round-trips with [`MixStrategy::parse`]).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SaturatingSum => "saturating_sum",
            Self::Average => "average",
            Self::SoftClip => "soft_clip",
        }
    }
}

/// Combine `sources` into `out` using `strategy`. `out` is fully overwritten.
/// Sources may be shorter than `out`; missing samples count as silence.
pub fn mix_into(strategy: MixStrategy, sources: &[&[i16]], out: &mut [i16]) {
    match strategy {
        MixStrategy::SaturatingSum => saturating_sum(sources, out),
        MixStrategy::Average => average(sources, out),
        MixStrategy::SoftClip => soft_clip(sources, out),
    }
}

/// Sum with hard saturation at the i16 rails.
fn saturating_sum(sources: &[&[i16]], out: &mut [i16]) {
    for s in out.iter_mut() {
        *s = 0;
    }
    for src in sources {
        for (o, &x) in out.iter_mut().zip(src.iter()) {
            *o = o.saturating_add(x);
        }
    }
}

/// Mean of all sources (divide by source count). Accumulate in i32 so the sum
/// of many loud speakers can't overflow before the divide.
fn average(sources: &[&[i16]], out: &mut [i16]) {
    let n = sources.len().max(1) as i32;
    for (i, o) in out.iter_mut().enumerate() {
        let mut sum = 0i32;
        for src in sources {
            if let Some(&x) = src.get(i) {
                sum += x as i32;
            }
        }
        *o = (sum / n).clamp(i16::MIN as i32, i16::MAX as i32) as i16;
    }
}

/// Full-scale magnitude used to normalise before the soft knee.
const PEAK: f32 = i16::MAX as f32; // 32767
/// Below this normalised level the limiter is exactly unity (speech is here).
const KNEE: f32 = 0.8;

/// Sum, then apply a soft-knee limiter. Guarantees `|out| < full-scale`, so it
/// never clips or wraps, while leaving anything below the knee untouched.
fn soft_clip(sources: &[&[i16]], out: &mut [i16]) {
    for (i, o) in out.iter_mut().enumerate() {
        let mut sum = 0f32;
        for src in sources {
            if let Some(&x) = src.get(i) {
                sum += x as f32;
            }
        }
        let y = soft_knee(sum / PEAK);
        // `y` is strictly within ±1, but rounding can land on ±PEAK exactly;
        // clamp so the cast can never overflow to the wrong sign.
        *o = (y * PEAK).round().clamp(i16::MIN as f32, i16::MAX as f32) as i16;
    }
}

/// Apply the soft-knee limiter to a buffer **in place** — a transparent peak
/// safety net for a stream that didn't go through [`mix_into`], e.g. a single
/// loud source published without mixing. Unity below the knee (speech is
/// untouched), smooth toward the ceiling above it, so it never clips or wraps.
/// Mirrors the ceiling `SoftClip` guarantees for the mixed path.
pub fn soft_limit_in_place(samples: &mut [i16]) {
    for s in samples.iter_mut() {
        let y = soft_knee(*s as f32 / PEAK);
        *s = (y * PEAK).round().clamp(i16::MIN as f32, i16::MAX as f32) as i16;
    }
}

/// Soft-knee limiter on a normalised sample: identity for `|x| <= KNEE`, then a
/// smooth `tanh` compression toward ±1 that never actually reaches it.
fn soft_knee(x: f32) -> f32 {
    let a = x.abs();
    if a <= KNEE {
        x
    } else {
        let over = (a - KNEE) / (1.0 - KNEE);
        (KNEE + (1.0 - KNEE) * over.tanh()).copysign(x)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Strategy-agnostic invariants ────────────────────────────────────────
    #[test]
    fn no_sources_yields_silence_for_every_strategy() {
        for st in [MixStrategy::SaturatingSum, MixStrategy::Average, MixStrategy::SoftClip] {
            let mut out = [123i16; 8];
            mix_into(st, &[], &mut out);
            assert_eq!(out, [0; 8], "{st:?} should zero output");
        }
    }

    #[test]
    fn single_quiet_source_passes_through_for_every_strategy() {
        // Speech-level samples must survive intact under all three.
        let a = [1000i16, -2000, 3000, -4000];
        for st in [MixStrategy::SaturatingSum, MixStrategy::Average, MixStrategy::SoftClip] {
            let mut out = [0i16; 4];
            mix_into(st, &[&a], &mut out);
            for (got, want) in out.iter().zip(a.iter()) {
                assert!((got - want).abs() <= 1, "{st:?}: {got} vs {want}");
            }
        }
    }

    // ── Saturating sum ──────────────────────────────────────────────────────
    #[test]
    fn sum_adds_and_saturates() {
        let a = [100i16, i16::MAX, -50];
        let b = [200i16, 100, -60];
        let mut out = [0i16; 3];
        mix_into(MixStrategy::SaturatingSum, &[&a, &b], &mut out);
        assert_eq!(out, [300, i16::MAX, -110]);
    }

    // ── Average ─────────────────────────────────────────────────────────────
    #[test]
    fn average_halves_two_equal_sources() {
        let a = [1000i16, -2000];
        let b = [3000i16, -1000];
        let mut out = [0i16; 2];
        mix_into(MixStrategy::Average, &[&a, &b], &mut out);
        assert_eq!(out, [2000, -1500]); // (1000+3000)/2, (-2000-1000)/2
    }

    #[test]
    fn average_never_exceeds_loudest_possible() {
        let a = [i16::MAX, i16::MIN];
        let b = [i16::MAX, i16::MIN];
        let mut out = [0i16; 2];
        mix_into(MixStrategy::Average, &[&a, &b], &mut out);
        assert_eq!(out, [i16::MAX, i16::MIN]); // avg of two identical = itself
    }

    // ── Soft clip ───────────────────────────────────────────────────────────
    #[test]
    fn soft_clip_limits_loud_sum_without_wrapping() {
        // Two full-scale sources sum to 2×; must stay positive and below rails.
        let a = [i16::MAX; 4];
        let b = [i16::MAX; 4];
        let mut out = [0i16; 4];
        mix_into(MixStrategy::SoftClip, &[&a, &b], &mut out);
        for &s in &out {
            assert!(s > 0, "must not wrap negative, got {s}");
            assert!(s > 30_000, "should still be loud (limited near ceiling), got {s}");
        }
    }

    #[test]
    fn soft_limit_is_transparent_below_knee_and_tames_peaks() {
        // Speech-level samples (well below the 0.8 knee) pass through untouched.
        let mut s = [1000i16, -2000, 5000, -8000];
        let before = s;
        soft_limit_in_place(&mut s);
        assert_eq!(s, before, "below-knee samples must be unchanged");

        // A near-full-scale peak is compressed below the rails, sign preserved.
        let mut loud = [i16::MAX, i16::MIN, 31000, -31000];
        soft_limit_in_place(&mut loud);
        assert!(loud[0] > 0 && loud[0] < i16::MAX, "positive peak tamed: {}", loud[0]);
        assert!(loud[1] < 0 && loud[1] > i16::MIN, "negative peak tamed: {}", loud[1]);
        assert!(loud[2] > 0 && loud[2] < 31000);
        assert!(loud[3] < 0 && loud[3] > -31000);
    }

    #[test]
    fn strategy_string_round_trips() {
        for st in [MixStrategy::SaturatingSum, MixStrategy::Average, MixStrategy::SoftClip] {
            assert_eq!(MixStrategy::parse(st.as_str()), Some(st));
        }
        assert_eq!(MixStrategy::parse("AVG"), Some(MixStrategy::Average));
        assert_eq!(MixStrategy::parse("nonsense"), None);
        assert_eq!(MixStrategy::default(), MixStrategy::SaturatingSum);
    }
}
