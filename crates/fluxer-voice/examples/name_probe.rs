//! Step 1b probe: does Fluxer display a LiveKit participant's `set_name`?
//!
//! Connects a single **pool** bot to a Fluxer voice channel, renames its
//! participant, and publishes a soft 440 Hz tone. Join the same channel as a
//! human and check whether the bot shows up under the set name (not its account
//! name). This gates the whole per-user identity feature.
//!
//! ```text
//! cargo run -p fluxer-voice --example name_probe
//! ```
//!
//! Needs, in `.env`: FLUXER_GATEWAY_URL, FLUXER_GUILD_ID, and a pool bot token
//! FLUXER_POOL_TOKEN_1 (that bot must be in the server with Connect/Speak).
//! Optionally FLUXER_VOICE_CHANNEL_ID; otherwise the first voice channel is used.

use std::time::Duration;

use bridge_core::{AudioFrame, MixStrategy, SAMPLES_PER_CHANNEL, SAMPLE_RATE};
use fluxer_gateway::{Gateway, GatewayConfig};
use fluxer_voice::FluxerVoice;

const DISPLAY_NAME: &str = "Alice (bridge test)";

fn main() -> anyhow::Result<()> {
    // LiveKit/WebRTC need a large stack (Windows main thread is only 1 MB).
    std::thread::Builder::new()
        .name("name-probe".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(run)
        .expect("spawn thread")
        .join()
        .expect("thread panicked")
}

fn run() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,fluxer_voice=debug".into()),
        )
        .init();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(16 * 1024 * 1024)
        .build()?;
    rt.block_on(probe())
}

async fn probe() -> anyhow::Result<()> {
    let url = env("FLUXER_GATEWAY_URL")?;
    let token = env("FLUXER_POOL_TOKEN_1")?;
    let guild = env("FLUXER_GUILD_ID")?;
    let wanted = std::env::var("FLUXER_VOICE_CHANNEL_ID").ok().filter(|s| !s.is_empty());

    // 1. Log the pool bot into the gateway and find the channel.
    let gw = Gateway::connect(GatewayConfig::new(url, token)).await?;
    gw.wait_ready().await;
    let channel = wanted
        .or_else(|| gw.voice_channels(&guild).into_iter().next().map(|c| c.id))
        .ok_or_else(|| anyhow::anyhow!("no voice channel found (check FLUXER_GUILD_ID / bot membership)"))?;
    println!("joining channel {channel} as pool bot…");

    // 2. Join voice → LiveKit token, connect the media leg.
    let voice = gw.join_and_get_server(&guild, &channel).await?;
    let fluxer = FluxerVoice::connect(&voice.endpoint, &voice.token, MixStrategy::default(), 2, None).await?;

    // 3. Rename the participant — the thing we're testing.
    fluxer.set_name(DISPLAY_NAME).await?;
    println!("\n★ set participant name to \"{DISPLAY_NAME}\".");
    println!("  → Open Fluxer, join this voice channel, and check the bot's name.");
    println!("  → If it shows \"{DISPLAY_NAME}\", per-user naming works. Ctrl-C to stop.\n");

    // 4. Publish a soft tone for a while so it's visibly + audibly present.
    let mut phase = 0.0f32;
    let mut ticker = tokio::time::interval(Duration::from_millis(20));
    for _ in 0..(30 * 50) {
        // ~30 seconds
        ticker.tick().await;
        fluxer.send_frame(tone(&mut phase, 440.0, 3000.0)).await;
    }

    fluxer.close().await;
    Ok(())
}

/// One 20 ms stereo frame of a sine wave, advancing `phase`.
fn tone(phase: &mut f32, freq: f32, amp: f32) -> AudioFrame {
    let mut f = AudioFrame::silence();
    let step = 2.0 * std::f32::consts::PI * freq / SAMPLE_RATE as f32;
    for i in 0..SAMPLES_PER_CHANNEL {
        let s = (amp * phase.sin()) as i16;
        f.samples[i * 2] = s;
        f.samples[i * 2 + 1] = s;
        *phase += step;
        if *phase > std::f32::consts::TAU {
            *phase -= std::f32::consts::TAU;
        }
    }
    f
}

fn env(key: &str) -> anyhow::Result<String> {
    std::env::var(key)
        .map_err(|_| anyhow::anyhow!("missing {key} — set it in .env"))
}
