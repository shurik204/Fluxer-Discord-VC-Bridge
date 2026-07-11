//! Phase-0 spike: prove a Fluxer **bot** can see voice channels and obtain a
//! LiveKit voice token.
//!
//! ```text
//! cargo run -p fluxer-gateway --example spike
//! ```
//!
//! It connects, prints the guild's voice channels and their occupancy, joins the
//! configured channel, and prints the `VOICE_SERVER_UPDATE` (LiveKit endpoint +
//! token) — confirming both the discovery data and the token shape.
//!
//! Needs: FLUXER_GATEWAY_URL, FLUXER_BOT_TOKEN, FLUXER_GUILD_ID,
//! FLUXER_VOICE_CHANNEL_ID.

use fluxer_gateway::{Gateway, GatewayConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,fluxer_gateway=debug".into()),
        )
        .init();

    let url = env("FLUXER_GATEWAY_URL")?;
    let token = env("FLUXER_BOT_TOKEN")?;
    let guild = env("FLUXER_GUILD_ID")?;
    let channel = env("FLUXER_VOICE_CHANNEL_ID")?;

    let gw = Gateway::connect(GatewayConfig::new(url, token)).await?;
    println!("connected — waiting for the guild snapshot…");
    gw.wait_ready().await;

    println!("\nVoice channels in guild {guild}:");
    for ch in gw.voice_channels(&guild) {
        println!("  {:<24} {} human(s)  [id {}]", ch.name, ch.humans, ch.id);
    }

    println!("\njoining channel {channel}…");
    match gw.join_and_get_server(&guild, &channel).await {
        Ok(voice) => {
            println!("\n★ VOICE_SERVER_UPDATE — the LiveKit handoff ★");
            println!("  endpoint   : {}", voice.endpoint);
            println!("  session_id : {:?}", voice.session_id);
            println!("  token      : {} chars (starts {}…)", voice.token.len(),
                &voice.token.chars().take(12).collect::<String>());
        }
        Err(e) => println!("join failed: {e:#}"),
    }
    Ok(())
}

fn env(key: &str) -> anyhow::Result<String> {
    std::env::var(key)
        .map_err(|_| anyhow::anyhow!("missing {key} — set it in .env (see .env.example)"))
}
