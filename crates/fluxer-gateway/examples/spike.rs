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
//! Needs: FLUXER_HOST, FLUXER_BOT_TOKEN, FLUXER_GUILD_ID,
//! FLUXER_VOICE_CHANNEL_ID.

use fluxer_gateway::{FluxerEndpoints, Gateway, GatewayConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,fluxer_gateway=debug".into()),
        )
        .init();

    let endpoints = FluxerEndpoints::discover(&env("FLUXER_HOST")?).await?;
    let token = env("FLUXER_BOT_TOKEN")?;
    let guild = env("FLUXER_GUILD_ID")?;
    // Optional: a specific channel to join; otherwise we pick the first discovered.
    let wanted = std::env::var("FLUXER_VOICE_CHANNEL_ID").ok().filter(|s| !s.is_empty());

    let gw = Gateway::connect(GatewayConfig::new(endpoints.gateway, token)).await?;
    println!("connected — waiting for the guild snapshot…");
    gw.wait_ready().await;

    let channels = gw.voice_channels(&guild);
    println!("\nVoice channels in guild {guild}:");
    if channels.is_empty() {
        println!("  (none — check FLUXER_GUILD_ID, that the bot is in this server, and intents)");
    }
    for ch in &channels {
        println!("  {:<24} {} human(s)  [id {}]", ch.name, ch.humans, ch.id);
    }

    let channel = wanted.or_else(|| channels.first().map(|c| c.id.clone()));
    match channel {
        Some(ch) => {
            println!("\njoining channel {ch}…");
            match gw.join_and_get_server(&guild, &ch).await {
                Ok(voice) => {
                    println!("\n★ VOICE_SERVER_UPDATE — the LiveKit handoff ★");
                    println!("  endpoint   : {}", voice.endpoint);
                    println!("  session_id : {:?}", voice.session_id);
                    println!("  token      : {} chars (starts {}…)", voice.token.len(),
                        &voice.token.chars().take(12).collect::<String>());
                }
                Err(e) => println!("join failed: {e:#}"),
            }
        }
        None => println!("\nno voice channels to test a join (discovery above still confirms the connection)"),
    }
    Ok(())
}

fn env(key: &str) -> anyhow::Result<String> {
    std::env::var(key)
        .map_err(|_| anyhow::anyhow!("missing {key} — set it in .env (see .env.example)"))
}
