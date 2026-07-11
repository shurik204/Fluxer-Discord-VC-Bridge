//! Phase-0 spike: prove a Fluxer **bot** can obtain a LiveKit voice token.
//!
//! Run it once you have real credentials in `.env`:
//!
//! ```text
//! cargo run -p fluxer-gateway --example spike
//! ```
//!
//! It connects to the Fluxer gateway, joins the configured voice channel, and
//! prints what comes back — most importantly the `VOICE_SERVER_UPDATE` with the
//! LiveKit `endpoint` and `token`. That confirms the exact payload shape before
//! we build the media leg on top of it.
//!
//! Needs: FLUXER_GATEWAY_URL, FLUXER_BOT_TOKEN, FLUXER_GUILD_ID,
//! FLUXER_VOICE_CHANNEL_ID.

use fluxer_gateway::{Gateway, GatewayConfig, GatewayEvent};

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

    let mut gw = Gateway::connect(GatewayConfig::new(url, token)).await?;
    println!("connected — waiting for READY, then joining voice…");

    let mut joined = false;
    while let Some(ev) = gw.next_event().await {
        match ev {
            GatewayEvent::Ready { session_id, .. } => {
                println!("READY (session {session_id}); requesting voice join…");
                gw.join_voice(&guild, &channel, false, false)?;
                joined = true;
            }
            GatewayEvent::VoiceState { session_id, channel_id, .. } => {
                println!("VOICE_STATE_UPDATE: session={session_id:?} channel={channel_id:?}");
            }
            GatewayEvent::VoiceServer(info) => {
                println!("\n★ VOICE_SERVER_UPDATE — the LiveKit handoff ★");
                println!("  endpoint : {:?}", info.endpoint);
                println!("  guild_id : {:?}", info.guild_id);
                println!("  token    : {} chars (JWT starts {}…)", info.token.len(),
                    &info.token.chars().take(12).collect::<String>());
                println!("\nThis is the endpoint+token the media leg will feed to the LiveKit SDK.");
                break;
            }
            GatewayEvent::Dispatch { event } => tracing::debug!(%event, "other dispatch"),
            GatewayEvent::Disconnected => {
                println!("disconnected before we got a voice server — check token/intents");
                break;
            }
        }
    }
    if !joined {
        println!("never reached READY — the gateway URL or token is likely wrong");
    }
    Ok(())
}

fn env(key: &str) -> anyhow::Result<String> {
    std::env::var(key)
        .map_err(|_| anyhow::anyhow!("missing {key} — set it in .env (see .env.example)"))
}
