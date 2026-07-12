// Wired into the pool registry in a later increment.
#![allow(dead_code)]
//! Setting a bot's guild nickname over REST — the mechanism behind per-user
//! identity. Both Discord and Fluxer render voice-participant names from
//! guild-member data, and both expose the same Discord-compatible endpoint.
//! (LiveKit's participant rename is blocked by Fluxer, so we go via the member.)

use anyhow::{Context, Result};

/// Discord REST base.
pub const DISCORD_API: &str = "https://discord.com/api/v10";
/// Fluxer REST base.
pub const FLUXER_API: &str = "https://api.fluxer.app/v1";

/// PATCH a bot's nickname in a guild. `user_id` is the bot's own id (Discord also
/// accepts `@me`). Rate-limited by the platform, so call it on assignment — not
/// per frame. Verified against Fluxer live (HTTP 200; the name showed in voice).
pub async fn set_nickname(
    client: &reqwest::Client,
    api_base: &str,
    token: &str,
    guild: &str,
    user_id: &str,
    nick: &str,
) -> Result<()> {
    let resp = client
        .patch(format!("{api_base}/guilds/{guild}/members/{user_id}"))
        .header("Authorization", format!("Bot {token}"))
        .json(&serde_json::json!({ "nick": nick }))
        .send()
        .await
        .context("sending nickname request")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("set nickname failed: HTTP {status}: {body}");
    }
    Ok(())
}

/// Fetch a user's display name (`global_name`/`display_name` if set, else
/// `username`) via `GET /users/{id}`. No privileged intent needed.
pub async fn fetch_username(
    client: &reqwest::Client,
    api_base: &str,
    token: &str,
    user_id: &str,
) -> Result<String> {
    let resp = client
        .get(format!("{api_base}/users/{user_id}"))
        .header("Authorization", format!("Bot {token}"))
        .send()
        .await
        .context("fetching user")?;
    if !resp.status().is_success() {
        anyhow::bail!("fetch user failed: HTTP {}", resp.status());
    }
    let v: serde_json::Value = resp.json().await.context("parsing user")?;
    let name = ["global_name", "display_name", "username"]
        .iter()
        .find_map(|k| v.get(*k).and_then(|x| x.as_str()).filter(|s| !s.is_empty()))
        .unwrap_or("user")
        .to_string();
    Ok(name)
}
