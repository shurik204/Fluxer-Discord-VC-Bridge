//! Dressing a pool bot up as a remote user over REST — the mechanism behind
//! per-user identity. Both Discord and Fluxer render voice-participant names
//! from guild-member data, and both expose the same Discord-compatible
//! endpoints. (LiveKit's participant rename is blocked by Fluxer, so we go via
//! the member.) Nicknames use the explicit-id member route (verified on both);
//! avatars require the `@me` route and are best-effort.

use anyhow::{Context, Result};
use base64::Engine as _;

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

/// A remote user's display name and (optional) avatar hash — what we need to
/// dress a pool bot up as them.
pub struct UserProfile {
    pub name: String,
    /// Avatar hash (build a CDN url from it); `None` if they use a default.
    pub avatar_hash: Option<String>,
}

/// Fetch a user's profile via `GET /users/{id}` (display name +
/// avatar hash). No privileged intent needed.
pub async fn fetch_user_profile(
    client: &reqwest::Client,
    api_base: &str,
    token: &str,
    user_id: &str,
) -> Result<UserProfile> {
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
    let avatar_hash = v
        .get("avatar")
        .and_then(|a| a.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    Ok(UserProfile { name, avatar_hash })
}

/// Avatar CDN base for a REST API base. Fluxer's CDN host is a best guess (its
/// dev API is undocumented) — a wrong guess just means the avatar is skipped.
fn cdn_base_for(api_base: &str) -> &'static str {
    if api_base.contains("fluxer") {
        "https://cdn.fluxer.app"
    } else {
        "https://cdn.discordapp.com"
    }
}

/// Best-effort: copy `user_id`'s avatar from their home platform's CDN onto the
/// pool bot's own **per-guild** avatar. Only `PATCH /guilds/{guild}/members/@me`
/// accepts `avatar` (Discord bots support this as of 2025-09; Fluxer is
/// attempted and tolerated if unsupported). Rate-limited, so call on assignment.
pub async fn set_guild_avatar_from(
    client: &reqwest::Client,
    source_api: &str,
    target_api: &str,
    target_token: &str,
    guild: &str,
    user_id: &str,
    avatar_hash: &str,
) -> Result<()> {
    let url = format!("{}/avatars/{user_id}/{avatar_hash}.png?size=128", cdn_base_for(source_api));
    let bytes = client
        .get(&url)
        .send()
        .await
        .context("fetching avatar image")?
        .error_for_status()
        .context("avatar image status")?
        .bytes()
        .await
        .context("reading avatar image")?;
    let data_uri =
        format!("data:image/png;base64,{}", base64::engine::general_purpose::STANDARD.encode(&bytes));

    let resp = client
        .patch(format!("{target_api}/guilds/{guild}/members/@me"))
        .header("Authorization", format!("Bot {target_token}"))
        .json(&serde_json::json!({ "avatar": data_uri }))
        .send()
        .await
        .context("sending avatar request")?;
    if !resp.status().is_success() {
        anyhow::bail!("set avatar failed: HTTP {}", resp.status());
    }
    Ok(())
}
