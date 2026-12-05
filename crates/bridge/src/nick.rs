//! Dressing a pool bot up as a remote user over REST — the mechanism behind
//! per-user identity. Both Discord and Fluxer render voice-participant names
//! from guild-member data, and both expose the same Discord-compatible
//! endpoints. (LiveKit's participant rename is blocked by Fluxer, so we go via
//! the member.) Nicknames use the explicit-id member route (verified on both);
//! avatars require the `@me` route and are best-effort.

use std::{borrow::Cow, io::Cursor};

use anyhow::{Context, Result};
use base64::Engine as _;
use image::codecs::gif::{GifDecoder, GifEncoder, Repeat};
use image::codecs::webp::WebPDecoder;
use image::metadata::LoopCount;
use image::{AnimationDecoder, DynamicImage, ImageFormat};
use reqwest::{header::CONTENT_TYPE, StatusCode};

/// Discord REST base.
pub const DISCORD_API: &str = "https://discord.com/api/v10";

#[derive(Clone)]
pub enum AvatarSource {
    Discord,
    Fluxer(String),
}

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

/// Best-effort: copy `user_id`'s avatar from their home platform's CDN onto the
/// pool bot's own **per-guild** avatar. Only `PATCH /guilds/{guild}/members/@me`
/// accepts `avatar` (Discord bots support this as of 2025-09; Fluxer is
/// attempted and tolerated if unsupported). Rate-limited, so call on assignment.
pub async fn set_guild_avatar_from(
    client: &reqwest::Client,
    source: &AvatarSource,
    target_api: &str,
    target_token: &str,
    guild: &str,
    user_id: &str,
    avatar_hash: &str,
) -> Result<()> {
    let (media, extension) = match source {
        AvatarSource::Discord => ("https://cdn.discordapp.com", "png"),
        AvatarSource::Fluxer(media) => (media.as_str(), "webp"),
    };
    let url = format!("{media}/avatars/{user_id}/{avatar_hash}.{extension}?size=128");
    let response = client
        .get(&url)
        .send()
        .await
        .context("fetching avatar image")?
        .error_for_status()
        .context("avatar image status")?;
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .context("avatar response missing Content-Type")?
        .to_str()
        .context("avatar response has invalid Content-Type")?
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let bytes = response.bytes().await.context("reading avatar image")?;
    let target = format!("{target_api}/guilds/{guild}/members/@me");
    let (mime, image): (&str, Cow<'_, [u8]>) = match content_type.as_str() {
        "image/gif" | "image/png" | "image/jpeg" => (&content_type, Cow::Borrowed(&bytes)),
        "image/webp" => {
            let webp = bytes.clone();
            let (mime, image) =
                tokio::task::spawn_blocking(move || export_webp(&webp, true)).await??;
            (mime, Cow::Owned(image))
        }
        _ => anyhow::bail!("unsupported avatar Content-Type: {content_type}"),
    };
    let mut status = upload_avatar(client, &target, target_token, mime, &image).await?;
    if mime == "image/gif"
        && matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE
        )
    {
        let png = tokio::task::spawn_blocking(move || {
            if content_type == "image/webp" {
                return export_webp(&bytes, false).map(|(_, png)| png);
            }
            let gif = GifDecoder::new(Cursor::new(bytes)).context("decoding GIF avatar")?;
            encode_png(DynamicImage::from_decoder(gif)?)
        })
        .await??;
        status = upload_avatar(client, &target, target_token, "image/png", &png).await?;
    }
    anyhow::ensure!(status.is_success(), "set avatar failed: HTTP {status}");
    Ok(())
}

async fn upload_avatar(
    client: &reqwest::Client,
    target: &str,
    target_token: &str,
    mime: &str,
    bytes: &[u8],
) -> Result<StatusCode> {
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    let data_uri = format!("data:{mime};base64,{encoded}");
    let resp = client
        .patch(target)
        .header("Authorization", format!("Bot {target_token}"))
        .json(&serde_json::json!({ "avatar": data_uri }))
        .send()
        .await
        .context("sending avatar request")?;
    Ok(resp.status())
}

/// Discord accepts GIF and PNG avatar data. Fluxer WebP gives us real frames
/// to encode as GIF, or a single PNG when a GIF upload is rejected.
fn export_webp(bytes: &[u8], allow_animation: bool) -> Result<(&'static str, Vec<u8>)> {
    let decoder = WebPDecoder::new(Cursor::new(bytes)).context("decoding Fluxer WebP avatar")?;
    let mut output = Vec::new();
    if allow_animation && decoder.has_animation() {
        let repeat = match decoder.loop_count() {
            LoopCount::Infinite => Repeat::Infinite,
            LoopCount::Finite(count) => Repeat::Finite(u16::try_from(count.get())?),
        };
        let mut encoder = GifEncoder::new(&mut output);
        encoder.set_repeat(repeat)?;
        encoder
            .try_encode_frames(decoder.into_frames())
            .context("encoding animated avatar as GIF")?;
        drop(encoder);
        return Ok(("image/gif", output));
    }

    let image = if decoder.has_animation() {
        let frame = decoder
            .into_frames()
            .next()
            .context("missing first WebP frame")??;
        DynamicImage::ImageRgba8(frame.into_buffer())
    } else {
        DynamicImage::from_decoder(decoder)?
    };
    Ok(("image/png", encode_png(image)?))
}

fn encode_png(image: DynamicImage) -> Result<Vec<u8>> {
    let mut output = Cursor::new(Vec::new());
    image
        .write_to(&mut output, ImageFormat::Png)
        .context("encoding avatar as PNG")?;
    Ok(output.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use image::codecs::webp::WebPEncoder;
    use image::{ExtendedColorType, Frame, ImageEncoder, Rgba, RgbaImage};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn fluxer_webp_url_can_return_gif_bytes() {
        let red = Rgba([255, 0, 0, 255]);
        let blue = Rgba([0, 0, 255, 255]);
        let mut gif = Vec::new();
        GifEncoder::new(&mut gif)
            .encode_frames([red, blue].map(|pixel| Frame::new(RgbaImage::from_pixel(1, 1, pixel))))
            .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut download, request, _) = receive_request(&listener).await;
            assert_eq!(request, "GET /avatars/7/a_hash.webp?size=128 HTTP/1.1\r\n");
            let headers = format!("HTTP/1.1 200 OK\r\nContent-Type: Image/GIF; parameter=value\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", gif.len());
            download.write_all(headers.as_bytes()).await.unwrap();
            download.write_all(&gif).await.unwrap();
            drop(download);

            let (mut upload, request, body) = receive_request(&listener).await;
            assert_eq!(request, "PATCH /guilds/5/members/@me HTTP/1.1\r\n");
            assert_eq!(
                body["avatar"],
                format!("data:image/gif;base64,{}", STANDARD.encode(&gif))
            );
            upload
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            drop(upload);

            let (mut retry, request, body) = receive_request(&listener).await;
            assert_eq!(request, "PATCH /guilds/5/members/@me HTTP/1.1\r\n");
            let png = body["avatar"]
                .as_str()
                .unwrap()
                .strip_prefix("data:image/png;base64,")
                .unwrap();
            let frame = image::load_from_memory_with_format(
                &STANDARD.decode(png).unwrap(),
                ImageFormat::Png,
            )
            .unwrap()
            .to_rgba8();
            assert_eq!(frame.dimensions(), (1, 1));
            assert_eq!(frame.get_pixel(0, 0), &red);
            retry
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap();
        set_guild_avatar_from(
            &client,
            &AvatarSource::Fluxer(origin.clone()),
            &origin,
            "token",
            "5",
            "7",
            "a_hash",
        )
        .await
        .unwrap();
        server.await.unwrap();
    }

    async fn receive_request(listener: &TcpListener) -> (TcpStream, String, serde_json::Value) {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut request = String::new();
        reader.read_line(&mut request).await.unwrap();
        let mut length = 0;
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        let body = if body.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        };
        (reader.into_inner(), request, body)
    }

    #[test]
    fn static_webp_is_uploaded_as_png() {
        let pixel = [20, 40, 60, 128];
        let mut webp = Vec::new();
        WebPEncoder::new_lossless(&mut webp)
            .write_image(&pixel, 1, 1, ExtendedColorType::Rgba8)
            .unwrap();

        let (mime, png) = export_webp(&webp, true).unwrap();
        assert_eq!(mime, "image/png");
        let decoded = image::load_from_memory_with_format(&png, ImageFormat::Png)
            .unwrap()
            .to_rgba8();
        assert_eq!(decoded.get_pixel(0, 0), &Rgba(pixel));
    }

    #[test]
    fn animated_webp_keeps_separate_frames_and_has_a_first_frame_fallback() {
        // Lossless 2×2 WebP with red and blue frames lasting 100 ms and 200 ms.
        let webp = STANDARD
            .decode(concat!(
                "UklGRoQAAABXRUJQVlA4WAoAAAACAAAAAQAAAQAAQU5JTQYAAAAAAAAAAABBTk1GKA",
                "AAAAAAAAAAAAEAAAEAAGQAAAJWUDhMDwAAAC8BQAAABxD9j/4HIqL/AQBBTk1GKAAA",
                "AAAAAAAAAAEAAAEAAMgAAABWUDhMDwAAAC8BQAAABxDR//4HIqL/AQA=",
            ))
            .unwrap();

        let (mime, gif) = export_webp(&webp, true).unwrap();
        assert_eq!(mime, "image/gif");
        let frames = GifDecoder::new(Cursor::new(gif))
            .unwrap()
            .into_frames()
            .collect_frames()
            .unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].buffer().get_pixel(0, 0), &Rgba([255, 0, 0, 255]));
        assert_eq!(frames[1].buffer().get_pixel(0, 0), &Rgba([0, 0, 255, 255]));
        assert_eq!(frames[0].delay().numer_denom_ms(), (100, 1));
        assert_eq!(frames[1].delay().numer_denom_ms(), (200, 1));

        let (mime, png) = export_webp(&webp, false).unwrap();
        assert_eq!(mime, "image/png");
        let frame = image::load_from_memory_with_format(&png, ImageFormat::Png)
            .unwrap()
            .to_rgba8();
        assert_eq!(frame.dimensions(), (2, 2));
        assert_eq!(frame.get_pixel(0, 0), &Rgba([255, 0, 0, 255]));
    }
}
