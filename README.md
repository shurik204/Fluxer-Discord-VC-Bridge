# Discord ⇆ Fluxer Voice Bridge

A single Rust program that relays **live voice in both directions** between a
[Discord](https://discord.com) server and a [Fluxer](https://fluxer.app) server.
Talk in a Discord voice channel and be heard in the matching Fluxer channel — and
the other way around.

It **discovers channels by name**: whenever a voice channel with the same name
exists on both servers and has **someone on either side**, the bot joins both and
bridges them, leaving only once **both** sides are empty. (With per-user pool bots
this means a lone speaker is cloned onto the other platform right away, so people
there see someone is present before they join.) You configure the two *servers*, not
individual channels.

> **Status:** working against hosted **fluxer.app**. Fluxer's bot and voice APIs
> are still alpha and largely undocumented, so treat the Fluxer side as
> experimental — details may change under you.

## Features

- **Bidirectional** live voice, mixed per side and relayed to the other.
- **Per-user identity (optional)** — link a speaker's user ID to a dedicated pool
  bot on the other platform. The bot joins and leaves with the speaker and uses
  their name and avatar where supported, with a platform tag such as
  `Rune (discord)`. Pool bots also listen. The shared **`Bridge`** bot mixes
  unmatched speakers and listens when a channel has no pool bot.
- **Name-based auto-discovery** — matches voice channels by name (case-insensitive,
  whitespace-trimmed) across both servers, joining and leaving dynamically as people
  come and go.
- **Three mixing strategies** — `saturating_sum`, `average`, `soft_clip` — selectable
  at runtime.
- **Self-healing** — reconnects gateways and media rooms with exponential backoff,
  and leaves cleanly (no lingering "ghost" participants).
- **Structured logging** to the console and rolling log files.
- **All-Rust, one binary** — [Songbird](https://crates.io/crates/songbird) for
  Discord voice, the [`livekit`](https://crates.io/crates/livekit) SDK for Fluxer.

## How it works

Discord and Fluxer use completely different voice transports — Discord's custom
UDP/Opus, and Fluxer's [LiveKit](https://livekit.io) (WebRTC) — but both Rust SDKs
hand you **decoded 48 kHz PCM** at the edge. The bridge normalizes everything to one
20 ms stereo PCM frame, mixes, and lets each SDK re-encode at its own boundary:

```
Discord speakers ──Songbird receive──▶ mix ──▶ LiveKit publish ──▶ heard in Fluxer
Fluxer speakers  ──LiveKit subscribe─▶ mix ──▶ Songbird play    ──▶ heard in Discord
```

Fluxer's gateway is deliberately Discord-wire-compatible, so a single lightweight
gateway client drives both sides: it performs the `VOICE_STATE_UPDATE` →
`VOICE_SERVER_UPDATE` handshake to obtain each side's voice server (Discord's voice
endpoint, or Fluxer's LiveKit URL + access token).

With **pool bots** configured, the bridge receives audio per speaker. Each linked
speaker is routed to a dedicated pool bot that joins the matching channel and
takes that speaker's display name (set via the guild-nickname REST endpoint, since
LiveKit participant renames are blocked by Fluxer). The result: Discord speakers show
up as themselves inside Fluxer and vice-versa. See
[Per-user identity](#per-user-identity-pool-bots) below.

## Requirements

- **Rust** (stable). On Windows you need the MSVC toolchain — the LiveKit SDK builds
  native WebRTC.
- **A Discord bot** — create an app in the
  [Discord Developer Portal](https://discord.com/developers/applications), add a bot,
  copy its token, and invite it to your server with **Connect** and **Speak**
  permissions. It uses the `GUILD_VOICE_STATES` intent (not privileged).
- **A Fluxer bot** — create an account and a bot on [fluxer.app](https://fluxer.app)
  and copy its token.

Both bots must be members of their respective servers.

## Quick start

Every push to `main` runs the workspace tests and builds Linux and Windows x64
archives. After both builds pass, GitHub publishes `v0.1.<workflow run number>`
for the pushed commit. Download an archive from the repository's **Releases**
page, extract it, and copy `.env.example` to `.env` beside the executable. Run
`./bridge` on Linux or `.\bridge.exe` in PowerShell after filling in `.env`.

To build and run from source:

```powershell
# Windows
.\run.ps1
```
```bash
# Linux / macOS / WSL
./run.sh
```

The first run copies `.env.example` to `.env`. Fill in your two bot tokens and the
two server (guild) IDs, then run again. `bridge --check` runs a **preflight** that
shows which settings are present — with secrets hidden — without connecting.

To bridge a conversation, create a voice channel with the **same name** on both
servers (e.g. `General`), put someone in each, and the bot joins both automatically.

**Stopping:** press `Ctrl-C` (or close the console window). The bridge catches the
signal and leaves every voice channel — sending the leave and closing the LiveKit
rooms — before exiting, so no bots are left lingering. On Windows the OS grants only a
few seconds on a window close, so teardown is bounded; `Ctrl-C` is the most reliable.

## Configuration

Everything is set through environment variables in `.env` (see `.env.example` for
the complete, commented list). The essentials:

| Variable | Purpose |
|---|---|
| `DISCORD_BOT_TOKEN`, `DISCORD_APPLICATION_ID`, `DISCORD_GUILD_ID` | Discord bot + server |
| `FLUXER_BOT_TOKEN`, `FLUXER_APPLICATION_ID`, `FLUXER_GUILD_ID` | Fluxer bot + server |
| `FLUXER_HOST` | Fluxer instance hostname, such as `fluxer.com` |
| `BRIDGE_MIX_STRATEGY` | `saturating_sum` (default), `average`, or `soft_clip` |
| `BRIDGE_JITTER_FRAMES` | per-speaker buffer depth (latency ↔ robustness) |
| `{DISCORD,FLUXER}_POOL_TOKEN_<speaker_id>`, `{DISCORD,FLUXER}_POOL_APP_ID_<speaker_id>` | optional bot credentials keyed by the speaker's user ID on the opposite platform |
| `RUST_LOG`, `BRIDGE_LOG_DIR` | log filter and output directory |

Voice channels are discovered by name, so there are no channel IDs to configure.

For a custom Fluxer instance, set `FLUXER_HOST` to the hostname that serves its
`/.well-known/fluxer` document. The bridge discovers the WebSocket gateway, public
REST API, and avatar media base from that document. Bare hostnames use HTTPS.
You can provide an HTTP origin for local development, such as `http://localhost:8080`.
If you previously set `FLUXER_GATEWAY_URL`, replace that line with `FLUXER_HOST`
and use your instance's discovery host.

### Per-user identity (pool bots)

By default each side is relayed as a single bot. To give a speaker a dedicated
voice, add a credential pair to `.env` with their user ID as the suffix.

```ini
# Fluxer pool bots re-voice Discord speakers inside Fluxer
FLUXER_POOL_TOKEN_123456789012345678=…
FLUXER_POOL_APP_ID_123456789012345678=…
# Discord pool bots re-voice Fluxer speakers inside Discord
DISCORD_POOL_TOKEN_987654321098765432=…
DISCORD_POOL_APP_ID_987654321098765432=…
```

Use the **Discord speaker's user ID** after `FLUXER_POOL_…` and the **Fluxer
speaker's user ID** after `DISCORD_POOL_…`. Set each `APP_ID` value to the
destination pool bot's application ID. To migrate a numbered pair, replace its
suffix on both keys with the user ID of the speaker that bot should represent.
Use a distinct bot account for every link on a platform and give it **Connect**
and **Speak** in its server. One complete pair enables per-user mode. Each
direction can be configured independently.

A pool bot connects when its linked speaker joins and disconnects when they leave.
Each bot also listens and forwards what it hears. The bridge de-duplicates audio
and can switch to another listener when the active listener leaves.

Because the bridge starts as soon as **either** side has someone (and runs until both are
empty), a person alone on one platform is cloned onto the other right away — so people
opening the channel there see who's already present, before they join.

The shared **`Bridge`** bot mixes speakers without a matching pool bot, including
speakers whose linked bot could not join. It also listens on a side where no
linked bot is needed, so audio can flow from that side too. When every remote
speaker has a linked bot and one is listening, the shared bot leaves.

Avatars are copied where the platform allows it. Discord supports per-guild bot
avatars, and Fluxer avatar updates are attempted on a best-effort basis.
For Discord bot avatars, the bridge requests Fluxer's `.webp` endpoint and uses
the response's `Content-Type` to select the upload format. It uploads GIF, PNG,
and JPEG responses directly and converts WebP to PNG for still images or GIF for
animations. If Discord rejects the GIF as invalid or too large, the bridge retries
with a PNG of the first frame.

### Mixing strategies

- **`saturating_sum`** *(default)* — sum all speakers and clamp at the rails. Loudest
  and most faithful, but can distort when many people talk at once.
- **`average`** — divide by the number of speakers. Never clips, but the channel gets
  quieter as more people join.
- **`soft_clip`** — a soft-knee limiter. Speech passes at unity level while loud sums
  are smoothly limited, so it stays loud without ever clipping.

Regardless of strategy, both output legs get a final **peak limiter** so loud speakers
can't clip on the wire: Songbird soft-clips the Discord side, and the Fluxer publish
path applies the same soft-knee limiter (transparent below ~80% full-scale). Note this
can't undo distortion already present in a speaker's *input* — a mic clipping at the
source in Discord is relayed as-is.

## Building on Windows

The LiveKit crate compiles native WebRTC, which needs three things on Windows/MSVC —
all handled for you in `.cargo/config.toml`:

- **A short build directory** — libwebrtc's headers nest past the 260-character
  `MAX_PATH` limit, so build artifacts must live near the drive root. Point
  `target-dir` at any short path.
- **`+crt-static`** — libwebrtc is built against the static C runtime; without this,
  linking fails with `LNK2038`.
- **CMake** — used to build libopus. The config points at the copy bundled with
  Visual Studio, so no separate install is needed.

On other platforms, delete the `[build]` section in that file. A clean first build
takes a few minutes because of WebRTC.

## Limitations

- **One channel pair at a time.** A single bot can occupy only one voice channel per
  server, so the bridge handles the first populated match and frees up when it
  empties. Bridging several channels at once would need a separate bot pair per
  channel (not yet implemented).
- **Hosted Fluxer is alpha.** Its bot/voice API is undocumented and may change.
- **Per-user identity needs one bot account per link.** Linked pool bots set names
  over REST, subject to each platform's rate limits. If a pool bot's join fails,
  the bridge uses the shared voice for that speaker for the rest of the session.

## Project layout

```
crates/
  bridge-core/    pure, I/O-free audio: frame type, 3 mix strategies, jitter buffer (unit-tested)
  fluxer-gateway/ Discord-wire-compatible gateway client; obtains the voice server/token
  fluxer-voice/   LiveKit room: publishes the Discord mix, subscribes to + mixes Fluxer speakers
  discord-voice/  Songbird: joins Discord voice, receives + mixes, plays the Fluxer mix
  bridge/         the binary: configuration, logging, the coordinator (mixed + per-user
                  pool modes), pool-bot management, and the reconnect supervisor
```

## Testing

```bash
cargo test --workspace
```

The audio core (`bridge-core`) and the gateway protocol are covered by fast,
I/O-free unit tests; the voice edges are verified against live services.
