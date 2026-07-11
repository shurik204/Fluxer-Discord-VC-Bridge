# Discord ⇆ Fluxer Voice Bridge

A single Rust program that relays **live voice in both directions** between a
[Discord](https://discord.com) server and a [Fluxer](https://fluxer.app) server.
Talk in a Discord voice channel and be heard in the matching Fluxer channel — and
the other way around.

It **discovers channels by name**: whenever a voice channel with the same name
exists on both servers and has people on both sides, the bot joins both and bridges
them, then leaves when a side empties. You configure the two *servers*, not
individual channels.

> **Status:** working against hosted **fluxer.app**. Fluxer's bot and voice APIs
> are still alpha and largely undocumented, so treat the Fluxer side as
> experimental — details may change under you.

## Features

- **Bidirectional** live voice, mixed per side and relayed to the other.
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

## Configuration

Everything is set through environment variables in `.env` (see `.env.example` for
the complete, commented list). The essentials:

| Variable | Purpose |
|---|---|
| `DISCORD_BOT_TOKEN`, `DISCORD_APPLICATION_ID`, `DISCORD_GUILD_ID` | Discord bot + server |
| `FLUXER_BOT_TOKEN`, `FLUXER_APPLICATION_ID`, `FLUXER_GUILD_ID` | Fluxer bot + server |
| `FLUXER_GATEWAY_URL` | `wss://gateway.fluxer.app/?v=1&encoding=json` |
| `BRIDGE_MIX_STRATEGY` | `saturating_sum` (default), `average`, or `soft_clip` |
| `BRIDGE_JITTER_FRAMES` | per-speaker buffer depth (latency ↔ robustness) |
| `RUST_LOG`, `BRIDGE_LOG_DIR` | log filter and output directory |

Voice channels are discovered by name, so there are no channel IDs to configure.

### Mixing strategies

- **`saturating_sum`** *(default)* — sum all speakers and clamp at the rails. Loudest
  and most faithful, but can distort when many people talk at once.
- **`average`** — divide by the number of speakers. Never clips, but the channel gets
  quieter as more people join.
- **`soft_clip`** — a soft-knee limiter. Speech passes at unity level while loud sums
  are smoothly limited, so it stays loud without ever clipping.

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
- **Single relayed identity.** Each side is relayed as one participant (the bot), not
  as individual per-speaker identities.

## Project layout

```
crates/
  bridge-core/    pure, I/O-free audio: frame type, 3 mix strategies, jitter buffer (unit-tested)
  fluxer-gateway/ Discord-wire-compatible gateway client; obtains the voice server/token
  fluxer-voice/   LiveKit room: publishes the Discord mix, subscribes to + mixes Fluxer speakers
  discord-voice/  Songbird: joins Discord voice, receives + mixes, plays the Fluxer mix
  bridge/         the binary: configuration, logging, the coordinator, and the reconnect supervisor
```

## Testing

```bash
cargo test --workspace
```

The audio core (`bridge-core`) and the gateway protocol are covered by fast,
I/O-free unit tests; the voice edges are verified against live services.
