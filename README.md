# Voice Bridge — Discord ⇆ Fluxer

One Rust binary that relays **live voice both directions** between a Discord and a
[Fluxer](https://fluxer.app) server. It joins each side as a bot, mixes every
speaker on one side, and republishes that mix to the other.

**Channels are auto-discovered by name.** The bot watches the voice channels in
both servers and, whenever a channel **name exists on both sides with people in
both**, it joins both and bridges them — then leaves when a side empties. Matching
is case-insensitive and whitespace-trimmed. Because a bot can only be in one voice
channel per server at a time, **one pair is bridged at a time** (first match wins;
it frees up when that pair empties). You configure the two *servers* (guild IDs),
not the channels.

Both stacks carry 48 kHz Opus and their Rust SDKs expose decoded PCM
([Songbird](https://crates.io/crates/songbird) for Discord, the
[`livekit`](https://crates.io/crates/livekit) crate for Fluxer, whose voice runs on
LiveKit), so the bridge just **mixes PCM** in the middle — each SDK does its own Opus.

## Status

| Component | State |
|-----------|-------|
| `bridge-core` — audio types, 3 mixers, jitter buffer | ✅ built + unit-tested |
| `fluxer-gateway` — Discord-compatible gateway → LiveKit token | ✅ built + unit-tested |
| `fluxer-voice` — LiveKit room: publish + subscribe/mix PCM | ✅ builds |
| `discord-voice` — Songbird: connect, receive/mix, play PCM | ✅ builds |
| `bridge` — config, logging, both gateways wired, supervisor | ✅ builds + runs |
| Native builds on Windows (MAX_PATH, static CRT, CMake) | ✅ solved in `.cargo/config.toml` |
| **Live audio verification** | ⏳ needs your Discord + Fluxer credentials |

Feature-complete and builds end-to-end. What remains is running it against real
bots — start with the Phase-0 spike (`cargo run -p fluxer-gateway --example spike`)
to confirm Fluxer's voice token, then `.\run.ps1`.

## Quick start

```powershell
.\run.ps1            # Windows: seeds .env, builds, runs preflight
```
```bash
./run.sh             # Linux/macOS/WSL
```

First run copies `.env.example` → `.env`. Fill in your Discord and Fluxer
tokens/ids (see comments in that file), then run again. The preflight prints every
credential as ✓ set / ✗ missing (required) / · optional, and won't leak secrets.

## Configuration

All config is environment variables, loaded from `.env`. Highlights:

- **Credentials** — `DISCORD_*` and `FLUXER_*` bot tokens, application/client ids,
  public keys, client secrets, guild + voice-channel ids.
- **`BRIDGE_MIX_STRATEGY`** — how overlapping speakers combine:
  - `saturating_sum` *(default)* — loudest, most faithful; can clip when busy.
  - `average` — never clips, but quieter as more people talk.
  - `soft_clip` — soft-knee limiter; speech stays unity, loud sums are limited, never clips.
- **`BRIDGE_JITTER_FRAMES`** — per-source buffer depth (latency ↔ robustness).
- **`RUST_LOG`** — tracing filter, e.g. `info,bridge=debug`, `trace`.
- **`BRIDGE_LOG_DIR`** — rolling log files (`bridge.log.YYYY-MM-DD`), console too.

## Building on Windows

`.cargo/config.toml` sets two things the LiveKit/webrtc build needs on Windows/MSVC:

1. A **short `target-dir` (`D:/bt`)** — libwebrtc's headers nest past the 260-char
   `MAX_PATH` limit otherwise (`cl.exe` C1083). Change it to any short path.
2. **`+crt-static`** — libwebrtc is built against the static CRT; otherwise linking
   fails with `LNK2038`.

On non-Windows, delete the `[build]` section in that file.

## Layout

```
crates/
  bridge-core/    pure, I/O-free: audio frame type, 3 mix strategies, jitter buffer
  fluxer-gateway/ Discord-compatible gateway client; yields the LiveKit token
                  (also used for Discord — same wire protocol). examples/spike.rs
  fluxer-voice/   LiveKit room: publish Discord's mix, subscribe+mix Fluxer speakers
  discord-voice/  Songbird: connect via ConnectionInfo, receive/mix, play live PCM
  bridge/         binary: config, logging, wires both gateways+legs, reconnect supervisor
```

## Testing

```bash
cargo test --workspace
```
