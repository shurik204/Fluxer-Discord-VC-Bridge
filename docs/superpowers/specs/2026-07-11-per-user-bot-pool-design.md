# Per-User Bot Pool + Adaptive Identity — Design

## Context

Today the bridge relays each side of a channel as **one mixed bot** ("the Bridge
bot"). We want two things:

1. **Dynamic bot pool** — bridge several name-matched channels at once (e.g. `test`
   and `tango`), sized by however many bot-token pairs are in `.env`.
2. **Per-user identity** — instead of one faceless bot, each remote speaker appears
   as *themselves* (name, and avatar where possible) on the other side.

The user chose the **per-user bots** model (not "solo-skin" or "active-speaker
skin"), a **dynamic pool from `.env`**, and a **shared mixed fallback** when the pool
is exhausted. Identity is **names-first**; avatars are **best-effort** (see
constraints).

## Implementation status (2026-07-11)

**Built and compiling** (pending live multi-bot verification):

- Per-source receive on both legs (`Receive::PerSource` in `discord-voice` /
  `fluxer-voice`); pool bots run `Receive::None` (publish/play only).
- `pool.rs` — `PoolMember` + `connect_{fluxer,discord}_pool`.
- `per_user.rs` — a `SideManager` per channel tracks **presence**: a pool bot
  connects when a user joins (named + avatared right away) and leaves when they do.
  **Every pool bot also listens** (`Receive::PerSource`), forwarding what it hears —
  tagged with its bot id — into a shared per-side channel; the loop **de-duplicates**
  (one active source per speaker, failing over within ~100 ms if the active source's
  bot leaves). So there's no idle relay bot *and* no receive gap when a listener
  leaves. A standalone **"Bridge"** bot (the primary account) joins **only** when
  needed: overflow (present users > effective pool size), or as the sole ears+voice on
  a side with no pool bots. `OverflowMixer` mixes overflow into the Bridge voice on a
  20 ms clock. Own-bot ids are filtered from the shared channels to prevent echo. Dead
  bots pruned + reconnected; clean teardown (drains in-flight connects). Each
  listener is given the full set of our own bot ids and **skips their tracks** — a
  sibling only relays the other platform's audio, so reading it would be wasted
  decode/forward the dedup drops anyway. So redundant listening costs N× the *human*
  tracks, not N² (the pool bots don't decode each other). Tradeoffs: ~1–2 s before a
  new arrival's bot (or the overflow Bridge) appears; receive cost still grows with
  pool size × humans.
- `discord-voice` / `fluxer-voice` — `Receive::PerSource(Sender)` now forwards to a
  caller-owned channel (was an internal `recv_source`), so the receiver role can move
  between bots feeding one stable pipe. `pool::connect_*_pool` take a `Receive`.
- `fluxer-gateway` — pool bots are excluded from voice-channel head-counts
  (`Gateway::exclude_from_headcount`) so a side reads as "empty" once the humans
  leave; otherwise the pool bots would keep the bridge alive forever.
- Health: `DiscordVoice`/`FluxerVoice` expose `is_connected()` (Songbird driver
  events / LiveKit room state); the coordinator prunes pool bots whose connection
  dropped.
- **Avatars** (best-effort): each pool bot copies the speaker's avatar via the `@me`
  guild-member route. Discord supports bot per-guild avatars (added 2025-09; uses the
  normal per-route rate limit, not the strict global `PATCH /users/@me` cap, and we
  only set once per assignment). Fluxer's avatar CDN/route is a guess — attempted and
  skipped on failure.
- **Proactive presence** — the coordinator bridges a name-matched channel as soon
  as **either** side has a human (not only when both do), and tears down only when
  **both** empty. So a lone speaker on one side is immediately cloned onto the other
  platform, where people see someone is present before anyone on their own side
  joins. (Audio to that clone is live right away Discord→Fluxer, where the Bridge is
  always the ears; Fluxer→Discord it goes live once a Discord human joins.)
- `coordinator.rs` dispatches to per-user mode whenever any pool bot is configured.
- Names verified live earlier via the guild-nickname REST path (`name_probe`).

**Deferred:**

- **Pool-bot auto-recreation** — a bot that drops mid-session is pruned but not
  re-created until the next bridge cycle (gateway drop / channel empties).
- **Multi-channel dynamic pooling** — bridging `test` and `tango` *simultaneously*.
  The pool machinery is per-channel-session today; concurrent pairs need a scheduler
  and per-pair bot allocation. Still one pair at a time.

## Topology

Receiving is centralized; publishing/attribution is fanned out.

- **Primary Discord bot** — joins the Discord channel, **receives all** Discord
  audio (per-SSRC via Songbird `VoiceTick`), and **plays the mixed overflow** of
  Fluxer speakers who didn't get a dedicated bot.
- **Primary Fluxer bot** — joins the Fluxer (LiveKit) room, **receives all** Fluxer
  audio (per-participant via `NativeAudioStream`), and **publishes the mixed
  overflow** of Discord speakers.
- **Discord pool bots** — each joins the Discord channel, nicknamed after one Fluxer
  speaker, **playing only that person's** audio.
- **Fluxer pool bots** — each joins the Fluxer room, named after one Discord speaker,
  **publishing only that person's** audio.

Audio moves **in-process** (channels) from the primary receivers to the pool
publishers — no extra network hops. `bridge-core` already separates sources
(per-SSRC / per-participant) *before* the mixer, so the split is largely in place.

```
Discord speakers ─▶ Primary Discord bot (recv, per-SSRC)
                       ├─ Alice → Fluxer pool bot "Alice"  → publish into Fluxer
                       ├─ Bob   → Fluxer pool bot "Bob"    → publish into Fluxer
                       └─ overflow (mixed) → Primary Fluxer bot → publish into Fluxer

Fluxer speakers  ─▶ Primary Fluxer bot (recv, per-participant)
                       ├─ Charlie → Discord pool bot "Charlie" → play into Discord
                       └─ overflow (mixed) → Primary Discord bot → play into Discord
```

## Assignment (registry)

Per bridged channel, a registry maps **remote user id → assigned pool bot**:

- A user "activates" when they start speaking (Discord: `SpeakingStateUpdate` maps
  SSRC→user_id; Fluxer: participant present). On activation, claim a free pool bot,
  set its name to the user's, and route that user's audio to it.
- A user "deactivates" when they leave the channel (or go silent past a timeout).
  Release the bot back to the pool after a short linger (avoid thrashing on brief
  pauses).
- If no free bot: route the user's audio to the **mixed fallback** (primary bot).

Names/avatars come from: Discord — SSRC→user_id then guild member (name + avatar
hash); Fluxer — the LiveKit identity `user_<id>_<name>` embeds the name.

## Configuration (`.env`)

Keep the existing primary bot vars. Add numbered pool pairs, read until a gap:

```
# Discord pool bots (represent Fluxer users inside Discord)
DISCORD_POOL_TOKEN_1= / DISCORD_POOL_APP_ID_1=
DISCORD_POOL_TOKEN_2= / DISCORD_POOL_APP_ID_2=
# Fluxer pool bots (represent Discord users inside Fluxer)
FLUXER_POOL_TOKEN_1= / FLUXER_POOL_APP_ID_1=
...
```

Pool size = number of pairs present. With multiple channels (Step 2) the pool is
shared across channels.

## Constraints (design around these)

- **Bot-count scaling** — one bot account per concurrent attributed speaker, per
  direction, per channel. A busy `test`+`tango` can need 10–20+ accounts per
  platform. The pool caps concurrent attribution; overflow → mixed fallback.
- **Avatars** — a Discord bot avatar is **global**, rate-limited to ~2 changes/hour;
  a pool bot cannot re-skin per assignment. Avatars only work on **stable** (long-
  lived) assignments. Fluxer avatar is likely account-bound. → **names are the
  reliable identity; avatars are Step 3, best-effort.**
- **Name-setting = REST guild nicknames (CONFIRMED).** LiveKit `set_name`/
  `set_metadata`/`set_attributes` are **blocked** by Fluxer (token lacks
  `canUpdateOwnMetadata`; all three send the same request). But both platforms
  render voice names from **guild-member data**, so we set the bot's **nickname**
  over REST — symmetric on both sides:
  - Fluxer: `PATCH https://api.fluxer.app/v1/guilds/{guild}/members/{bot_id}` body
    `{"nick": name}`, header `Authorization: Bot {token}`. **Verified live** (HTTP
    200 + the name showed in the Fluxer voice channel).
  - Discord: `PATCH https://discord.com/api/v10/guilds/{guild}/members/@me` body
    `{"nick": name}`, header `Authorization: Bot {token}`.
  Rate-limited but per-assignment (not per-frame), so fine. Needs a small REST
  client (`reqwest`).
- **Connections** — each pool bot is its own gateway + voice/room connection. N pool
  bots = N extra connections per platform. Fine for small N.

## Phased plan

- **Step 1 — Per-user fan-out + names, ONE channel, mixed fallback.**
  - 1a. Config: parse pool token pairs.
  - 1b. Fluxer publisher-bot abstraction: connect an extra Fluxer bot to the room,
        `set_name`, publish one supplied user's audio. Route one Discord speaker to
        it end-to-end.
  - 1c. Discord player-bot abstraction: connect an extra Discord bot to the channel,
        set nickname (REST), play one supplied user's audio. Route one Fluxer speaker.
  - 1d. Registry + assignment/release + mixed-fallback wiring for the whole channel.
- **Step 2 — Multi-channel scheduler** sharing the pool across `test`+`tango`.
- **Step 3 — Avatars, best-effort** on stable assignments (Discord global avatar via
  REST within rate limits; Fluxer per capability).

## Risks / open items

- Does the **Fluxer client actually display** a LiveKit participant's `set_name`? If
  not, we may need `set_metadata`/`set_attributes` or a Fluxer-specific field —
  confirm live early in Step 1b.
- Getting each **Fluxer pool bot its own LiveKit token** requires each to run the
  gateway `VOICE_STATE_UPDATE → VOICE_SERVER_UPDATE` handshake as its own account.
- **Provisioning** many bot accounts is manual and tedious; the pool degrades
  gracefully (mixed fallback) so a small pool still works.

## Verification

- Step 1: with 1 Discord pool bot + 1 Fluxer pool bot, one speaker per side appears
  as a **named** bot on the other side, audio routed individually; a second speaker
  falls back to the mixed bot. Confirm names render in both clients.
- Regression: `cargo test --workspace` stays green; the single-bot mixed path still
  works when no pool bots are configured.
