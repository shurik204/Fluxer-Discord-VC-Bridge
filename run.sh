#!/usr/bin/env bash
# run.sh — build and start the Discord ⇆ Fluxer voice bridge (Linux/macOS/WSL).
#
#   ./run.sh              # preflight: check that .env credentials are set
#   ./run.sh --selftest   # (later) play a test tone into both sides
#
# On Windows the short target-dir in .cargo/config.toml points at D:/bt; on other
# platforms delete the [build] section there (see the comment in that file).
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -f .env ]; then
  cp .env.example .env
  echo "WARNING: created .env from .env.example — fill in your tokens/ids." >&2
fi

echo "Building + starting bridge..."
exec cargo run --quiet -p bridge -- "$@"
