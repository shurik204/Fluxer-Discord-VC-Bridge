# run.ps1 - build and start the Discord <-> Fluxer voice bridge (Windows).
#
#   .\run.ps1              # connect and bridge voice (default)
#   .\run.ps1 --check      # preflight only: check .env and exit
#
# Build settings (short target dir, static CRT, cmake) live in .cargo/config.toml.

$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

# First run: seed .env from the template so the bridge has something to read.
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Warning "Created .env from .env.example - open it and fill in your tokens/ids."
}

Write-Host "Building + starting bridge..." -ForegroundColor Cyan
cargo run --quiet -p bridge -- @args
