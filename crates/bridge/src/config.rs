//! Configuration, loaded from environment variables (and `.env` via dotenvy).
//!
//! Nothing here hard-fails on a missing value: we load whatever is present so
//! the preflight check can show you *exactly* what is still unset. The voice
//! edges (added later) will assert the fields they actually need at start-up.

use std::collections::HashMap;

use bridge_core::MixStrategy;

/// Read an env var, treating empty/whitespace as unset.
fn opt(key: &str) -> Option<String> {
    std::env::var(key).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

/// One credential/config field plus whether it holds a secret (for redaction).
pub struct Field {
    pub key: &'static str,
    pub value: Option<String>,
    pub secret: bool,
    /// Whether the bridge needs this to actually connect and run.
    pub required: bool,
}

impl Field {
    fn new(key: &'static str, secret: bool, required: bool) -> Self {
        Self { key, value: opt(key), secret, required }
    }

    /// Value safe to print: secrets become `set (hidden)`, others print plainly.
    pub fn display(&self) -> String {
        match (&self.value, self.secret) {
            (None, _) => "—".to_string(),
            (Some(_), true) => "set (hidden)".to_string(),
            (Some(v), false) => v.clone(),
        }
    }
}

/// Everything the bridge reads from the environment.
pub struct Config {
    pub fields: Vec<Field>,
    pub mix_strategy: MixStrategy,
    pub mix_strategy_raw: Option<String>,
    pub jitter_frames: usize,
    pub log_dir: String,
    discord_pool: HashMap<String, PoolBot>,
    fluxer_pool: HashMap<String, PoolBot>,
}

impl Config {
    pub fn from_env() -> Self {
        // Order here is the order the preflight prints them.
        let fields = vec![
            // ── Discord ──────────────────────────────────────────────────────
            Field::new("DISCORD_BOT_TOKEN", true, true),
            Field::new("DISCORD_APPLICATION_ID", false, false),
            Field::new("DISCORD_PUBLIC_KEY", false, false),
            Field::new("DISCORD_CLIENT_ID", false, false),
            Field::new("DISCORD_CLIENT_SECRET", true, false),
            Field::new("DISCORD_GUILD_ID", false, true),
            // Voice channels are auto-discovered by name; this is only used by
            // the fluxer-gateway spike example, so it's optional here.
            Field::new("DISCORD_VOICE_CHANNEL_ID", false, false),
            // ── Fluxer ───────────────────────────────────────────────────────
            Field::new("FLUXER_BOT_TOKEN", true, true),
            Field::new("FLUXER_APPLICATION_ID", false, false),
            Field::new("FLUXER_PUBLIC_KEY", false, false),
            Field::new("FLUXER_CLIENT_ID", false, false),
            Field::new("FLUXER_CLIENT_SECRET", true, false),
            Field::new("FLUXER_GATEWAY_URL", false, true),
            Field::new("FLUXER_GUILD_ID", false, true),
            // Auto-discovered by name; only the spike example reads this.
            Field::new("FLUXER_VOICE_CHANNEL_ID", false, false),
        ];

        let mix_strategy_raw = opt("BRIDGE_MIX_STRATEGY");
        let mix_strategy = mix_strategy_raw
            .as_deref()
            .and_then(MixStrategy::parse)
            .unwrap_or_default();

        let jitter_frames = opt("BRIDGE_JITTER_FRAMES")
            .and_then(|v| v.parse().ok())
            .unwrap_or(2);

        let log_dir = opt("BRIDGE_LOG_DIR").unwrap_or_else(|| "./logs".to_string());

        Self {
            fields,
            mix_strategy,
            mix_strategy_raw,
            jitter_frames,
            log_dir,
            discord_pool: read_pool("DISCORD_POOL"),
            fluxer_pool: read_pool("FLUXER_POOL"),
        }
    }

    /// Look up a field's value by env key (used by the wiring).
    pub fn value(&self, key: &str) -> Option<String> {
        self.fields.iter().find(|f| f.key == key).and_then(|f| f.value.clone())
    }

    /// Required fields that are still unset — empty means "ready to connect".
    pub fn missing_required(&self) -> Vec<&'static str> {
        self.fields
            .iter()
            .filter(|f| f.required && f.value.is_none())
            .map(|f| f.key)
            .collect()
    }

    /// Discord pool bots keyed by the Fluxer user they represent.
    pub fn discord_pool(&self) -> &HashMap<String, PoolBot> {
        &self.discord_pool
    }

    /// Fluxer pool bots keyed by the Discord user they represent.
    pub fn fluxer_pool(&self) -> &HashMap<String, PoolBot> {
        &self.fluxer_pool
    }
}

/// One pool bot's credentials.
#[derive(Clone, Debug)]
pub struct PoolBot {
    pub token: String,
    /// The bot's own user id (== application id); needed for the nickname REST path.
    pub user_id: String,
}

/// Read complete `{PREFIX}_TOKEN_<speaker_id>` / `{PREFIX}_APP_ID_<speaker_id>` pairs.
fn read_pool(prefix: &str) -> HashMap<String, PoolBot> {
    let token_prefix = format!("{prefix}_TOKEN_");
    std::env::vars_os()
        .filter_map(|(key, _)| {
            let key = key.to_str()?;
            let speaker_id = key.strip_prefix(&token_prefix)?;
            if speaker_id.is_empty() || !speaker_id.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            let token = opt(key)?;
            let user_id = opt(&format!("{prefix}_APP_ID_{speaker_id}"))?;
            Some((speaker_id.to_owned(), PoolBot { token, user_id }))
        })
        .collect()
}
