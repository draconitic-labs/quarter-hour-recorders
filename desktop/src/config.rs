use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug)]
pub enum ConfigError {
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    Parse {
        path: PathBuf,
        source: serde_json::Error,
    },
    Invalid(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::Read { path, source } => {
                write!(f, "failed to read {}: {}", path.display(), source)
            }
            ConfigError::Parse { path, source } => {
                write!(f, "invalid JSON in {}: {}", path.display(), source)
            }
            ConfigError::Invalid(message) => write!(f, "configuration rejected: {message}"),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppConfig {
    pub schema_version: u32,
    pub server: ServerConfig,
    pub recorder: RecorderConfig,
    pub groups: Vec<GroupConfig>,
    pub rest_poll_ms: u64,
    pub discovery_interval_ms: u64,
    #[serde(default)]
    pub planned_sources: Vec<PlannedSource>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ServerConfig {
    pub bind_host: String,
    pub bind_port: u16,
    pub open_browser: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecorderConfig {
    pub flush_interval_ms: u64,
    pub graph_points_per_source: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GroupConfig {
    pub id: String,
    pub label: String,
    pub enabled_by_default: bool,
    pub kalshi_series: Vec<String>,
    pub kalshi_underlying: String,
    pub cfbenchmarks_index: Option<String>,
    pub coinbase_product: String,
    pub kraken_symbol: String,
    pub pyth_pro_feed_id: u32,
    pub market_color: String,
    #[serde(default)]
    pub free_streams: FreeStreams,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct FreeStreams {
    #[serde(default)]
    pub coinbase: Vec<String>,
    #[serde(default)]
    pub hyperliquid: Vec<String>,
    #[serde(default)]
    pub okx: Vec<String>,
    #[serde(default)]
    pub bitget: Vec<String>,
    #[serde(default)]
    pub gate: Vec<String>,
    #[serde(default)]
    pub dydx: Vec<String>,
    #[serde(default)]
    pub prediction_keywords: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PlannedSource {
    pub id: String,
    pub label: String,
    pub reason_not_enabled: String,
}

#[derive(Clone, Debug)]
pub struct KalshiCredentials {
    pub key_id: String,
    private_key_pem: String,
}

impl KalshiCredentials {
    pub fn load(project_root: &Path) -> Result<Self, String> {
        let descriptor_path =
            project_root.join("secrets/key-id.json");
        let descriptor: serde_json::Value = serde_json::from_slice(
            &fs::read(&descriptor_path).map_err(|error| format!("kalshi descriptor: {error}"))?,
        )
        .map_err(|error| format!("kalshi descriptor JSON: {error}"))?;
        let key_id = descriptor
            .get("key_id")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "kalshi descriptor has no key_id".to_owned())?
            .to_owned();
        let private_key_pem = fs::read_to_string(
            project_root.join("secrets/private-key.pem"),
        )
        .map_err(|error| format!("kalshi private key: {error}"))?;
        Ok(Self {
            key_id,
            private_key_pem,
        })
    }

    pub fn private_key_pem(&self) -> &str {
        &self.private_key_pem
    }
}

impl AppConfig {
    pub fn load(project_root: &Path) -> Result<Self, ConfigError> {
        let path = project_root.join("config").join("streams.json");
        let bytes = fs::read(&path).map_err(|source| ConfigError::Read {
            path: path.clone(),
            source,
        })?;
        let config: Self = serde_json::from_slice(&bytes).map_err(|source| ConfigError::Parse {
            path: path.clone(),
            source,
        })?;
        config.validate(&path)?;
        Ok(config)
    }

    fn validate(&self, path: &Path) -> Result<(), ConfigError> {
        if self.groups.is_empty() {
            return Err(ConfigError::Invalid(
                "no market groups configured".to_owned(),
            ));
        }
        if self.rest_poll_ms < 100 || self.rest_poll_ms > 1000 {
            return Err(ConfigError::Invalid(format!(
                "rest_poll_ms {} outside 100..1000",
                self.rest_poll_ms
            )));
        }
        let mut identifiers = std::collections::HashSet::new();
        for group in &self.groups {
            if group.id.is_empty() || !identifiers.insert(group.id.as_str()) {
                return Err(ConfigError::Invalid(format!(
                    "duplicate or empty group id {:?}",
                    group.id
                )));
            }
            if group.kalshi_series.is_empty() {
                return Err(ConfigError::Invalid(format!(
                    "group {} has no kalshi series",
                    group.id
                )));
            }
        }
        let _ = path;
        Ok(())
    }
}
