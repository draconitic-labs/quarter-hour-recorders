//! Slim, strict configuration. Archivist intentionally has no credential fields.

use anyhow::{bail, Context};
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub feeds: FeedsCfg,
    pub discovery: DiscoveryCfg,
    pub archive: ArchiveCfg,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FeedsCfg {
    pub kalshi_rest_base: String,
    pub coinbase_ws_url: String,
    pub book_poll_ms: u64,
    pub discovery_poll_s: u64,
    pub hourly_poll_s: u64,
    pub trades_poll_ms: u64,
    pub public_min_request_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiscoveryCfg {
    pub category: String,
    pub frequency: String,
    pub rescan_s: u64,
    pub exclude_series: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ArchiveCfg {
    pub root_dir: String,
    pub flush_interval_s: u64,
    pub min_free_gb: f64,
    pub max_data_gb: f64,
    pub monthly_compaction: bool,
    pub compact_after_days: i64,
}

impl Default for FeedsCfg {
    fn default() -> Self {
        Self {
            kalshi_rest_base: "https://external-api.kalshi.com/trade-api/v2".into(),
            coinbase_ws_url: "wss://ws-feed.exchange.coinbase.com".into(),
            book_poll_ms: 3_000,
            discovery_poll_s: 60,
            hourly_poll_s: 30,
            trades_poll_ms: 3_000,
            public_min_request_ms: 75,
        }
    }
}

impl Default for DiscoveryCfg {
    fn default() -> Self {
        Self {
            category: "Crypto".into(),
            frequency: "fifteen_min".into(),
            rescan_s: 86_400,
            exclude_series: Vec::new(),
        }
    }
}

impl Default for ArchiveCfg {
    fn default() -> Self {
        Self {
            root_dir: "data".into(),
            flush_interval_s: 30,
            min_free_gb: 5.0,
            max_data_gb: 20.0,
            monthly_compaction: true,
            compact_after_days: 45,
        }
    }
}

impl Config {
    pub fn load(path: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("required config file {path:?} is unreadable"))?;
        let config: Self = toml::from_str(&text).context("invalid Archivist configuration")?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.feeds.kalshi_rest_base != "https://external-api.kalshi.com/trade-api/v2"
            && self.feeds.kalshi_rest_base != "https://api.elections.kalshi.com/trade-api/v2"
        {
            bail!("kalshi_rest_base must be an approved production Trade API base");
        }
        if !self.feeds.coinbase_ws_url.starts_with("wss://") {
            bail!("coinbase_ws_url must use wss://");
        }
        if self.feeds.book_poll_ms < 3_000
            || self.feeds.trades_poll_ms < 2_000
            || self.feeds.hourly_poll_s < 30
            || self.feeds.discovery_poll_s < 30
            || self.feeds.public_min_request_ms < 50
        {
            bail!("feed cadence is too aggressive for the documented public-data posture");
        }
        if self.discovery.rescan_s < 3_600 {
            bail!("series rescan_s must be at least one hour");
        }
        if self.discovery.category.trim().is_empty() || self.discovery.frequency.trim().is_empty() {
            bail!("discovery category and frequency must be non-empty");
        }
        let mut seen = BTreeSet::new();
        for ticker in &self.discovery.exclude_series {
            if !valid_ticker(ticker) || !seen.insert(ticker) {
                bail!("exclude_series contains an invalid or duplicate ticker");
            }
        }
        if self.archive.root_dir.trim().is_empty()
            || !self.archive.min_free_gb.is_finite()
            || !self.archive.max_data_gb.is_finite()
            || self.archive.min_free_gb < 0.0
            || self.archive.max_data_gb <= 0.0
            || self.archive.flush_interval_s == 0
            || self.archive.compact_after_days < 1
        {
            bail!("archive limits are invalid");
        }
        Ok(())
    }
}

fn valid_ticker(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_polite_and_keyless() {
        let config = Config::default();
        config.validate().unwrap();
        let debug = format!("{config:?}").to_ascii_lowercase();
        assert!(!debug.contains("key_id"));
        assert!(!debug.contains("private_key"));
        assert!(config.feeds.book_poll_ms >= 3_000);
    }

    #[test]
    fn unknown_fields_and_aggressive_polling_are_rejected() {
        assert!(toml::from_str::<Config>("mystery = true").is_err());
        let mut config = Config::default();
        config.feeds.book_poll_ms = 100;
        assert!(config.validate().is_err());
    }
}
