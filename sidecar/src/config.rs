use anyhow::{bail, Context};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Config {
    pub generation: String,
    pub archive_root: PathBuf,
    pub canonical_archive_root: PathBuf,
    pub canonical_process_name: String,
    pub flush_interval_s: u64,
    pub chunk_interval_s: u64,
    pub health_interval_s: u64,
    pub canonical_scan_interval_s: u64,
    pub min_free_gb: f64,
    pub kalshi_public: KalshiPublic,
    pub coinbase: Venue,
    pub kraken: Venue,
    pub kalshi_authenticated: Authenticated,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct KalshiPublic {
    pub rest_base: String,
    pub series_cache: PathBuf,
    pub cycle_s: u64,
    pub discovery_refresh_s: u64,
    pub metadata_refresh_s: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Venue {
    pub enabled: bool,
    pub ws_url: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Authenticated {
    pub enabled: bool,
    pub ws_url: String,
    pub key_id_env: String,
    pub private_key_path_env: String,
    pub credential_class_env: String,
    pub required_credential_class: String,
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<(Self, String)> {
        let bytes = std::fs::read(path)
            .with_context(|| format!("reading configuration {}", path.display()))?;
        let cfg: Self =
            toml::from_str(std::str::from_utf8(&bytes).context("configuration is not UTF-8")?)
                .context("parsing configuration")?;
        cfg.validate()?;
        Ok((cfg, sha256(&bytes)))
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.generation.trim().is_empty()
            || self.generation.contains(['/', '\\'])
            || self.generation == "."
            || self.generation == ".."
        {
            bail!("generation must be a non-empty path-safe name");
        }
        let archive = absolute(&self.archive_root)?;
        let canonical = absolute(&self.canonical_archive_root)?;
        if archive == canonical
            || archive.starts_with(&canonical)
            || canonical.starts_with(&archive)
        {
            bail!("sidecar and canonical archive roots must be disjoint");
        }
        if self.flush_interval_s == 0
            || self.chunk_interval_s < self.flush_interval_s
            || self.health_interval_s == 0
            || self.canonical_scan_interval_s == 0
        {
            bail!("flush/chunk/health intervals are invalid");
        }
        if !(0.1..=1000.0).contains(&self.min_free_gb) {
            bail!("min_free_gb must be in 0.1..=1000");
        }
        if !self.kalshi_public.rest_base.starts_with("https://")
            || !self.coinbase.ws_url.starts_with("wss://")
            || !self.kraken.ws_url.starts_with("wss://")
            || !self.kalshi_authenticated.ws_url.starts_with("wss://")
        {
            bail!("all configured network endpoints must use TLS");
        }
        if self.kalshi_authenticated.required_credential_class != "read_only_market_data" {
            bail!("authenticated credential class must be read_only_market_data");
        }
        Ok(())
    }

    pub fn generation_root(&self) -> PathBuf {
        self.archive_root.join(&self.generation)
    }
}

fn absolute(path: &Path) -> anyhow::Result<PathBuf> {
    if !path.is_absolute() {
        bail!("archive roots must be absolute");
    }
    let normalized = path.components().collect::<PathBuf>();
    #[cfg(windows)]
    return Ok(normalized.to_string_lossy().to_lowercase().into());
    #[cfg(not(windows))]
    return Ok(normalized);
}

pub fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Config {
        toml::from_str(include_str!("../config.toml")).unwrap()
    }

    #[test]
    fn example_is_valid_and_roots_are_disjoint() {
        sample().validate().unwrap();
    }

    #[test]
    fn canonical_root_cannot_be_reused_or_nested() {
        let mut cfg = sample();
        cfg.archive_root = cfg.canonical_archive_root.clone();
        assert!(cfg.validate().is_err());
        cfg.archive_root = cfg.canonical_archive_root.join("sidecar");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn authenticated_mode_requires_fixed_read_only_class() {
        let mut cfg = sample();
        cfg.kalshi_authenticated.required_credential_class = "trading".into();
        assert!(cfg.validate().is_err());
    }
}
