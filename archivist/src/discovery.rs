//! Startup + daily discovery of every Crypto/fifteen_min series.

use crate::config::DiscoveryCfg;
use crate::feeds::public_http::PublicHttp;
use crate::types::{Event, LaneSpec};
use chrono::Utc;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use tokio::sync::mpsc::Sender;

pub fn parse_series(response: &Value, config: &DiscoveryCfg) -> anyhow::Result<Vec<LaneSpec>> {
    let series = response["series"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("series response missing series array"))?;
    let excluded: BTreeSet<&str> = config.exclude_series.iter().map(String::as_str).collect();
    let mut hourly = BTreeSet::new();
    for item in series {
        if item["category"].as_str() == Some(config.category.as_str())
            && item["frequency"].as_str() == Some("hourly")
        {
            if let Some(ticker) = item["ticker"].as_str() {
                hourly.insert(ticker.to_owned());
            }
        }
    }

    let mut lanes = BTreeMap::new();
    for item in series {
        if item["category"].as_str() != Some(config.category.as_str())
            || item["frequency"].as_str() != Some(config.frequency.as_str())
        {
            continue;
        }
        let Some(ticker) = item["ticker"].as_str() else {
            continue;
        };
        if excluded.contains(ticker) {
            continue;
        }
        let Some(asset) = asset_from_15m_ticker(ticker) else {
            eprintln!("[discovery] ignored unparseable fifteen-minute ticker {ticker:?}");
            continue;
        };
        // The similarly named KX{ASSET} families are range bins.  Archivist's
        // hourly ladder is consumed as a directional threshold curve, so bind
        // only the production-verified directional registry shared with Hinge.
        let hourly_ticker = directional_hourly_series(&asset).map(str::to_owned);
        lanes.insert(
            ticker.to_owned(),
            LaneSpec {
                product: format!("{asset}-USD"),
                hourly_series: hourly_ticker.filter(|ticker| hourly.contains(ticker)),
                asset,
                series: ticker.to_owned(),
            },
        );
    }
    if lanes.is_empty() {
        anyhow::bail!("series scan found no matching fifteen-minute crypto series");
    }
    Ok(lanes.into_values().collect())
}

fn directional_hourly_series(asset: &str) -> Option<&'static str> {
    match asset {
        "BTC" => Some("KXBTCD"),
        "ETH" => Some("KXETHD"),
        "SOL" => Some("KXSOLD"),
        "XRP" => Some("KXXRPD"),
        "DOGE" => Some("KXDOGED"),
        "BNB" => Some("KXBNBD"),
        "HYPE" => Some("KXHYPED"),
        _ => None,
    }
}

fn sanitize_cached_lanes(cached: Vec<LaneSpec>, config: &DiscoveryCfg) -> Vec<LaneSpec> {
    let excluded: BTreeSet<&str> = config.exclude_series.iter().map(String::as_str).collect();
    let mut lanes = BTreeMap::new();
    for mut lane in cached {
        let Some(asset) = asset_from_15m_ticker(&lane.series) else {
            continue;
        };
        if excluded.contains(lane.series.as_str())
            || lane.asset != asset
            || lane.product != format!("{asset}-USD")
        {
            continue;
        }
        let expected = directional_hourly_series(&asset);
        lane.hourly_series = match (expected, lane.hourly_series.as_deref()) {
            (Some(expected), Some(cached)) if cached == expected => Some(expected.to_owned()),
            _ => None,
        };
        lanes.insert(lane.series.clone(), lane);
    }
    lanes.into_values().collect()
}

fn asset_from_15m_ticker(ticker: &str) -> Option<String> {
    let asset = ticker.strip_prefix("KX")?.strip_suffix("15M")?;
    if asset.is_empty()
        || asset.len() > 12
        || !asset
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return None;
    }
    Some(asset.to_owned())
}

pub async fn run(
    http: PublicHttp,
    base: String,
    config: DiscoveryCfg,
    cache_path: PathBuf,
    tx: Sender<Event>,
) {
    let mut gap_start = None;
    let mut have_snapshot = false;
    loop {
        let url = format!("{base}/series?category={}", config.category);
        match http
            .get_json(&url)
            .await
            .and_then(|body| parse_series(&body, &config))
        {
            Ok(lanes) => {
                if let Some(start) = gap_start.take() {
                    let _ = tx
                        .send(Event::Gap {
                            asset: "_fleet".into(),
                            source: "series_discovery".into(),
                            start,
                            end: Utc::now(),
                            reason: "public series scan recovered".into(),
                        })
                        .await;
                }
                if let Ok(json) = serde_json::to_vec_pretty(&lanes) {
                    if let Some(parent) = cache_path.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                    if let Err(error) = std::fs::write(&cache_path, json) {
                        eprintln!("[discovery] cache write failed: {error}");
                    }
                }
                have_snapshot = true;
                if tx.send(Event::SeriesSnapshot(lanes)).await.is_err() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_secs(config.rescan_s)).await;
            }
            Err(error) => {
                eprintln!("[discovery] scan failed; retrying in 60s: {error:#}");
                gap_start.get_or_insert_with(Utc::now);
                if !have_snapshot {
                    match std::fs::read(&cache_path)
                        .ok()
                        .and_then(|bytes| serde_json::from_slice::<Vec<LaneSpec>>(&bytes).ok())
                        .map(|cached| sanitize_cached_lanes(cached, &config))
                    {
                        Some(cached) if !cached.is_empty() => {
                            eprintln!(
                                "[discovery] using cached lane set ({} series)",
                                cached.len()
                            );
                            have_snapshot = true;
                            if tx.send(Event::SeriesSnapshot(cached)).await.is_err() {
                                return;
                            }
                        }
                        _ => {}
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SERIES_FIXTURE: &str = include_str!("../tests/fixtures/series_crypto_15m.json");

    #[test]
    fn current_capture_discovers_all_twelve_series() {
        let body: Value = serde_json::from_str(SERIES_FIXTURE).unwrap();
        let lanes = parse_series(&body, &DiscoveryCfg::default()).unwrap();
        assert_eq!(lanes.len(), 12);
        for required in [
            "KXBTC15M",
            "KXETH15M",
            "KXSOL15M",
            "KXXRP15M",
            "KXDOGE15M",
            "KXBNB15M",
            "KXHYPE15M",
        ] {
            assert!(
                lanes.iter().any(|lane| lane.series == required),
                "missing {required}"
            );
        }
        let btc = lanes.iter().find(|lane| lane.series == "KXBTC15M").unwrap();
        // This older capture contains only the KXBTC range family. It must not
        // be silently substituted for the missing directional family.
        assert_eq!(btc.hourly_series, None);
        let ada = lanes.iter().find(|lane| lane.series == "KXADA15M").unwrap();
        assert_eq!(ada.hourly_series, None);
    }

    #[test]
    fn current_directional_capture_maps_all_seven_and_excludes_range_lookalikes() {
        let body: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/series_crypto_directional_current.json"
        ))
        .unwrap();
        let lanes = parse_series(&body, &DiscoveryCfg::default()).unwrap();
        let expected = [
            ("BTC", "KXBTCD"),
            ("ETH", "KXETHD"),
            ("SOL", "KXSOLD"),
            ("XRP", "KXXRPD"),
            ("DOGE", "KXDOGED"),
            ("BNB", "KXBNBD"),
            ("HYPE", "KXHYPED"),
        ];
        for (asset, directional) in expected {
            let lane = lanes.iter().find(|lane| lane.asset == asset).unwrap();
            let range_lookalike = format!("KX{asset}");
            assert_eq!(lane.hourly_series.as_deref(), Some(directional));
            assert_ne!(
                lane.hourly_series.as_deref(),
                Some(range_lookalike.as_str())
            );
        }
    }

    #[test]
    fn exclusions_are_exact() {
        let body: Value = serde_json::from_str(SERIES_FIXTURE).unwrap();
        let config = DiscoveryCfg {
            exclude_series: vec!["KXADA15M".into()],
            ..DiscoveryCfg::default()
        };
        let lanes = parse_series(&body, &config).unwrap();
        assert!(!lanes.iter().any(|lane| lane.series == "KXADA15M"));
        assert_eq!(lanes.len(), 11);
    }

    #[test]
    fn cached_lanes_cannot_restore_range_hourlies_or_mismatched_identity() {
        let cached = vec![
            LaneSpec {
                asset: "BTC".into(),
                series: "KXBTC15M".into(),
                product: "BTC-USD".into(),
                hourly_series: Some("KXBTC".into()),
            },
            LaneSpec {
                asset: "ETH".into(),
                series: "KXETH15M".into(),
                product: "ETH-USD".into(),
                hourly_series: Some("KXETHD".into()),
            },
            LaneSpec {
                asset: "DOGE".into(),
                series: "KXHYPE15M".into(),
                product: "DOGE-USD".into(),
                hourly_series: Some("KXDOGED".into()),
            },
        ];
        let sanitized = sanitize_cached_lanes(cached, &DiscoveryCfg::default());
        assert_eq!(sanitized.len(), 2);
        let btc = sanitized.iter().find(|lane| lane.asset == "BTC").unwrap();
        let eth = sanitized.iter().find(|lane| lane.asset == "ETH").unwrap();
        assert_eq!(btc.hourly_series, None);
        assert_eq!(eth.hourly_series.as_deref(), Some("KXETHD"));
    }
}
