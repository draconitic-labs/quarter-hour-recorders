//! Daily digest: a compact, machine-readable orientation layer over JSONL.

use flate2::read::MultiGzDecoder;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct HourSpread {
    sum_cents: f64,
    count: u64,
}

#[derive(Default)]
struct GapStats {
    count: u64,
    duration_ms: i64,
}

pub fn summarize_day(dir: &Path) -> anyhow::Result<Value> {
    let mut per_asset = BTreeMap::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("");
        if !name.ends_with(".jsonl.gz") {
            continue;
        }
        let asset = name.trim_end_matches(".jsonl.gz").to_string();
        per_asset.insert(asset, summarize_asset(&path)?);
    }
    let out = serde_json::json!({
        "day": dir.file_name().and_then(|value| value.to_str()),
        "schema": "see ../SCHEMA.md",
        "assets": per_asset,
    });
    let encoded = serde_json::to_vec_pretty(&out)?;
    atomic_write(&dir.join("summary.json"), &encoded)?;
    Ok(out)
}

pub(crate) fn atomic_write(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("{} has no parent directory", path.display()))?;
    let file_name = path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| anyhow::anyhow!("{} has no UTF-8 file name", path.display()))?;
    let counter = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp = parent.join(format!(
        ".{file_name}.{}.{}.tmp",
        std::process::id(),
        counter
    ));

    let result = (|| -> anyhow::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp)?;
        file.write_all(contents)?;
        file.flush()?;
        file.sync_all()?;
        std::fs::rename(&temp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

pub(crate) fn summary_matches_day(contents: &[u8], expected_day: &str) -> bool {
    serde_json::from_slice::<Value>(contents)
        .ok()
        .and_then(|summary| summary["day"].as_str().map(ToOwned::to_owned))
        .is_some_and(|day| day == expected_day)
}

pub fn unsummarized_day_dirs(root: &Path, today: &str) -> anyhow::Result<Vec<PathBuf>> {
    let mut days = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("");
        if path.is_dir()
            && name.len() == 10
            && name < today
            && chrono::NaiveDate::parse_from_str(name, "%Y-%m-%d").is_ok()
        {
            let Some(latest_raw_write) = latest_raw_write(&path)? else {
                continue;
            };
            if summary_needs_rebuild(&path, name, latest_raw_write)? {
                days.push(path);
            }
        }
    }
    days.sort();
    Ok(days)
}

pub(crate) fn ensure_summary_current(dir: &Path) -> anyhow::Result<()> {
    let day = dir
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| anyhow::anyhow!("invalid day directory {}", dir.display()))?;
    let latest = latest_raw_write(dir)?
        .ok_or_else(|| anyhow::anyhow!("day {} contains no gzip JSONL", dir.display()))?;
    if summary_needs_rebuild(dir, day, latest)? {
        summarize_day(dir)?;
    }
    Ok(())
}

fn latest_raw_write(dir: &Path) -> anyhow::Result<Option<std::time::SystemTime>> {
    let mut latest = None;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path
            .file_name()
            .and_then(|value| value.to_str())
            .is_some_and(|name| name.ends_with(".jsonl.gz"))
        {
            let modified = entry.metadata()?.modified()?;
            latest = Some(latest.map_or(modified, |current: std::time::SystemTime| {
                current.max(modified)
            }));
        }
    }
    Ok(latest)
}

fn summary_needs_rebuild(
    dir: &Path,
    expected_day: &str,
    latest_raw_write: std::time::SystemTime,
) -> anyhow::Result<bool> {
    let path = dir.join("summary.json");
    let contents = match std::fs::read(&path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error.into()),
    };
    if !summary_matches_day(&contents, expected_day) {
        return Ok(true);
    }
    let summary_write = std::fs::metadata(path)?.modified()?;
    Ok(summary_write < latest_raw_write)
}

fn summarize_asset(path: &Path) -> anyhow::Result<Value> {
    let reader = BufReader::new(MultiGzDecoder::new(std::fs::File::open(path)?));
    let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut spreads: BTreeMap<u32, HourSpread> = BTreeMap::new();
    let mut gaps: BTreeMap<String, GapStats> = BTreeMap::new();
    let mut checkpoints: HashMap<String, (i64, f64)> = HashMap::new();
    let mut results: HashMap<String, bool> = HashMap::new();
    let mut ladder_history = Vec::new();
    let mut legacy_yes_taker = 0_u64;
    let mut legacy_no_taker = 0_u64;
    let mut legacy_trade_volume = 0.0_f64;
    let mut sampled_exact_prints = 0_u64;
    let mut rollup_prints = 0_u64;
    let mut rollup_volume = 0.0_f64;
    let mut rollup_yes_taker = 0_u64;
    let mut rollup_no_taker = 0_u64;
    let mut spot_min = f64::INFINITY;
    let mut spot_max = f64::NEG_INFINITY;
    let mut ts_min = i64::MAX;
    let mut ts_max = i64::MIN;

    for line in reader.lines() {
        let line = line?;
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let ts = value["ts"].as_i64();
        if let Some(ts) = ts {
            ts_min = ts_min.min(ts);
            ts_max = ts_max.max(ts);
        }
        match value["t"].as_str() {
            Some("s") => {
                *counts.entry("spot").or_default() += 1;
                if let Some(price) = value["p"].as_f64() {
                    spot_min = spot_min.min(price);
                    spot_max = spot_max.max(price);
                }
            }
            Some("b") | Some("b2") => {
                *counts.entry("book").or_default() += 1;
                if let (Some(ts), Some(bid), Some(ask)) =
                    (ts, decimal(&value["yb"]), decimal(&value["ya"]))
                {
                    let scale = if value["t"] == "b" { 1.0 } else { 100.0 };
                    let spread = (ask - bid) * scale;
                    let hour = chrono::DateTime::from_timestamp_millis(ts)
                        .map(|time| chrono::Timelike::hour(&time))
                        .unwrap_or(0);
                    let bucket = spreads.entry(hour).or_default();
                    bucket.sum_cents += spread;
                    bucket.count += 1;
                }
            }
            Some("w") => *counts.entry("windows").or_default() += 1,
            Some("r") => {
                *counts.entry("results").or_default() += 1;
                if let (Some(ticker), Some(result)) = (value["k"].as_str(), value["y"].as_i64()) {
                    results.insert(ticker.to_owned(), result == 1);
                }
            }
            Some("l") | Some("l2") => {
                *counts.entry("ladders").or_default() += 1;
                if let Some(sigma) = ladder_sigma_proxy(&value["pts"], value["t"] == "l2") {
                    ladder_history.push(serde_json::json!({
                        "ts": ts,
                        "close_ts": value["c"],
                        "sigma_proxy": sigma,
                    }));
                }
            }
            Some("c") | Some("c2") => {
                *counts.entry("checkpoints").or_default() += 1;
                if let (Some(ticker), Some(tau), Some(bid), Some(ask)) = (
                    value["k"].as_str(),
                    value["tau"].as_i64(),
                    decimal(&value["yb"]),
                    decimal(&value["ya"]),
                ) {
                    let midpoint = if value["t"] == "c" {
                        (bid + ask) / 200.0
                    } else {
                        (bid + ask) / 2.0
                    };
                    if (0.0..=1.0).contains(&midpoint) {
                        let current = checkpoints
                            .entry(ticker.to_owned())
                            .or_insert((i64::MAX, midpoint));
                        if tau >= 0 && tau < current.0 {
                            *current = (tau, midpoint);
                        }
                    }
                }
            }
            Some("g") => {
                *counts.entry("gaps").or_default() += 1;
                let source = value["src"].as_str().unwrap_or("unknown").to_owned();
                let duration = match (value["start"].as_i64(), value["end"].as_i64()) {
                    (Some(start), Some(end)) => end.saturating_sub(start).max(0),
                    _ => 0,
                };
                let stats = gaps.entry(source).or_default();
                stats.count += 1;
                stats.duration_ms = stats.duration_ms.saturating_add(duration);
            }
            Some("x") => {
                *counts.entry("trades").or_default() += 1;
                if value["sample"].is_string() {
                    sampled_exact_prints += 1;
                } else {
                    legacy_trade_volume += decimal(&value["q"]).unwrap_or(0.0);
                    match value["side"].as_str() {
                        Some("yes") => legacy_yes_taker += 1,
                        Some("no") => legacy_no_taker += 1,
                        _ => {}
                    }
                }
            }
            Some("xa") => {
                *counts.entry("trade_rollups").or_default() += 1;
                rollup_prints += value["n"].as_u64().unwrap_or(0);
                rollup_volume += decimal(&value["q"]).unwrap_or(0.0);
                rollup_yes_taker += value["yn"].as_u64().unwrap_or(0);
                rollup_no_taker += value["nn"].as_u64().unwrap_or(0);
            }
            Some("xs") => *counts.entry("trade_sample_commits").or_default() += 1,
            _ => {}
        }
    }

    let mut spread_json = Map::new();
    for (hour, stats) in spreads {
        spread_json.insert(
            format!("{hour:02}"),
            serde_json::json!({"samples": stats.count, "mean_spread_cents": stats.sum_cents / stats.count as f64}),
        );
    }
    let mut gap_json = Map::new();
    let mut gap_count = 0_u64;
    let mut gap_duration = 0_i64;
    for (source, stats) in gaps {
        gap_count += stats.count;
        gap_duration = gap_duration.saturating_add(stats.duration_ms);
        gap_json.insert(
            source,
            serde_json::json!({"count": stats.count, "duration_ms": stats.duration_ms}),
        );
    }
    let calibration = calibration_bands(&checkpoints, &results);
    let yes_wins = results.values().filter(|value| **value).count() as u64;
    let resolved = results.len() as u64;
    let checkpoint_prices: Vec<Value> = checkpoints
        .iter()
        .map(|(ticker, (_, price))| serde_json::json!({"ticker":ticker,"yes_price":price}))
        .collect();
    let settlement_results: Vec<Value> = results
        .iter()
        .map(|(ticker, yes_won)| serde_json::json!({"ticker":ticker,"yes_won":yes_won}))
        .collect();
    let complete_trade_count = legacy_yes_taker + legacy_no_taker + rollup_prints;
    let complete_trade_volume = legacy_trade_volume + rollup_volume;
    let complete_yes_taker = legacy_yes_taker + rollup_yes_taker;
    let complete_no_taker = legacy_no_taker + rollup_no_taker;

    Ok(serde_json::json!({
        "records": counts,
        "resolved": resolved,
        "yes_win_rate": (resolved > 0).then_some(yes_wins as f64 / resolved.max(1) as f64),
        "spot_range": spot_min.is_finite().then(|| serde_json::json!([spot_min, spot_max])),
        "coverage_ms": (ts_max > ts_min).then(|| serde_json::json!([ts_min, ts_max])),
        "spread_by_hour_utc": spread_json,
        "yes_by_checkpoint_price_band": calibration,
        "checkpoint_prices": checkpoint_prices,
        "settlement_results": settlement_results,
        "ladder_sigma_history": ladder_history,
        "gaps": {"count": gap_count, "duration_ms": gap_duration, "by_source": gap_json},
        "trades": {"count": complete_trade_count, "volume_contracts": complete_trade_volume,
            "yes_taker": complete_yes_taker, "no_taker": complete_no_taker,
            "sampled_exact_prints": sampled_exact_prints, "complete_rollup_prints": rollup_prints},
    }))
}

fn decimal(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_i64().map(|number| number as f64))
        .or_else(|| value.as_str()?.parse().ok())
}

fn calibration_bands(
    checkpoints: &HashMap<String, (i64, f64)>,
    results: &HashMap<String, bool>,
) -> Vec<Value> {
    const BANDS: &[(f64, f64, &str)] = &[
        (0.0, 0.1, "0-10%"),
        (0.1, 0.25, "10-25%"),
        (0.25, 0.5, "25-50%"),
        (0.5, 0.75, "50-75%"),
        (0.75, 0.9, "75-90%"),
        (0.9, 1.000_001, "90-100%"),
    ];
    BANDS
        .iter()
        .map(|(low, high, label)| {
            let outcomes: Vec<bool> = checkpoints
                .iter()
                .filter(|(_, (_, price))| price >= low && price < high)
                .filter_map(|(ticker, _)| results.get(ticker).copied())
                .collect();
            let yes_wins = outcomes.iter().filter(|result| **result).count() as u64;
            let observations = outcomes.len() as u64;
            serde_json::json!({
                "band": label,
                "observations": observations,
                "yes_wins": yes_wins,
                "yes_win_rate": (observations > 0).then_some(yes_wins as f64 / observations.max(1) as f64),
            })
        })
        .collect()
}

fn ladder_sigma_proxy(points: &Value, dollars: bool) -> Option<f64> {
    let mut weighted = Vec::new();
    for point in points.as_array()? {
        let row = point.as_array()?;
        if row.len() < 3 {
            continue;
        }
        let strike = decimal(&row[0])?;
        let bid = decimal(&row[1]);
        let ask = decimal(&row[2]);
        let probability_cents = match (bid, ask) {
            (Some(bid), Some(ask)) => (bid + ask) / 2.0,
            (Some(bid), None) => bid,
            (None, Some(ask)) => ask,
            _ => continue,
        };
        let probability = if dollars {
            probability_cents.clamp(0.0, 1.0)
        } else {
            (probability_cents / 100.0).clamp(0.0, 1.0)
        };
        let weight = (probability * (1.0 - probability)).max(0.000_001);
        weighted.push((strike, weight));
    }
    if weighted.len() < 2 {
        return None;
    }
    let total: f64 = weighted.iter().map(|(_, weight)| *weight).sum();
    let mean: f64 = weighted
        .iter()
        .map(|(strike, weight)| strike * weight)
        .sum::<f64>()
        / total;
    let variance = weighted
        .iter()
        .map(|(strike, weight)| weight * (strike - mean).powi(2))
        .sum::<f64>()
        / total;
    Some(variance.sqrt())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recorder::{rec_book, rec_result, rec_spot, DayWriter};
    use crate::types::BookTop;
    use chrono::Utc;
    use std::io::Write;

    fn append_gzip_member(path: &Path, line: &str) {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        let mut gzip = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        writeln!(gzip, "{line}").unwrap();
        gzip.finish().unwrap();
    }

    #[test]
    fn digest_counts_stats_and_calibration() {
        let root = std::env::temp_dir().join(format!("arch_sum_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let now = Utc::now();
        let mut writer = DayWriter::new(root.to_str().unwrap(), now);
        writer.push("BTC", rec_spot(now, "BTC", 100.0));
        writer.push("BTC", rec_spot(now, "BTC", 110.0));
        let book = BookTop {
            yes_bid: Some(48),
            yes_ask: Some(52),
            yes_bid_qty: 5,
            yes_ask_qty: 5,
            ts: None,
        };
        writer.push("BTC", rec_book(now, "BTC", &book));
        writer.push(
            "BTC",
            crate::recorder::rec_checkpoint(now, "BTC", "T1", 60, 100.0, &book, Some(100.0)),
        );
        writer.push("BTC", rec_result(now, "BTC", "T1", Some(true)));
        writer.flush().unwrap();
        let day = writer.day_dir();
        let output = summarize_day(&day).unwrap();
        let btc = &output["assets"]["BTC"];
        assert_eq!(btc["records"]["spot"], 2);
        assert_eq!(btc["records"]["book"], 1);
        assert_eq!(btc["resolved"], 1);
        assert_eq!(btc["yes_by_checkpoint_price_band"][3]["observations"], 1);
        assert!(day.join("summary.json").exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn restart_finds_prior_raw_day_without_digest() {
        let root = std::env::temp_dir().join(format!("arch_recover_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let prior = "2026-01-02T23:59:00Z"
            .parse::<chrono::DateTime<Utc>>()
            .unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), prior);
        writer.push("BTC", rec_spot(prior, "BTC", 100.0));
        writer.flush().unwrap();
        let missing = unsummarized_day_dirs(&root, "2026-01-03").unwrap();
        assert_eq!(missing, vec![root.join("2026-01-02")]);
        summarize_day(&missing[0]).unwrap();
        assert!(unsummarized_day_dirs(&root, "2026-01-03")
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn restart_rebuilds_truncated_digest_atomically() {
        let root =
            std::env::temp_dir().join(format!("arch_recover_truncated_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let prior = "2026-01-02T23:59:00Z"
            .parse::<chrono::DateTime<Utc>>()
            .unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), prior);
        writer.push("BTC", rec_spot(prior, "BTC", 100.0));
        writer.flush().unwrap();
        let day = writer.day_dir();
        std::fs::write(day.join("summary.json"), b"{\"day\":").unwrap();

        assert_eq!(
            unsummarized_day_dirs(&root, "2026-01-03").unwrap(),
            vec![day.clone()]
        );
        summarize_day(&day).unwrap();
        let rebuilt: Value =
            serde_json::from_slice(&std::fs::read(day.join("summary.json")).unwrap()).unwrap();
        assert_eq!(rebuilt["day"], "2026-01-02");
        assert!(std::fs::read_dir(&day).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains(".summary.json.")
        }));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn restart_rebuilds_digest_older_than_raw_gzip() {
        let root = std::env::temp_dir().join(format!("arch_recover_stale_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let prior = "2026-01-02T23:58:00Z"
            .parse::<chrono::DateTime<Utc>>()
            .unwrap();
        let later = prior + chrono::Duration::minutes(1);
        let mut writer = DayWriter::new(root.to_str().unwrap(), prior);
        writer.push("BTC", rec_spot(prior, "BTC", 100.0));
        writer.flush().unwrap();
        let day = writer.day_dir();
        summarize_day(&day).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(25));
        append_gzip_member(&day.join("BTC.jsonl.gz"), &rec_spot(later, "BTC", 110.0));

        assert_eq!(
            unsummarized_day_dirs(&root, "2026-01-03").unwrap(),
            vec![day.clone()]
        );
        let rebuilt = summarize_day(&day).unwrap();
        assert_eq!(rebuilt["assets"]["BTC"]["records"]["spot"], 2);
        assert!(unsummarized_day_dirs(&root, "2026-01-03")
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn failed_rebuild_keeps_last_complete_digest() {
        let root = std::env::temp_dir().join(format!("arch_atomic_failure_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let day = root.join("2026-01-02");
        std::fs::create_dir_all(&day).unwrap();
        std::fs::write(day.join("BTC.jsonl.gz"), b"not a gzip stream").unwrap();
        let previous = b"{\"day\":\"2026-01-02\",\"assets\":{}}";
        std::fs::write(day.join("summary.json"), previous).unwrap();

        assert!(summarize_day(&day).is_err());
        assert_eq!(std::fs::read(day.join("summary.json")).unwrap(), previous);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn mixed_legacy_rollup_and_sample_trades_do_not_double_count() {
        let root = std::env::temp_dir().join(format!("arch_mixed_trades_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("BTC.jsonl.gz");
        let file = std::fs::File::create(&path).unwrap();
        let mut gzip = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        writeln!(
            gzip,
            "{}",
            serde_json::json!({
                "t":"x", "ts":1, "q":"2.0000", "side":"yes"
            })
        )
        .unwrap();
        writeln!(
            gzip,
            "{}",
            serde_json::json!({
                "t":"x", "ts":2, "q":"99.0000", "side":"no",
                "sample":"ticker-sha256-bottom7+largest-v1"
            })
        )
        .unwrap();
        writeln!(
            gzip,
            "{}",
            serde_json::json!({
                "t":"xa", "ts":3, "n":3, "q":"4.5000", "yn":1, "nn":2
            })
        )
        .unwrap();
        gzip.finish().unwrap();

        let output = summarize_asset(&path).unwrap();
        assert_eq!(output["trades"]["count"], 4);
        assert_eq!(output["trades"]["volume_contracts"], 6.5);
        assert_eq!(output["trades"]["yes_taker"], 2);
        assert_eq!(output["trades"]["no_taker"], 2);
        assert_eq!(output["trades"]["sampled_exact_prints"], 1);
        assert_eq!(output["trades"]["complete_rollup_prints"], 3);
        let _ = std::fs::remove_dir_all(root);
    }
}
