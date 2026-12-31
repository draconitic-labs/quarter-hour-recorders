//! Month-level Markdown report assembled exclusively from daily summaries.

use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

#[derive(Default)]
struct Weighted {
    sum: f64,
    count: u64,
}

#[derive(Default)]
struct Calibration {
    observations: u64,
    yes_wins: u64,
}

pub fn report_month(root: &Path, month: &str) -> anyhow::Result<PathBuf> {
    validate_month(month)?;
    let all_summaries = load_summaries(root)?;
    let summaries: Vec<&Value> = all_summaries
        .iter()
        .filter(|summary| {
            summary["day"]
                .as_str()
                .is_some_and(|day| day.starts_with(&format!("{month}-")))
        })
        .collect();
    if summaries.is_empty() {
        anyhow::bail!("no daily summaries found for {month}");
    }

    let mut spread: BTreeMap<(String, String), Weighted> = BTreeMap::new();
    let mut sigma: BTreeMap<(String, String), Vec<f64>> = BTreeMap::new();
    let mut gap_count = 0_u64;
    let mut gap_ms = 0_i64;
    let mut trades = 0_u64;
    let mut volume = 0.0_f64;

    for summary in &summaries {
        let day = summary["day"].as_str().unwrap_or("unknown").to_owned();
        let Some(assets) = summary["assets"].as_object() else {
            continue;
        };
        for (asset, metrics) in assets {
            if let Some(hours) = metrics["spread_by_hour_utc"].as_object() {
                for (hour, row) in hours {
                    let samples = row["samples"].as_u64().unwrap_or(0);
                    let mean = row["mean_spread_cents"].as_f64().unwrap_or(0.0);
                    let item = spread.entry((asset.clone(), hour.clone())).or_default();
                    item.sum += mean * samples as f64;
                    item.count += samples;
                }
            }
            if let Some(rows) = metrics["ladder_sigma_history"].as_array() {
                for row in rows {
                    if let Some(value) = row["sigma_proxy"].as_f64() {
                        sigma
                            .entry((day.clone(), asset.clone()))
                            .or_default()
                            .push(value);
                    }
                }
            }
            gap_count += metrics["gaps"]["count"].as_u64().unwrap_or(0);
            gap_ms = gap_ms.saturating_add(metrics["gaps"]["duration_ms"].as_i64().unwrap_or(0));
            trades += metrics["trades"]["count"].as_u64().unwrap_or(0);
            volume += metrics["trades"]["volume_contracts"]
                .as_f64()
                .unwrap_or(0.0);
        }
    }

    let calibration = cross_day_calibration(&all_summaries, month);
    let mut report = String::new();
    writeln!(report, "# Kalshi Archivist monthly report — {month}\n")?;
    writeln!(
        report,
        "Daily summaries: {} · Public trades: {trades} ({volume:.2} contracts) · Completed gaps: {gap_count} ({:.2} hours)\n",
        summaries.len(),
        gap_ms as f64 / 3_600_000.0
    )?;
    writeln!(report, "## Mean spread by UTC hour\n")?;
    writeln!(report, "| Asset | Hour | Mean spread (¢) | Samples |")?;
    writeln!(report, "|---|---:|---:|---:|")?;
    for ((asset, hour), item) in spread {
        let mean = if item.count > 0 {
            item.sum / item.count as f64
        } else {
            0.0
        };
        writeln!(
            report,
            "| {asset} | {hour}:00 | {mean:.3} | {} |",
            item.count
        )?;
    }

    writeln!(report, "\n## YES outcomes by checkpoint-price band\n")?;
    writeln!(report, "The checkpoint nearest settlement is used once per resolved market. Ticker-level carry fields are joined across UTC-day boundaries.\n")?;
    writeln!(
        report,
        "| Asset | YES price band | Resolved | YES wins | Observed YES rate |"
    )?;
    writeln!(report, "|---|---|---:|---:|---:|")?;
    for ((asset, band), item) in calibration {
        let rate = (item.observations > 0)
            .then_some(100.0 * item.yes_wins as f64 / item.observations as f64);
        let display = rate
            .map(|value| format!("{value:.1}%"))
            .unwrap_or_else(|| "—".into());
        writeln!(
            report,
            "| {asset} | {band} | {} | {} | {display} |",
            item.observations, item.yes_wins
        )?;
    }

    writeln!(report, "\n## Hourly-ladder sigma history\n")?;
    writeln!(report, "`sigma_proxy` is weighted strike dispersion with weight `p(1-p)`; it is a monitoring proxy, not fitted implied volatility.\n")?;
    writeln!(
        report,
        "| Day | Asset | Mean sigma proxy | Min | Max | Snapshots |"
    )?;
    writeln!(report, "|---|---|---:|---:|---:|---:|")?;
    for ((day, asset), values) in sigma {
        let mean = values.iter().sum::<f64>() / values.len() as f64;
        let min = values.iter().copied().fold(f64::INFINITY, f64::min);
        let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        writeln!(
            report,
            "| {day} | {asset} | {mean:.4} | {min:.4} | {max:.4} | {} |",
            values.len()
        )?;
    }

    let report_dir = root.join("reports");
    std::fs::create_dir_all(&report_dir)?;
    let path = report_dir.join(format!("{month}.md"));
    std::fs::write(&path, report)?;
    Ok(path)
}

fn cross_day_calibration(
    summaries: &[Value],
    checkpoint_month: &str,
) -> BTreeMap<(String, String), Calibration> {
    let mut checkpoints: BTreeMap<(String, String), f64> = BTreeMap::new();
    let mut results: BTreeMap<(String, String), bool> = BTreeMap::new();
    for summary in summaries {
        let checkpoint_origin_matches = summary["day"]
            .as_str()
            .is_some_and(|day| day.starts_with(&format!("{checkpoint_month}-")));
        let Some(assets) = summary["assets"].as_object() else {
            continue;
        };
        for (asset, metrics) in assets {
            if checkpoint_origin_matches {
                if let Some(rows) = metrics["checkpoint_prices"].as_array() {
                    for row in rows {
                        if let (Some(ticker), Some(price)) =
                            (row["ticker"].as_str(), row["yes_price"].as_f64())
                        {
                            checkpoints.insert((asset.clone(), ticker.to_owned()), price);
                        }
                    }
                }
            }
            if let Some(rows) = metrics["settlement_results"].as_array() {
                for row in rows {
                    if let (Some(ticker), Some(yes_won)) =
                        (row["ticker"].as_str(), row["yes_won"].as_bool())
                    {
                        results.insert((asset.clone(), ticker.to_owned()), yes_won);
                    }
                }
            }
        }
    }
    let mut output: BTreeMap<(String, String), Calibration> = BTreeMap::new();
    for ((asset, ticker), price) in checkpoints {
        let Some(yes_won) = results.get(&(asset.clone(), ticker)) else {
            continue;
        };
        let item = output.entry((asset, price_band(price).into())).or_default();
        item.observations += 1;
        item.yes_wins += u64::from(*yes_won);
    }
    output
}

fn price_band(price: f64) -> &'static str {
    match price {
        value if value < 0.1 => "0-10%",
        value if value < 0.25 => "10-25%",
        value if value < 0.5 => "25-50%",
        value if value < 0.75 => "50-75%",
        value if value < 0.9 => "75-90%",
        _ => "90-100%",
    }
}

fn validate_month(month: &str) -> anyhow::Result<()> {
    let parsed = chrono::NaiveDate::parse_from_str(&format!("{month}-01"), "%Y-%m-%d")?;
    if parsed.format("%Y-%m").to_string() != month {
        anyhow::bail!("month must be YYYY-MM");
    }
    Ok(())
}

fn load_summaries(root: &Path) -> anyhow::Result<Vec<Value>> {
    let mut day_paths = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("");
        if path.is_dir()
            && chrono::NaiveDate::parse_from_str(name, "%Y-%m-%d").is_ok()
            && path.join("summary.json").exists()
        {
            day_paths.push((name.to_owned(), path.join("summary.json")));
        }
    }
    day_paths.sort();
    let mut by_day = BTreeMap::new();
    for (day, path) in day_paths {
        by_day.insert(day.clone(), load_summary(&path, &day)?);
    }

    let loose = root.join("summaries");
    if loose.exists() {
        let mut loose_paths = Vec::new();
        for entry in std::fs::read_dir(loose)? {
            let path = entry?.path();
            let Some(day) = path.file_stem().and_then(|value| value.to_str()) else {
                continue;
            };
            if path.extension().and_then(|value| value.to_str()) == Some("json")
                && chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_ok()
            {
                loose_paths.push((day.to_owned(), path));
            }
        }
        loose_paths.sort();
        for (day, path) in loose_paths {
            if !by_day.contains_key(&day) {
                by_day.insert(day.clone(), load_summary(&path, &day)?);
            }
        }
    }
    Ok(by_day.into_values().collect())
}

fn load_summary(path: &Path, expected_day: &str) -> anyhow::Result<Value> {
    let contents = std::fs::read(path)?;
    let summary: Value = serde_json::from_slice(&contents)?;
    if summary["day"].as_str() != Some(expected_day) {
        anyhow::bail!(
            "summary {} declares the wrong logical day (expected {expected_day})",
            path.display()
        );
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monthly_report_joins_settlement_from_next_day() {
        let root = std::env::temp_dir().join(format!("arch_report_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("summaries")).unwrap();
        let first = serde_json::json!({"day":"2026-01-31","assets":{"BTC":{
            "spread_by_hour_utc":{"01":{"samples":2,"mean_spread_cents":1.5}},
            "checkpoint_prices":[{"ticker":"T1","yes_price":0.07}],
            "settlement_results":[],
            "ladder_sigma_history":[{"sigma_proxy":42.0}],
            "gaps":{"count":0,"duration_ms":0},
            "trades":{"count":3,"volume_contracts":4.5}
        }}});
        let next = serde_json::json!({"day":"2026-02-01","assets":{"BTC":{
            "checkpoint_prices":[],"settlement_results":[{"ticker":"T1","yes_won":false}]
        }}});
        std::fs::write(
            root.join("summaries/2026-01-31.json"),
            serde_json::to_vec(&first).unwrap(),
        )
        .unwrap();
        std::fs::write(
            root.join("summaries/2026-02-01.json"),
            serde_json::to_vec(&next).unwrap(),
        )
        .unwrap();
        let report = report_month(&root, "2026-01").unwrap();
        let text = std::fs::read_to_string(report).unwrap();
        assert!(text.contains("BTC") && text.contains("42.0000"));
        assert!(text.contains("| BTC | 0-10% | 1 | 0 | 0.0% |"));

        let february = report_month(&root, "2026-02").unwrap();
        let february_text = std::fs::read_to_string(february).unwrap();
        assert!(!february_text.contains("| BTC | 0-10% | 1 | 0 | 0.0% |"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn report_counts_live_and_loose_copy_as_one_logical_day() {
        let root = std::env::temp_dir().join(format!("arch_report_dedupe_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("2026-03-01")).unwrap();
        std::fs::create_dir_all(root.join("summaries")).unwrap();
        let live = serde_json::json!({"day":"2026-03-01","assets":{"BTC":{
            "gaps":{"count":0,"duration_ms":0},
            "trades":{"count":3,"volume_contracts":4.5}
        }}});
        let stale_loose = serde_json::json!({"day":"2026-03-01","assets":{"BTC":{
            "gaps":{"count":0,"duration_ms":0},
            "trades":{"count":99,"volume_contracts":99.0}
        }}});
        std::fs::write(
            root.join("2026-03-01/summary.json"),
            serde_json::to_vec(&live).unwrap(),
        )
        .unwrap();
        std::fs::write(
            root.join("summaries/2026-03-01.json"),
            serde_json::to_vec(&stale_loose).unwrap(),
        )
        .unwrap();

        let report = report_month(&root, "2026-03").unwrap();
        let text = std::fs::read_to_string(report).unwrap();
        assert!(text.contains("Daily summaries: 1"));
        assert!(text.contains("Public trades: 3 (4.50 contracts)"));
        assert!(!text.contains("Public trades: 102"));
        let _ = std::fs::remove_dir_all(root);
    }
}
