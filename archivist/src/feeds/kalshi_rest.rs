//! Kalshi public REST: open-window discovery, fixed-point orderbook tops, and
//! settlement polling. No request in this module accepts authentication data.

use crate::feeds::public_http::PublicHttp;
use crate::types::{Event, FixedBookTop, WindowInfo};
use anyhow::{bail, Context};
use chrono::{DateTime, Utc};
use flate2::bufread::GzDecoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use tokio::sync::mpsc::Sender;

#[derive(Clone)]
pub struct KalshiRest {
    base: String,
    http: PublicHttp,
}

impl KalshiRest {
    pub fn new(base: String, http: PublicHttp) -> Self {
        Self { base, http }
    }

    pub async fn discover_active(&self, series: &str) -> anyhow::Result<Option<WindowInfo>> {
        let url = format!(
            "{}/markets?series_ticker={series}&status=open&limit=100",
            self.base
        );
        let response = self.http.get_json(&url).await?;
        Ok(parse_active_window(&response, series, Utc::now()))
    }

    pub async fn orderbook_top(&self, ticker: &str) -> anyhow::Result<FixedBookTop> {
        let url = format!("{}/markets/{ticker}/orderbook", self.base);
        let response = self.http.get_json(&url).await?;
        parse_orderbook_top(&response, Utc::now())
    }

    pub async fn market_result(&self, ticker: &str) -> anyhow::Result<Option<bool>> {
        let url = format!("{}/markets/{ticker}", self.base);
        let response = self.http.get_json(&url).await?;
        parse_market_result(&response)
    }
}

fn parse_active_window(response: &Value, series: &str, now: DateTime<Utc>) -> Option<WindowInfo> {
    response["markets"]
        .as_array()?
        .iter()
        .filter_map(|market| {
            let ticker = market["ticker"].as_str()?;
            if !ticker.starts_with(&format!("{series}-")) {
                return None;
            }
            let close_ts = market["close_time"]
                .as_str()?
                .parse::<DateTime<Utc>>()
                .ok()?;
            if close_ts <= now {
                return None;
            }
            let strike = strike_for_market(market)?;
            let open_ts = market["open_time"]
                .as_str()
                .and_then(|value| value.parse::<DateTime<Utc>>().ok())
                .unwrap_or(close_ts - chrono::Duration::minutes(15));
            Some(WindowInfo {
                ticker: ticker.to_owned(),
                strike,
                open_ts,
                close_ts,
            })
        })
        .min_by_key(|window| window.close_ts)
}

pub(crate) fn strike_for_market(market: &Value) -> Option<f64> {
    let strike_fields = if market["strike_type"].as_str() == Some("custom") {
        &market["custom_strike"]
    } else {
        market
    };
    let floor = parse_f64(&strike_fields["floor_strike"]);
    let cap = parse_f64(&strike_fields["cap_strike"]);
    let strike = match strike_fields["strike_type"].as_str()? {
        "greater" | "greater_or_equal" => floor,
        "less" | "less_or_equal" => cap,
        "between" => match (floor, cap) {
            (Some(low), Some(high)) if high >= low => Some((low + high) / 2.0),
            _ => None,
        },
        "functional" => parse_f64(&strike_fields["functional_strike"]),
        _ => None,
    }?;
    (strike.is_finite() && strike > 0.0).then_some(strike)
}

fn parse_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.parse::<f64>().ok()))
        .filter(|number| number.is_finite())
}

pub(crate) fn decimal_to_units(text: &str) -> anyhow::Result<i64> {
    let text = text.trim();
    if text.is_empty() || text.starts_with('-') || text.starts_with('+') {
        bail!("invalid unsigned fixed-point decimal {text:?}");
    }
    let mut parts = text.split('.');
    let whole = parts.next().context("missing decimal whole part")?;
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.len() > 4
    {
        bail!("invalid four-place decimal {text:?}");
    }
    let whole: i64 = whole.parse().context("fixed-point whole-part overflow")?;
    let mut fractional: i64 = if fraction.is_empty() {
        0
    } else {
        fraction.parse()?
    };
    for _ in fraction.len()..4 {
        fractional = fractional.checked_mul(10).context("fixed-point overflow")?;
    }
    whole
        .checked_mul(10_000)
        .and_then(|value| value.checked_add(fractional))
        .context("fixed-point overflow")
}

fn canonical_decimal(value: &Value, field: &str) -> anyhow::Result<String> {
    let text = value
        .as_str()
        .with_context(|| format!("{field} must be a decimal string"))?;
    let _ = decimal_to_units(text).with_context(|| format!("invalid {field}"))?;
    Ok(text.to_owned())
}

fn best_level(value: &Value, field: &str) -> anyhow::Result<Option<(i64, String, String)>> {
    let Some(levels) = value.as_array() else {
        if value.is_null() {
            return Ok(None);
        }
        bail!("{field} must be an array or null");
    };
    let mut best = None;
    for level in levels {
        let pair = level
            .as_array()
            .with_context(|| format!("{field} level must be an array"))?;
        if pair.len() != 2 {
            bail!("{field} level must contain price and count");
        }
        let price = canonical_decimal(&pair[0], "price_dollars")?;
        let units = decimal_to_units(&price)?;
        if !(0..=10_000).contains(&units) {
            bail!("binary price outside $0..$1");
        }
        let count = canonical_decimal(&pair[1], "count_fp")?;
        best = match best {
            Some((best_units, _, _)) if best_units >= units => best,
            _ => Some((units, price, count)),
        };
    }
    Ok(best)
}

pub(crate) fn parse_orderbook_top(
    response: &Value,
    received_at: DateTime<Utc>,
) -> anyhow::Result<FixedBookTop> {
    let orderbook = response["orderbook_fp"]
        .as_object()
        .context("orderbook response missing orderbook_fp")?;
    let yes = best_level(
        orderbook.get("yes_dollars").unwrap_or(&Value::Null),
        "yes_dollars",
    )?;
    let no = best_level(
        orderbook.get("no_dollars").unwrap_or(&Value::Null),
        "no_dollars",
    )?;
    if matches!((&yes, &no), (Some((yes_units, _, _)), Some((no_units, _, _))) if yes_units + no_units > 10_000)
    {
        bail!("crossed complementary orderbook");
    }
    let yes_ask_dollars = no
        .as_ref()
        .map(|(units, _, _)| format_units(10_000 - units));
    Ok(FixedBookTop {
        yes_bid_dollars: yes.as_ref().map(|(_, price, _)| price.clone()),
        yes_ask_dollars,
        yes_bid_size_fp: yes
            .as_ref()
            .map(|(_, _, count)| count.clone())
            .unwrap_or_else(|| "0.00".into()),
        yes_ask_size_fp: no
            .as_ref()
            .map(|(_, _, count)| count.clone())
            .unwrap_or_else(|| "0.00".into()),
        ts: received_at,
    })
}

fn format_units(units: i64) -> String {
    format!("{}.{:04}", units / 10_000, units % 10_000)
}

fn parse_market_result(response: &Value) -> anyhow::Result<Option<bool>> {
    match response["market"]["result"].as_str() {
        Some("yes") => Ok(Some(true)),
        Some("no") => Ok(Some(false)),
        Some("") | Some("scalar") | None => Ok(None),
        Some(other) => bail!("unexpected binary market result {other:?}"),
    }
}

#[derive(Default, Deserialize, Serialize)]
struct SettlementLedgerFile {
    version: u32,
    pending: BTreeSet<String>,
}

#[derive(Default)]
struct ArchiveSettlementState {
    windows: BTreeSet<String>,
    results: HashSet<String>,
}

fn settlement_ledger_path(root: &Path, asset: &str) -> PathBuf {
    root.join("state")
        .join("pending_settlements")
        .join(format!("{asset}.json"))
}

fn load_settlement_ledger(root: &Path, asset: &str) -> anyhow::Result<BTreeSet<String>> {
    let path = settlement_ledger_path(root, asset);
    if !path.exists() {
        return Ok(BTreeSet::new());
    }
    let ledger: SettlementLedgerFile = serde_json::from_slice(&std::fs::read(path)?)?;
    if ledger.version != 1 {
        anyhow::bail!("unsupported settlement ledger version {}", ledger.version);
    }
    Ok(ledger.pending)
}

fn persist_settlement_ledger(
    root: &Path,
    asset: &str,
    pending: &BTreeSet<String>,
) -> anyhow::Result<()> {
    let path = settlement_ledger_path(root, asset);
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("settlement ledger has no parent"))?;
    std::fs::create_dir_all(parent)?;
    let temp = parent.join(format!(".{asset}.{}.tmp", std::process::id()));
    let encoded = serde_json::to_vec_pretty(&SettlementLedgerFile {
        version: 1,
        pending: pending.clone(),
    })?;
    let result = (|| -> anyhow::Result<()> {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(&encoded)?;
        file.flush()?;
        file.sync_all()?;
        std::fs::rename(&temp, &path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temp);
    }
    result
}

fn visit_complete_gzip_members<F>(path: &Path, mut visit: F) -> anyhow::Result<()>
where
    F: FnMut(&str),
{
    let mut input = BufReader::new(std::fs::File::open(path)?);
    loop {
        if input.fill_buf()?.is_empty() {
            return Ok(());
        }
        let mut decoder = GzDecoder::new(&mut input);
        let mut member = String::new();
        match decoder.read_to_string(&mut member) {
            Ok(_) => visit(&member),
            Err(error) => {
                eprintln!(
                    "[settlement] ignoring incomplete trailing gzip member in {}: {error}",
                    path.display()
                );
                return Ok(());
            }
        }
    }
}

fn scan_archive_settlements(root: &Path, asset: &str) -> anyhow::Result<ArchiveSettlementState> {
    let mut state = ArchiveSettlementState::default();
    let mut days: Vec<PathBuf> = std::fs::read_dir(root)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| chrono::NaiveDate::parse_from_str(name, "%Y-%m-%d").is_ok())
        })
        .collect();
    days.sort();
    for day in days.iter().rev().take(3) {
        let path = day.join(format!("{asset}.jsonl.gz"));
        if !path.exists() {
            continue;
        }
        visit_complete_gzip_members(&path, |member| {
            for line in member.lines() {
                let Ok(value) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                match value["t"].as_str() {
                    Some("w") => {
                        if let Some(ticker) = value["k"].as_str() {
                            state.windows.insert(ticker.to_owned());
                        }
                    }
                    Some("r") if value["y"].as_i64().is_some() => {
                        if let Some(ticker) = value["k"].as_str() {
                            state.results.insert(ticker.to_owned());
                        }
                    }
                    _ => {}
                }
            }
        })?;
    }

    let mut summary_paths = Vec::new();
    for day in &days {
        let path = day.join("summary.json");
        if path.exists() {
            summary_paths.push(path);
        }
    }
    let loose = root.join("summaries");
    if loose.exists() {
        summary_paths.extend(
            std::fs::read_dir(loose)?
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("json")),
        );
    }
    for path in summary_paths {
        let Ok(summary) = serde_json::from_slice::<Value>(&std::fs::read(path)?) else {
            continue;
        };
        if let Some(rows) = summary["assets"][asset]["settlement_results"].as_array() {
            for row in rows {
                if let (Some(ticker), Some(_)) = (row["ticker"].as_str(), row["yes_won"].as_bool())
                {
                    state.results.insert(ticker.to_owned());
                }
            }
        }
    }
    Ok(state)
}

fn reconcile_pending_settlements(
    pending: &BTreeSet<String>,
    archive: &ArchiveSettlementState,
    active_ticker: &str,
    seed_from_windows: bool,
) -> BTreeSet<String> {
    let mut reconciled = pending.clone();
    if seed_from_windows {
        reconciled.extend(
            archive
                .windows
                .iter()
                .filter(|candidate| !archive.results.contains(*candidate))
                .cloned(),
        );
    }
    reconciled
        .retain(|candidate| candidate != active_ticker && !archive.results.contains(candidate));
    reconciled
}

fn spawn_settlement_task(api: KalshiRest, tx: Sender<Event>, asset: String, ticker: String) {
    tokio::spawn(async move {
        let yes_won = await_settlement(&asset, std::time::Duration::from_secs(15), || {
            api.market_result(&ticker)
        })
        .await;
        let _ = tx
            .send(Event::Settlement {
                asset,
                ticker,
                yes_won: Some(yes_won),
            })
            .await;
    });
}

#[allow(clippy::too_many_arguments)]
fn activate_pending_settlements(
    archive_root: &Path,
    asset: &str,
    next: BTreeSet<String>,
    pending: &mut BTreeSet<String>,
    active: &mut HashSet<String>,
    api: &KalshiRest,
    tx: &Sender<Event>,
    force_persist: bool,
) -> bool {
    if (force_persist || next != *pending)
        && persist_settlement_ledger(archive_root, asset, &next)
            .map_err(|error| {
                eprintln!("[kalshi:{asset}] settlement ledger write deferred: {error:#}");
            })
            .is_err()
    {
        return false;
    }
    *pending = next;
    active.retain(|candidate| pending.contains(candidate));
    for unresolved in pending.iter().cloned() {
        if active.insert(unresolved.clone()) {
            spawn_settlement_task(
                api.clone(),
                tx.clone(),
                asset.to_owned(),
                unresolved,
            );
        }
    }
    true
}

pub struct LaneFeedConfig {
    pub base: String,
    pub asset: String,
    pub series: String,
    pub book_poll_ms: u64,
    pub discovery_poll_s: u64,
    pub stagger_ms: u64,
    pub archive_root: PathBuf,
}

pub async fn run_lane(http: PublicHttp, config: LaneFeedConfig, tx: Sender<Event>) {
    let LaneFeedConfig {
        base,
        asset,
        series,
        book_poll_ms,
        discovery_poll_s,
        stagger_ms,
        archive_root,
    } = config;
    tokio::time::sleep(std::time::Duration::from_millis(stagger_ms)).await;
    let api = KalshiRest::new(base, http);
    let mut current_window: Option<WindowInfo> = None;
    let mut last_discovery = std::time::Instant::now() - std::time::Duration::from_secs(3_600);
    let mut discovery_gap = None;
    let mut book_gap = None;
    let mut pending = match load_settlement_ledger(&archive_root, &asset) {
        Ok(pending) => pending,
        Err(error) => {
            // The append-only archive remains the recovery source of truth.
            // Keep the lane alive and preserve the unreadable ledger for
            // inspection; a successful reconciliation replaces it atomically.
            eprintln!(
                "[kalshi:{asset}] settlement ledger unreadable; rebuilding from archive: {error:#}"
            );
            BTreeSet::new()
        }
    };
    let mut startup_pending_started = false;
    let mut active_settlements = HashSet::new();
    let loaded = pending.clone();
    activate_pending_settlements(
        &archive_root,
        &asset,
        loaded,
        &mut pending,
        &mut active_settlements,
        &api,
        &tx,
        false,
    );
    loop {
        if last_discovery.elapsed().as_secs() >= discovery_poll_s {
            let now = Utc::now();
            let discovered = match api.discover_active(&series).await {
                Ok(window) => {
                    emit_recovery(&tx, &asset, "kalshi_discovery", &mut discovery_gap).await;
                    if window.is_none() {
                        eprintln!("[kalshi:{asset}] no open market for {series}");
                    }
                    window
                }
                Err(error) => {
                    eprintln!("[kalshi:{asset}] discovery error: {error:#}");
                    discovery_gap.get_or_insert_with(Utc::now);
                    None
                }
            };

            let old_is_retired = current_window.as_ref().is_some_and(|old| {
                discovered
                    .as_ref()
                    .is_some_and(|new| new.ticker != old.ticker)
                    || (discovered.is_none() && old.close_ts <= now)
            });
            let mut next_pending = pending.clone();
            if old_is_retired {
                if let Some(old) = &current_window {
                    next_pending.insert(old.ticker.clone());
                }
            }
            let active_ticker = discovered
                .as_ref()
                .map(|window| window.ticker.as_str())
                .or_else(|| {
                    current_window
                        .as_ref()
                        .filter(|window| window.close_ts > now)
                        .map(|window| window.ticker.as_str())
                });

            let mut archive_scan_ok = false;
            if !startup_pending_started || !next_pending.is_empty() || old_is_retired {
                match scan_archive_settlements(&archive_root, &asset) {
                    Ok(archive) => {
                        next_pending = reconcile_pending_settlements(
                            &next_pending,
                            &archive,
                            active_ticker.unwrap_or(""),
                            !startup_pending_started,
                        );
                        archive_scan_ok = true;
                    }
                    Err(error) => eprintln!(
                        "[kalshi:{asset}] settlement archive scan deferred: {error:#}"
                    ),
                }
            }
            let transition_durable = activate_pending_settlements(
                &archive_root,
                &asset,
                next_pending,
                &mut pending,
                &mut active_settlements,
                &api,
                &tx,
                archive_scan_ok && !startup_pending_started,
            );
            if transition_durable {
                if archive_scan_ok {
                    startup_pending_started = true;
                }
                if let Some(window) = discovered {
                    current_window = Some(window.clone());
                    let _ = tx
                        .send(Event::LaneWindow {
                            asset: asset.clone(),
                            window,
                        })
                        .await;
                } else if old_is_retired {
                    current_window = None;
                }
            } else if old_is_retired {
                eprintln!(
                    "[kalshi:{asset}] rollover held until settlement ledger is durable"
                );
            }
            last_discovery = std::time::Instant::now();
        }
        if let Some(active_window) = &current_window {
            match api.orderbook_top(&active_window.ticker).await {
                Ok(book) => {
                    emit_recovery(&tx, &asset, "kalshi_book", &mut book_gap).await;
                    let _ = tx
                        .send(Event::LaneBook {
                            asset: asset.clone(),
                            book,
                        })
                        .await;
                }
                Err(error) => {
                    eprintln!("[kalshi:{asset}] book error: {error:#}");
                    book_gap.get_or_insert_with(Utc::now);
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(book_poll_ms)).await;
    }
}

async fn await_settlement<F, Fut>(asset: &str, delay: std::time::Duration, mut poll: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Option<bool>>>,
{
    loop {
        tokio::time::sleep(delay).await;
        match poll().await {
            Ok(Some(yes_won)) => return yes_won,
            Ok(None) => {}
            Err(error) => eprintln!("[kalshi:{asset}] settlement poll error: {error:#}"),
        }
    }
}

async fn emit_recovery(
    tx: &Sender<Event>,
    asset: &str,
    source: &str,
    start: &mut Option<DateTime<Utc>>,
) {
    if let Some(start) = start.take() {
        let _ = tx
            .send(Event::Gap {
                asset: asset.to_owned(),
                source: source.to_owned(),
                start,
                end: Utc::now(),
                reason: format!("{source} recovered"),
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recorder::{rec_result, rec_window, DayWriter};

    #[test]
    fn current_market_fixture_uses_strike_type_and_floor() {
        let body: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/market_open_current.json"
        ))
        .unwrap();
        let now = "2026-07-21T05:01:00Z".parse().unwrap();
        let window = parse_active_window(&body, "KXBTC15M", now).unwrap();
        assert_eq!(window.ticker, "KXBTC15M-26JUL210115-15");
        assert!((window.strike - 65_483.13).abs() < 1e-9);
    }

    #[test]
    fn current_fixed_point_orderbook_preserves_subpenny_and_fractional_values() {
        let body: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/orderbook_fp_current.json"
        ))
        .unwrap();
        let book = parse_orderbook_top(&body, Utc::now()).unwrap();
        assert_eq!(book.yes_bid_dollars.as_deref(), Some("0.6400"));
        assert_eq!(book.yes_ask_dollars.as_deref(), Some("0.6500"));
        assert_eq!(book.yes_bid_size_fp, "2181.66");
        assert_eq!(book.yes_ask_size_fp, "444.84");
    }

    #[test]
    fn settled_result_fixture_maps_only_binary_results() {
        let body: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/market_settled_current.json"
        ))
        .unwrap();
        assert_eq!(parse_market_result(&body).unwrap(), Some(false));
    }

    #[test]
    fn strike_semantics_cover_thresholds_and_ranges() {
        let greater = serde_json::json!({"strike_type":"greater_or_equal","floor_strike":12.5});
        let less = serde_json::json!({"strike_type":"less","cap_strike":9.0});
        let between =
            serde_json::json!({"strike_type":"between","floor_strike":10.0,"cap_strike":12.0});
        let custom = serde_json::json!({"strike_type":"custom","custom_strike":{
            "strike_type":"between","floor_strike":"0.2500000","cap_strike":"0.2549999"
        }});
        assert_eq!(strike_for_market(&greater), Some(12.5));
        assert_eq!(strike_for_market(&less), Some(9.0));
        assert_eq!(strike_for_market(&between), Some(11.0));
        assert!((strike_for_market(&custom).unwrap() - 0.252_499_95).abs() < 1e-12);
    }

    #[tokio::test]
    async fn settlement_keeps_retrying_until_binary_result() {
        let mut outcomes = std::collections::VecDeque::new();
        for _ in 0..10 {
            outcomes.push_back(Ok(None));
        }
        for _ in 0..11 {
            outcomes.push_back(Err(anyhow::anyhow!("transient")));
        }
        outcomes.push_back(Ok(Some(true)));
        let mut calls = 0_u64;
        let result = await_settlement("TEST", std::time::Duration::ZERO, || {
            calls += 1;
            std::future::ready(outcomes.pop_front().expect("test outcome"))
        })
        .await;
        assert!(result);
        assert_eq!(calls, 22);
        assert!(outcomes.is_empty());
    }

    #[test]
    fn pending_settlement_survives_restart_until_result_is_committed() {
        let root =
            std::env::temp_dir().join(format!("arch_settlement_ledger_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let ticker = "KXBTC15M-PREVIOUS".to_owned();
        let pending = BTreeSet::from([ticker.clone()]);
        persist_settlement_ledger(&root, "BTC", &pending).unwrap();
        assert_eq!(load_settlement_ledger(&root, "BTC").unwrap(), pending);

        let now = "2026-07-21T05:16:00Z".parse::<DateTime<Utc>>().unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), now);
        writer.push(
            "BTC",
            rec_window(
                now,
                "BTC",
                &ticker,
                100.0,
                now - chrono::Duration::minutes(16),
                now - chrono::Duration::minutes(1),
            ),
        );
        writer.flush().unwrap();
        let before = scan_archive_settlements(&root, "BTC").unwrap();
        assert!(before.windows.contains(&ticker));
        assert!(!before.results.contains(&ticker));

        writer.push("BTC", rec_result(now, "BTC", &ticker, Some(true)));
        writer.flush().unwrap();
        let after = scan_archive_settlements(&root, "BTC").unwrap();
        assert!(after.results.contains(&ticker));
        let reconciled = reconcile_pending_settlements(
            &load_settlement_ledger(&root, "BTC").unwrap(),
            &after,
            "KXBTC15M-CURRENT",
            false,
        );
        persist_settlement_ledger(&root, "BTC", &reconciled).unwrap();
        assert!(load_settlement_ledger(&root, "BTC").unwrap().is_empty());
        let _ = std::fs::remove_dir_all(root);
    }
}
