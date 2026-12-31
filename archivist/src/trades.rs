//! Public REST trade capture. Every deduplicated print contributes to an exact
//! ticker-minute aggregate. Seven hash-stable examples plus the largest print
//! are retained per 15-minute ticker so storage remains bounded.

use crate::feeds::kalshi_rest::decimal_to_units;
use crate::feeds::public_http::PublicHttp;
use crate::types::{Event, LaneSpec, TradePrint, TradeRollup};
use chrono::{DateTime, TimeZone, Utc};
use flate2::bufread::GzDecoder;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use tokio::sync::{mpsc::Sender, watch};

const REPLAY_SECONDS: i64 = 35 * 60;
const SAMPLE_WINDOW_SECONDS: i64 = 15 * 60;
const FINALIZE_LATENESS_SECONDS: i64 = 90;
const DEDUP_RETENTION_SECONDS: i64 = 30 * 60;

pub fn parse_trades(response: &Value, lanes: &[LaneSpec]) -> anyhow::Result<Vec<TradePrint>> {
    let rows = response["trades"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("trades response missing trades array"))?;
    let mut parsed = Vec::new();
    for row in rows {
        let ticker = required_text(row, "ticker")?;
        let Some(lane) = lanes
            .iter()
            .find(|lane| ticker.starts_with(&format!("{}-", lane.series)))
        else {
            continue;
        };
        let price = required_decimal(row, "yes_price_dollars")?;
        if !(0..=10_000).contains(&decimal_to_units(price)?) {
            anyhow::bail!("trade price outside binary range");
        }
        let count = required_decimal(row, "count_fp")?;
        let side = row["taker_outcome_side"]
            .as_str()
            .or_else(|| row["taker_side"].as_str())
            .ok_or_else(|| anyhow::anyhow!("trade missing taker outcome side"))?;
        if !matches!(side, "yes" | "no") {
            anyhow::bail!("invalid taker outcome side {side:?}");
        }
        let created_at = required_text(row, "created_time")?
            .parse::<DateTime<Utc>>()
            .map_err(|_| anyhow::anyhow!("invalid trade created_time"))?;
        parsed.push(TradePrint {
            trade_id: required_text(row, "trade_id")?.to_owned(),
            ticker: ticker.to_owned(),
            asset: lane.asset.clone(),
            yes_price_dollars: price.to_owned(),
            count_fp: count.to_owned(),
            taker_outcome_side: side.to_owned(),
            created_at,
            is_block_trade: row["is_block_trade"].as_bool().unwrap_or(false),
        });
    }
    parsed.sort_by_key(|trade| trade.created_at);
    Ok(parsed)
}

fn required_text<'a>(row: &'a Value, name: &str) -> anyhow::Result<&'a str> {
    row[name]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("trade missing {name}"))
}

fn required_decimal<'a>(row: &'a Value, name: &str) -> anyhow::Result<&'a str> {
    let value = required_text(row, name)?;
    decimal_to_units(value).map_err(|_| anyhow::anyhow!("trade has invalid {name}"))?;
    Ok(value)
}

#[derive(Default)]
struct Aggregate {
    prints: u64,
    count: i128,
    yes_prints: u64,
    yes_count: i128,
    no_prints: u64,
    no_count: i128,
    price_quantity: i128,
    quantity_squared: i128,
    price_squared_quantity: i128,
    open_price: Option<i64>,
    close_price: i64,
    low_price: i64,
    high_price: i64,
    max_count: i64,
    block_prints: u64,
    block_count: i128,
    first_ts_ms: i64,
    last_ts_ms: i64,
    first_order_ns: i64,
    last_order_ns: i64,
    first_trade_id: String,
    last_trade_id: String,
}

impl Aggregate {
    fn add(&mut self, trade: &TradePrint) -> anyhow::Result<()> {
        let price = decimal_to_units(&trade.yes_price_dollars)?;
        let count = decimal_to_units(&trade.count_fp)?;
        let p = i128::from(price);
        let q = i128::from(count);
        let timestamp = trade.created_at.timestamp_millis();
        let order_ns = trade
            .created_at
            .timestamp_nanos_opt()
            .unwrap_or_else(|| timestamp.saturating_mul(1_000_000));
        let first_key = (self.first_order_ns, self.first_trade_id.as_str());
        let last_key = (self.last_order_ns, self.last_trade_id.as_str());
        let trade_key = (order_ns, trade.trade_id.as_str());
        if self.open_price.is_none() || trade_key < first_key {
            self.open_price = Some(price);
            self.first_ts_ms = timestamp;
            self.first_order_ns = order_ns;
            self.first_trade_id.clone_from(&trade.trade_id);
        }
        if self.prints == 0 || trade_key > last_key {
            self.close_price = price;
            self.last_ts_ms = timestamp;
            self.last_order_ns = order_ns;
            self.last_trade_id.clone_from(&trade.trade_id);
        }
        if self.prints == 0 {
            self.low_price = price;
            self.high_price = price;
        } else {
            self.low_price = self.low_price.min(price);
            self.high_price = self.high_price.max(price);
        }
        self.max_count = self.max_count.max(count);
        self.prints += 1;
        self.count += q;
        self.price_quantity += p * q;
        self.quantity_squared += q * q;
        self.price_squared_quantity += p * p * q;
        match trade.taker_outcome_side.as_str() {
            "yes" => {
                self.yes_prints += 1;
                self.yes_count += q;
            }
            "no" => {
                self.no_prints += 1;
                self.no_count += q;
            }
            _ => anyhow::bail!("invalid trade side during aggregation"),
        }
        if trade.is_block_trade {
            self.block_prints += 1;
            self.block_count += q;
        }
        Ok(())
    }

    fn into_rollup(self, asset: String, ticker: String, minute: i64) -> TradeRollup {
        let minute_start = Utc
            .timestamp_opt(minute.saturating_mul(60), 0)
            .single()
            .unwrap_or_else(Utc::now);
        TradeRollup {
            asset,
            ticker,
            minute_start,
            prints: self.prints,
            count_fp: format_units(self.count),
            yes_prints: self.yes_prints,
            yes_count_fp: format_units(self.yes_count),
            no_prints: self.no_prints,
            no_count_fp: format_units(self.no_count),
            price_quantity_1e8: self.price_quantity.to_string(),
            quantity_squared_1e8: self.quantity_squared.to_string(),
            price_squared_quantity_1e12: self.price_squared_quantity.to_string(),
            open_price_1e4: self.open_price.unwrap_or_default(),
            close_price_1e4: self.close_price,
            low_price_1e4: self.low_price,
            high_price_1e4: self.high_price,
            max_count_1e4: self.max_count,
            block_prints: self.block_prints,
            block_count_fp: format_units(self.block_count),
            first_ts_ms: self.first_ts_ms,
            last_ts_ms: self.last_ts_ms,
        }
    }
}

#[derive(Default)]
struct TickerSampler {
    bottom_hashes: Vec<([u8; 32], TradePrint)>,
    largest: Option<(i64, TradePrint)>,
    close_ts: i64,
}

impl TickerSampler {
    fn add(&mut self, trade: TradePrint) {
        let trade_ts = trade.created_at.timestamp();
        self.close_ts = self.close_ts.max(
            trade_ts.div_euclid(SAMPLE_WINDOW_SECONDS).saturating_add(1) * SAMPLE_WINDOW_SECONDS,
        );
        let digest: [u8; 32] = Sha256::digest(trade.trade_id.as_bytes()).into();
        if self.bottom_hashes.len() < 7 {
            self.bottom_hashes.push((digest, trade.clone()));
        } else if let Some((index, (largest_digest, _))) = self
            .bottom_hashes
            .iter()
            .enumerate()
            .max_by_key(|(_, (candidate, _))| *candidate)
        {
            if digest < *largest_digest {
                self.bottom_hashes[index] = (digest, trade.clone());
            }
        }
        let count = decimal_to_units(&trade.count_fp).unwrap_or_default();
        let replace_largest = self
            .largest
            .as_ref()
            .is_none_or(|(largest_count, largest)| {
                count > *largest_count
                    || (count == *largest_count && trade.trade_id < largest.trade_id)
            });
        if replace_largest {
            self.largest = Some((count, trade));
        }
    }

    fn into_trades(self) -> Vec<TradePrint> {
        let mut unique: BTreeMap<String, TradePrint> = self
            .bottom_hashes
            .into_iter()
            .map(|(_, trade)| (trade.trade_id.clone(), trade))
            .collect();
        if let Some((_, largest)) = self.largest {
            unique.insert(largest.trade_id.clone(), largest);
        }
        let mut trades: Vec<TradePrint> = unique.into_values().collect();
        trades.sort_by_key(|trade| trade.created_at);
        trades
    }
}

#[derive(Default)]
struct TradeReducer {
    aggregates: BTreeMap<i64, BTreeMap<(String, String), Aggregate>>,
    samplers: BTreeMap<(String, String), TickerSampler>,
}

impl TradeReducer {
    fn ingest(&mut self, trade: TradePrint) -> anyhow::Result<()> {
        let minute = trade.created_at.timestamp().div_euclid(60);
        self.aggregates
            .entry(minute)
            .or_default()
            .entry((trade.asset.clone(), trade.ticker.clone()))
            .or_default()
            .add(&trade)?;
        self.samplers
            .entry((trade.asset.clone(), trade.ticker.clone()))
            .or_default()
            .add(trade);
        Ok(())
    }

    fn finalize_ready(
        &mut self,
        now: DateTime<Utc>,
        emitted_rollups: &mut HashSet<(String, i64)>,
        emitted_sample_tickers: &mut HashSet<String>,
    ) -> Vec<Event> {
        let cutoff = now.timestamp().saturating_sub(FINALIZE_LATENESS_SECONDS);
        let minutes: Vec<i64> = self
            .aggregates
            .range(..)
            .filter(|(minute, _)| minute.saturating_mul(60).saturating_add(60) <= cutoff)
            .map(|(minute, _)| *minute)
            .collect();
        let mut events = Vec::new();
        for minute in minutes {
            if let Some(aggregates) = self.aggregates.remove(&minute) {
                for ((asset, ticker), aggregate) in aggregates {
                    if emitted_rollups.insert((ticker.clone(), minute)) {
                        events.push(Event::TradeRollup(
                            aggregate.into_rollup(asset, ticker, minute),
                        ));
                    }
                }
            }
        }
        let sampler_keys: Vec<(String, String)> = self
            .samplers
            .iter()
            .filter(|(_, sampler)| sampler.close_ts <= cutoff)
            .map(|(key, _)| key.clone())
            .collect();
        for key in sampler_keys {
            if let Some(sampler) = self.samplers.remove(&key) {
                if emitted_sample_tickers.insert(key.1) {
                    let trades = sampler.into_trades();
                    if !trades.is_empty() {
                        events.push(Event::TradeSampleBatch(trades));
                    }
                }
            }
        }
        events
    }
}

#[derive(Default)]
struct CommitState {
    rollups: HashSet<(String, i64)>,
    sampled_tickers: HashSet<String>,
    latest_trade_ts: Option<i64>,
}

fn visit_complete_gzip_members<F>(path: &Path, mut visit: F) -> anyhow::Result<()>
where
    F: FnMut(&str) -> anyhow::Result<()>,
{
    let mut input = BufReader::new(std::fs::File::open(path)?);
    loop {
        if input.fill_buf()?.is_empty() {
            return Ok(());
        }
        let mut decoder = GzDecoder::new(&mut input);
        let mut member = String::new();
        match decoder.read_to_string(&mut member) {
            Ok(_) => visit(&member)?,
            Err(error) => {
                eprintln!(
                    "[trades] ignoring incomplete trailing gzip member in {}: {error}",
                    path.display()
                );
                return Ok(());
            }
        }
    }
}

fn scan_committed_output(root: &Path) -> anyhow::Result<CommitState> {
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
    let mut state = CommitState::default();
    for day in days.into_iter().rev().take(2) {
        for entry in std::fs::read_dir(day)? {
            let path = entry?.path();
            if !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".jsonl.gz"))
            {
                continue;
            }
            visit_complete_gzip_members(&path, |member| {
                let mut member_sample_tickers = HashSet::new();
                for line in member.lines() {
                    let Ok(value) = serde_json::from_str::<Value>(line) else {
                        continue;
                    };
                    match value["t"].as_str() {
                        Some("xa") => {
                            if let (Some(ticker), Some(ts)) =
                                (value["k"].as_str(), value["ts"].as_i64())
                            {
                                state
                                    .rollups
                                    .insert((ticker.to_owned(), ts.div_euclid(60_000)));
                                state.latest_trade_ts = Some(
                                    state
                                        .latest_trade_ts
                                        .unwrap_or(i64::MIN)
                                        .max(ts.div_euclid(1_000)),
                                );
                            }
                        }
                        Some("x") => {
                            if let Some(ticker) = value["k"].as_str() {
                                member_sample_tickers.insert(ticker.to_owned());
                            }
                            if let Some(ts) = value["ts"].as_i64() {
                                state.latest_trade_ts = Some(
                                    state
                                        .latest_trade_ts
                                        .unwrap_or(i64::MIN)
                                        .max(ts.div_euclid(1_000)),
                                );
                            }
                        }
                        Some("xs") => {
                            if let Some(ticker) = value["k"].as_str() {
                                state.sampled_tickers.insert(ticker.to_owned());
                            }
                        }
                        _ => {}
                    }
                }
                // Pre-v4 sample batches had no explicit commit marker. A fully
                // decoded gzip member is their durable commit boundary.
                state.sampled_tickers.extend(member_sample_tickers);
                Ok(())
            })?;
        }
    }
    Ok(state)
}

fn format_units(units: i128) -> String {
    format!("{}.{:04}", units / 10_000, units % 10_000)
}

async fn emit(events: Vec<Event>, tx: &Sender<Event>) -> bool {
    for event in events {
        if tx.send(event).await.is_err() {
            return false;
        }
    }
    true
}

fn restart_min_ts(latest_trade_ts: Option<i64>, now_ts: i64) -> i64 {
    let replay_floor = now_ts.saturating_sub(REPLAY_SECONDS);
    latest_trade_ts
        // A committed print can be anywhere inside its ticker. Rewind a full
        // ticker before polling so an uncommitted sample is never rebuilt from
        // only the suffix that followed the last durable print.
        .map(|timestamp| {
            timestamp
                .saturating_sub(SAMPLE_WINDOW_SECONDS)
                .div_euclid(60)
                .saturating_mul(60)
        })
        .unwrap_or(replay_floor)
        .min(replay_floor)
}

pub async fn run(
    http: PublicHttp,
    base: String,
    poll_ms: u64,
    archive_root: PathBuf,
    lane_rx: watch::Receiver<Vec<LaneSpec>>,
    tx: Sender<Event>,
) {
    let committed = loop {
        match scan_committed_output(&archive_root) {
            Ok(state) => break state,
            Err(error) => {
                eprintln!("[trades] archive commit scan failed; retrying in 60s: {error:#}");
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        }
    };
    let mut min_ts = restart_min_ts(committed.latest_trade_ts, Utc::now().timestamp());
    let mut emitted_rollups = committed.rollups;
    let mut emitted_sample_tickers = committed.sampled_tickers;
    let mut seen: HashMap<String, i64> = HashMap::new();
    let mut pending_newest = min_ts;
    let mut cursor: Option<String> = None;
    let mut gap_start = None;
    let mut reducer = TradeReducer::default();
    loop {
        let lanes = lane_rx.borrow().clone();
        if lanes.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(poll_ms)).await;
            continue;
        }
        let mut poll_ok = true;
        for _ in 0..20 {
            let mut url = match reqwest::Url::parse(&format!("{base}/markets/trades")) {
                Ok(url) => url,
                Err(error) => {
                    eprintln!("[trades] invalid URL: {error}");
                    return;
                }
            };
            {
                let mut query = url.query_pairs_mut();
                query.append_pair("min_ts", &min_ts.saturating_sub(2).to_string());
                query.append_pair("limit", "1000");
                if let Some(value) = &cursor {
                    query.append_pair("cursor", value);
                }
            }
            match http.get_json(url.as_str()).await.and_then(|body| {
                let next = body["cursor"]
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned);
                let trades = parse_trades(&body, &lanes)?;
                Ok((trades, next))
            }) {
                Ok((trades, next)) => {
                    for trade in trades {
                        pending_newest = pending_newest.max(trade.created_at.timestamp());
                        if seen
                            .insert(trade.trade_id.clone(), trade.created_at.timestamp())
                            .is_none()
                        {
                            if let Err(error) = reducer.ingest(trade) {
                                eprintln!("[trades] rejected malformed print: {error:#}")
                            }
                        }
                    }
                    cursor = next;
                    if cursor.is_none() {
                        break;
                    }
                }
                Err(error) => {
                    eprintln!("[trades] poll error: {error:#}");
                    poll_ok = false;
                    gap_start.get_or_insert_with(Utc::now);
                    break;
                }
            }
        }
        if poll_ok && cursor.is_none() {
            min_ts = pending_newest;
            if !emit(
                reducer.finalize_ready(
                    Utc::now(),
                    &mut emitted_rollups,
                    &mut emitted_sample_tickers,
                ),
                &tx,
            )
            .await
            {
                return;
            }
            let dedup_cutoff = Utc::now()
                .timestamp()
                .saturating_sub(DEDUP_RETENTION_SECONDS);
            seen.retain(|_, timestamp| *timestamp >= dedup_cutoff);
            if let Some(start) = gap_start.take() {
                let _ = tx
                    .send(Event::Gap {
                        asset: "_fleet".into(),
                        source: "kalshi_trades".into(),
                        start,
                        end: Utc::now(),
                        reason: "public trades poll recovered".into(),
                    })
                    .await;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(poll_ms)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::{rec_trade, rec_trade_rollup, rec_trade_sample_commit};
    use flate2::{write::GzEncoder, Compression};
    use std::io::Write;

    fn trade(index: usize, ticker: &str, count: usize) -> TradePrint {
        TradePrint {
            trade_id: format!("{index:08x}-1234-5678-9abc-{index:012x}"),
            ticker: ticker.into(),
            asset: "BTC".into(),
            yes_price_dollars: format!("0.{:04}", 5000 + index % 1000),
            count_fp: format!("{count}.0000"),
            taker_outcome_side: if index.is_multiple_of(2) { "yes" } else { "no" }.into(),
            created_at: "2026-07-21T05:08:00Z".parse::<DateTime<Utc>>().unwrap()
                + chrono::Duration::milliseconds(index as i64),
            is_block_trade: index.is_multiple_of(97),
        }
    }

    #[test]
    fn current_trade_fixture_preserves_fractional_wire_values() {
        let body: Value =
            serde_json::from_str(include_str!("../tests/fixtures/trades_current.json")).unwrap();
        let lanes = vec![LaneSpec {
            asset: "BTC".into(),
            series: "KXBTC15M".into(),
            product: "BTC-USD".into(),
            hourly_series: Some("KXBTC".into()),
        }];
        let parsed = parse_trades(&body, &lanes).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].yes_price_dollars, "0.6500");
        assert!(parsed.iter().any(|trade| trade.count_fp == "10.51"));
    }

    #[test]
    fn reducer_is_exact_and_sample_is_bounded_with_largest_retained() {
        let mut reducer = TradeReducer::default();
        for index in 0..100 {
            reducer
                .ingest(trade(index, "KXBTC15M-A", index + 1))
                .unwrap();
        }
        reducer.ingest(trade(101, "KXBTC15M-B", 1)).unwrap();
        let mut emitted_rollups = HashSet::new();
        let mut emitted_samples = HashSet::new();
        let events = reducer.finalize_ready(
            "2026-07-21T05:17:00Z".parse().unwrap(),
            &mut emitted_rollups,
            &mut emitted_samples,
        );
        let exact: Vec<&TradePrint> = events
            .iter()
            .find_map(|event| match event {
                Event::TradeSampleBatch(trades)
                    if trades
                        .first()
                        .is_some_and(|trade| trade.ticker == "KXBTC15M-A") =>
                {
                    Some(trades.iter().collect())
                }
                _ => None,
            })
            .unwrap();
        assert!(exact.len() <= 8);
        assert!(exact.iter().any(|trade| trade.count_fp == "100.0000"));
        let first = events
            .iter()
            .find_map(|event| match event {
                Event::TradeRollup(rollup) if rollup.ticker == "KXBTC15M-A" => Some(rollup),
                _ => None,
            })
            .unwrap();
        assert_eq!(first.prints, 100);
        assert_eq!(first.count_fp, "5050.0000");
        assert_eq!(first.yes_prints + first.no_prints, 100);
        assert!(first.price_quantity_1e8.parse::<i128>().unwrap() > 0);
    }

    #[test]
    fn descending_pages_still_produce_timestamp_ordered_ohlc() {
        let mut reducer = TradeReducer::default();
        let mut newest = trade(3, "KXBTC15M-A", 1);
        newest.created_at = "2026-07-21T05:08:50Z".parse().unwrap();
        newest.yes_price_dollars = "0.7000".into();
        let mut middle = trade(2, "KXBTC15M-A", 1);
        middle.created_at = "2026-07-21T05:08:30Z".parse().unwrap();
        middle.yes_price_dollars = "0.6000".into();
        let mut oldest = trade(1, "KXBTC15M-A", 1);
        oldest.created_at = "2026-07-21T05:08:10Z".parse().unwrap();
        oldest.yes_price_dollars = "0.5000".into();
        for print in [newest, middle, oldest] {
            reducer.ingest(print).unwrap();
        }
        let events = reducer.finalize_ready(
            "2026-07-21T05:11:00Z".parse().unwrap(),
            &mut HashSet::new(),
            &mut HashSet::new(),
        );
        let rollup = events
            .iter()
            .find_map(|event| match event {
                Event::TradeRollup(rollup) => Some(rollup),
                _ => None,
            })
            .unwrap();
        assert_eq!(rollup.open_price_1e4, 5_000);
        assert_eq!(rollup.close_price_1e4, 7_000);
        assert_eq!(rollup.first_ts_ms, 1_784_610_490_000);
        assert_eq!(rollup.last_ts_ms, 1_784_610_530_000);
    }

    #[test]
    fn submillisecond_wire_time_orders_ohlc_before_trade_id() {
        let mut reducer = TradeReducer::default();
        let mut later = trade(1, "KXBTC15M-A", 1);
        later.trade_id = "00000000-later".into();
        later.created_at = "2026-07-21T05:08:24.924987Z".parse().unwrap();
        later.yes_price_dollars = "0.7000".into();
        let mut earlier = trade(2, "KXBTC15M-A", 1);
        earlier.trade_id = "ffffffff-earlier".into();
        earlier.created_at = "2026-07-21T05:08:24.924943Z".parse().unwrap();
        earlier.yes_price_dollars = "0.5000".into();
        reducer.ingest(later).unwrap();
        reducer.ingest(earlier).unwrap();
        let events = reducer.finalize_ready(
            "2026-07-21T05:11:00Z".parse().unwrap(),
            &mut HashSet::new(),
            &mut HashSet::new(),
        );
        let rollup = events
            .iter()
            .find_map(|event| match event {
                Event::TradeRollup(rollup) => Some(rollup),
                _ => None,
            })
            .unwrap();
        assert_eq!(rollup.open_price_1e4, 5_000);
        assert_eq!(rollup.close_price_1e4, 7_000);
        assert_eq!(rollup.first_ts_ms, rollup.last_ts_ms);
    }

    #[test]
    fn quiet_successor_does_not_block_sample_finalization() {
        let mut reducer = TradeReducer::default();
        for index in 0..20 {
            reducer
                .ingest(trade(index, "KXBTC15M-A", index + 1))
                .unwrap();
        }
        let events = reducer.finalize_ready(
            "2026-07-21T05:17:00Z".parse().unwrap(),
            &mut HashSet::new(),
            &mut HashSet::new(),
        );
        assert!(events
            .iter()
            .any(|event| matches!(event, Event::TradeSampleBatch(_))));
    }

    #[test]
    fn committed_ticker_suppresses_all_partial_replay_samples() {
        let mut replay = TradeReducer::default();
        for index in 80..100 {
            replay
                .ingest(trade(index, "KXBTC15M-A", index + 1))
                .unwrap();
        }
        let mut committed_tickers = HashSet::from(["KXBTC15M-A".to_owned()]);
        let events = replay.finalize_ready(
            "2026-07-21T05:17:00Z".parse().unwrap(),
            &mut HashSet::new(),
            &mut committed_tickers,
        );
        assert!(!events
            .iter()
            .any(|event| matches!(event, Event::TradeSampleBatch(_))));
    }

    #[test]
    fn restart_replay_finalizes_complete_minute_once() {
        let mut interrupted = TradeReducer::default();
        for index in 0..20 {
            interrupted.ingest(trade(index, "KXBTC15M-A", 1)).unwrap();
        }
        drop(interrupted);

        let mut replay = TradeReducer::default();
        for index in (0..20).rev() {
            replay.ingest(trade(index, "KXBTC15M-A", 1)).unwrap();
        }
        let minute = "2026-07-21T05:08:00Z"
            .parse::<DateTime<Utc>>()
            .unwrap()
            .timestamp()
            .div_euclid(60);
        let mut committed = HashSet::new();
        let events = replay.finalize_ready(
            "2026-07-21T05:11:00Z".parse().unwrap(),
            &mut committed,
            &mut HashSet::new(),
        );
        let rollups: Vec<&TradeRollup> = events
            .iter()
            .filter_map(|event| match event {
                Event::TradeRollup(rollup) => Some(rollup),
                _ => None,
            })
            .collect();
        assert_eq!(rollups.len(), 1);
        assert_eq!(rollups[0].prints, 20);
        assert!(committed.contains(&("KXBTC15M-A".into(), minute)));

        let mut second_replay = TradeReducer::default();
        for index in 0..20 {
            second_replay.ingest(trade(index, "KXBTC15M-A", 1)).unwrap();
        }
        let duplicate = second_replay.finalize_ready(
            "2026-07-21T05:11:00Z".parse().unwrap(),
            &mut committed,
            &mut HashSet::new(),
        );
        assert!(!duplicate
            .iter()
            .any(|event| matches!(event, Event::TradeRollup(_))));
    }

    #[test]
    fn replayed_full_ticker_selects_same_samples_as_uninterrupted() {
        let mut uninterrupted = TickerSampler::default();
        let mut replayed = TickerSampler::default();
        for index in 0..100 {
            uninterrupted.add(trade(index, "KXBTC15M-A", index + 1));
        }
        for index in (0..100).rev() {
            replayed.add(trade(index, "KXBTC15M-A", index + 1));
        }
        let ids = |sampler: TickerSampler| {
            sampler
                .into_trades()
                .into_iter()
                .map(|print| print.trade_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(uninterrupted), ids(replayed));
    }

    #[test]
    fn long_offline_restart_rewinds_before_the_last_committed_ticker() {
        let latest = "2026-07-21T05:08:37Z"
            .parse::<DateTime<Utc>>()
            .unwrap()
            .timestamp();
        let now = "2026-07-21T07:00:00Z"
            .parse::<DateTime<Utc>>()
            .unwrap()
            .timestamp();
        let rewind = restart_min_ts(Some(latest), now);
        assert_eq!(
            rewind,
            "2026-07-21T04:53:00Z"
                .parse::<DateTime<Utc>>()
                .unwrap()
                .timestamp()
        );
    }

    #[test]
    fn archive_commit_scan_prevents_crash_after_flush_duplicates() {
        let root = std::env::temp_dir().join(format!("arch_trade_commit_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let now = Utc::now();
        let day = root.join(now.format("%Y-%m-%d").to_string());
        std::fs::create_dir_all(&day).unwrap();
        let mut aggregate = Aggregate::default();
        let mut print = trade(1, "KXBTC15M-A", 2);
        print.created_at = now - chrono::Duration::minutes(2);
        aggregate.add(&print).unwrap();
        let minute = print.created_at.timestamp().div_euclid(60);
        let rollup = aggregate.into_rollup("BTC".into(), print.ticker.clone(), minute);
        let file = std::fs::File::create(day.join("BTC.jsonl.gz")).unwrap();
        let mut gzip = GzEncoder::new(file, Compression::new(6));
        writeln!(gzip, "{}", rec_trade_rollup(&rollup)).unwrap();
        writeln!(gzip, "{}", rec_trade(&print)).unwrap();
        writeln!(
            gzip,
            "{}",
            rec_trade_sample_commit(now, &print.asset, &print.ticker, 1)
        )
        .unwrap();
        gzip.finish().unwrap();

        let committed = scan_committed_output(&root).unwrap();
        assert!(committed.rollups.contains(&(print.ticker.clone(), minute)));
        assert!(committed.sampled_tickers.contains(&print.ticker));
        assert!(committed.latest_trade_ts.is_some());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn commit_scan_accepts_complete_member_before_truncated_tail() {
        let root =
            std::env::temp_dir().join(format!("arch_trade_truncated_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let now = Utc::now();
        let day = root.join(now.format("%Y-%m-%d").to_string());
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("BTC.jsonl.gz");
        let print = trade(1, "KXBTC15M-COMPLETE", 2);

        let mut complete = GzEncoder::new(Vec::new(), Compression::new(6));
        writeln!(complete, "{}", rec_trade(&print)).unwrap();
        writeln!(
            complete,
            "{}",
            rec_trade_sample_commit(now, &print.asset, &print.ticker, 1)
        )
        .unwrap();
        let mut bytes = complete.finish().unwrap();
        let mut trailing = GzEncoder::new(Vec::new(), Compression::new(6));
        writeln!(
            trailing,
            "{}",
            rec_trade(&trade(2, "KXBTC15M-TRUNCATED", 1))
        )
        .unwrap();
        let trailing = trailing.finish().unwrap();
        bytes.extend_from_slice(&trailing[..trailing.len() / 2]);
        std::fs::write(&path, bytes).unwrap();

        let committed = scan_committed_output(&root).unwrap();
        assert!(committed.sampled_tickers.contains(&print.ticker));
        assert!(!committed.sampled_tickers.contains("KXBTC15M-TRUNCATED"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn synthetic_daily_trade_layer_compresses_under_four_megabytes() {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::new(6));
        let base = "2026-07-21T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        for asset_index in 0..12 {
            let asset = format!("A{asset_index}");
            for minute in 0..1_440 {
                let ticker = format!("KX{asset}15M-{:04}", minute / 15);
                let rollup = Aggregate {
                    prints: 3_812,
                    count: 22_275_796_900,
                    yes_prints: 2_100,
                    yes_count: 12_000_000_000,
                    no_prints: 1_712,
                    no_count: 10_275_796_900,
                    price_quantity: 144_792_679_850_000,
                    quantity_squared: 99_000_000_000_000,
                    price_squared_quantity: 941_152_418_025_000_000,
                    open_price: Some(6_500),
                    close_price: 6_400,
                    low_price: 6_200,
                    high_price: 6_800,
                    max_count: 1_000_000,
                    block_prints: 2,
                    block_count: 2_000_000,
                    first_ts_ms: (base + chrono::Duration::minutes(minute)).timestamp_millis(),
                    last_ts_ms: (base
                        + chrono::Duration::minutes(minute)
                        + chrono::Duration::seconds(59))
                    .timestamp_millis(),
                    first_order_ns: 0,
                    last_order_ns: 0,
                    first_trade_id: "first".into(),
                    last_trade_id: "last".into(),
                }
                .into_rollup(
                    asset.clone(),
                    ticker.clone(),
                    (base + chrono::Duration::minutes(minute))
                        .timestamp()
                        .div_euclid(60),
                );
                writeln!(encoder, "{}", rec_trade_rollup(&rollup)).unwrap();
                if minute % 15 == 14 {
                    for sample in 0..8 {
                        writeln!(encoder, "{}", rec_trade(&TradePrint {
                            trade_id: format!("{asset_index:02x}{minute:04x}{sample:02x}-1234-5678-9abc-0123456789ab"),
                            ticker: ticker.clone(),
                            asset: asset.clone(),
                            yes_price_dollars: "0.6500".into(),
                            count_fp: format!("{}.0000", sample + 1),
                            taker_outcome_side: if sample % 2 == 0 { "yes" } else { "no" }.into(),
                            created_at: base + chrono::Duration::minutes(minute),
                            is_block_trade: false,
                        })).unwrap();
                    }
                    writeln!(
                        encoder,
                        "{}",
                        rec_trade_sample_commit(
                            base + chrono::Duration::minutes(minute),
                            &asset,
                            &ticker,
                            8,
                        )
                    )
                    .unwrap();
                }
            }
        }
        let compressed = encoder.finish().unwrap();
        assert!(
            compressed.len() < 4_000_000,
            "trade layer was {} bytes",
            compressed.len()
        );
    }
}
