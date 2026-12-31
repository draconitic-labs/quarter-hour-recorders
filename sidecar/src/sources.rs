use crate::config::{self, Authenticated};
use crate::model::{now_ms, Identity, SourceRecord};
use crate::public_read_gate;
use crate::recorder::Recorder;
use anyhow::{bail, Context};
use base64::Engine;
use chrono::DateTime;
use flate2::bufread::GzDecoder;
use futures_util::{SinkExt, StreamExt};
use reqwest::StatusCode;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::{Pss, RsaPrivateKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Lane {
    pub asset: String,
    pub series: String,
    pub product: String,
}

#[derive(Clone, Debug)]
pub struct ActiveMarket {
    pub identity: Identity,
}

pub type ActiveMarkets = Arc<RwLock<BTreeMap<String, ActiveMarket>>>;

pub fn load_lanes(path: &Path) -> anyhow::Result<Vec<Lane>> {
    let value: Value = serde_json::from_slice(
        &std::fs::read(path)
            .with_context(|| format!("reading canonical series cache {}", path.display()))?,
    )?;
    let rows = value.as_array().context("series cache must be an array")?;
    let mut lanes = Vec::new();
    for row in rows {
        let asset = row["asset"]
            .as_str()
            .context("series cache row missing asset")?;
        let series = row["series"]
            .as_str()
            .context("series cache row missing series")?;
        let product = row["product"]
            .as_str()
            .context("series cache row missing product")?;
        if !is_token(asset) || !is_token(series) || !is_product(product) {
            bail!("series cache contains unsafe identity characters");
        }
        lanes.push(Lane {
            asset: asset.into(),
            series: series.into(),
            product: product.into(),
        });
    }
    if lanes.is_empty() {
        bail!("series cache has no lanes");
    }
    Ok(lanes)
}

#[derive(Default)]
struct CanonicalSnapshot {
    source_file: String,
    window: Option<Value>,
    book: Option<Value>,
    spot: Option<Value>,
    settlement: Option<Value>,
}

pub async fn run_canonical_observer(
    recorder: Arc<Recorder>,
    lanes: Vec<Lane>,
    active: ActiveMarkets,
) {
    let session = Uuid::new_v4().to_string();
    let mut last_hashes = BTreeMap::<String, String>::new();
    let mut last_tickers = BTreeMap::<String, String>::new();
    let mut gap_id: Option<String> = None;
    loop {
        let result = async {
            for lane in &lanes {
                let Some(snapshot) =
                    scan_canonical_asset(&recorder.cfg.canonical_archive_root, &lane.asset)?
                else {
                    continue;
                };
                let arrival = now_ms();
                let identity = snapshot
                    .window
                    .as_ref()
                    .map(|window| identity_from_canonical_window(lane, window))
                    .unwrap_or_else(|| Identity {
                        asset: Some(lane.asset.clone()),
                        series_ticker: Some(lane.series.clone()),
                        ..Identity::default()
                    });
                if let Some(ticker) = identity.market_ticker.clone() {
                    if let Some(previous) = last_tickers.insert(lane.asset.clone(), ticker.clone())
                    {
                        if previous != ticker {
                            recorder
                                .record(SourceRecord {
                                    record_type: "canonical_rollover".into(),
                                    source: "canonical_archive_observer".into(),
                                    connection_session_id: session.clone(),
                                    source_event_ts_ms: identity.open_ts_ms,
                                    arrival_ts_ms: arrival,
                                    source_sequence: None,
                                    source_sequence_scope: None,
                                    identity: identity.clone(),
                                    dedupe_key: format!(
                                        "canonical-rollover:{}:{previous}:{ticker}",
                                        lane.asset
                                    ),
                                    payload: serde_json::json!({
                                        "previous_market_ticker":previous,
                                        "next_market_ticker":ticker,
                                        "observation":"complete canonical gzip members"
                                    }),
                                })
                                .await?;
                        }
                    }
                    let mut current = active.write().await;
                    let keep = current
                        .get(&ticker)
                        .filter(|market| market.identity.event_ticker.is_some())
                        .cloned();
                    current.retain(|_, market| {
                        market.identity.asset.as_deref() != Some(lane.asset.as_str())
                    });
                    current.insert(
                        ticker,
                        keep.unwrap_or(ActiveMarket {
                            identity: identity.clone(),
                        }),
                    );
                }
                for (kind, record_type, value) in [
                    ("w", "canonical_window", snapshot.window.as_ref()),
                    ("b2", "canonical_book_top", snapshot.book.as_ref()),
                    ("s", "canonical_spot", snapshot.spot.as_ref()),
                    ("r", "canonical_settlement", snapshot.settlement.as_ref()),
                ] {
                    let Some(value) = value else { continue };
                    let hash = config::sha256(&serde_json::to_vec(value)?);
                    let hash_key = format!("{}:{kind}", lane.asset);
                    if last_hashes.get(&hash_key) == Some(&hash) {
                        continue;
                    }
                    last_hashes.insert(hash_key, hash.clone());
                    let mut row_identity = identity.clone();
                    if let Some(ticker) = value.get("k").and_then(Value::as_str) {
                        row_identity.market_ticker = Some(ticker.to_owned());
                    }
                    recorder
                        .record(SourceRecord {
                            record_type: record_type.into(),
                            source: "canonical_archive_observer".into(),
                            connection_session_id: session.clone(),
                            source_event_ts_ms: parse_ts_ms(value.get("ts")),
                            arrival_ts_ms: arrival,
                            source_sequence: None,
                            source_sequence_scope: None,
                            identity: row_identity,
                            dedupe_key: format!(
                                "canonical-observation:{}:{kind}:{hash}",
                                lane.asset
                            ),
                            payload: serde_json::json!({
                                "canonical_record":value,
                                "source_file":snapshot.source_file,
                                "read_mode":"complete_gzip_members_only"
                            }),
                        })
                        .await?;
                }
            }
            anyhow::Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                if let Some(id) = gap_id.take() {
                    let _ = recorder
                        .gap(
                            "canonical_archive_observer",
                            &session,
                            &id,
                            "end",
                            "canonical archive scan recovered",
                        )
                        .await;
                }
            }
            Err(error) => {
                eprintln!("[canonical-observer] scan failed: {error:#}");
                if gap_id.is_none() {
                    let id = Uuid::new_v4().to_string();
                    let _ = recorder
                        .gap(
                            "canonical_archive_observer",
                            &session,
                            &id,
                            "begin",
                            &error.to_string(),
                        )
                        .await;
                    gap_id = Some(id);
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(recorder.cfg.canonical_scan_interval_s)).await;
    }
}

fn scan_canonical_asset(root: &Path, asset: &str) -> anyhow::Result<Option<CanonicalSnapshot>> {
    let mut days = std::fs::read_dir(root)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| chrono::NaiveDate::parse_from_str(name, "%Y-%m-%d").is_ok())
        })
        .collect::<Vec<_>>();
    days.sort();
    for day in days.into_iter().rev() {
        let path = day.join(format!("{asset}.jsonl.gz"));
        if !path.exists() {
            continue;
        }
        let mut snapshot = CanonicalSnapshot {
            source_file: path.display().to_string(),
            ..CanonicalSnapshot::default()
        };
        visit_complete_gzip_members(&path, |member| {
            for line in member.lines() {
                let Ok(value) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                match value.get("t").and_then(Value::as_str) {
                    Some("w") => snapshot.window = Some(value),
                    Some("b2") => snapshot.book = Some(value),
                    Some("s") => snapshot.spot = Some(value),
                    Some("r") => snapshot.settlement = Some(value),
                    _ => {}
                }
            }
        })?;
        return Ok(Some(snapshot));
    }
    Ok(None)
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
            Err(_) => return Ok(()),
        }
    }
}

fn identity_from_canonical_window(lane: &Lane, row: &Value) -> Identity {
    Identity {
        asset: Some(lane.asset.clone()),
        series_ticker: Some(lane.series.clone()),
        event_ticker: None,
        market_ticker: row.get("k").and_then(Value::as_str).map(str::to_owned),
        strike: value_text(row.get("K")),
        open_ts_ms: parse_ts_ms(row.get("o")),
        close_ts_ms: parse_ts_ms(row.get("c")),
    }
}

fn value_text(value: Option<&Value>) -> Option<String> {
    let value = value?;
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.is_number().then(|| value.to_string()))
}

fn is_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 80
        && value
            .bytes()
            .all(|v| v.is_ascii_uppercase() || v.is_ascii_digit() || v == b'-' || v == b'_')
}

fn is_product(value: &str) -> bool {
    value
        .bytes()
        .all(|v| v.is_ascii_uppercase() || v.is_ascii_digit() || v == b'-')
}

#[derive(Clone)]
struct PublicHttp {
    client: reqwest::Client,
}

impl PublicHttp {
    fn new() -> anyhow::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .user_agent("kalshi-archivist-sidecar/0.1 read-only")
                .build()?,
        })
    }

    async fn get(&self, url: &str) -> anyhow::Result<(Value, i64)> {
        let mut last = None;
        for attempt in 0..5_u32 {
            public_read_gate::shared().acquire().await?;
            match self.client.get(url).send().await {
                Ok(response) if response.status() == StatusCode::TOO_MANY_REQUESTS => {
                    let delay = response
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .map(Duration::from_secs)
                        .unwrap_or(Duration::from_secs(1));
                    public_read_gate::shared().defer_429(delay).await?;
                    last = Some(anyhow::anyhow!("HTTP 429"));
                }
                Ok(response) if response.status().is_success() => {
                    let arrival = now_ms();
                    return Ok((response.json().await?, arrival));
                }
                Ok(response) => {
                    last = Some(anyhow::anyhow!("HTTP {}", response.status()));
                }
                Err(error) => last = Some(error.into()),
            }
            tokio::time::sleep(Duration::from_millis(250 * 2_u64.pow(attempt))).await;
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("public GET failed")))
    }
}

pub async fn run_kalshi_public(recorder: Arc<Recorder>, lanes: Vec<Lane>, active: ActiveMarkets) {
    let session = Uuid::new_v4().to_string();
    let http = match PublicHttp::new() {
        Ok(http) => http,
        Err(error) => {
            eprintln!("[kalshi-public] client initialization failed: {error:#}");
            return;
        }
    };
    let cfg = recorder.cfg.kalshi_public.clone();
    let mut last_discovery = 0_i64;
    let mut last_metadata = 0_i64;
    let mut metadata_index = 0_usize;
    let mut book_index = 0_usize;
    let mut trade_min_ts = chrono::Utc::now().timestamp().saturating_sub(120);
    let mut gap_id: Option<String> = None;
    loop {
        let cycle_started = now_ms();
        let result = async {
            let current = active.read().await.clone();
            if cycle_started.saturating_sub(last_discovery)
                >= (cfg.discovery_refresh_s as i64) * 1000
                && !current.is_empty()
            {
                refresh_market_details(
                    &recorder,
                    &http,
                    &cfg.rest_base,
                    &current,
                    &active,
                    &session,
                )
                .await?;
                last_discovery = cycle_started;
            }
            let current = active.read().await.clone();
            if !current.is_empty() {
                record_orderbook_round_robin(
                    &recorder,
                    &http,
                    &cfg.rest_base,
                    &current,
                    &session,
                    &mut book_index,
                )
                .await?;
                record_trades(
                    &recorder,
                    &http,
                    &cfg.rest_base,
                    &current,
                    &session,
                    &mut trade_min_ts,
                )
                .await?;
            }
            if cycle_started.saturating_sub(last_metadata) >= (cfg.metadata_refresh_s as i64) * 1000
            {
                if metadata_index < lanes.len() {
                    record_metadata_lane(
                        &recorder,
                        &http,
                        &cfg.rest_base,
                        &lanes[metadata_index],
                        &session,
                    )
                    .await?;
                    metadata_index += 1;
                } else {
                    record_incentives(&recorder, &http, &cfg.rest_base, &session).await?;
                    metadata_index = 0;
                    last_metadata = cycle_started;
                }
            }
            anyhow::Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                if let Some(id) = gap_id.take() {
                    let _ = recorder
                        .gap(
                            "kalshi_public_rest",
                            &session,
                            &id,
                            "end",
                            "public REST recovered",
                        )
                        .await;
                }
            }
            Err(error) => {
                eprintln!("[kalshi-public] cycle failed: {error:#}");
                if gap_id.is_none() {
                    let id = Uuid::new_v4().to_string();
                    let _ = recorder
                        .gap(
                            "kalshi_public_rest",
                            &session,
                            &id,
                            "begin",
                            &error.to_string(),
                        )
                        .await;
                    gap_id = Some(id);
                }
            }
        }
        let elapsed = now_ms().saturating_sub(cycle_started);
        let wait_ms = (cfg.cycle_s as i64 * 1000).saturating_sub(elapsed).max(100);
        tokio::time::sleep(Duration::from_millis(wait_ms as u64)).await;
    }
}

async fn refresh_market_details(
    recorder: &Recorder,
    http: &PublicHttp,
    base: &str,
    current: &BTreeMap<String, ActiveMarket>,
    active: &ActiveMarkets,
    session: &str,
) -> anyhow::Result<()> {
    let tickers = current.keys().cloned().collect::<Vec<_>>().join(",");
    let url = format!("{base}/markets?tickers={tickers}&limit=1000");
    let (payload, arrival) = http.get(&url).await?;
    let markets = payload["markets"]
        .as_array()
        .context("markets response omitted markets")?;
    for market in markets {
        let ticker = market["ticker"]
            .as_str()
            .context("market omitted ticker")?
            .to_owned();
        let Some(existing) = current.get(&ticker) else {
            continue;
        };
        let identity = Identity {
            asset: existing.identity.asset.clone(),
            series_ticker: existing.identity.series_ticker.clone(),
            event_ticker: market["event_ticker"].as_str().map(str::to_owned),
            market_ticker: Some(ticker.clone()),
            strike: exact_strike(market).or_else(|| existing.identity.strike.clone()),
            open_ts_ms: parse_ts_ms(market.get("open_time")).or(existing.identity.open_ts_ms),
            close_ts_ms: parse_ts_ms(market.get("close_time")).or(existing.identity.close_ts_ms),
        };
        let hash = config::sha256(&serde_json::to_vec(market)?);
        recorder
            .record(SourceRecord {
                record_type: "kalshi_market_state".into(),
                source: "kalshi_public_rest".into(),
                connection_session_id: session.into(),
                source_event_ts_ms: parse_ts_ms(market.get("updated_time")),
                arrival_ts_ms: arrival,
                source_sequence: None,
                source_sequence_scope: None,
                identity: identity.clone(),
                dedupe_key: format!(
                    "kalshi-market:{ticker}:{}:{hash}",
                    market["status"].as_str().unwrap_or("unknown")
                ),
                payload: market.clone(),
            })
            .await?;
        if let Some(entry) = active.write().await.get_mut(&ticker) {
            entry.identity = identity;
        }
    }
    Ok(())
}

async fn record_orderbook_round_robin(
    recorder: &Recorder,
    http: &PublicHttp,
    base: &str,
    active: &BTreeMap<String, ActiveMarket>,
    session: &str,
    book_index: &mut usize,
) -> anyhow::Result<()> {
    let Some((ticker, market)) = active.iter().nth(*book_index % active.len()) else {
        return Ok(());
    };
    *book_index = (*book_index).wrapping_add(1);
    if !is_token(ticker) {
        bail!("canonical archive supplied an unsafe market ticker");
    }
    let (payload, arrival) = http
        .get(&format!("{base}/markets/{ticker}/orderbook"))
        .await?;
    let hash = config::sha256(&serde_json::to_vec(&payload)?);
    let source_event_ts_ms =
        parse_ts_ms(payload.get("ts_ms")).or_else(|| parse_ts_ms(payload.get("ts")));
    recorder
        .record(SourceRecord {
            record_type: "kalshi_orderbook_snapshot".into(),
            source: "kalshi_public_rest".into(),
            connection_session_id: session.into(),
            source_event_ts_ms,
            arrival_ts_ms: arrival,
            source_sequence: None,
            source_sequence_scope: None,
            identity: market.identity.clone(),
            dedupe_key: format!("kalshi-book:{ticker}:{hash}"),
            payload: payload.clone(),
        })
        .await?;
    recorder
        .record(SourceRecord {
            record_type: "kalshi_orderbook_derived".into(),
            source: "sidecar_book_replay".into(),
            connection_session_id: session.into(),
            source_event_ts_ms,
            arrival_ts_ms: arrival,
            source_sequence: None,
            source_sequence_scope: None,
            identity: market.identity.clone(),
            dedupe_key: format!("kalshi-book-derived:{ticker}:{hash}"),
            payload: serde_json::json!({
                "source_payload_sha256":hash,
                "derivation_version":1,
                "state":derive_orderbook(&payload)
            }),
        })
        .await?;
    Ok(())
}

fn derive_orderbook(row: &Value) -> Value {
    let yes = parse_levels(
        row.pointer("/orderbook_fp/yes_dollars")
            .or_else(|| row.get("yes_dollars")),
    );
    let no = parse_levels(
        row.pointer("/orderbook_fp/no_dollars")
            .or_else(|| row.get("no_dollars")),
    );
    let best_bid = yes.iter().map(|(price, _)| *price).reduce(f64::max);
    let best_no_bid = no.iter().map(|(price, _)| *price).reduce(f64::max);
    let best_ask = best_no_bid.map(|price| 1.0 - price);
    let spread = best_bid.zip(best_ask).map(|(bid, ask)| ask - bid);
    let yes_depth: f64 = yes.iter().map(|(_, quantity)| quantity).sum();
    let no_depth: f64 = no.iter().map(|(_, quantity)| quantity).sum();
    serde_json::json!({
        "best_yes_bid_dollars":format_decimal(best_bid),
        "best_yes_ask_dollars":format_decimal(best_ask),
        "spread_dollars":format_decimal(spread),
        "displayed_yes_bid_depth_fp":format!("{yes_depth:.8}"),
        "displayed_no_bid_depth_fp":format!("{no_depth:.8}"),
        "yes_side_empty":yes.is_empty(),
        "no_side_empty":no.is_empty(),
        "crossed":best_bid.zip(best_ask).map(|(bid, ask)| bid >= ask),
        "stale":null,
        "inconsistent":best_bid.is_some_and(|price| !(0.0..=1.0).contains(&price))
            || best_no_bid.is_some_and(|price| !(0.0..=1.0).contains(&price)),
        "note":"best yes ask is the complement of the best displayed no bid"
    })
}

fn parse_levels(value: Option<&Value>) -> Vec<(f64, f64)> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|level| {
            let level = level.as_array()?;
            let price = decimal_value(level.first()?)?;
            let quantity = decimal_value(level.get(1)?)?;
            Some((price, quantity))
        })
        .collect()
}

fn decimal_value(value: &Value) -> Option<f64> {
    value
        .as_str()
        .and_then(|text| text.parse().ok())
        .or_else(|| value.as_f64())
}

fn format_decimal(value: Option<f64>) -> Option<String> {
    value.map(|value| format!("{value:.8}"))
}

async fn record_trades(
    recorder: &Recorder,
    http: &PublicHttp,
    base: &str,
    active: &BTreeMap<String, ActiveMarket>,
    session: &str,
    min_ts: &mut i64,
) -> anyhow::Result<()> {
    let mut cursor: Option<String> = None;
    let mut pending_newest = *min_ts;
    for _ in 0..20 {
        let mut url = reqwest::Url::parse(&format!("{base}/markets/trades"))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("limit", "1000");
            query.append_pair("min_ts", &min_ts.saturating_sub(2).to_string());
            if let Some(value) = &cursor {
                query.append_pair("cursor", value);
            }
        }
        let (payload, arrival) = http.get(url.as_str()).await?;
        let rows = payload["trades"]
            .as_array()
            .context("trades response omitted trades")?;
        for row in rows {
            if let Some(created) = parse_ts_ms(row.get("created_time")) {
                pending_newest = pending_newest.max(created.div_euclid(1000));
            }
            let Some(ticker) = row["ticker"].as_str() else {
                continue;
            };
            let Some(market) = active.get(ticker) else {
                continue;
            };
            let trade_id = row["trade_id"].as_str().context("trade omitted trade_id")?;
            recorder
                .record(SourceRecord {
                    record_type: "kalshi_trade".into(),
                    source: "kalshi_public_rest".into(),
                    connection_session_id: session.into(),
                    source_event_ts_ms: parse_ts_ms(row.get("created_time")),
                    arrival_ts_ms: arrival,
                    source_sequence: None,
                    source_sequence_scope: None,
                    identity: market.identity.clone(),
                    dedupe_key: format!("kalshi-trade:{trade_id}"),
                    payload: row.clone(),
                })
                .await?;
        }
        cursor = payload["cursor"]
            .as_str()
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        if cursor.is_none() {
            *min_ts = pending_newest;
            return Ok(());
        }
    }
    bail!("trade pagination exceeded 20 pages; high-water mark was not advanced")
}

async fn record_metadata_lane(
    recorder: &Recorder,
    http: &PublicHttp,
    base: &str,
    lane: &Lane,
    session: &str,
) -> anyhow::Result<()> {
    let (series, arrival) = http.get(&format!("{base}/series/{}", lane.series)).await?;
    let raw = series["series"].clone();
    let hash = config::sha256(&serde_json::to_vec(&raw)?);
    recorder
        .record(SourceRecord {
            record_type: "kalshi_series_metadata".into(),
            source: "kalshi_public_rest".into(),
            connection_session_id: session.into(),
            source_event_ts_ms: parse_ts_ms(raw.get("last_updated_ts")),
            arrival_ts_ms: arrival,
            source_sequence: None,
            source_sequence_scope: None,
            identity: Identity {
                asset: Some(lane.asset.clone()),
                series_ticker: Some(lane.series.clone()),
                ..Identity::default()
            },
            dedupe_key: format!("series:{}:{hash}", lane.series),
            payload: raw,
        })
        .await?;
    let (fees, arrival) = http
        .get(&format!(
            "{base}/series/fee_changes?series_ticker={}&show_historical=true",
            lane.series
        ))
        .await?;
    let hash = config::sha256(&serde_json::to_vec(&fees)?);
    recorder
        .record(SourceRecord {
            record_type: "kalshi_fee_changes".into(),
            source: "kalshi_public_rest".into(),
            connection_session_id: session.into(),
            source_event_ts_ms: None,
            arrival_ts_ms: arrival,
            source_sequence: None,
            source_sequence_scope: None,
            identity: Identity {
                asset: Some(lane.asset.clone()),
                series_ticker: Some(lane.series.clone()),
                ..Identity::default()
            },
            dedupe_key: format!("fees:{}:{hash}", lane.series),
            payload: fees,
        })
        .await?;
    Ok(())
}

async fn record_incentives(
    recorder: &Recorder,
    http: &PublicHttp,
    base: &str,
    session: &str,
) -> anyhow::Result<()> {
    let (incentives, arrival) = http.get(&format!("{base}/incentive_programs")).await?;
    let hash = config::sha256(&serde_json::to_vec(&incentives)?);
    recorder
        .record(SourceRecord {
            record_type: "kalshi_incentives".into(),
            source: "kalshi_public_rest".into(),
            connection_session_id: session.into(),
            source_event_ts_ms: None,
            arrival_ts_ms: arrival,
            source_sequence: None,
            source_sequence_scope: None,
            identity: Identity::default(),
            dedupe_key: format!("incentives:{hash}"),
            payload: incentives,
        })
        .await?;
    Ok(())
}

pub async fn run_coinbase(recorder: Arc<Recorder>, lanes: Vec<Lane>) {
    let products: Vec<String> = lanes.iter().map(|lane| lane.product.clone()).collect();
    let assets: BTreeMap<String, String> = lanes
        .iter()
        .map(|lane| (lane.product.clone(), lane.asset.clone()))
        .collect();
    let mut gap_id: Option<String> = None;
    loop {
        let session = Uuid::new_v4().to_string();
        match connect_async_with_config(&recorder.cfg.coinbase.ws_url, None, true).await {
            Ok((mut ws, _)) => {
                if let Some(id) = gap_id.take() {
                    let _ = recorder
                        .gap("coinbase_ws", &session, &id, "end", "websocket reconnected")
                        .await;
                }
                let subscribe = serde_json::json!({
                    "type":"subscribe","product_ids":products,"channels":["ticker"]
                });
                if ws.send(Message::Text(subscribe.to_string())).await.is_err() {
                    continue;
                }
                while let Some(frame) = ws.next().await {
                    match frame {
                        Ok(Message::Text(text)) => {
                            let arrival = now_ms();
                            match serde_json::from_str::<Value>(&text) {
                                Ok(value) if value["type"] == "ticker" => {
                                    let Some(product) = value["product_id"].as_str() else {
                                        continue;
                                    };
                                    let Some(asset) = assets.get(product) else {
                                        continue;
                                    };
                                    let trade_id = value["trade_id"]
                                        .as_u64()
                                        .map(|v| v.to_string())
                                        .unwrap_or_else(|| config::sha256(text.as_bytes()));
                                    record_or_drop(
                                        &recorder,
                                        SourceRecord {
                                            record_type: "coinbase_ticker".into(),
                                            source: "coinbase_ws".into(),
                                            connection_session_id: session.clone(),
                                            source_event_ts_ms: parse_ts_ms(value.get("time")),
                                            arrival_ts_ms: arrival,
                                            source_sequence: value["sequence"]
                                                .as_u64()
                                                .map(|v| v.to_string()),
                                            // Coinbase ticker sequence values identify native
                                            // feed position but are not contiguous in this
                                            // filtered ticker projection.
                                            source_sequence_scope: None,
                                            identity: Identity {
                                                asset: Some(asset.clone()),
                                                ..Identity::default()
                                            },
                                            dedupe_key: format!("coinbase:{product}:{trade_id}"),
                                            payload: value,
                                        },
                                    )
                                    .await;
                                }
                                Ok(value) if value["type"] == "error" => break,
                                Ok(_) => {}
                                Err(_) => {
                                    recorder
                                        .runtime
                                        .health
                                        .lock()
                                        .await
                                        .entry("coinbase_ws".into())
                                        .or_default()
                                        .malformed += 1;
                                }
                            }
                        }
                        Ok(Message::Ping(value)) => {
                            let _ = ws.send(Message::Pong(value)).await;
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            }
            Err(error) => eprintln!("[coinbase] connect failed: {error}"),
        }
        if gap_id.is_none() {
            let id = Uuid::new_v4().to_string();
            let _ = recorder
                .gap(
                    "coinbase_ws",
                    &session,
                    &id,
                    "begin",
                    "websocket disconnected",
                )
                .await;
            gap_id = Some(id);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub async fn run_kraken(recorder: Arc<Recorder>, lanes: Vec<Lane>) {
    let symbols: Vec<String> = lanes
        .iter()
        .map(|lane| format!("{}/USD", lane.asset))
        .collect();
    let assets: BTreeMap<String, String> = lanes
        .iter()
        .map(|lane| (format!("{}/USD", lane.asset), lane.asset.clone()))
        .collect();
    let mut gap_id: Option<String> = None;
    loop {
        let session = Uuid::new_v4().to_string();
        match connect_async_with_config(&recorder.cfg.kraken.ws_url, None, true).await {
            Ok((mut ws, _)) => {
                if let Some(id) = gap_id.take() {
                    let _ = recorder
                        .gap("kraken_ws", &session, &id, "end", "websocket reconnected")
                        .await;
                }
                let subscribe = serde_json::json!({
                    "method":"subscribe",
                    "params":{"channel":"ticker","symbol":symbols,"snapshot":true},
                    "req_id":1
                });
                if ws.send(Message::Text(subscribe.to_string())).await.is_err() {
                    continue;
                }
                while let Some(frame) = ws.next().await {
                    match frame {
                        Ok(Message::Text(text)) => {
                            let arrival = now_ms();
                            let value = match serde_json::from_str::<Value>(&text) {
                                Ok(value) => value,
                                Err(_) => {
                                    recorder
                                        .runtime
                                        .health
                                        .lock()
                                        .await
                                        .entry("kraken_ws".into())
                                        .or_default()
                                        .malformed += 1;
                                    continue;
                                }
                            };
                            if value["channel"] != "ticker" {
                                continue;
                            }
                            let Some(rows) = value["data"].as_array() else {
                                continue;
                            };
                            for row in rows {
                                let Some(symbol) = row["symbol"].as_str() else {
                                    continue;
                                };
                                let Some(asset) = assets.get(symbol) else {
                                    continue;
                                };
                                let hash =
                                    config::sha256(&serde_json::to_vec(row).unwrap_or_default());
                                record_or_drop(
                                    &recorder,
                                    SourceRecord {
                                        record_type: "kraken_ticker".into(),
                                        source: "kraken_ws".into(),
                                        connection_session_id: session.clone(),
                                        source_event_ts_ms: parse_ts_ms(row.get("timestamp")),
                                        arrival_ts_ms: arrival,
                                        source_sequence: None,
                                        source_sequence_scope: None,
                                        identity: Identity {
                                            asset: Some(asset.clone()),
                                            ..Identity::default()
                                        },
                                        dedupe_key: format!("kraken:{symbol}:{hash}"),
                                        payload: row.clone(),
                                    },
                                )
                                .await;
                            }
                        }
                        Ok(Message::Ping(value)) => {
                            let _ = ws.send(Message::Pong(value)).await;
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            }
            Err(error) => eprintln!("[kraken] connect failed: {error}"),
        }
        if gap_id.is_none() {
            let id = Uuid::new_v4().to_string();
            let _ = recorder
                .gap(
                    "kraken_ws",
                    &session,
                    &id,
                    "begin",
                    "websocket disconnected",
                )
                .await;
            gap_id = Some(id);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[derive(Clone)]
struct ReadOnlySigner {
    key_id: String,
    key: Arc<RsaPrivateKey>,
}

impl ReadOnlySigner {
    fn load(cfg: &Authenticated) -> anyhow::Result<Self> {
        let class = std::env::var(&cfg.credential_class_env)
            .context("read-only credential class environment variable is absent")?;
        if class != cfg.required_credential_class {
            bail!("credential class is not the required read_only_market_data value");
        }
        let key_id = std::env::var(&cfg.key_id_env)
            .context("read-only key ID environment variable is absent")?;
        let path = std::env::var(&cfg.private_key_path_env)
            .context("read-only private-key path environment variable is absent")?;
        let pem = std::fs::read_to_string(path).context("reading read-only private key")?;
        let key = RsaPrivateKey::from_pkcs8_pem(&pem)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&pem))
            .context("parsing read-only RSA key")?;
        Ok(Self {
            key_id,
            key: Arc::new(key),
        })
    }

    fn headers(&self, method: &str, path: &str) -> anyhow::Result<(String, String)> {
        if method != "GET" || !path.starts_with("/trade-api/") {
            bail!("read-only signer refuses non-GET or non-Trade-API path");
        }
        let timestamp = now_ms().to_string();
        let message = format!("{timestamp}{method}{path}");
        let mut rng = rand::thread_rng();
        let digest = Sha256::digest(message.as_bytes());
        let signature = self
            .key
            .sign_with_rng(&mut rng, Pss::new::<Sha256>(), &digest)
            .context("signing read-only request")?;
        Ok((
            timestamp,
            base64::engine::general_purpose::STANDARD.encode(signature),
        ))
    }
}

pub async fn run_authenticated(recorder: Arc<Recorder>, lanes: Vec<Lane>, active: ActiveMarkets) {
    let cfg = recorder.cfg.kalshi_authenticated.clone();
    if !cfg.enabled {
        let _ = recorder
            .record(SourceRecord {
                record_type: "authenticated_source_disabled".into(),
                source: "kalshi_authenticated_ws".into(),
                connection_session_id: "not-started".into(),
                source_event_ts_ms: None,
                arrival_ts_ms: now_ms(),
                source_sequence: None,
                source_sequence_scope: None,
                identity: Identity::default(),
                dedupe_key: format!("auth-disabled:{}", recorder.cfg.generation),
                payload: serde_json::json!({
                    "reason":"disabled in configuration; no read-scoped credential was provided",
                    "secrets_loaded":false
                }),
            })
            .await;
        return;
    }
    let signer = match ReadOnlySigner::load(&cfg) {
        Ok(signer) => signer,
        Err(error) => {
            eprintln!("[kalshi-auth] disabled fail-closed: {error}");
            let _ = recorder
                .record(SourceRecord {
                    record_type: "authenticated_source_disabled".into(),
                    source: "kalshi_authenticated_ws".into(),
                    connection_session_id: "not-started".into(),
                    source_event_ts_ms: None,
                    arrival_ts_ms: now_ms(),
                    source_sequence: None,
                    source_sequence_scope: None,
                    identity: Identity::default(),
                    dedupe_key: format!("auth-disabled:{}", recorder.cfg.generation),
                    payload: serde_json::json!({
                        "reason":"read-only credential gate not satisfied",
                        "secrets_loaded":false
                    }),
                })
                .await;
            return;
        }
    };
    let index_map = match discover_indices(&recorder, &signer, &lanes).await {
        Ok(map) => map,
        Err(error) => {
            eprintln!("[kalshi-auth] CF index discovery failed: {error:#}");
            return;
        }
    };
    let mut gap_id: Option<String> = None;
    loop {
        let session = Uuid::new_v4().to_string();
        if let Err(error) = authenticated_once(
            &recorder,
            &cfg,
            &signer,
            &index_map,
            &active,
            &session,
            &mut gap_id,
        )
        .await
        {
            eprintln!("[kalshi-auth] stream reset: {error:#}");
            if gap_id.is_none() {
                let id = Uuid::new_v4().to_string();
                let _ = recorder
                    .gap(
                        "kalshi_authenticated_ws",
                        &session,
                        &id,
                        "begin",
                        &error.to_string(),
                    )
                    .await;
                gap_id = Some(id);
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn discover_indices(
    recorder: &Recorder,
    signer: &ReadOnlySigner,
    lanes: &[Lane],
) -> anyhow::Result<BTreeMap<String, String>> {
    let path = "/trade-api/v2/cfbenchmarks/indices";
    let (timestamp, signature) = signer.headers("GET", path)?;
    let response = reqwest::Client::new()
        .get(format!(
            "{}{}",
            recorder.cfg.kalshi_public.rest_base, "/cfbenchmarks/indices"
        ))
        .header("KALSHI-ACCESS-KEY", &signer.key_id)
        .header("KALSHI-ACCESS-TIMESTAMP", timestamp)
        .header("KALSHI-ACCESS-SIGNATURE", signature)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let rows = response
        .pointer("/data/payload")
        .or_else(|| response.pointer("/data/data/payload"))
        .and_then(Value::as_array)
        .context("CF index catalog omitted data.payload")?;
    let assets: BTreeSet<&str> = lanes.iter().map(|lane| lane.asset.as_str()).collect();
    let mut candidates: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        let (Some(id), Some(base), Some(quote)) = (
            row["id"].as_str(),
            row["base"].as_str(),
            row["quote"].as_str(),
        ) else {
            continue;
        };
        let name = row["name"].as_str().unwrap_or("");
        if assets.contains(base)
            && quote == "USD"
            && (id.ends_with("_RTI") || id == "BRTI")
            && (name.contains("Real Time") || id.ends_with("_RTI") || id == "BRTI")
        {
            candidates.entry(base.into()).or_default().push(id.into());
        }
    }
    let mut result = BTreeMap::new();
    for lane in lanes {
        let ids = candidates.get(&lane.asset).cloned().unwrap_or_default();
        if ids.len() != 1 {
            bail!(
                "CF index discovery found {} RTI candidates for {}",
                ids.len(),
                lane.asset
            );
        }
        result.insert(ids[0].clone(), lane.asset.clone());
    }
    Ok(result)
}

async fn authenticated_once(
    recorder: &Recorder,
    cfg: &Authenticated,
    signer: &ReadOnlySigner,
    index_map: &BTreeMap<String, String>,
    active: &ActiveMarkets,
    session: &str,
    gap_id: &mut Option<String>,
) -> anyhow::Result<()> {
    let path = "/trade-api/ws/v2";
    let (timestamp, signature) = signer.headers("GET", path)?;
    let mut request = cfg.ws_url.clone().into_client_request()?;
    insert_sensitive(request.headers_mut(), "KALSHI-ACCESS-KEY", &signer.key_id)?;
    insert_sensitive(request.headers_mut(), "KALSHI-ACCESS-TIMESTAMP", &timestamp)?;
    insert_sensitive(request.headers_mut(), "KALSHI-ACCESS-SIGNATURE", &signature)?;
    let (mut ws, _) = connect_async_with_config(request, None, true).await?;
    let markets = active.read().await.clone();
    let tickers: Vec<String> = markets.keys().cloned().collect();
    let indices: Vec<String> = index_map.keys().cloned().collect();
    ws.send(Message::Text(
        serde_json::json!({
            "id":1,"cmd":"subscribe",
            "params":{"channels":["cfbenchmarks_value"],"index_ids":indices}
        })
        .to_string(),
    ))
    .await?;
    ws.send(Message::Text(
        serde_json::json!({
            "id":2,"cmd":"subscribe","params":{"channels":["market_lifecycle_v2"]}
        })
        .to_string(),
    ))
    .await?;
    if !tickers.is_empty() {
        ws.send(Message::Text(
            serde_json::json!({
                "id":3,"cmd":"subscribe",
                "params":{"channels":["orderbook_delta","trade","ticker"],
                          "market_tickers":tickers,"use_yes_price":true}
            })
            .to_string(),
        ))
        .await?;
    }
    recorder
        .record(SourceRecord {
            record_type: "subscription_state".into(),
            source: "kalshi_authenticated_ws".into(),
            connection_session_id: session.into(),
            source_event_ts_ms: None,
            arrival_ts_ms: now_ms(),
            source_sequence: None,
            source_sequence_scope: None,
            identity: Identity::default(),
            dedupe_key: format!("kalshi-auth-subscription:{session}"),
            payload: serde_json::json!({
                "connected":true,
                "channels":[
                    "cfbenchmarks_value",
                    "market_lifecycle_v2",
                    "orderbook_delta",
                    "trade",
                    "ticker"
                ],
                "market_tickers":tickers,
                "index_ids":indices
            }),
        })
        .await?;
    if let Some(id) = gap_id.take() {
        recorder
            .gap(
                "kalshi_authenticated_ws",
                session,
                &id,
                "end",
                "authenticated websocket subscriptions restored",
            )
            .await?;
    }
    let subscribed_tickers: BTreeSet<String> = markets.keys().cloned().collect();
    let mut check = tokio::time::interval(Duration::from_secs(30));
    loop {
        tokio::select! {
            _ = check.tick() => {
                let current: BTreeSet<String> = active.read().await.keys().cloned().collect();
                if current != subscribed_tickers {
                    return Ok(());
                }
            }
            frame = ws.next() => {
                let frame = frame.context("authenticated websocket closed")??;
                match frame {
                    Message::Text(text) => {
                        record_authenticated_frame(recorder, session, index_map, &markets, &text).await?;
                    }
                    Message::Ping(value) => ws.send(Message::Pong(value)).await?,
                    Message::Close(_) => return Ok(()),
                    _ => {}
                }
            }
        }
    }
}

async fn record_authenticated_frame(
    recorder: &Recorder,
    session: &str,
    index_map: &BTreeMap<String, String>,
    markets: &BTreeMap<String, ActiveMarket>,
    text: &str,
) -> anyhow::Result<()> {
    let arrival = now_ms();
    let value: Value = serde_json::from_str(text)?;
    let Some(kind) = value["type"].as_str() else {
        return Ok(());
    };
    let seq = value["seq"].as_u64().map(|v| v.to_string());
    let sid = value["sid"].as_u64().map(|v| v.to_string());
    let raw_hash = config::sha256(text.as_bytes());
    match kind {
        "cfbenchmarks_value" => {
            let index = value.pointer("/msg/index_id").and_then(Value::as_str);
            let Some(index) = index else { return Ok(()) };
            let Some(asset) = index_map.get(index) else {
                return Ok(());
            };
            let data = value
                .pointer("/msg/data")
                .and_then(Value::as_str)
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
            let source_event = data.as_ref().and_then(|v| parse_ts_ms(v.get("time")));
            let active_identity = markets
                .values()
                .find(|market| market.identity.asset.as_deref() == Some(asset))
                .map(|market| market.identity.clone())
                .unwrap_or_else(|| Identity {
                    asset: Some(asset.clone()),
                    ..Identity::default()
                });
            recorder
                .record(SourceRecord {
                    record_type: "official_benchmark".into(),
                    source: "kalshi_cfbenchmarks_ws".into(),
                    connection_session_id: session.into(),
                    source_event_ts_ms: source_event,
                    arrival_ts_ms: arrival,
                    source_sequence: seq.clone(),
                    source_sequence_scope: sid.clone(),
                    identity: active_identity,
                    dedupe_key: format!("cf:{index}:{}:{raw_hash}", seq.as_deref().unwrap_or("none")),
                    payload: serde_json::json!({
                        "index_id":index,
                        "current":data,
                        "received_at":value.pointer("/msg/received_at"),
                        "avg_60s_data":value.pointer("/msg/avg_60s_data"),
                        "last_60s_windowed_average_15min":
                            value.pointer("/msg/last_60s_windowed_average_15min"),
                        "samples_observed":value.pointer("/msg/last_60s_windowed_average_15min/window_size"),
                        "samples_remaining":value.pointer("/msg/last_60s_windowed_average_15min/window_size")
                            .and_then(Value::as_u64).map(|count| 60_u64.saturating_sub(count)),
                        "raw_payload_sha256":raw_hash,
                        "raw":value
                    }),
                })
                .await?;
        }
        "orderbook_snapshot" | "orderbook_delta" | "trade" | "ticker" | "market_lifecycle_v2" => {
            let ticker = value
                .pointer("/msg/market_ticker")
                .or_else(|| value.pointer("/msg/ticker"))
                .and_then(Value::as_str);
            let Some(ticker) = ticker else { return Ok(()) };
            let identity = markets
                .get(ticker)
                .map(|market| market.identity.clone())
                .or_else(|| {
                    (kind == "market_lifecycle_v2").then(|| Identity {
                        market_ticker: Some(ticker.to_owned()),
                        ..Identity::default()
                    })
                });
            let Some(identity) = identity else {
                return Ok(());
            };
            let record_type = match kind {
                "orderbook_snapshot" => "kalshi_orderbook_snapshot",
                "orderbook_delta" => "kalshi_orderbook_delta",
                "trade" => "kalshi_trade",
                "ticker" => "kalshi_ticker",
                _ => "kalshi_lifecycle",
            };
            let event_ts = parse_ts_ms(value.pointer("/msg/ts_ms"))
                .or_else(|| parse_ts_ms(value.pointer("/msg/time")))
                .or_else(|| parse_ts_ms(value.pointer("/msg/ts")));
            let trade_id = value.pointer("/msg/trade_id").and_then(Value::as_str);
            recorder
                .record(SourceRecord {
                    record_type: record_type.into(),
                    source: "kalshi_authenticated_ws".into(),
                    connection_session_id: session.into(),
                    source_event_ts_ms: event_ts,
                    arrival_ts_ms: arrival,
                    source_sequence: seq.clone(),
                    source_sequence_scope: sid.clone(),
                    identity,
                    dedupe_key: trade_id
                        .map(|id| format!("kalshi-trade:{id}"))
                        .unwrap_or_else(|| {
                            format!(
                                "kalshi-ws:{kind}:{ticker}:{}:{}:{raw_hash}",
                                sid.as_deref().unwrap_or("none"),
                                seq.as_deref().unwrap_or("none")
                            )
                        }),
                    payload: value,
                })
                .await?;
        }
        "error" => bail!("authenticated websocket returned an error frame"),
        _ => {}
    }
    Ok(())
}

fn insert_sensitive(
    headers: &mut tokio_tungstenite::tungstenite::http::HeaderMap,
    name: &'static str,
    value: &str,
) -> anyhow::Result<()> {
    let mut value = HeaderValue::from_str(value)?;
    value.set_sensitive(true);
    headers.insert(name, value);
    Ok(())
}

fn exact_strike(market: &Value) -> Option<String> {
    for key in ["floor_strike", "cap_strike", "functional_strike"] {
        if let Some(value) = market.get(key) {
            if let Some(text) = value.as_str() {
                return Some(text.into());
            }
            if value.is_number() {
                return Some(value.to_string());
            }
        }
    }
    market
        .get("custom_strike")
        .filter(|value| !value.is_null())
        .and_then(|value| serde_json::to_string(value).ok())
}

fn parse_ts_ms(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    if let Some(integer) = value.as_i64() {
        return Some(if integer.abs() < 10_000_000_000 {
            integer.saturating_mul(1000)
        } else {
            integer
        });
    }
    let text = value.as_str()?;
    if let Ok(integer) = text.parse::<i64>() {
        return Some(if integer.abs() < 10_000_000_000 {
            integer.saturating_mul(1000)
        } else {
            integer
        });
    }
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| value.timestamp_millis())
}

async fn record_or_drop(recorder: &Recorder, record: SourceRecord) {
    if let Err(error) = recorder.record(record).await {
        recorder
            .runtime
            .dropped
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        eprintln!("[source] record dropped after storage error: {error:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn source_timestamps_keep_seconds_millis_and_rfc3339_distinct() {
        assert_eq!(
            parse_ts_ms(Some(&serde_json::json!(1_700_000_000))),
            Some(1_700_000_000_000)
        );
        assert_eq!(
            parse_ts_ms(Some(&serde_json::json!(1_700_000_000_123_i64))),
            Some(1_700_000_000_123)
        );
        assert_eq!(
            parse_ts_ms(Some(&serde_json::json!("2026-07-28T12:00:00Z"))),
            Some(1_785_240_000_000)
        );
    }

    #[test]
    fn exact_strike_preserves_strings_and_structured_values() {
        assert_eq!(
            exact_strike(&serde_json::json!({"floor_strike":"0.123400"})).as_deref(),
            Some("0.123400")
        );
        assert_eq!(
            exact_strike(&serde_json::json!({"custom_strike":{"x":"y"}})).as_deref(),
            Some(r#"{"x":"y"}"#)
        );
    }

    #[test]
    fn signer_refuses_every_non_get_method_before_signing() {
        let key = RsaPrivateKey::new(&mut rand::thread_rng(), 1024).unwrap();
        let signer = ReadOnlySigner {
            key_id: "test".into(),
            key: Arc::new(key),
        };
        assert!(signer.headers("POST", "/trade-api/v2/orders").is_err());
        assert!(signer.headers("DELETE", "/trade-api/v2/orders/x").is_err());
        assert!(signer.headers("GET", "/trade-api/v2/markets").is_ok());
    }

    #[test]
    fn canonical_scan_reads_every_complete_concatenated_gzip_member() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "canonical-scan-{}-{}",
                std::process::id(),
                now_ms()
            ));
        let day = root.join("2026-07-28");
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("BTC.jsonl.gz");
        for ticker in ["KXBTC15M-OLD", "KXBTC15M-NEW"] {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .unwrap();
            let mut encoder = flate2::write::GzEncoder::new(file, flate2::Compression::new(1));
            writeln!(
                encoder,
                "{}",
                serde_json::json!({
                    "t":"w","a":"BTC","k":ticker,"K":"123.45",
                    "o":1_785_230_100_000_i64,"c":1_785_231_000_000_i64,
                    "ts":1_785_230_100_001_i64
                })
            )
            .unwrap();
            encoder.finish().unwrap();
        }
        let snapshot = scan_canonical_asset(&root, "BTC").unwrap().unwrap();
        assert_eq!(
            snapshot.window.unwrap()["k"],
            serde_json::json!("KXBTC15M-NEW")
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn full_depth_derivation_uses_fixed_point_book_payload() {
        let derived = derive_orderbook(&serde_json::json!({
            "orderbook_fp":{
                "yes_dollars":[["0.4200","5.50"],["0.4100","2.00"]],
                "no_dollars":[["0.5500","3.25"]]
            }
        }));
        assert_eq!(derived["best_yes_bid_dollars"], "0.42000000");
        assert_eq!(derived["best_yes_ask_dollars"], "0.45000000");
        assert_eq!(derived["spread_dollars"], "0.03000000");
        assert_eq!(derived["crossed"], false);
    }
}
