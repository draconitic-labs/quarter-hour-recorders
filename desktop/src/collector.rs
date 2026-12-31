use std::io;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tungstenite::client::{connect_with_config, IntoClientRequest};
use tungstenite::protocol::WebSocketConfig;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket};

use crate::config::{AppConfig, GroupConfig};
use crate::decode;
use crate::kalshi::{KalshiSigner, REST_BASE};
use crate::live::{SharedLiveState, SourceTelemetry};
use crate::recorder::{FrameRecord, RecorderRuntime};

const READ_POLL_MS: u64 = 250;
const MAX_FRAME_BYTES: usize = 8_388_608;
const BOOK_MARKET_LIMIT: usize = 40;

#[derive(Clone)]
pub struct CollectorContext {
    pub project_root: std::path::PathBuf,
    pub group: GroupConfig,
    pub stop: Arc<AtomicBool>,
    pub recorder: Arc<RecorderRuntime>,
    pub live: SharedLiveState,
    pub signer: Arc<KalshiSigner>,
    pub config: AppConfig,
}

pub struct SourceSpec {
    pub id: String,
    pub label: String,
    pub category: String,
    pub protocol: String,
    pub unit: String,
    pub color: String,
}

/// All sources spawned for one market group.
pub fn spawn_group(context: &CollectorContext) -> Vec<JoinHandle<()>> {
    let group = &context.group;
    let mut handles = Vec::new();
    let specs = group_sources(group);
    {
        let mut live = context.live.lock().unwrap();
        for spec in &specs {
            live.ensure_source(SourceTelemetry {
                id: format!("{}-{}", group.id, spec.id),
                group: group.id.clone(),
                label: spec.label.clone(),
                category: spec.category.clone(),
                protocol: spec.protocol.clone(),
                unit: spec.unit.clone(),
                color: spec.color.clone(),
                status: "starting".to_owned(),
                status_detail: String::new(),
                frames: 0,
                bytes: 0,
                reconnects: 0,
                last_receive_unix_ms: None,
                last_value: None,
                last_series: None,
                points: std::collections::VecDeque::new(),
            });
        }
    }
    for spec in specs {
        let context = context.clone();
        let thread_name = format!("{}-{}", context.group.id, spec.id);
        match spec.kind {
            SourceKind::KalshiDiscovery => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || discovery_supervisor(&context))
                {
                    handles.push(handle);
                }
            }
            SourceKind::KalshiOrderbook => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || kalshi_ws_supervisor(&context, &spec, KalshiChannel::Orderbook))
                {
                    handles.push(handle);
                }
            }
            SourceKind::KalshiTrades => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || kalshi_ws_supervisor(&context, &spec, KalshiChannel::Trades))
                {
                    handles.push(handle);
                }
            }
            SourceKind::KalshiPythRelay => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || kalshi_ws_supervisor(&context, &spec, KalshiChannel::Pyth))
                {
                    handles.push(handle);
                }
            }
            SourceKind::KalshiCfbenchmarks => {
                if let Ok(handle) = thread::Builder::new().name(thread_name).spawn(move || {
                    kalshi_ws_supervisor(&context, &spec, KalshiChannel::Cfbenchmarks)
                }) {
                    handles.push(handle);
                }
            }
            SourceKind::KalshiOfficialRest => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || kalshi_rest_supervisor(&context, &spec))
                {
                    handles.push(handle);
                }
            }
            SourceKind::GeminiBook => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || plain_ws_supervisor(&context, &spec, plain_gemini_connect))
                {
                    handles.push(handle);
                }
            }
            SourceKind::KrakenBook => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || plain_ws_supervisor(&context, &spec, plain_kraken_connect))
                {
                    handles.push(handle);
                }
            }
            SourceKind::CoinbaseSpotRest => {
                if let Ok(handle) = thread::Builder::new()
                    .name(thread_name)
                    .spawn(move || spot_rest_supervisor(&context, &spec))
                {
                    handles.push(handle);
                }
            }
            SourceKind::CoinbasePublic => spawn_plain(
                &mut handles,
                thread_name,
                context,
                spec,
                coinbase_public_connect,
            ),
            SourceKind::Hyperliquid => spawn_plain(
                &mut handles,
                thread_name,
                context,
                spec,
                hyperliquid_connect,
            ),
            SourceKind::Okx => spawn_plain(&mut handles, thread_name, context, spec, okx_connect),
            SourceKind::Bitget => {
                spawn_plain(&mut handles, thread_name, context, spec, bitget_connect)
            }
            SourceKind::Gate => spawn_plain(&mut handles, thread_name, context, spec, gate_connect),
            SourceKind::Dydx => spawn_plain(&mut handles, thread_name, context, spec, dydx_connect),
            SourceKind::Limitless => {
                spawn_plain(&mut handles, thread_name, context, spec, limitless_connect)
            }
            SourceKind::Polymarket => {
                spawn_plain(&mut handles, thread_name, context, spec, polymarket_connect)
            }
        }
    }
    handles
}

pub struct SourceSpecFull {
    pub kind: SourceKind,
    pub id: String,
    pub label: String,
    pub category: String,
    pub protocol: String,
    pub unit: String,
    pub color: String,
}

pub enum SourceKind {
    KalshiDiscovery,
    KalshiOrderbook,
    KalshiTrades,

    KalshiPythRelay,
    KalshiCfbenchmarks,
    KalshiOfficialRest,
    GeminiBook,
    KrakenBook,

    CoinbaseSpotRest,
    CoinbasePublic,
    Hyperliquid,
    Okx,
    Bitget,
    Gate,
    Dydx,
    Limitless,
    Polymarket,
}

fn group_sources(group: &GroupConfig) -> Vec<SourceSpecFull> {
    let mut sources = vec![
        SourceSpecFull {
            kind: SourceKind::KalshiDiscovery,
            id: "kalshi-discovery".into(),
            label: format!("Kalshi {} Series Discovery", group.label),
            category: "discovery".into(),
            protocol: "kalshi_rest_discovery".into(),
            unit: "none".into(),
            color: group.market_color.clone(),
        },
        SourceSpecFull {
            kind: SourceKind::KalshiOfficialRest,
            id: "kalshi-official-values".into(),
            label: format!("Kalshi {} Official Displayed Values", group.label),
            category: "official-displayed".into(),
            protocol: "kalshi_rest_market".into(),
            unit: "probability".into(),
            color: "#f472b6".into(),
        },
        SourceSpecFull {
            kind: SourceKind::KalshiOrderbook,
            id: "kalshi-orderbook-delta".into(),
            label: format!("Kalshi {} Order Book Deltas", group.label),
            category: "kalshi-book".into(),
            protocol: "kalshi_ws_orderbook".into(),
            unit: "probability".into(),
            color: "#e879f9".into(),
        },
        SourceSpecFull {
            kind: SourceKind::KalshiTrades,
            id: "kalshi-trades".into(),
            label: format!("Kalshi {} Executed Trades", group.label),
            category: "kalshi-book".into(),
            protocol: "kalshi_ws_trade".into(),
            unit: "probability".into(),
            color: "#fb7185".into(),
        },
    ];
    if !group.kalshi_underlying.trim().is_empty() {
        sources.push(SourceSpecFull {
            kind: SourceKind::KalshiPythRelay,
            id: "kalshi-pyth-relay".into(),
            label: format!("Kalshi Pyth {} Relay", group.label),
            category: "official-reference".into(),
            protocol: "kalshi_ws_pyth".into(),
            unit: "usd".into(),
            color: "#f43f5e".into(),
        });
    }
    if group.cfbenchmarks_index.is_some() {
        let index = group
            .cfbenchmarks_index
            .as_deref()
            .unwrap_or("CFBENCHMARKS");
        sources.push(SourceSpecFull {
            kind: SourceKind::KalshiCfbenchmarks,
            id: format!("kalshi-{}", index.to_lowercase().replace('_', "-")),
            label: format!("Kalshi CF Benchmarks {index} Relay"),
            category: "official-reference".into(),
            protocol: "kalshi_ws_cfbenchmarks".into(),
            unit: "usd".into(),
            color: "#fb923c".into(),
        });
    }
    sources.extend([
        SourceSpecFull {
            kind: SourceKind::GeminiBook,
            id: "gemini-book".into(),
            label: format!("Gemini {} Depth 10 (100 ms)", group.label),
            category: "spot-order-book".into(),
            protocol: "gemini_depth10".into(),
            unit: "usd".into(),
            color: "#2563eb".into(),
        },
        SourceSpecFull {
            kind: SourceKind::KrakenBook,
            id: "kraken-book".into(),
            label: format!("Kraken {} Book Depth 10", group.label),
            category: "spot-order-book".into(),
            protocol: "kraken_book".into(),
            unit: "usd".into(),
            color: "#a78bfa".into(),
        },
        SourceSpecFull {
            kind: SourceKind::CoinbaseSpotRest,
            id: "coinbase-spot-rest".into(),
            label: format!("Coinbase {} Spot Price REST", group.label),
            category: "slow-context".into(),
            protocol: "coinbase_spot_rest".into(),
            unit: "usd".into(),
            color: "#3b82f6".into(),
        },
    ]);
    let free = &group.free_streams;
    for (enabled, kind, id, label, protocol, color) in [
        (
            !free.coinbase.is_empty(),
            SourceKind::CoinbasePublic,
            "coinbase-public-market",
            "Coinbase Public Level 2 + Trades",
            "coinbase_public",
            "#1652f0",
        ),
        (
            !free.hyperliquid.is_empty(),
            SourceKind::Hyperliquid,
            "hyperliquid-market",
            "Hyperliquid L2 + Trades + BBO",
            "hyperliquid_public",
            "#50e3c2",
        ),
        (
            !free.okx.is_empty(),
            SourceKind::Okx,
            "okx-market",
            "OKX Public Books + Trades",
            "okx_public",
            "#d1d5db",
        ),
        (
            !free.bitget.is_empty(),
            SourceKind::Bitget,
            "bitget-market",
            "Bitget Public Books + Trades",
            "bitget_public",
            "#00f0ff",
        ),
        (
            !free.gate.is_empty(),
            SourceKind::Gate,
            "gate-market",
            "Gate Public Books + Trades",
            "gate_public",
            "#17e6a1",
        ),
        (
            !free.dydx.is_empty(),
            SourceKind::Dydx,
            "dydx-market",
            "dYdX Public Orderbook + Trades",
            "dydx_public",
            "#6966ff",
        ),
    ] {
        if enabled {
            sources.push(SourceSpecFull {
                kind,
                id: id.into(),
                label: format!("{label} — {}", group.label),
                category: "spot-order-book".into(),
                protocol: protocol.into(),
                unit: "usd".into(),
                color: color.into(),
            });
        }
    }
    if !free.prediction_keywords.is_empty() {
        sources.push(SourceSpecFull {
            kind: SourceKind::Limitless,
            id: "limitless-prediction".into(),
            label: format!("Limitless {} Prediction Books", group.label),
            category: "prediction-market-event".into(),
            protocol: "limitless_public".into(),
            unit: "probability".into(),
            color: "#7dd3fc".into(),
        });
        sources.push(SourceSpecFull {
            kind: SourceKind::Polymarket,
            id: "polymarket-prediction".into(),
            label: format!("Polymarket {} Prediction Books", group.label),
            category: "prediction-market-event".into(),
            protocol: "polymarket_public".into(),
            unit: "probability".into(),
            color: "#60a5fa".into(),
        });
    }
    sources
}

fn spawn_plain(
    handles: &mut Vec<JoinHandle<()>>,
    thread_name: String,
    context: CollectorContext,
    spec: SourceSpecFull,
    connect: PlainConnect,
) {
    if let Ok(handle) = thread::Builder::new()
        .name(thread_name)
        .spawn(move || plain_ws_supervisor(&context, &spec, connect))
    {
        handles.push(handle);
    }
}

struct GroupDiscovery {
    official_ticker: Option<String>,
    book_tickers: Vec<String>,
}

impl GroupDiscovery {
    fn snapshot(&self) -> Self {
        Self {
            official_ticker: self.official_ticker.clone(),
            book_tickers: self.book_tickers.clone(),
        }
    }
}

fn discovery_supervisor(context: &CollectorContext) {
    let discovery = run_discovery(context);
    publish_discovery(context, &discovery);
    let interval = Duration::from_millis(context.config.discovery_interval_ms.max(5000));
    let mut next_check = Instant::now() + interval;
    while !context.stop.load(Ordering::Relaxed) {
        if Instant::now() < next_check {
            thread::sleep(Duration::from_millis(250));
            continue;
        }
        let discovery = run_discovery(context);
        publish_discovery(context, &discovery);
        next_check = Instant::now() + interval;
    }
}

fn publish_discovery(context: &CollectorContext, discovery: &GroupDiscovery) {
    if let Ok(mut live) = context.live.lock() {
        live.set_discovery(
            &context.group.id,
            discovery.official_ticker.clone(),
            discovery.book_tickers.clone(),
        );
    }
}

fn run_discovery(context: &CollectorContext) -> GroupDiscovery {
    let group = &context.group;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent("hype-stream-recorder/0.1")
        .build()
        .unwrap_or_else(|_| reqwest::blocking::Client::new());
    let mut official_ticker = None;
    let mut book_tickers: Vec<String> = Vec::new();
    for series in &group.kalshi_series {
        let url = format!("{REST_BASE}/markets?status=open&series_ticker={series}&limit=1000");
        let request = client.get(&url);
        let request = match context.signer.sign_request(request, "GET", &url) {
            Ok(request) => request,
            Err(error) => {
                report_error(
                    context,
                    "kalshi-discovery",
                    &format!("signing failed: {error}"),
                );
                continue;
            }
        };
        match request.send() {
            Ok(response) if response.status().is_success() => match response_json(response) {
                Ok((payload, raw_payload)) => {
                    let markets = payload
                        .get("markets")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let byte_len = raw_payload.len();
                    ingest(
                        context,
                        "kalshi-discovery",
                        "rest-00",
                        0,
                        0,
                        payload,
                        Some(raw_payload),
                        byte_len,
                        Vec::new(),
                    );
                    let mut nearest: Option<(String, String)> = None;
                    let mut series_tickers = Vec::new();
                    for market in &markets {
                        let ticker = market
                            .get("ticker")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        if ticker.is_empty() {
                            continue;
                        }
                        series_tickers.push(ticker.to_owned());
                        let close = market
                            .get("close_time")
                            .and_then(Value::as_str)
                            .unwrap_or("9999");
                        if ticker.contains("15M") {
                            if nearest
                                .as_ref()
                                .map_or(true, |(_, best)| close < best.as_str())
                            {
                                nearest = Some((ticker.to_owned(), close.to_owned()));
                            }
                        }
                    }
                    if nearest.is_some() {
                        official_ticker = nearest.map(|(ticker, _)| ticker);
                    }
                    series_tickers.sort();
                    series_tickers.reverse();
                    book_tickers.extend(series_tickers.into_iter().take(BOOK_MARKET_LIMIT));
                }
                Err(error) => {
                    report_error(context, "kalshi-discovery", &format!("bad JSON: {error}"))
                }
            },
            Ok(response) => report_error(
                context,
                "kalshi-discovery",
                &format!("HTTP {} for {series}", response.status()),
            ),
            Err(error) => report_error(
                context,
                "kalshi-discovery",
                &format!("request failed: {error}"),
            ),
        }
    }
    book_tickers.dedup();
    book_tickers.truncate(BOOK_MARKET_LIMIT * group.kalshi_series.len().max(1));
    GroupDiscovery {
        official_ticker,
        book_tickers,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum KalshiChannel {
    Orderbook,
    Trades,
    Pyth,
    Cfbenchmarks,
}

impl KalshiChannel {
    fn is_market_scoped(self) -> bool {
        matches!(self, Self::Orderbook | Self::Trades)
    }

    fn subscription(
        &self,
        context: &CollectorContext,
        id: u64,
        discovery: &GroupDiscovery,
    ) -> Value {
        let group = &context.group;
        match self {
            KalshiChannel::Orderbook => {
                let tickers: Vec<Value> = discovery
                    .book_tickers
                    .iter()
                    .map(|ticker| Value::String(ticker.clone()))
                    .collect();
                json!({
                    "id": id,
                    "cmd": "subscribe",
                    "params": {
                        "channels": ["orderbook_delta"],
                        "market_tickers": tickers,
                        "use_yes_price": true
                    }
                })
            }
            KalshiChannel::Trades => {
                let tickers: Vec<Value> = discovery
                    .book_tickers
                    .iter()
                    .take(20)
                    .map(|ticker| Value::String(ticker.clone()))
                    .collect();
                json!({
                    "id": id,
                    "cmd": "subscribe",
                    "params": {
                        "channels": ["trade"],
                        "market_tickers": tickers
                    }
                })
            }
            KalshiChannel::Pyth => json!({
                "id": id,
                "cmd": "subscribe",
                "params": {
                    "channels": ["pyth_value"],
                    "underlying_tickers": [group.kalshi_underlying]
                }
            }),
            KalshiChannel::Cfbenchmarks => json!({
                "id": id,
                "cmd": "subscribe",
                "params": {
                    "channels": ["cfbenchmarks_value"],
                    "index_ids": [group.cfbenchmarks_index.clone().unwrap_or_else(|| "HYPEUSD_RTI".into())]
                }
            }),
        }
    }
}

fn kalshi_ws_supervisor(context: &CollectorContext, spec: &SourceSpecFull, channel: KalshiChannel) {
    let mut connection_id = 0_u64;
    while !context.stop.load(Ordering::Relaxed) {
        let discovery = current_discovery(context);
        if channel.is_market_scoped() && discovery.book_tickers.is_empty() {
            wait_interruptibly(&context.stop, Duration::from_millis(250));
            continue;
        }
        connection_id += 1;
        let result = run_kalshi_ws_once(context, spec, &channel, connection_id, &discovery);
        let detail = match result {
            Ok(()) => "connection closed".to_owned(),
            Err(error) => error,
        };
        if let Ok(mut live) = context.live.lock() {
            live.connection_closed(&source_key(context, &spec.id), &detail);
        }
        wait_interruptibly(&context.stop, Duration::from_millis(1000));
    }
}

fn current_discovery(context: &CollectorContext) -> GroupDiscovery {
    context
        .live
        .lock()
        .ok()
        .and_then(|live| live.group_runtime.get(&context.group.id).cloned())
        .map(|state| GroupDiscovery {
            official_ticker: state.official_ticker,
            book_tickers: state.book_tickers,
        })
        .unwrap_or(GroupDiscovery {
            official_ticker: None,
            book_tickers: Vec::new(),
        })
}

fn run_kalshi_ws_once(
    context: &CollectorContext,
    spec: &SourceSpecFull,
    channel: &KalshiChannel,
    connection_id: u64,
    discovery: &GroupDiscovery,
) -> Result<(), String> {
    let request = context
        .signer
        .websocket_request()
        .map_err(|error| format!("auth request failed: {error}"))?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME_BYTES))
        .max_frame_size(Some(MAX_FRAME_BYTES));
    let (mut socket, _) = connect_with_config(request, Some(config), 3)
        .map_err(|error| format!("connect failed: {error}"))?;
    set_read_timeout(&mut socket, Duration::from_millis(READ_POLL_MS))
        .map_err(|error| format!("timeout setup failed: {error}"))?;
    let subscription = channel.subscription(context, connection_id, discovery);
    socket
        .send(Message::Text(subscription.to_string().into()))
        .map_err(|error| format!("subscribe failed: {error}"))?;
    if let Ok(mut live) = context.live.lock() {
        live.connection_opened(&source_key(context, &spec.id), "connected; subscribed");
    }
    let mut sequence = 0_u64;
    let mut books: std::collections::HashMap<String, BookState> = std::collections::HashMap::new();
    let mut subscribed_tickers = discovery.book_tickers.clone();
    let mut subscription_sid = None;
    let mut command_id = connection_id.saturating_mul(1_000_000).saturating_add(1);
    let mut underlying_list_requested = false;
    let mut next_market_check = Instant::now() + Duration::from_secs(1);
    loop {
        if context.stop.load(Ordering::Relaxed) {
            return Ok(());
        }
        if channel.is_market_scoped() && Instant::now() >= next_market_check {
            if let Some(sid) = subscription_sid {
                let latest = current_discovery(context).book_tickers;
                if !latest.is_empty() && latest != subscribed_tickers {
                    update_market_subscription(
                        &mut socket,
                        sid,
                        &mut command_id,
                        &subscribed_tickers,
                        &latest,
                    )?;
                    subscribed_tickers = latest;
                }
            }
            next_market_check = Instant::now() + Duration::from_secs(1);
        }
        let message = match socket.read() {
            Ok(message) => message,
            Err(error) if is_read_poll_timeout(&error) => continue,
            Err(error) => return Err(format!("read failed: {error}")),
        };
        if spec.protocol == "limitless_public"
            && matches!(&message, Message::Text(text) if text.as_str() == "2")
        {
            socket
                .send(Message::Text("3".into()))
                .map_err(|error| format!("engine pong failed: {error}"))?;
            continue;
        }
        if let Message::Text(text) = &message {
            if let Ok(value) = serde_json::from_str::<Value>(text) {
                if value.get("type").and_then(Value::as_str) == Some("subscribed") {
                    subscription_sid = value.pointer("/msg/sid").and_then(Value::as_u64);
                    if *channel == KalshiChannel::Pyth && !underlying_list_requested {
                        if let Some(sid) = subscription_sid {
                            command_id = command_id.saturating_add(1);
                            socket
                                .send(Message::Text(
                                    json!({
                                        "id": command_id,
                                        "cmd": "update_subscription",
                                        "params": {"sids": [sid], "action": "underlying_list"}
                                    })
                                    .to_string()
                                    .into(),
                                ))
                                .map_err(|error| {
                                    format!("underlying-list request failed: {error}")
                                })?;
                            underlying_list_requested = true;
                        }
                    }
                }
            }
        }
        if handle_ws_message(
            context,
            spec,
            "ws-00",
            connection_id,
            &mut sequence,
            message,
            &mut books,
        ) {
            return Ok(());
        }
    }
}

fn update_market_subscription(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    sid: u64,
    command_id: &mut u64,
    old: &[String],
    new: &[String],
) -> Result<(), String> {
    let old_set: std::collections::BTreeSet<_> = old.iter().cloned().collect();
    let new_set: std::collections::BTreeSet<_> = new.iter().cloned().collect();
    let added: Vec<_> = new_set.difference(&old_set).cloned().collect();
    let removed: Vec<_> = old_set.difference(&new_set).cloned().collect();
    for (action, tickers) in [("add_markets", added), ("delete_markets", removed)] {
        if tickers.is_empty() {
            continue;
        }
        *command_id = command_id.saturating_add(1);
        socket
            .send(Message::Text(
                json!({
                    "id": *command_id,
                    "cmd": "update_subscription",
                    "params": {"sids": [sid], "market_tickers": tickers, "action": action}
                })
                .to_string()
                .into(),
            ))
            .map_err(|error| format!("{action} failed: {error}"))?;
    }
    Ok(())
}

fn kalshi_rest_supervisor(context: &CollectorContext, spec: &SourceSpecFull) {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_millis(500))
        .user_agent("hype-stream-recorder/0.1")
        .build()
        .unwrap_or_else(|_| reqwest::blocking::Client::new());
    let poll = Duration::from_millis(context.config.rest_poll_ms);
    let mut sequence = 0_u64;
    let mut current_ticker: Option<String> = None;
    while !context.stop.load(Ordering::Relaxed) {
        if current_ticker.is_none() {
            if let Ok(mut live) = context.live.lock() {
                if let Some(state) = live.group_runtime.get(&context.group.id) {
                    current_ticker = state.official_ticker.clone();
                }
            }
            if current_ticker.is_none() {
                wait_interruptibly(&context.stop, Duration::from_millis(500));
                continue;
            }
        }
        let ticker = current_ticker.clone().unwrap_or_default();
        let url = format!("{REST_BASE}/markets/{ticker}");
        let request = client.get(&url);
        let request = match context.signer.sign_request(request, "GET", &url) {
            Ok(request) => request,
            Err(error) => {
                report_error(context, &spec.id, &format!("signing failed: {error}"));
                wait_interruptibly(&context.stop, poll);
                continue;
            }
        };
        match request.send() {
            Ok(response) if response.status().is_success() => match response_json(response) {
                Ok((payload, raw_payload)) => {
                    sequence += 1;
                    let byte_len = raw_payload.len();
                    let points = decode::display_points(&spec.protocol, &payload);
                    ingest(
                        context,
                        &spec.id,
                        "rest-00",
                        0,
                        sequence,
                        payload,
                        Some(raw_payload),
                        byte_len,
                        points,
                    );
                }
                Err(error) => report_error(context, &spec.id, &format!("bad JSON: {error}")),
            },
            Ok(response) => {
                report_error(context, &spec.id, &format!("HTTP {}", response.status()));
                if response.status().as_u16() == 404 {
                    current_ticker = None;
                }
                wait_interruptibly(&context.stop, Duration::from_secs(1));
            }
            Err(error) => {
                report_error(context, &spec.id, &format!("request failed: {error}"));
                wait_interruptibly(&context.stop, Duration::from_millis(500));
            }
        }
        // Refresh the tracked ticker from discovery state.
        if let Ok(mut live) = context.live.lock() {
            if let Some(state) = live.group_runtime.get(&context.group.id) {
                current_ticker = state.official_ticker.clone();
            }
        }
        wait_interruptibly(&context.stop, poll);
    }
}

type PlainConnect =
    fn(&CollectorContext) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String>;

fn public_socket(url: &str) -> Result<WebSocket<MaybeTlsStream<TcpStream>>, String> {
    let request = url
        .into_client_request()
        .map_err(|error| format!("request build failed: {error}"))?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME_BYTES))
        .max_frame_size(Some(MAX_FRAME_BYTES));
    connect_with_config(request, Some(config), 3)
        .map(|(socket, _)| socket)
        .map_err(|error| format!("connect failed: {error}"))
}

fn send_json(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    value: Value,
) -> Result<(), String> {
    socket
        .send(Message::Text(value.to_string().into()))
        .map_err(|error| format!("subscribe failed: {error}"))
}

fn coinbase_public_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let mut socket = public_socket("wss://advanced-trade-ws.coinbase.com")?;
    for channel in ["level2", "market_trades", "heartbeats"] {
        send_json(
            &mut socket,
            json!({"type":"subscribe","product_ids":context.group.free_streams.coinbase,"channel":channel}),
        )?;
    }
    Ok((socket, Vec::new()))
}

fn hyperliquid_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let mut socket = public_socket("wss://api.hyperliquid.xyz/ws")?;
    for coin in &context.group.free_streams.hyperliquid {
        for kind in ["l2Book", "trades", "bbo"] {
            send_json(
                &mut socket,
                json!({"method":"subscribe","subscription":{"type":kind,"coin":coin}}),
            )?;
        }
    }
    Ok((socket, Vec::new()))
}

fn okx_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let mut socket = public_socket("wss://ws.okx.com:8443/ws/v5/public")?;
    let args: Vec<Value> = context
        .group
        .free_streams
        .okx
        .iter()
        .flat_map(|inst| {
            [
                json!({"channel":"books5","instId":inst}),
                json!({"channel":"trades","instId":inst}),
            ]
        })
        .collect();
    send_json(&mut socket, json!({"op":"subscribe","args":args}))?;
    Ok((socket, Vec::new()))
}

fn bitget_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let mut socket = public_socket("wss://ws.bitget.com/v2/ws/public")?;
    let args: Vec<Value> = context
        .group
        .free_streams
        .bitget
        .iter()
        .flat_map(|inst| {
            [
                json!({"instType":"SPOT","channel":"books5","instId":inst}),
                json!({"instType":"SPOT","channel":"trade","instId":inst}),
            ]
        })
        .collect();
    send_json(&mut socket, json!({"op":"subscribe","args":args}))?;
    Ok((socket, Vec::new()))
}

fn gate_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let mut socket = public_socket("wss://api.gateio.ws/ws/v4/")?;
    let now = chrono::Utc::now().timestamp();
    for pair in &context.group.free_streams.gate {
        send_json(
            &mut socket,
            json!({"time":now,"channel":"spot.order_book","event":"subscribe","payload":[pair,"20","100ms"]}),
        )?;
        send_json(
            &mut socket,
            json!({"time":now,"channel":"spot.trades","event":"subscribe","payload":[pair]}),
        )?;
    }
    Ok((socket, Vec::new()))
}

fn dydx_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let mut socket = public_socket("wss://indexer.dydx.trade/v4/ws")?;
    for market in &context.group.free_streams.dydx {
        send_json(
            &mut socket,
            json!({"type":"subscribe","channel":"v4_orderbook","id":market}),
        )?;
        send_json(
            &mut socket,
            json!({"type":"subscribe","channel":"v4_trades","id":market}),
        )?;
    }
    Ok((socket, Vec::new()))
}

fn matching_limitless_slugs(context: &CollectorContext) -> Result<Vec<String>, String> {
    let payload: Value =
        reqwest::blocking::get("https://api.limitless.exchange/markets/active?page=1&limit=25")
            .map_err(|error| format!("discovery failed: {error}"))?
            .json()
            .map_err(|error| format!("discovery JSON failed: {error}"))?;
    let keywords: Vec<String> = context
        .group
        .free_streams
        .prediction_keywords
        .iter()
        .map(|v| v.to_lowercase())
        .collect();
    Ok(payload
        .pointer("/data")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|market| {
            let title = market
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_lowercase();
            keywords.iter().any(|keyword| title.contains(keyword))
        })
        .filter_map(|market| {
            market
                .get("slug")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .take(20)
        .collect())
}

fn limitless_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let slugs = matching_limitless_slugs(context)?;
    if slugs.is_empty() {
        return Err("no matching active markets".into());
    }
    let mut socket =
        public_socket("wss://ws.limitless.exchange/socket.io/?EIO=4&transport=websocket")?;
    let _ = socket
        .read()
        .map_err(|error| format!("engine handshake failed: {error}"))?;
    socket
        .send(Message::Text("40/markets,".into()))
        .map_err(|error| format!("namespace connect failed: {error}"))?;
    let _ = socket
        .read()
        .map_err(|error| format!("namespace handshake failed: {error}"))?;
    socket
        .send(Message::Text(
            format!(
                "42/markets,[\"subscribe_market_prices\",{{\"marketSlugs\":{}}}]",
                serde_json::to_string(&slugs).unwrap_or_else(|_| "[]".into())
            )
            .into(),
        ))
        .map_err(|error| format!("subscribe failed: {error}"))?;
    Ok((socket, Vec::new()))
}

fn matching_polymarket_tokens(context: &CollectorContext) -> Result<Vec<String>, String> {
    let keyword = context
        .group
        .free_streams
        .prediction_keywords
        .first()
        .cloned()
        .unwrap_or_else(|| context.group.label.clone());
    let mut url = url::Url::parse("https://gamma-api.polymarket.com/public-search")
        .map_err(|error| error.to_string())?;
    url.query_pairs_mut().append_pair("q", &keyword);
    let payload: Value = reqwest::blocking::get(url)
        .map_err(|error| format!("discovery failed: {error}"))?
        .json()
        .map_err(|error| format!("discovery JSON failed: {error}"))?;
    let mut tokens = Vec::new();
    for event in payload
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|event| {
            event.get("active").and_then(Value::as_bool) == Some(true)
                && event.get("closed").and_then(Value::as_bool) != Some(true)
        })
    {
        for market in event
            .get("markets")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(encoded) = market.get("clobTokenIds").and_then(Value::as_str) {
                if let Ok(ids) = serde_json::from_str::<Vec<String>>(encoded) {
                    tokens.extend(ids);
                }
            }
        }
    }
    tokens.sort();
    tokens.dedup();
    tokens.truncate(40);
    Ok(tokens)
}

fn polymarket_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let tokens = matching_polymarket_tokens(context)?;
    if tokens.is_empty() {
        return Err("no matching active CLOB markets".into());
    }
    let mut socket = public_socket("wss://ws-subscriptions-clob.polymarket.com/ws/market")?;
    send_json(&mut socket, json!({"assets_ids":tokens,"type":"market"}))?;
    Ok((socket, Vec::new()))
}

fn plain_gemini_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let request = "wss://ws.gemini.com"
        .into_client_request()
        .map_err(|error| format!("request build failed: {error}"))?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(1_048_576))
        .max_frame_size(Some(1_048_576));
    let (mut socket, _) = connect_with_config(request, Some(config), 3)
        .map_err(|error| format!("connect failed: {error}"))?;
    let symbol = context.group.kraken_symbol.to_lowercase().replace('/', "");
    let subscription = json!({
        "id": format!("bsee-{}-depth", context.group.id),
        "method": "SUBSCRIBE",
        "params": [format!("{symbol}@depth10@100ms")]
    });
    socket
        .send(Message::Text(subscription.to_string().into()))
        .map_err(|error| format!("subscribe failed: {error}"))?;
    Ok((socket, Vec::new()))
}

fn plain_kraken_connect(
    context: &CollectorContext,
) -> Result<(WebSocket<MaybeTlsStream<TcpStream>>, Vec<Message>), String> {
    let request = "wss://ws.kraken.com/v2"
        .into_client_request()
        .map_err(|error| format!("request build failed: {error}"))?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(1_048_576))
        .max_frame_size(Some(1_048_576));
    let (mut socket, _) = connect_with_config(request, Some(config), 3)
        .map_err(|error| format!("connect failed: {error}"))?;
    let subscription = json!({
        "method": "subscribe",
        "params": { "channel": "book", "symbol": [context.group.kraken_symbol], "depth": 10, "snapshot": true }
    });
    socket
        .send(Message::Text(subscription.to_string().into()))
        .map_err(|error| format!("subscribe failed: {error}"))?;
    Ok((socket, Vec::new()))
}

fn plain_ws_supervisor(context: &CollectorContext, spec: &SourceSpecFull, connect: PlainConnect) {
    let mut connection_id = 0_u64;
    while !context.stop.load(Ordering::Relaxed) {
        connection_id += 1;
        let result = run_plain_ws_once(context, spec, connect, connection_id);
        let detail = match result {
            Ok(()) => "connection closed".to_owned(),
            Err(error) => error,
        };
        if let Ok(mut live) = context.live.lock() {
            live.connection_closed(&source_key(context, &spec.id), &detail);
        }
        wait_interruptibly(&context.stop, Duration::from_millis(1000));
    }
}

fn run_plain_ws_once(
    context: &CollectorContext,
    spec: &SourceSpecFull,
    connect: PlainConnect,
    connection_id: u64,
) -> Result<(), String> {
    let (mut socket, _) = connect(context)?;
    set_read_timeout(&mut socket, Duration::from_millis(READ_POLL_MS))
        .map_err(|error| format!("timeout setup failed: {error}"))?;
    if let Ok(mut live) = context.live.lock() {
        live.connection_opened(&source_key(context, &spec.id), "connected; subscribed");
    }
    let mut sequence = 0_u64;
    let mut books: std::collections::HashMap<String, BookState> = std::collections::HashMap::new();
    let opened = Instant::now();
    loop {
        if context.stop.load(Ordering::Relaxed) {
            return Ok(());
        }
        if matches!(
            spec.protocol.as_str(),
            "limitless_public" | "polymarket_public"
        ) && opened.elapsed() >= Duration::from_secs(30)
        {
            return Ok(());
        }
        let message = match socket.read() {
            Ok(message) => message,
            Err(error) if is_read_poll_timeout(&error) => continue,
            Err(error) => return Err(format!("read failed: {error}")),
        };
        if handle_ws_message(
            context,
            spec,
            "ws-00",
            connection_id,
            &mut sequence,
            message,
            &mut books,
        ) {
            return Ok(());
        }
    }
}

fn spot_rest_supervisor(context: &CollectorContext, spec: &SourceSpecFull) {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .user_agent("hype-stream-recorder/0.1")
        .build()
        .unwrap_or_else(|_| reqwest::blocking::Client::new());
    let url = format!(
        "https://api.coinbase.com/v2/prices/{}/spot",
        context.group.coinbase_product
    );
    let mut sequence = 0_u64;
    while !context.stop.load(Ordering::Relaxed) {
        match client.get(&url).send() {
            Ok(response) if response.status().is_success() => match response_json(response) {
                Ok((payload, raw_payload)) => {
                    sequence += 1;
                    let byte_len = raw_payload.len();
                    let points = decode::display_points(&spec.protocol, &payload);
                    ingest(
                        context,
                        &spec.id,
                        "rest-00",
                        0,
                        sequence,
                        payload,
                        Some(raw_payload),
                        byte_len,
                        points,
                    );
                }
                Err(error) => report_error(context, &spec.id, &format!("bad JSON: {error}")),
            },
            Ok(response) => report_error(context, &spec.id, &format!("HTTP {}", response.status())),
            Err(error) => report_error(context, &spec.id, &format!("request failed: {error}")),
        }
        wait_interruptibly(&context.stop, Duration::from_millis(1000));
    }
}

#[derive(Clone, Copy)]
struct BookState {
    best_yes_bid: Option<f64>,
    best_yes_ask: Option<f64>,
}

fn kalshi_orderbook_display(
    payload: &Value,
    books: &mut std::collections::HashMap<String, BookState>,
) -> Option<(f64, String)> {
    let message = payload.get("msg")?;
    let ticker = message.get("market_ticker")?.as_str()?.to_owned();
    let kind = payload
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let entry = books.entry(ticker.clone()).or_insert(BookState {
        best_yes_bid: None,
        best_yes_ask: None,
    });
    if kind == "orderbook_snapshot" {
        let yes_levels = dollar_levels(message.get("yes_dollars_fp"));
        let no_levels = dollar_levels(message.get("no_dollars_fp"));
        let best_bid = yes_levels
            .iter()
            .map(|(price, _)| *price)
            .fold(None::<f64>, |acc, price| {
                Some(acc.map_or(price, |current: f64| current.max(price)))
            });
        let best_no = no_levels
            .iter()
            .map(|(price, _)| *price)
            .fold(None::<f64>, |acc, price| {
                Some(acc.map_or(price, |current: f64| current.max(price)))
            });
        let best_ask = best_no.map(|no_bid| 1.0 - no_bid);
        entry.best_yes_bid = best_bid;
        entry.best_yes_ask = best_ask;
    } else if kind == "orderbook_delta" {
        let price = message
            .get("price_dollars")
            .and_then(Value::as_str)
            .and_then(|text| text.parse::<f64>().ok());
        let quantity = message
            .get("delta_fp")
            .and_then(Value::as_str)
            .and_then(|text| text.parse::<f64>().ok())
            .or_else(|| message.get("delta_fp").and_then(Value::as_f64));
        let side = message
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if let (Some(price), Some(quantity)) = (price, quantity) {
            match side {
                "yes" if quantity > 0.0 => {
                    entry.best_yes_bid = Some(
                        entry
                            .best_yes_bid
                            .map_or(price, |current: f64| current.max(price)),
                    );
                }
                "no" if quantity > 0.0 => {
                    let implied_ask = 1.0 - price;
                    entry.best_yes_ask = Some(
                        entry
                            .best_yes_ask
                            .map_or(implied_ask, |current: f64| current.min(implied_ask)),
                    );
                }
                _ => {}
            }
        }
    }
    match (entry.best_yes_bid, entry.best_yes_ask) {
        (Some(bid), Some(ask)) if ask >= bid => Some(((bid + ask) / 2.0, ticker)),
        (Some(bid), _) => Some((bid, ticker)),
        (None, Some(ask)) => Some((ask, ticker)),
        (None, None) => None,
    }
}

fn dollar_levels(value: Option<&Value>) -> Vec<(f64, f64)> {
    value
        .and_then(Value::as_array)
        .map(|levels| {
            levels
                .iter()
                .filter_map(|level| {
                    let entry = level.as_array()?;
                    let price = entry
                        .first()
                        .and_then(|v| v.as_str())
                        .and_then(|text| text.parse::<f64>().ok())?;
                    let quantity = entry
                        .get(1)
                        .and_then(|v| v.as_str())
                        .and_then(|text| text.parse::<f64>().ok())?;
                    Some((price, quantity))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn handle_ws_message(
    context: &CollectorContext,
    spec: &SourceSpecFull,
    transport_id: &str,
    connection_id: u64,
    sequence: &mut u64,
    message: Message,
    books: &mut std::collections::HashMap<String, BookState>,
) -> bool {
    let (payload_value, raw_payload, byte_len) = match message {
        Message::Text(text) => {
            let raw = text.to_string();
            let json_token = if spec.protocol == "limitless_public" {
                raw.strip_prefix("42/markets,").unwrap_or(&raw)
            } else {
                &raw
            };
            match serde_json::from_str::<Value>(json_token) {
                Ok(payload) => (payload, Some(json_token.to_owned()), raw.len()),
                Err(_) => (Value::String(raw.clone()), None, raw.len()),
            }
        }
        Message::Binary(bytes) => (
            Value::String(format!("<binary frame: {} bytes>", bytes.len())),
            None,
            bytes.len(),
        ),
        Message::Ping(_) | Message::Pong(_) => return false,
        Message::Close(_) => return true,
        Message::Frame(_) => return false,
    };
    *sequence += 1;
    let mut points: Vec<decode::DisplayPoint> =
        decode::display_points(&spec.protocol, &payload_value);
    if spec.protocol == "gemini_depth10" {
        let symbol = context.group.kraken_symbol.clone();
        for point in &mut points {
            point.series_id = format!("GEMINI {symbol}");
        }
    }
    if spec.protocol == "kalshi_ws_orderbook" {
        if let Some((value, series_id)) = kalshi_orderbook_display(&payload_value, books) {
            points = vec![decode::DisplayPoint { value, series_id }];
        }
    }
    if spec.protocol.ends_with("_public") {
        if let Some((value, series_id)) = public_market_display(&spec.protocol, &payload_value) {
            points = vec![decode::DisplayPoint { value, series_id }];
        }
    }
    ingest(
        context,
        &spec.id,
        transport_id,
        connection_id,
        *sequence,
        payload_value,
        raw_payload,
        byte_len,
        points,
    );
    false
}

fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn array_price(level: &Value) -> Option<f64> {
    level
        .as_array()
        .and_then(|values| values.first())
        .and_then(number)
        .or_else(|| level.get("px").and_then(number))
        .or_else(|| level.get("price").and_then(number))
}

fn midpoint(bids: &Value, asks: &Value) -> Option<f64> {
    let bid = bids
        .as_array()?
        .iter()
        .filter_map(array_price)
        .reduce(f64::max)?;
    let ask = asks
        .as_array()?
        .iter()
        .filter_map(array_price)
        .reduce(f64::min)?;
    Some((bid + ask) / 2.0)
}

fn public_market_display(protocol: &str, payload: &Value) -> Option<(f64, String)> {
    let (bids, asks, series) = match protocol {
        "hyperliquid_public" => (
            payload.pointer("/data/levels/0")?,
            payload.pointer("/data/levels/1")?,
            payload
                .pointer("/data/coin")
                .and_then(Value::as_str)
                .unwrap_or("Hyperliquid"),
        ),
        "okx_public" | "bitget_public" => (
            payload.pointer("/data/0/bids")?,
            payload.pointer("/data/0/asks")?,
            payload
                .pointer("/arg/instId")
                .and_then(Value::as_str)
                .unwrap_or("venue"),
        ),
        "gate_public" => (
            payload.pointer("/result/bids")?,
            payload.pointer("/result/asks")?,
            payload
                .pointer("/result/s")
                .and_then(Value::as_str)
                .unwrap_or("Gate"),
        ),
        "dydx_public" => (
            payload.pointer("/contents/bids")?,
            payload.pointer("/contents/asks")?,
            payload.get("id").and_then(Value::as_str).unwrap_or("dYdX"),
        ),
        "polymarket_public" => (
            payload.get("bids")?,
            payload.get("asks")?,
            payload
                .get("asset_id")
                .and_then(Value::as_str)
                .unwrap_or("Polymarket"),
        ),
        _ => return None,
    };
    midpoint(bids, asks).map(|value| (value, series.to_owned()))
}

fn source_key(context: &CollectorContext, source_id: &str) -> String {
    format!("{}-{}", context.group.id, source_id)
}

fn ingest(
    context: &CollectorContext,
    source_id: &str,
    transport_id: &str,
    connection_id: u64,
    sequence: u64,
    payload: Value,
    raw_payload: Option<String>,
    payload_bytes: usize,
    points: Vec<decode::DisplayPoint>,
) {
    let receive_unix_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let display: Vec<(f64, String)> = points
        .into_iter()
        .map(|point| (point.value, point.series_id))
        .collect();
    context.recorder.record(FrameRecord {
        source_id: source_id.to_owned(),
        group: context.group.id.clone(),
        transport_id: transport_id.to_owned(),
        connection_id,
        sequence,
        receive_unix_ns,
        payload_json: raw_payload.unwrap_or_else(|| {
            serde_json::to_string(&payload).unwrap_or_else(|_| "null".to_owned())
        }),
        payload_bytes,
    });
    if let Ok(mut live) = context.live.lock() {
        live.record_frame(&source_key(context, source_id), payload_bytes, display);
    }
}

fn record_frame(
    context: &CollectorContext,
    source_id: &str,
    transport_id: &str,
    connection_id: u64,
    sequence: u64,
    payload: Value,
) {
    let byte_len = serde_json::to_string(&payload).map_or(0, |text| text.len());
    ingest(
        context,
        source_id,
        transport_id,
        connection_id,
        sequence,
        payload,
        None,
        byte_len,
        Vec::new(),
    );
}

fn response_json(response: reqwest::blocking::Response) -> Result<(Value, String), String> {
    let raw = response
        .text()
        .map_err(|error| format!("body read failed: {error}"))?;
    let payload =
        serde_json::from_str::<Value>(&raw).map_err(|error| format!("bad JSON: {error}"))?;
    Ok((payload, raw))
}

fn report_error(context: &CollectorContext, source_id: &str, detail: &str) {
    let detail = detail.replace(context.project_root.to_string_lossy().as_ref(), "[project]");
    if let Ok(mut live) = context.live.lock() {
        live.error(&source_key(context, source_id), &detail);
    }
}

fn set_read_timeout(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    duration: Duration,
) -> io::Result<()> {
    match socket.get_mut() {
        MaybeTlsStream::Plain(stream) => stream.set_read_timeout(Some(duration)),
        MaybeTlsStream::Rustls(stream) => stream.get_ref().set_read_timeout(Some(duration)),
        _ => Ok(()),
    }
}

fn is_read_poll_timeout(error: &tungstenite::Error) -> bool {
    matches!(error, tungstenite::Error::Io(ref io_error) if io_error.kind() == io::ErrorKind::WouldBlock)
}

fn wait_interruptibly(stop: &AtomicBool, duration: Duration) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
}
