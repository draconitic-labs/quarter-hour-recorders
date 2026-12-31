//! kalshi-archivist — a keyless, orderless public-market recorder.

mod compact;
mod config;
mod discovery;
mod feeds;
#[allow(dead_code)] // v1 APIs remain compiled for backward-compatible tests/readers.
mod recorder;
mod records;
mod report;
mod schema;
#[path = "../../shared/public_read_gate.rs"]
mod public_read_gate;
mod summary;
mod trades;
mod types;

use crate::config::Config;
use crate::feeds::public_http::PublicHttp;
use crate::recorder::{
    checkpoint_due, disk_ok, rec_result, rec_spot, rec_window, DayWriter, SpotGate,
};
use crate::records::{
    rec_book_v2, rec_checkpoint_v2, rec_gap, rec_ladder_v2, rec_trade, rec_trade_rollup,
    rec_trade_sample_commit, FixedBookGate,
};
use crate::types::{Event, FixedBookTop};
use chrono::{DateTime, Utc};
use flate2::bufread::GzDecoder;
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};
use tokio::sync::{mpsc, watch};

struct LaneTrack {
    window: Option<(String, f64, DateTime<Utc>, DateTime<Utc>)>,
    book: Option<FixedBookTop>,
    spot: Option<f64>,
    pending_results: Vec<(String, Option<bool>)>,
    book_gate: FixedBookGate,
    spot_gate: SpotGate,
    checkpoint_below: i64,
}

impl Default for LaneTrack {
    fn default() -> Self {
        Self {
            window: None,
            book: None,
            spot: None,
            pending_results: Vec::new(),
            book_gate: FixedBookGate::default(),
            spot_gate: SpotGate::default(),
            checkpoint_below: i64::MAX,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("summarize") => {
            let dir = required_arg(&args, 2, "summarize <day-dir>")?;
            let output = summary::summarize_day(Path::new(dir))?;
            println!("{}", serde_json::to_string_pretty(&output)?);
            return Ok(());
        }
        Some("report") => {
            let month = required_arg(&args, 2, "report <YYYY-MM> [data-root]")?;
            let root = args
                .get(3)
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("data"));
            let path = report::report_month(&root, month)?;
            println!("{}", path.display());
            return Ok(());
        }
        Some("compact") => {
            let config = Config::load("config.toml")?;
            for path in compact::compact_eligible_months(
                Path::new(&config.archive.root_dir),
                config.archive.compact_after_days,
            )? {
                println!("{}", path.display());
            }
            return Ok(());
        }
        Some("verify-live") => {
            let config = Config::load("config.toml")?;
            verify_live(&config).await?;
            return Ok(());
        }
        Some(other) => anyhow::bail!("unknown command {other:?}"),
        None => {}
    }
    run_forever(Config::load("config.toml")?).await
}

fn required_arg<'a>(args: &'a [String], index: usize, usage: &str) -> anyhow::Result<&'a str> {
    args.get(index)
        .map(String::as_str)
        .ok_or_else(|| anyhow::anyhow!("usage: kalshi-archivist {usage}"))
}

fn materialize_disk_recovery(
    writer: &mut DayWriter,
    lanes: &mut BTreeMap<String, LaneTrack>,
    start: DateTime<Utc>,
    now: DateTime<Utc>,
) -> u64 {
    writer.push(
        "_fleet",
        rec_gap(
            "_fleet",
            "disk_guard",
            start,
            now,
            "disk guard recovered; intervening records were dropped",
        ),
    );
    let mut records = 1_u64;
    for (asset, lane) in lanes {
        if let Some(spot) = lane.spot {
            writer.push(asset, rec_spot(now, asset, spot));
            let _ = lane.spot_gate.changed(spot);
            records += 1;
        }
        if let Some((ticker, strike, open, close)) = &lane.window {
            writer.push(
                asset,
                rec_window(now, asset, ticker, *strike, *open, *close),
            );
            records += 1;
        }
        if let Some(book) = &lane.book {
            writer.push(asset, rec_book_v2(now, asset, book));
            let _ = lane.book_gate.changed(book);
            records += 1;
        }
        for (ticker, yes_won) in &lane.pending_results {
            writer.push(asset, rec_result(now, asset, ticker, *yes_won));
            records += 1;
        }
    }
    records
}

fn clear_recovery_results(lanes: &mut BTreeMap<String, LaneTrack>) {
    for lane in lanes.values_mut() {
        lane.pending_results.clear();
    }
}

struct GzipTailRepair {
    asset: String,
    source_day: String,
    removed_bytes: u64,
    backup: PathBuf,
}

#[derive(Default)]
struct ArchiveStartupRecovery {
    repairs: Vec<GzipTailRepair>,
    latest_record_ts_ms: Option<i64>,
}

fn repair_archive_gzip_tails(root: &Path) -> anyhow::Result<ArchiveStartupRecovery> {
    if !root.exists() {
        return Ok(ArchiveStartupRecovery::default());
    }
    let mut recovery = ArchiveStartupRecovery::default();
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
    for day in days {
        let source_day = day
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("unknown-day")
            .to_owned();
        for entry in std::fs::read_dir(&day)? {
            let path = entry?.path();
            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !file_name.ends_with(".jsonl.gz") {
                continue;
            }
            let file_len = std::fs::metadata(&path)?.len();
            let mut last_complete = 0_u64;
            let mut incomplete = false;
            {
                let mut input = BufReader::new(std::fs::File::open(&path)?);
                loop {
                    if input.fill_buf()?.is_empty() {
                        break;
                    }
                    let mut decoder = GzDecoder::new(&mut input);
                    let mut decoded = Vec::new();
                    match decoder.read_to_end(&mut decoded) {
                        Ok(_) => {
                            for line in String::from_utf8_lossy(&decoded).lines() {
                                let Ok(value) = serde_json::from_str::<serde_json::Value>(line)
                                else {
                                    continue;
                                };
                                if let Some(timestamp) = value["ts"].as_i64() {
                                    recovery.latest_record_ts_ms = Some(
                                        recovery
                                            .latest_record_ts_ms
                                            .unwrap_or(i64::MIN)
                                            .max(timestamp),
                                    );
                                }
                            }
                            drop(decoder);
                            let position = input.stream_position()?;
                            if position <= last_complete {
                                anyhow::bail!(
                                    "gzip member scan made no progress in {}",
                                    path.display()
                                );
                            }
                            last_complete = position;
                        }
                        Err(_) => {
                            incomplete = true;
                            break;
                        }
                    }
                }
            }
            if !incomplete || last_complete >= file_len {
                continue;
            }

            let asset = file_name.trim_end_matches(".jsonl.gz").to_owned();
            let recovery_dir = root
                .join("recovery")
                .join("corrupt_gzip_tails")
                .join(&source_day);
            std::fs::create_dir_all(&recovery_dir)?;
            let backup = recovery_dir.join(format!(
                "{asset}.{}.{}.bin",
                Utc::now().timestamp_millis(),
                std::process::id()
            ));
            let mut source = std::fs::File::open(&path)?;
            source.seek(std::io::SeekFrom::Start(last_complete))?;
            let mut tail = Vec::new();
            source.read_to_end(&mut tail)?;
            let mut backup_file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&backup)?;
            backup_file.write_all(&tail)?;
            backup_file.flush()?;
            backup_file.sync_all()?;
            drop(backup_file);

            let repaired = std::fs::OpenOptions::new().write(true).open(&path)?;
            repaired.set_len(last_complete)?;
            repaired.sync_all()?;
            recovery.repairs.push(GzipTailRepair {
                asset,
                source_day: source_day.clone(),
                removed_bytes: file_len - last_complete,
                backup,
            });
        }
    }
    Ok(recovery)
}

fn spawn_closed_day_work(
    root: PathBuf,
    closed: PathBuf,
    compact_enabled: bool,
    compact_after_days: i64,
    record_count: u64,
) {
    tokio::task::spawn_blocking(move || {
        match summary::summarize_day(&closed) {
            Ok(_) => println!(
                "[rotate] {} summarized ({} records total)",
                closed.display(),
                record_count
            ),
            Err(error) => eprintln!(
                "[rotate] summary failed for {}: {error:#}",
                closed.display()
            ),
        }
        if compact_enabled {
            match compact::compact_eligible_months(&root, compact_after_days) {
                Ok(paths) => {
                    for path in paths {
                        println!("[compact] verified {}", path.display());
                    }
                }
                Err(error) => eprintln!("[compact] deferred after error: {error:#}"),
            }
        }
    });
}

async fn run_forever(config: Config) -> anyhow::Result<()> {
    let root = PathBuf::from(&config.archive.root_dir);
    let startup_recovery = repair_archive_gzip_tails(&root)?;
    let startup_now = Utc::now();
    let mut writer = DayWriter::new(&config.archive.root_dir, startup_now);
    schema::ensure_current(&root)?;
    for repair in &startup_recovery.repairs {
        let reason = format!(
            "startup removed {}-byte incomplete gzip tail from {}; preserved at {}",
            repair.removed_bytes,
            repair.source_day,
            repair.backup.display()
        );
        eprintln!("[recovery] {reason}");
        writer.push(
            &repair.asset,
            rec_gap(
                &repair.asset,
                "gzip_tail_repair",
                startup_now,
                startup_now,
                &reason,
            ),
        );
    }
    let mut startup_records = startup_recovery.repairs.len() as u64;
    if let Some(latest_ms) = startup_recovery.latest_record_ts_ms {
        let now_ms = startup_now.timestamp_millis();
        if latest_ms < now_ms.saturating_sub(1_000) {
            const MAX_RESTART_GAP_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
            let bounded_start_ms = latest_ms.max(now_ms.saturating_sub(MAX_RESTART_GAP_MS));
            if let Some(start) = DateTime::<Utc>::from_timestamp_millis(bounded_start_ms) {
                let reason = if bounded_start_ms == latest_ms {
                    "process restart; feeds may be incomplete after the last durable record"
                        .to_owned()
                } else {
                    "process restart after more than 30 days; gap start clamped to 30 days"
                        .to_owned()
                };
                writer.push(
                    "_fleet",
                    rec_gap(
                        "_fleet",
                        "process_restart",
                        start,
                        startup_now,
                        &reason,
                    ),
                );
                startup_records += 1;
            }
        }
    }
    if startup_records > 0 {
        writer.flush()?;
    }
    let today = Utc::now().format("%Y-%m-%d").to_string();
    match summary::unsummarized_day_dirs(&root, &today) {
        Ok(days) => {
            for day in days {
                match summary::summarize_day(&day) {
                    Ok(_) => println!("[recovery] backfilled {} digest", day.display()),
                    Err(error) => eprintln!(
                        "[recovery] digest deferred for {}: {error:#}",
                        day.display()
                    ),
                }
            }
        }
        Err(error) => eprintln!("[recovery] prior-day scan deferred: {error:#}"),
    }
    if config.archive.monthly_compaction {
        match compact::compact_eligible_months(&root, config.archive.compact_after_days) {
            Ok(paths) => {
                for path in paths {
                    println!(
                        "[compact] verified {} and removed its source day directories",
                        path.display()
                    );
                }
            }
            Err(error) => eprintln!("[compact] startup maintenance deferred: {error:#}"),
        }
    }

    let http = PublicHttp::new(config.feeds.public_min_request_ms)?;
    let (tx, mut rx) = mpsc::channel::<Event>(8_192);
    let (lane_tx, lane_rx) = watch::channel(Vec::new());
    tokio::spawn(discovery::run(
        http.clone(),
        config.feeds.kalshi_rest_base.clone(),
        config.discovery.clone(),
        root.join("series_cache.json"),
        tx.clone(),
    ));
    tokio::spawn(trades::run(
        http.clone(),
        config.feeds.kalshi_rest_base.clone(),
        config.feeds.trades_poll_ms,
        root.clone(),
        lane_rx,
        tx.clone(),
    ));
    {
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                if tx.send(Event::Timer(Utc::now())).await.is_err() {
                    return;
                }
            }
        });
    }

    let mut lanes: BTreeMap<String, LaneTrack> = BTreeMap::new();
    let mut spawned_series = HashSet::new();
    let mut spawned_hourly = HashSet::new();
    let mut last_flush = std::time::Instant::now();
    let mut disk_blocked = false;
    let mut disk_block_start: Option<DateTime<Utc>> = None;
    let min_free = (config.archive.min_free_gb * 1e9) as u64;
    let max_data = (config.archive.max_data_gb * 1e9) as u64;
    let mut records = startup_records;
    println!(
        "kalshi-archivist is keyless/read-only; discovering Crypto/{} -> {} (flush {}s)",
        config.discovery.frequency, config.archive.root_dir, config.archive.flush_interval_s
    );

    while let Some(event) = rx.recv().await {
        let now = Utc::now();
        match event {
            Event::SeriesSnapshot(snapshot) => {
                lane_tx.send_replace(snapshot.clone());
                for lane in snapshot {
                    let new_series = spawned_series.insert(lane.series.clone());
                    if new_series {
                        eprintln!(
                            "[discovery] NEW SERIES: {} asset={} product={} — recording started",
                            lane.series, lane.asset, lane.product
                        );
                        let stagger = (spawned_series.len() as u64 - 1) * 400;
                        tokio::spawn(feeds::kalshi_rest::run_lane(
                            http.clone(),
                            feeds::kalshi_rest::LaneFeedConfig {
                                base: config.feeds.kalshi_rest_base.clone(),
                                asset: lane.asset.clone(),
                                series: lane.series.clone(),
                                book_poll_ms: config.feeds.book_poll_ms,
                                discovery_poll_s: config.feeds.discovery_poll_s,
                                stagger_ms: stagger,
                                archive_root: root.clone(),
                            },
                            tx.clone(),
                        ));
                        tokio::spawn(feeds::coinbase::run(
                            config.feeds.coinbase_ws_url.clone(),
                            vec![lane.product.clone()],
                            tx.clone(),
                        ));
                    }
                    if let Some(hourly_series) = lane.hourly_series.clone() {
                        let hourly_identity = (lane.series.clone(), hourly_series.clone());
                        if spawned_hourly.insert(hourly_identity) {
                            if !new_series {
                                eprintln!(
                                    "[discovery] DIRECTIONAL HOURLY ATTACHED: {} -> {}",
                                    lane.series, hourly_series
                                );
                            }
                            tokio::spawn(feeds::kalshi_hourly::run(
                                http.clone(),
                                config.feeds.kalshi_rest_base.clone(),
                                lane.asset.clone(),
                                hourly_series,
                                config.feeds.hourly_poll_s,
                                tx.clone(),
                            ));
                        }
                    }
                }
            }
            Event::Spot(tick) => {
                let lane = lanes.entry(tick.asset.clone()).or_default();
                lane.spot = Some(tick.price);
                if !disk_blocked && lane.spot_gate.changed(tick.price) {
                    writer.push(&tick.asset, rec_spot(tick.ts, &tick.asset, tick.price));
                    records += 1;
                }
            }
            Event::LaneBook { asset, book } => {
                let lane = lanes.entry(asset.clone()).or_default();
                if !disk_blocked && lane.book_gate.changed(&book) {
                    writer.push(&asset, rec_book_v2(now, &asset, &book));
                    records += 1;
                }
                lane.book = Some(book);
            }
            Event::LaneWindow { asset, window } => {
                let lane = lanes.entry(asset.clone()).or_default();
                let is_new = lane
                    .window
                    .as_ref()
                    .is_none_or(|(ticker, _, _, _)| ticker != &window.ticker);
                if is_new {
                    if !disk_blocked {
                        writer.push(
                            &asset,
                            rec_window(
                                now,
                                &asset,
                                &window.ticker,
                                window.strike,
                                window.open_ts,
                                window.close_ts,
                            ),
                        );
                        records += 1;
                    }
                    lane.checkpoint_below = i64::MAX;
                    lane.book = None;
                    lane.book_gate = FixedBookGate::default();
                }
                lane.window = Some((
                    window.ticker,
                    window.strike,
                    window.open_ts,
                    window.close_ts,
                ));
            }
            Event::Settlement {
                asset,
                ticker,
                yes_won,
            } => {
                if !disk_blocked {
                    writer.push(&asset, rec_result(now, &asset, &ticker, yes_won));
                    records += 1;
                } else {
                    lanes
                        .entry(asset)
                        .or_default()
                        .pending_results
                        .push((ticker, yes_won));
                }
            }
            Event::HourlyLadder {
                asset,
                close_ts,
                points,
            } => {
                if !disk_blocked {
                    writer.push(&asset, rec_ladder_v2(now, &asset, close_ts, &points));
                    records += 1;
                }
            }
            Event::TradeSampleBatch(trades) => {
                if !disk_blocked && !trades.is_empty() {
                    let asset = trades[0].asset.clone();
                    let ticker = trades[0].ticker.clone();
                    for trade in &trades {
                        writer.push(&asset, rec_trade(trade));
                        records += 1;
                    }
                    writer.push(
                        &asset,
                        rec_trade_sample_commit(now, &asset, &ticker, trades.len()),
                    );
                    records += 1;
                }
            }
            Event::TradeRollup(rollup) => {
                if !disk_blocked {
                    writer.push(&rollup.asset, rec_trade_rollup(&rollup));
                    records += 1;
                }
            }
            Event::Gap {
                asset,
                source,
                start,
                end,
                reason,
            } => {
                if !disk_blocked {
                    writer.push(&asset, rec_gap(&asset, &source, start, end, &reason));
                    records += 1;
                }
            }
            Event::Timer(now) => {
                if !disk_blocked {
                    match writer.maybe_rotate(now) {
                        Ok(Some(closed)) => spawn_closed_day_work(
                            root.clone(),
                            closed,
                            config.archive.monthly_compaction,
                            config.archive.compact_after_days,
                            records,
                        ),
                        Ok(None) => {}
                        Err(error) => {
                            eprintln!("[rotate] writes paused after error: {error:#}");
                            disk_blocked = true;
                            disk_block_start.get_or_insert(now);
                        }
                    }
                }
                for (asset, lane) in &mut lanes {
                    if let (Some((ticker, strike, _, close)), Some(book)) =
                        (&lane.window, &lane.book)
                    {
                        let tau = (*close - now).num_seconds();
                        if tau > 0 {
                            if let Some(fired) = checkpoint_due(tau, lane.checkpoint_below) {
                                if !disk_blocked {
                                    lane.checkpoint_below = fired;
                                    writer.push(
                                        asset,
                                        rec_checkpoint_v2(
                                            now, asset, ticker, tau, *strike, book, lane.spot,
                                        ),
                                    );
                                    records += 1;
                                }
                            }
                        }
                    }
                }
                if last_flush.elapsed().as_secs() >= config.archive.flush_interval_s {
                    last_flush = std::time::Instant::now();
                    match disk_ok(&root, min_free, max_data) {
                        Ok(()) => {
                            if disk_blocked {
                                match writer.maybe_rotate(now) {
                                    Ok(closed) => {
                                        if let Some(closed) = closed {
                                            spawn_closed_day_work(
                                                root.clone(),
                                                closed,
                                                config.archive.monthly_compaction,
                                                config.archive.compact_after_days,
                                                records,
                                            );
                                        }
                                        let start = disk_block_start.unwrap_or(now);
                                        let recovered = materialize_disk_recovery(
                                            &mut writer,
                                            &mut lanes,
                                            start,
                                            now,
                                        );
                                        match writer.flush() {
                                            Ok(_) => {
                                                records += recovered;
                                                clear_recovery_results(&mut lanes);
                                                disk_blocked = false;
                                                disk_block_start = None;
                                                eprintln!(
                                                    "[disk] recovered - current state rematerialized"
                                                );
                                            }
                                            Err(error) => eprintln!(
                                                "[flush] recovery flush failed; writes remain paused: {error:#}"
                                            ),
                                        }
                                    }
                                    Err(error) => eprintln!(
                                        "[rotate] recovery deferred; writes remain paused: {error:#}"
                                    ),
                                }
                            } else if let Err(error) = writer.flush() {
                                eprintln!("[flush] error: {error:#}");
                                disk_blocked = true;
                                disk_block_start.get_or_insert(now);
                            }
                        }
                        Err(reason) => {
                            if !disk_blocked {
                                eprintln!("[disk] WRITES PAUSED: {reason}");
                                disk_blocked = true;
                                disk_block_start = Some(now);
                            }
                        }
                    }
                }
            }
        }
    }
    writer.flush()?;
    Ok(())
}

async fn verify_live(config: &Config) -> anyhow::Result<()> {
    let http = PublicHttp::new(config.feeds.public_min_request_ms)?;
    let base = &config.feeds.kalshi_rest_base;
    let series_body = http
        .get_json(&format!(
            "{base}/series?category={}",
            config.discovery.category
        ))
        .await?;
    let lanes = discovery::parse_series(&series_body, &config.discovery)?;
    let lane = lanes
        .iter()
        .find(|lane| lane.series == "KXBTC15M")
        .or_else(|| lanes.first())
        .ok_or_else(|| anyhow::anyhow!("no live lane"))?;
    let api = feeds::kalshi_rest::KalshiRest::new(base.clone(), http.clone());
    let window = api
        .discover_active(&lane.series)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no active market for {}", lane.series))?;
    let book = api.orderbook_top(&window.ticker).await?;
    let trades_body = http
        .get_json(&format!("{base}/markets/trades?limit=100"))
        .await?;
    let trade_count = trades::parse_trades(&trades_body, &lanes)?.len();
    let hourly_count = if let Some(series) = &lane.hourly_series {
        http.get_json(&format!(
            "{base}/markets?series_ticker={series}&status=open&limit=1000"
        ))
        .await?["markets"]
            .as_array()
            .map(Vec::len)
            .unwrap_or(0)
    } else {
        0
    };
    println!(
        "VERIFY-LIVE PASS: unauthenticated series={} active={} orderbook_fp=yes trades={} hourly_markets={} bid={:?} ask={:?}",
        lanes.len(), window.ticker, trade_count, hourly_count, book.yes_bid_dollars, book.yes_ask_dollars
    );
    Ok(())
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use flate2::read::MultiGzDecoder;
    use flate2::{write::GzEncoder, Compression};

    fn read_gzip(path: &Path) -> String {
        let mut output = String::new();
        MultiGzDecoder::new(std::fs::File::open(path).unwrap())
            .read_to_string(&mut output)
            .unwrap();
        output
    }

    #[test]
    fn disk_recovery_rotates_then_rematerializes_current_state() {
        let root = std::env::temp_dir().join(format!("arch_disk_recovery_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let before = "2026-07-20T23:59:50Z".parse::<DateTime<Utc>>().unwrap();
        let recovered_at = "2026-07-21T00:00:10Z".parse::<DateTime<Utc>>().unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), before);
        writer.push("BTC", rec_spot(before, "BTC", 99.0));

        let book = FixedBookTop {
            yes_bid_dollars: Some("0.4900".into()),
            yes_ask_dollars: Some("0.5100".into()),
            yes_bid_size_fp: "10.0000".into(),
            yes_ask_size_fp: "11.0000".into(),
            ts: recovered_at,
        };
        let mut lane = LaneTrack {
            window: Some((
                "KXBTC15M-NEW".into(),
                100.0,
                recovered_at - chrono::Duration::minutes(10),
                recovered_at + chrono::Duration::minutes(5),
            )),
            book: Some(book.clone()),
            spot: Some(101.0),
            pending_results: vec![("KXBTC15M-OLD".into(), Some(true))],
            ..LaneTrack::default()
        };
        assert!(lane.book_gate.changed(&book));
        let mut lanes = BTreeMap::from([("BTC".to_owned(), lane)]);

        let closed = writer.maybe_rotate(recovered_at).unwrap().unwrap();
        assert_eq!(closed, root.join("2026-07-20"));
        let count = materialize_disk_recovery(&mut writer, &mut lanes, before, recovered_at);
        assert_eq!(count, 5);
        writer.flush().unwrap();

        let old = read_gzip(&root.join("2026-07-20").join("BTC.jsonl.gz"));
        assert!(!old.contains("disk_guard"));
        assert!(!old.contains("KXBTC15M-NEW"));
        let new = read_gzip(&root.join("2026-07-21").join("BTC.jsonl.gz"));
        assert!(new.contains("\"t\":\"w\""));
        assert!(new.contains("\"t\":\"b2\""));
        assert!(new.contains("KXBTC15M-OLD"));
        let fleet = read_gzip(&root.join("2026-07-21").join("_fleet.jsonl.gz"));
        assert!(fleet.contains("disk_guard"));
        assert!(!lanes.get_mut("BTC").unwrap().book_gate.changed(&book));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn startup_repairs_truncated_tail_before_writer_appends() {
        let root = std::env::temp_dir().join(format!("arch_tail_repair_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let now = "2026-07-21T05:08:00Z".parse::<DateTime<Utc>>().unwrap();
        let day = root.join("2026-07-21");
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("BTC.jsonl.gz");

        let mut first = GzEncoder::new(Vec::new(), Compression::new(6));
        writeln!(first, "{}", rec_spot(now, "BTC", 100.0)).unwrap();
        let first = first.finish().unwrap();
        let mut partial = GzEncoder::new(Vec::new(), Compression::new(6));
        writeln!(partial, "{}", rec_spot(now, "BTC", 101.0)).unwrap();
        let partial = partial.finish().unwrap();
        let mut bytes = first;
        bytes.extend_from_slice(&partial[..partial.len() / 2]);
        std::fs::write(&path, bytes).unwrap();

        let recovery = repair_archive_gzip_tails(&root).unwrap();
        assert_eq!(recovery.repairs.len(), 1);
        assert!(recovery.repairs[0].backup.exists());
        assert_eq!(recovery.latest_record_ts_ms, Some(now.timestamp_millis()));
        let mut writer = DayWriter::new(root.to_str().unwrap(), now);
        writer.push("BTC", rec_spot(now, "BTC", 102.0));
        writer.flush().unwrap();

        let decoded = read_gzip(&path);
        assert_eq!(decoded.lines().count(), 2);
        assert!(decoded.contains("\"p\":100"));
        assert!(decoded.contains("\"p\":102"));
        assert!(!decoded.contains("\"p\":101"));
        let _ = std::fs::remove_dir_all(root);
    }
}
