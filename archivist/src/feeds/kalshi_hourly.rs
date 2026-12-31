//! Hourly ladder poller. Series frequency is discovered from `/series`; this
//! request uses only documented `series_ticker` and `status` query parameters.

use crate::feeds::kalshi_rest::{decimal_to_units, strike_for_market};
use crate::feeds::public_http::PublicHttp;
use crate::types::{Event, FixedLadderPoint};
use anyhow::{bail, Context};
use chrono::{DateTime, Duration, Timelike, Utc};
use serde_json::Value;
use tokio::sync::mpsc::Sender;

fn next_hour_top(now: DateTime<Utc>) -> DateTime<Utc> {
    let base = now
        .with_minute(0)
        .and_then(|value| value.with_second(0))
        .and_then(|value| value.with_nanosecond(0))
        .expect("valid UTC hour");
    base + Duration::hours(1)
}

fn fixed_dollars(value: &Value, name: &str) -> anyhow::Result<Option<String>> {
    let Some(text) = value.as_str() else {
        if value.is_null() {
            return Ok(None);
        }
        bail!("{name} must be a fixed-point string");
    };
    let units = decimal_to_units(text)?;
    if !(0..=10_000).contains(&units) {
        bail!("{name} is outside the binary-price range");
    }
    Ok(Some(text.to_owned()))
}

fn parse_ladder(response: &Value, close: DateTime<Utc>) -> anyhow::Result<Vec<FixedLadderPoint>> {
    let markets = response["markets"]
        .as_array()
        .context("hourly response missing markets array")?;
    let mut points = Vec::new();
    for market in markets {
        let market_close = market["close_time"]
            .as_str()
            .and_then(|value| value.parse::<DateTime<Utc>>().ok());
        if market_close != Some(close) {
            continue;
        }
        let Some(strike) = strike_for_market(market) else {
            continue;
        };
        points.push(FixedLadderPoint {
            ticker: market["ticker"].as_str().unwrap_or_default().to_owned(),
            strike,
            yes_bid_dollars: fixed_dollars(&market["yes_bid_dollars"], "yes_bid_dollars")?,
            yes_ask_dollars: fixed_dollars(&market["yes_ask_dollars"], "yes_ask_dollars")?,
        });
    }
    points.sort_by(|left, right| left.strike.total_cmp(&right.strike));
    Ok(points)
}

pub async fn run(
    http: PublicHttp,
    base: String,
    asset: String,
    hourly_series: String,
    poll_s: u64,
    tx: Sender<Event>,
) {
    let mut gap_start = None;
    let mut last_empty_log = std::time::Instant::now() - std::time::Duration::from_secs(600);
    loop {
        let close = next_hour_top(Utc::now());
        let url = format!("{base}/markets?series_ticker={hourly_series}&status=open&limit=1000");
        match http
            .get_json(&url)
            .await
            .and_then(|body| parse_ladder(&body, close))
        {
            Ok(points) if points.len() >= 2 => {
                if let Some(start) = gap_start.take() {
                    let _ = tx
                        .send(Event::Gap {
                            asset: asset.clone(),
                            source: "kalshi_hourly".into(),
                            start,
                            end: Utc::now(),
                            reason: "hourly ladder poll recovered".into(),
                        })
                        .await;
                }
                let _ = tx
                    .send(Event::HourlyLadder {
                        asset: asset.clone(),
                        close_ts: close,
                        points,
                    })
                    .await;
            }
            Ok(points) => {
                if last_empty_log.elapsed().as_secs() >= 600 {
                    eprintln!(
                        "[hourly:{asset}] only {} points for {hourly_series}; next reminder in 10m",
                        points.len()
                    );
                    last_empty_log = std::time::Instant::now();
                }
            }
            Err(error) => {
                eprintln!("[hourly:{asset}] poll error: {error:#}");
                gap_start.get_or_insert_with(Utc::now);
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(poll_s)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_hourly_capture_uses_documented_top_fields_and_local_close_filter() {
        let body: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/hourly_markets_current.json"
        ))
        .unwrap();
        let close = "2026-07-21T06:00:00Z".parse().unwrap();
        let points = parse_ladder(&body, close).unwrap();
        assert_eq!(points.len(), 3);
        assert!(points
            .iter()
            .all(|point| point.yes_ask_dollars.as_deref() == Some("0.0100")));
        assert_eq!(points[0].ticker, "KXBTC-26JUL2102-T54700");
    }

    #[test]
    fn custom_strikes_and_subcent_prices_remain_exact() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/hourly_custom_markets_current.json"
        ))
        .unwrap();
        body["markets"][0]["yes_ask_dollars"] = Value::String("0.0050".into());
        let close = "2026-07-21T06:00:00Z".parse().unwrap();
        let points = parse_ladder(&body, close).unwrap();
        assert_eq!(points.len(), 3);
        assert_eq!(points[0].ticker, "KXDOGE-26JUL2102-T0.0050000");
        assert!(points
            .iter()
            .any(|point| point.yes_ask_dollars.as_deref() == Some("0.0050")));
    }
}
