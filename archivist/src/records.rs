//! Schema-v2 records. The frozen v1 recorder remains byte-for-byte unchanged.

use crate::types::{FixedBookTop, FixedLadderPoint, TradePrint, TradeRollup};
use chrono::{DateTime, Utc};

#[derive(Default)]
pub struct FixedBookGate {
    last: Option<(Option<String>, Option<String>, String, String)>,
}

impl FixedBookGate {
    pub fn changed(&mut self, book: &FixedBookTop) -> bool {
        let signature = (
            book.yes_bid_dollars.clone(),
            book.yes_ask_dollars.clone(),
            book.yes_bid_size_fp.clone(),
            book.yes_ask_size_fp.clone(),
        );
        if self.last.as_ref() == Some(&signature) {
            false
        } else {
            self.last = Some(signature);
            true
        }
    }
}

pub fn rec_book_v2(ts: DateTime<Utc>, asset: &str, book: &FixedBookTop) -> String {
    serde_json::json!({
        "t":"b2", "ts":ts.timestamp_millis(), "a":asset,
        "yb":book.yes_bid_dollars, "ya":book.yes_ask_dollars,
        "ybq":book.yes_bid_size_fp, "yaq":book.yes_ask_size_fp,
        "wire_ts":book.ts.timestamp_millis()
    })
    .to_string()
}

pub fn rec_checkpoint_v2(
    ts: DateTime<Utc>,
    asset: &str,
    ticker: &str,
    tau_s: i64,
    strike: f64,
    book: &FixedBookTop,
    spot: Option<f64>,
) -> String {
    serde_json::json!({
        "t":"c2", "ts":ts.timestamp_millis(), "a":asset, "k":ticker,
        "tau":tau_s, "K":strike, "yb":book.yes_bid_dollars,
        "ya":book.yes_ask_dollars, "spot":spot
    })
    .to_string()
}

pub fn rec_gap(
    asset: &str,
    source: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    reason: &str,
) -> String {
    serde_json::json!({
        "t":"g", "ts":end.timestamp_millis(), "a":asset, "src":source,
        "start":start.timestamp_millis(), "end":end.timestamp_millis(), "why":reason
    })
    .to_string()
}

pub fn rec_trade(trade: &TradePrint) -> String {
    serde_json::json!({
        "t":"x", "ts":trade.created_at.timestamp_millis(), "a":trade.asset,
        "k":trade.ticker, "id":trade.trade_id, "p":trade.yes_price_dollars,
        "q":trade.count_fp, "side":trade.taker_outcome_side,
        "block":trade.is_block_trade, "sample":"ticker-sha256-bottom7+largest-v1"
    })
    .to_string()
}

pub fn rec_trade_sample_commit(
    ts: DateTime<Utc>,
    asset: &str,
    ticker: &str,
    samples: usize,
) -> String {
    serde_json::json!({
        "t":"xs", "ts":ts.timestamp_millis(), "a":asset,
        "k":ticker, "n":samples, "selection":"ticker-sha256-bottom7+largest-v1"
    })
    .to_string()
}

pub fn rec_trade_rollup(rollup: &TradeRollup) -> String {
    serde_json::json!({
        "t":"xa", "ts":rollup.minute_start.timestamp_millis(), "a":rollup.asset,
        "k":rollup.ticker, "n":rollup.prints, "q":rollup.count_fp,
        "yn":rollup.yes_prints, "yq":rollup.yes_count_fp,
        "nn":rollup.no_prints, "nq":rollup.no_count_fp,
        "pq8":rollup.price_quantity_1e8, "q2_8":rollup.quantity_squared_1e8,
        "p2q12":rollup.price_squared_quantity_1e12,
        "p0_4":rollup.open_price_1e4, "p1_4":rollup.close_price_1e4,
        "plo_4":rollup.low_price_1e4, "phi_4":rollup.high_price_1e4,
        "maxq4":rollup.max_count_1e4, "bn":rollup.block_prints,
        "bq":rollup.block_count_fp, "first_ts":rollup.first_ts_ms,
        "last_ts":rollup.last_ts_ms
    })
    .to_string()
}

pub fn rec_ladder_v2(
    ts: DateTime<Utc>,
    asset: &str,
    close: DateTime<Utc>,
    points: &[FixedLadderPoint],
) -> String {
    let compact: Vec<serde_json::Value> = points
        .iter()
        .map(|point| {
            serde_json::json!([point.strike, point.yes_bid_dollars, point.yes_ask_dollars])
        })
        .collect();
    serde_json::json!({
        "t":"l2", "ts":ts.timestamp_millis(), "a":asset,
        "c":close.timestamp_millis(), "pts":compact
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_book_gate_keeps_fractional_changes() {
        let now = Utc::now();
        let mut gate = FixedBookGate::default();
        let mut book = FixedBookTop {
            yes_bid_dollars: Some("0.0010".into()),
            yes_ask_dollars: Some("0.9990".into()),
            yes_bid_size_fp: "10.25".into(),
            yes_ask_size_fp: "2.00".into(),
            ts: now,
        };
        assert!(gate.changed(&book));
        assert!(!gate.changed(&book));
        book.yes_bid_size_fp = "10.26".into();
        assert!(gate.changed(&book));
    }

    #[test]
    fn fixed_ladder_record_keeps_subcent_price() {
        let now = Utc::now();
        let points = vec![FixedLadderPoint {
            ticker: "KXDOGE-X".into(),
            strike: 0.25,
            yes_bid_dollars: Some("0.0040".into()),
            yes_ask_dollars: Some("0.0050".into()),
        }];
        let row: serde_json::Value =
            serde_json::from_str(&rec_ladder_v2(now, "DOGE", now, &points)).unwrap();
        assert_eq!(row["t"], "l2");
        assert_eq!(row["pts"][0][2], "0.0050");
    }
}
