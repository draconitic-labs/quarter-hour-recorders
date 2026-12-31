//! Archivist wire and engine types. Wire precision stays as decimal strings.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneSpec {
    pub asset: String,
    pub series: String,
    pub product: String,
    pub hourly_series: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SpotTick {
    pub asset: String,
    pub price: f64,
    pub ts: DateTime<Utc>,
}

/// Legacy cent/whole-contract view retained solely for the immutable v1 reader.
#[allow(dead_code)] // frozen v1 record compatibility; live writes use FixedBookTop.
#[derive(Debug, Clone, Default)]
pub struct BookTop {
    pub yes_bid: Option<i64>,
    pub yes_ask: Option<i64>,
    pub yes_bid_qty: i64,
    pub yes_ask_qty: i64,
    pub ts: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FixedBookTop {
    pub yes_bid_dollars: Option<String>,
    pub yes_ask_dollars: Option<String>,
    pub yes_bid_size_fp: String,
    pub yes_ask_size_fp: String,
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct WindowInfo {
    pub ticker: String,
    pub strike: f64,
    pub open_ts: DateTime<Utc>,
    pub close_ts: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LadderPoint {
    pub ticker: String,
    pub strike: f64,
    pub yes_bid: Option<i64>,
    pub yes_ask: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FixedLadderPoint {
    pub ticker: String,
    pub strike: f64,
    pub yes_bid_dollars: Option<String>,
    pub yes_ask_dollars: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradePrint {
    pub trade_id: String,
    pub ticker: String,
    pub asset: String,
    pub yes_price_dollars: String,
    pub count_fp: String,
    pub taker_outcome_side: String,
    pub created_at: DateTime<Utc>,
    pub is_block_trade: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeRollup {
    pub asset: String,
    pub ticker: String,
    pub minute_start: DateTime<Utc>,
    pub prints: u64,
    pub count_fp: String,
    pub yes_prints: u64,
    pub yes_count_fp: String,
    pub no_prints: u64,
    pub no_count_fp: String,
    pub price_quantity_1e8: String,
    pub quantity_squared_1e8: String,
    pub price_squared_quantity_1e12: String,
    pub open_price_1e4: i64,
    pub close_price_1e4: i64,
    pub low_price_1e4: i64,
    pub high_price_1e4: i64,
    pub max_count_1e4: i64,
    pub block_prints: u64,
    pub block_count_fp: String,
    pub first_ts_ms: i64,
    pub last_ts_ms: i64,
}

#[derive(Debug, Clone)]
pub enum Event {
    Spot(SpotTick),
    LaneBook {
        asset: String,
        book: FixedBookTop,
    },
    LaneWindow {
        asset: String,
        window: WindowInfo,
    },
    Settlement {
        asset: String,
        ticker: String,
        yes_won: Option<bool>,
    },
    HourlyLadder {
        asset: String,
        close_ts: DateTime<Utc>,
        points: Vec<FixedLadderPoint>,
    },
    TradeSampleBatch(Vec<TradePrint>),
    TradeRollup(TradeRollup),
    Gap {
        asset: String,
        source: String,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        reason: String,
    },
    SeriesSnapshot(Vec<LaneSpec>),
    Timer(DateTime<Utc>),
}
