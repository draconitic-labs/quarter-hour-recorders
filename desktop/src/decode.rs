use serde_json::Value;

/// A single decoded display point from a raw payload.
#[derive(Clone, Debug)]
pub struct DisplayPoint {
    pub value: f64,
    pub series_id: String,
}

/// Extract display-only values from a raw payload. Values never alter the
/// persisted raw frames; this only feeds the graphs and the source panel.
pub fn display_points(protocol: &str, payload: &Value) -> Vec<DisplayPoint> {
    match protocol {
        "kalshi_rest_market" => decode_kalshi_rest_market(payload),
        "kalshi_ws_orderbook" => decode_kalshi_ws_orderbook(payload),
        "kalshi_ws_trade" => decode_kalshi_ws_trade(payload),
        "kalshi_ws_pyth" => decode_kalshi_ws_pyth(payload),
        "kalshi_ws_cfbenchmarks" => decode_kalshi_ws_cfbenchmarks(payload),
        "kalshi_ws_lifecycle" => Vec::new(),
        "gemini_depth10" => decode_gemini_depth10(payload),
        "kraken_book" => decode_kraken_book(payload),
        "coinbase_spot_rest" => decode_coinbase_spot(payload),
        _ => Vec::new(),
    }
}

fn decode_kalshi_rest_market(payload: &Value) -> Vec<DisplayPoint> {
    let market = payload.get("market").unwrap_or(payload);
    if market.get("ticker").is_none() {
        return Vec::new();
    }
    let ticker = market
        .get("ticker")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let field = |name: &str| market.get(name).and_then(value_f64);
    let yes_bid = field("yes_bid_dollars").or_else(|| field("yes_bid"));
    let yes_ask = field("yes_ask_dollars").or_else(|| field("yes_ask"));
    let no_bid = field("no_bid_dollars");
    let no_ask = field("no_ask_dollars");
    let last = field("last_price_dollars").or_else(|| field("last_price"));
    // Derive YES quotes from NO quotes when YES fields are absent.
    let bid = yes_bid.or_else(|| no_ask.map(|no_ask| 1.0 - no_ask));
    let ask = yes_ask.or_else(|| no_bid.map(|no_bid| 1.0 - no_bid));
    let value = match (bid, ask) {
        (Some(b), Some(a)) if b > 0.0 && a > 0.0 && a >= b => Some((b + a) / 2.0),
        (Some(b), Some(a)) if b == 0.0 && a > 0.0 => Some(a),
        (Some(b), Some(a)) if b > 0.0 && a == 0.0 => Some(b),
        _ => last,
    };
    value
        .filter(|value| (0.0..=1.0).contains(value))
        .map(|value| {
            vec![DisplayPoint {
                value,
                series_id: ticker,
            }]
        })
        .unwrap_or_default()
}

fn book_side(book: &Value, side: &str) -> Option<Vec<(f64, f64)>> {
    book.get(side).and_then(Value::as_array).map(|levels| {
        levels
            .iter()
            .filter_map(|level| {
                if let Some(entry) = level.as_array() {
                    let price = entry.first().and_then(Value::as_f64)?;
                    let quantity = entry.get(1).and_then(Value::as_f64)?;
                    return Some((price, quantity));
                }
                let price = level.get("price").and_then(Value::as_f64)?;
                let quantity = level
                    .get("qty")
                    .or_else(|| level.get("quantity"))
                    .and_then(Value::as_f64)?;
                Some((price, quantity))
            })
            .collect::<Vec<_>>()
    })
}

fn best_of(levels: &[(f64, f64)], want_max: bool) -> Option<f64> {
    if levels.is_empty() {
        return None;
    }
    let mut best = levels[0].0;
    for (price, _) in levels.iter().skip(1) {
        if (want_max && *price > best) || (!want_max && *price < best) {
            best = *price;
        }
    }
    Some(best)
}

fn decode_kalshi_ws_orderbook(payload: &Value) -> Vec<DisplayPoint> {
    let message = payload.get("msg").unwrap_or(payload);
    let ticker = message
        .get("market_ticker")
        .or_else(|| message.get("ticker"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if ticker.is_empty() {
        return Vec::new();
    }
    let book = message
        .get("yes_price_book")
        .or_else(|| message.get("price_book"))
        .or_else(|| message.get("orderbook"));
    let Some(book) = book else {
        return Vec::new();
    };
    let yes = book_side(book, "yes").unwrap_or_default();
    let no = book_side(book, "no").unwrap_or_default();
    let best_bid = best_of(&yes, true);
    // Kalshi no-side prices are quoted against NO; convert to YES ask space.
    let best_ask = best_of(&no, true).map(|no_best| 100.0 - no_best);
    let value = match (best_bid, best_ask) {
        (Some(b), Some(a)) if a >= b && b > 0.0 => Some((b + a) / 200.0),
        (Some(b), None) if b > 0.0 => Some(b / 100.0),
        (None, Some(a)) if a > 0.0 => Some(a / 100.0),
        _ => None,
    };
    value
        .filter(|value| (0.0..=1.0).contains(value))
        .map(|value| {
            vec![DisplayPoint {
                value,
                series_id: ticker,
            }]
        })
        .unwrap_or_default()
}

fn decode_kalshi_ws_trade(payload: &Value) -> Vec<DisplayPoint> {
    let message = payload.get("msg").unwrap_or(payload);
    let ticker = message
        .get("market_ticker")
        .or_else(|| message.get("ticker"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let yes_price = message
        .get("yes_price_dollars")
        .and_then(Value::as_str)
        .and_then(|text| text.parse::<f64>().ok())
        .or_else(|| message.get("yes_price").and_then(Value::as_f64));
    let no_price = message
        .get("no_price_dollars")
        .and_then(Value::as_str)
        .and_then(|text| text.parse::<f64>().ok());
    let price = yes_price.or_else(|| no_price.map(|no| 1.0 - no));
    match (ticker.is_empty(), price) {
        (false, Some(price)) if (0.0..=1.0).contains(&price) => {
            vec![DisplayPoint {
                value: price,
                series_id: ticker,
            }]
        }
        _ => Vec::new(),
    }
}

fn value_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.parse::<f64>().ok()))
}

fn parse_nested_data(message: &Value) -> Value {
    match message.get("data").and_then(Value::as_str) {
        Some(text) => serde_json::from_str(text).unwrap_or(Value::Null),
        None => Value::Null,
    }
}

fn decode_kalshi_ws_pyth(payload: &Value) -> Vec<DisplayPoint> {
    let outer = payload.get("msg").unwrap_or(payload);
    let message = if outer.get("data").and_then(Value::as_str).is_some() {
        &parse_nested_data(outer)
    } else {
        outer
    };
    let symbol = message
        .get("underlying_ticker")
        .or_else(|| message.get("symbol"))
        .and_then(Value::as_str)
        .unwrap_or("pyth")
        .to_owned();
    let value = message
        .get("value")
        .or_else(|| message.get("price"))
        .or_else(|| message.get("aggregated_price"))
        .and_then(value_f64);
    value
        .filter(|value| *value > 0.0)
        .map(|value| {
            vec![DisplayPoint {
                value,
                series_id: symbol,
            }]
        })
        .unwrap_or_default()
}

fn decode_kalshi_ws_cfbenchmarks(payload: &Value) -> Vec<DisplayPoint> {
    let outer = payload.get("msg").unwrap_or(payload);
    let message = if outer.get("data").and_then(Value::as_str).is_some() {
        &parse_nested_data(outer)
    } else {
        outer
    };
    let index = message
        .get("index_id")
        .and_then(Value::as_str)
        .unwrap_or("BRTI")
        .to_owned();
    let value = message
        .get("value")
        .or_else(|| message.get("price"))
        .and_then(value_f64);
    value
        .filter(|value| *value > 0.0)
        .map(|value| {
            vec![DisplayPoint {
                value,
                series_id: index,
            }]
        })
        .unwrap_or_default()
}

fn decode_gemini_depth10(payload: &Value) -> Vec<DisplayPoint> {
    // Gemini depth10@100ms sends top-level asks/bids arrays of [price, size].
    let has_book = payload.get("asks").and_then(Value::as_array).is_some()
        && payload.get("bids").and_then(Value::as_array).is_some();
    if !has_book {
        return Vec::new();
    }
    let asks = levels_pairs(
        payload
            .get("asks")
            .and_then(Value::as_array)
            .unwrap_or(&Vec::new()),
    );
    let bids = levels_pairs(
        payload
            .get("bids")
            .and_then(Value::as_array)
            .unwrap_or(&Vec::new()),
    );
    let best_bid = best_of(&bids, true);
    let best_ask = best_of(&asks, false);
    if let (Some(bid), Some(ask)) = (best_bid, best_ask) {
        return vec![DisplayPoint {
            value: (bid + ask) / 2.0,
            series_id: "GEMINI".to_owned(),
        }];
    }
    Vec::new()
}

fn levels_pairs(levels: &[Value]) -> Vec<(f64, f64)> {
    levels
        .iter()
        .filter_map(|level| {
            let entry = level.as_array()?;
            let price = entry.first().and_then(|value| {
                value
                    .as_f64()
                    .or_else(|| value.as_str().and_then(|text| text.parse::<f64>().ok()))
            })?;
            let quantity = entry.get(1).and_then(|value| {
                value
                    .as_f64()
                    .or_else(|| value.as_str().and_then(|text| text.parse::<f64>().ok()))
            })?;
            Some((price, quantity))
        })
        .collect()
}

fn decode_kraken_book(payload: &Value) -> Vec<DisplayPoint> {
    let data = payload.get("data").and_then(Value::as_array);
    let Some(data) = data else {
        return Vec::new();
    };
    let mut points = Vec::new();
    for entry in data {
        let symbol = entry
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("KRAKEN")
            .to_owned();
        let bids = book_side(entry, "bids").unwrap_or_default();
        let asks = book_side(entry, "asks").unwrap_or_default();
        let best_bid = best_of(&bids, true);
        let best_ask = best_of(&asks, false);
        if let (Some(bid), Some(ask)) = (best_bid, best_ask) {
            points.push(DisplayPoint {
                value: (bid + ask) / 2.0,
                series_id: symbol,
            });
        }
    }
    points
}

fn decode_coinbase_spot(payload: &Value) -> Vec<DisplayPoint> {
    let amount = payload
        .get("data")
        .and_then(|data| data.get("amount"))
        .and_then(Value::as_str)
        .and_then(|text| text.parse::<f64>().ok());
    amount
        .filter(|amount| *amount > 0.0)
        .map(|amount| {
            vec![DisplayPoint {
                value: amount,
                series_id: "spot".to_owned(),
            }]
        })
        .unwrap_or_default()
}
