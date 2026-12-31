//! Coinbase public spot feed. Each dynamically discovered product gets a small
//! independent connection so new Kalshi listings do not require a restart.

use crate::types::{Event, SpotTick};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc::Sender;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;

fn asset_of(product_id: &str) -> String {
    product_id
        .split('-')
        .next()
        .unwrap_or(product_id)
        .to_string()
}

pub async fn run(url: String, products: Vec<String>, tx: Sender<Event>) {
    let assets: Vec<String> = products.iter().map(|product| asset_of(product)).collect();
    let mut gap_start = None;
    loop {
        match connect_async_with_config(&url, None, true).await {
            Ok((mut ws, _)) => {
                if let Some(start) = gap_start.take() {
                    for asset in &assets {
                        let _ = tx
                            .send(Event::Gap {
                                asset: asset.clone(),
                                source: "coinbase_ws".into(),
                                start,
                                end: Utc::now(),
                                reason: "websocket reconnected".into(),
                            })
                            .await;
                    }
                }
                let sub = serde_json::json!({
                    "type": "subscribe",
                    "product_ids": products,
                    "channels": ["ticker"]
                });
                if let Err(error) = ws.send(Message::Text(sub.to_string())).await {
                    eprintln!("[coinbase] subscribe failed: {error}");
                    gap_start.get_or_insert_with(Utc::now);
                    continue;
                }
                eprintln!("[coinbase] connected ({})", products.join(","));
                while let Some(message) = ws.next().await {
                    match message {
                        Ok(Message::Text(text)) => {
                            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) {
                                if value["type"] == "error" {
                                    eprintln!(
                                        "[coinbase] subscription error for {}: {}",
                                        products.join(","),
                                        value["message"]
                                    );
                                    break;
                                }
                                if value["type"] == "ticker" {
                                    if let (Some(price), Some(product)) = (
                                        value["price"]
                                            .as_str()
                                            .and_then(|text| text.parse::<f64>().ok()),
                                        value["product_id"].as_str(),
                                    ) {
                                        if price.is_finite() && price > 0.0 {
                                            let _ = tx
                                                .send(Event::Spot(SpotTick {
                                                    asset: asset_of(product),
                                                    price,
                                                    ts: Utc::now(),
                                                }))
                                                .await;
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Message::Ping(payload)) => {
                            let _ = ws.send(Message::Pong(payload)).await;
                        }
                        Ok(_) => {}
                        Err(error) => {
                            eprintln!("[coinbase] websocket error: {error}");
                            break;
                        }
                    }
                }
            }
            Err(error) => eprintln!("[coinbase] connect failed: {error}"),
        }
        gap_start.get_or_insert_with(Utc::now);
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn every_websocket_connect_explicitly_disables_nagle() {
        let source = include_str!("coinbase.rs");
        let tests = source.rfind("\n#[cfg(test)]").unwrap();
        let production = &source[..tests];
        let call = ["connect_async_with_", "config("].concat();
        let legacy = ["connect_", "async("].concat();
        assert_eq!(production.matches(&call).count(), 1);
        assert_eq!(production.matches("None, true").count(), 1);
        assert!(!production.contains(&legacy));
    }
}
