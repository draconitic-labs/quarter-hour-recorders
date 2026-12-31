//! One shared governor for unauthenticated public REST traffic.

use crate::public_read_gate::{self, PublicReadGate};
use anyhow::{bail, Context};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct PublicHttp {
    client: reqwest::Client,
    governor: Arc<Mutex<Instant>>,
    min_gap: Duration,
    public_read_gate: Arc<PublicReadGate>,
}

impl PublicHttp {
    pub fn new(min_request_ms: u64) -> anyhow::Result<Self> {
        Self::with_public_read_gate(min_request_ms, public_read_gate::shared())
    }

    fn with_public_read_gate(
        min_request_ms: u64,
        public_read_gate: Arc<PublicReadGate>,
    ) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("kalshi-archivist/0.2 read-only")
            .build()
            .context("building public HTTP client")?;
        Ok(Self {
            client,
            governor: Arc::new(Mutex::new(Instant::now())),
            min_gap: Duration::from_millis(min_request_ms),
            public_read_gate,
        })
    }

    pub async fn get_json(&self, url: &str) -> anyhow::Result<Value> {
        let mut last_error = None;
        for attempt in 0..5_u32 {
            self.acquire().await;
            let request = self.client.get(url);
            self.public_read_gate.acquire().await?;
            match request.send().await {
                Ok(response) if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS => {
                    self.public_read_gate
                        .defer_429(response_retry_after(&response))
                        .await?;
                    last_error = Some(anyhow::anyhow!("HTTP 429 from public endpoint"));
                }
                Ok(response) if response.status().is_server_error() => {
                    last_error = Some(anyhow::anyhow!(
                        "public endpoint returned {}",
                        response.status()
                    ));
                }
                Ok(response) => {
                    let status = response.status();
                    if !status.is_success() {
                        bail!("public endpoint returned {status}");
                    }
                    return response
                        .json()
                        .await
                        .context("decoding public JSON response");
                }
                Err(error) => last_error = Some(error.into()),
            }
            let delay_ms = 250_u64.saturating_mul(1_u64 << attempt.min(4));
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("public request failed")))
    }

    async fn acquire(&self) {
        let mut next = self.governor.lock().await;
        let now = Instant::now();
        if *next > now {
            tokio::time::sleep(*next - now).await;
        }
        *next = Instant::now() + self.min_gap;
    }
}

fn response_retry_after(response: &reqwest::Response) -> Duration {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or_else(|| Duration::from_secs(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn temporary_public_gate_path() -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "kalshi-archivist-public-gate-{}-{nonce}.lock",
            std::process::id(),
        ))
    }

    fn function_slice<'a>(source: &'a str, start: &str, end: &str) -> &'a str {
        let start = source.find(start).unwrap();
        let tail = &source[start..];
        let end = tail.find(end).unwrap_or(tail.len());
        &tail[..end]
    }

    #[test]
    fn every_retry_attempt_acquires_then_publishes_any_429() {
        let source = include_str!("public_http.rs");
        let tests = source.rfind("\n#[cfg(test)]").unwrap();
        let production = &source[..tests];
        let get = function_slice(production, "pub async fn get_json", "async fn acquire");
        let loop_at = get.find("for attempt in").unwrap();
        let acquire_at = get.find("public_read_gate.acquire().await?").unwrap();
        let send_at = get.find("request.send().await").unwrap();
        let defer_at = get.find("defer_429(response_retry_after(&response))").unwrap();
        assert!(loop_at < acquire_at && acquire_at < send_at && send_at < defer_at);
        assert_eq!(production.matches(".send().await").count(), 1);
    }

    #[tokio::test]
    async fn retry_reacquires_and_shared_cooldown_is_persisted() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for status in ["429 Too Many Requests", "200 OK"] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                let body = "{}";
                let response = format!(
                    "HTTP/1.1 {status}\r\nRetry-After: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            2_usize
        });
        let path = temporary_public_gate_path();
        let http = PublicHttp::with_public_read_gate(
            0,
            Arc::new(PublicReadGate::new(path.clone())),
        )
        .unwrap();

        let started = Instant::now();
        assert_eq!(
            http.get_json(&format!("http://{address}/markets"))
                .await
                .unwrap(),
            serde_json::json!({})
        );
        assert!(started.elapsed() >= Duration::from_millis(900));
        assert_eq!(server.await.unwrap(), 2);
        let state = std::fs::read_to_string(&path).unwrap();
        let fields: Vec<&str> = state.split_whitespace().collect();
        assert_eq!(fields.first(), Some(&"v2"));
        assert!(fields[3].parse::<u64>().unwrap() > 0);
        std::fs::remove_file(path).unwrap();
    }
}
