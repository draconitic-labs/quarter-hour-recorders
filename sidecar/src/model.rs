use crate::config;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

pub const SCHEMA: &str = "kalshi-archivist-sidecar";
pub const SCHEMA_VERSION: u32 = 5;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Identity {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub series_ticker: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_ticker: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_ticker: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strike: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_ts_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub close_ts_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct SourceRecord {
    pub record_type: String,
    pub source: String,
    pub connection_session_id: String,
    pub source_event_ts_ms: Option<i64>,
    pub arrival_ts_ms: i64,
    pub source_sequence: Option<String>,
    pub source_sequence_scope: Option<String>,
    pub identity: Identity,
    pub dedupe_key: String,
    pub payload: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CollectorIdentity {
    pub generation: String,
    pub build_sha256: String,
    pub config_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Envelope {
    pub schema: String,
    pub schema_version: u32,
    pub record_type: String,
    pub source_event_ts_ms: Option<i64>,
    pub arrival_ts_ms: i64,
    pub processing_ts_ms: i64,
    pub receive_seq: u64,
    pub source: String,
    pub connection_session_id: String,
    pub source_sequence: Option<String>,
    pub source_sequence_scope: Option<String>,
    pub identity: Identity,
    pub collector: CollectorIdentity,
    pub payload_sha256: String,
    pub dedupe_key: String,
    pub payload: Value,
}

impl Envelope {
    pub fn from_source(
        seq: u64,
        collector: CollectorIdentity,
        source: SourceRecord,
    ) -> anyhow::Result<Self> {
        let payload_bytes = serde_json::to_vec(&source.payload)?;
        Ok(Self {
            schema: SCHEMA.into(),
            schema_version: SCHEMA_VERSION,
            record_type: source.record_type,
            source_event_ts_ms: source.source_event_ts_ms,
            arrival_ts_ms: source.arrival_ts_ms,
            processing_ts_ms: now_ms(),
            receive_seq: seq,
            source: source.source,
            connection_session_id: source.connection_session_id,
            source_sequence: source.source_sequence,
            source_sequence_scope: source.source_sequence_scope,
            identity: source.identity,
            collector,
            payload_sha256: config::sha256(&payload_bytes),
            dedupe_key: source.dedupe_key,
            payload: source.payload,
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SourceHealth {
    pub connected: bool,
    pub last_event_ts_ms: Option<i64>,
    pub last_arrival_ts_ms: Option<i64>,
    pub reconnects: u64,
    pub gaps: u64,
    pub non_monotonic_sequences: u64,
    pub duplicates: u64,
    pub malformed: u64,
    pub corrections: u64,
    pub records: u64,
    pub arrival_lag_ms_min: Option<i64>,
    pub arrival_lag_ms_max: Option<i64>,
    pub arrival_lag_ms_sum: i128,
    pub arrival_lag_samples: u64,
}

#[derive(Default)]
struct Dedupe {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl Dedupe {
    fn insert(&mut self, key: String) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        self.set.insert(key.clone());
        self.order.push_back(key);
        while self.order.len() > 200_000 {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        true
    }
}

#[derive(Default)]
pub struct RuntimeState {
    pub health: Mutex<BTreeMap<String, SourceHealth>>,
    dedupe: Mutex<Dedupe>,
    last_numeric_seq: Mutex<HashMap<String, u64>>,
    pub counts: Mutex<BTreeMap<String, u64>>,
    pub queue_backlog: AtomicU64,
    write_latency: Mutex<LatencyHealth>,
    pub dropped: AtomicU64,
    started: Mutex<Option<Instant>>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct LatencyHealth {
    latest_us: u64,
    min_us: Option<u64>,
    max_us: Option<u64>,
    sum_us: u128,
    samples: u64,
}

impl RuntimeState {
    pub fn with_dedupe_keys(keys: impl IntoIterator<Item = String>) -> Self {
        let mut dedupe = Dedupe::default();
        for key in keys {
            dedupe.insert(key);
        }
        Self {
            dedupe: Mutex::new(dedupe),
            ..Self::default()
        }
    }

    pub async fn mark_started(&self) {
        *self.started.lock().await = Some(Instant::now());
    }

    pub async fn admit(&self, record: &SourceRecord) -> Admit {
        if !self.dedupe.lock().await.insert(record.dedupe_key.clone()) {
            let mut health = self.health.lock().await;
            health.entry(record.source.clone()).or_default().duplicates += 1;
            return Admit::Duplicate;
        }
        let mut admitted = Admit::Accepted;
        if let (Some(raw), Some(sequence_scope)) = (
            &record.source_sequence,
            record.source_sequence_scope.as_deref(),
        ) {
            if let Ok(seq) = raw.parse::<u64>() {
                let scope = format!(
                    "{}:{}:{}",
                    record.source, record.connection_session_id, sequence_scope
                );
                let mut last = self.last_numeric_seq.lock().await;
                if let Some(previous) = last.insert(scope, seq) {
                    if seq <= previous {
                        admitted = Admit::NonMonotonic {
                            previous,
                            current: seq,
                        };
                    } else if seq > previous.saturating_add(1) {
                        admitted = Admit::Gap {
                            expected: previous.saturating_add(1),
                            current: seq,
                        };
                    }
                }
            }
        }
        let mut health = self.health.lock().await;
        let state = health.entry(record.source.clone()).or_default();
        match &admitted {
            Admit::NonMonotonic { .. } => state.non_monotonic_sequences += 1,
            Admit::Gap { .. } => state.gaps += 1,
            _ => {}
        }
        state.connected = true;
        state.last_event_ts_ms = record.source_event_ts_ms;
        state.last_arrival_ts_ms = Some(record.arrival_ts_ms);
        state.records += 1;
        if let Some(event) = record.source_event_ts_ms {
            let lag = record.arrival_ts_ms.saturating_sub(event);
            state.arrival_lag_ms_min = Some(state.arrival_lag_ms_min.map_or(lag, |v| v.min(lag)));
            state.arrival_lag_ms_max = Some(state.arrival_lag_ms_max.map_or(lag, |v| v.max(lag)));
            state.arrival_lag_ms_sum += i128::from(lag);
            state.arrival_lag_samples += 1;
        }
        admitted
    }

    pub async fn count(&self, record_type: &str) {
        *self
            .counts
            .lock()
            .await
            .entry(record_type.to_owned())
            .or_default() += 1;
    }

    pub async fn note_write_latency(&self, latency_us: u64) {
        let mut health = self.write_latency.lock().await;
        health.latest_us = latency_us;
        health.min_us = Some(
            health
                .min_us
                .map_or(latency_us, |value| value.min(latency_us)),
        );
        health.max_us = Some(
            health
                .max_us
                .map_or(latency_us, |value| value.max(latency_us)),
        );
        health.sum_us = health.sum_us.saturating_add(u128::from(latency_us));
        health.samples = health.samples.saturating_add(1);
    }

    pub async fn health_payload(&self) -> Value {
        let health = self.health.lock().await.clone();
        let counts = self.counts.lock().await.clone();
        let write_latency = self.write_latency.lock().await.clone();
        let uptime_s = self
            .started
            .lock()
            .await
            .as_ref()
            .map(|started| started.elapsed())
            .unwrap_or(Duration::ZERO)
            .as_secs();
        serde_json::json!({
            "uptime_s": uptime_s,
            "sources": health,
            "record_counts": counts,
            "queue_backlog": self.queue_backlog.load(Ordering::Relaxed),
            "write_latency_us": write_latency,
            "dropped": self.dropped.load(Ordering::Relaxed)
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Admit {
    Accepted,
    Duplicate,
    NonMonotonic { previous: u64, current: u64 },
    Gap { expected: u64, current: u64 },
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub struct Sequencer(AtomicU64);

impl Sequencer {
    pub fn new(last: u64) -> Self {
        Self(AtomicU64::new(last))
    }

    pub fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst) + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(seq: &str, key: &str) -> SourceRecord {
        SourceRecord {
            record_type: "test".into(),
            source: "wire".into(),
            connection_session_id: "session".into(),
            source_event_ts_ms: Some(100),
            arrival_ts_ms: 120,
            source_sequence: Some(seq.into()),
            source_sequence_scope: Some("fixture".into()),
            identity: Identity::default(),
            dedupe_key: key.into(),
            payload: serde_json::json!({"x":1}),
        }
    }

    #[tokio::test]
    async fn duplicate_gap_and_non_monotonic_are_distinct() {
        let state = RuntimeState::default();
        assert_eq!(state.admit(&source("10", "a")).await, Admit::Accepted);
        assert_eq!(state.admit(&source("10", "a")).await, Admit::Duplicate);
        assert_eq!(
            state.admit(&source("12", "b")).await,
            Admit::Gap {
                expected: 11,
                current: 12
            }
        );
        assert_eq!(
            state.admit(&source("11", "c")).await,
            Admit::NonMonotonic {
                previous: 12,
                current: 11
            }
        );
    }

    #[tokio::test]
    async fn identifiers_from_non_contiguous_projections_do_not_claim_gaps() {
        let state = RuntimeState::default();
        let mut first = source("10", "a");
        first.source_sequence_scope = None;
        let mut second = source("100", "b");
        second.source_sequence_scope = None;
        assert_eq!(state.admit(&first).await, Admit::Accepted);
        assert_eq!(state.admit(&second).await, Admit::Accepted);
    }

    #[test]
    fn receive_sequence_is_monotonic() {
        let seq = Sequencer::new(41);
        assert_eq!(seq.next(), 42);
        assert_eq!(seq.next(), 43);
    }

    #[tokio::test]
    async fn durable_dedupe_seed_blocks_restart_replay() {
        let state = RuntimeState::with_dedupe_keys(["already-durable".into()]);
        assert_eq!(
            state.admit(&source("1", "already-durable")).await,
            Admit::Duplicate
        );
    }
}
