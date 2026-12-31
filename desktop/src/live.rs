use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::config::AppConfig;

pub type SharedLiveState = Arc<Mutex<LiveState>>;

#[derive(Clone, Debug, Serialize)]
pub struct GraphPoint {
    pub receive_unix_ms: u64,
    pub value: f64,
    pub series_id: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct SourceTelemetry {
    pub id: String,
    pub group: String,
    pub label: String,
    pub category: String,
    pub protocol: String,
    pub unit: String,
    pub color: String,
    pub status: String,
    pub status_detail: String,
    pub frames: u64,
    pub bytes: u64,
    pub reconnects: u64,
    pub last_receive_unix_ms: Option<u64>,
    pub last_value: Option<f64>,
    pub last_series: Option<String>,
    pub points: VecDeque<GraphPoint>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GroupTelemetry {
    pub id: String,
    pub label: String,
    pub color: String,
    pub enabled: bool,
    pub running: bool,
    pub sources: usize,
    pub frames: u64,
    pub bytes: u64,
    pub official_ticker: Option<String>,
    pub book_markets: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct LiveSnapshot {
    pub running: bool,
    pub session_id: Option<String>,
    pub session_path: Option<String>,
    pub started_unix_ms: Option<u64>,
    pub stopped_unix_ms: Option<u64>,
    pub total_frames: u64,
    pub total_bytes: u64,
    pub groups: Vec<GroupTelemetry>,
    pub sources: Vec<SourceTelemetry>,
    pub planned_sources: Vec<crate::config::PlannedSource>,
}

pub struct LiveState {
    pub running: bool,
    pub session_id: Option<String>,
    pub session_path: Option<String>,
    pub started_unix_ms: Option<u64>,
    pub stopped_unix_ms: Option<u64>,
    pub total_frames: u64,
    pub total_bytes: u64,
    pub group_runtime: BTreeMap<String, GroupRuntimeState>,
    pub sources: BTreeMap<String, SourceTelemetry>,
    pub planned_sources: Vec<crate::config::PlannedSource>,
    graph_limit: usize,
}

#[derive(Clone, Debug)]
pub struct GroupRuntimeState {
    pub enabled: bool,
    pub running: bool,
    pub official_ticker: Option<String>,
    pub book_markets: usize,
    pub book_tickers: Vec<String>,
}

impl LiveState {
    pub fn new(config: &AppConfig) -> Self {
        let mut group_runtime = BTreeMap::new();
        for group in &config.groups {
            group_runtime.insert(
                group.id.clone(),
                GroupRuntimeState {
                    enabled: group.enabled_by_default,
                    running: false,
                    official_ticker: None,
                    book_markets: 0,
                    book_tickers: Vec::new(),
                },
            );
        }
        Self {
            running: false,
            session_id: None,
            session_path: None,
            started_unix_ms: None,
            stopped_unix_ms: None,
            total_frames: 0,
            total_bytes: 0,
            group_runtime,
            sources: BTreeMap::new(),
            planned_sources: config.planned_sources.clone(),
            graph_limit: config.recorder.graph_points_per_source,
        }
    }

    pub fn ensure_source(&mut self, telemetry: SourceTelemetry) {
        self.sources
            .entry(telemetry.id.clone())
            .or_insert(telemetry);
    }

    pub fn remove_group_sources(&mut self, group: &str) {
        self.sources.retain(|_, source| source.group != group);
    }

    pub fn set_group_running(&mut self, group: &str, running: bool, detail: &str) {
        if let Some(runtime) = self.group_runtime.get_mut(group) {
            runtime.running = running;
        }
        for source in self.sources.values_mut() {
            if source.group == group {
                source.status = if running {
                    "starting".to_owned()
                } else {
                    "stopped".to_owned()
                };
                source.status_detail = detail.to_owned();
            }
        }
    }

    pub fn set_group_enabled(&mut self, group: &str, enabled: bool) {
        if let Some(runtime) = self.group_runtime.get_mut(group) {
            runtime.enabled = enabled;
        }
    }

    pub fn group_enabled(&self, group: &str) -> bool {
        self.group_runtime
            .get(group)
            .map(|runtime| runtime.enabled)
            .unwrap_or(false)
    }

    pub fn set_discovery(
        &mut self,
        group: &str,
        official_ticker: Option<String>,
        book_tickers: Vec<String>,
    ) {
        if let Some(runtime) = self.group_runtime.get_mut(group) {
            runtime.official_ticker = official_ticker;
            runtime.book_markets = book_tickers.len();
            runtime.book_tickers = book_tickers;
        }
    }

    pub fn connection_opened(&mut self, source_id: &str, detail: &str) {
        if let Some(source) = self.sources.get_mut(source_id) {
            source.status = "live".to_owned();
            source.status_detail = detail.to_owned();
        }
    }

    pub fn connection_closed(&mut self, source_id: &str, detail: &str) {
        if let Some(source) = self.sources.get_mut(source_id) {
            source.status = "reconnecting".to_owned();
            source.status_detail = detail.to_owned();
            source.reconnects = source.reconnects.saturating_add(1);
        }
    }

    pub fn error(&mut self, source_id: &str, detail: &str) {
        if let Some(source) = self.sources.get_mut(source_id) {
            source.status = "error".to_owned();
            source.status_detail = detail.to_owned();
        }
    }

    pub fn record_frame(
        &mut self,
        source_id: &str,
        payload_bytes: usize,
        points: Vec<(f64, String)>,
    ) {
        let now_ms = unix_time_ms() as u64;
        self.total_frames = self.total_frames.saturating_add(1);
        self.total_bytes = self.total_bytes.saturating_add(payload_bytes as u64);
        if let Some(source) = self.sources.get_mut(source_id) {
            // REST / discovery pollers never emit an explicit connection event;
            // the first recorded frame marks them live.
            if source.status == "starting" {
                source.status = "live".to_owned();
            }
            source.frames = source.frames.saturating_add(1);
            source.bytes = source.bytes.saturating_add(payload_bytes as u64);
            source.last_receive_unix_ms = Some(now_ms);
            if let Some((value, series_id)) = points.first() {
                source.last_value = Some(*value);
                source.last_series = Some(series_id.clone());
            }
            for (value, series_id) in points {
                source.points.push_back(GraphPoint {
                    receive_unix_ms: now_ms,
                    value,
                    series_id,
                });
            }
            while source.points.len() > self.graph_limit {
                source.points.pop_front();
            }
        }
    }

    pub fn session_started(&mut self, session_id: String, session_path: String) {
        self.running = true;
        self.session_id = Some(session_id);
        self.session_path = Some(session_path);
        self.started_unix_ms = Some(unix_time_ms() as u64);
        self.stopped_unix_ms = None;
        self.total_frames = 0;
        self.total_bytes = 0;
    }

    pub fn session_stopped(&mut self) {
        self.running = false;
        self.stopped_unix_ms = Some(unix_time_ms() as u64);
        for runtime in self.group_runtime.values_mut() {
            runtime.running = false;
        }
        for source in self.sources.values_mut() {
            source.status = "stopped".to_owned();
        }
    }

    pub fn snapshot(&self) -> LiveSnapshot {
        let groups = self
            .group_runtime
            .iter()
            .map(|(id, runtime)| GroupTelemetry {
                id: id.clone(),
                label: id.clone(),
                color: String::new(),
                enabled: runtime.enabled,
                running: runtime.running,
                sources: self
                    .sources
                    .values()
                    .filter(|source| &source.group == id)
                    .count(),
                frames: self
                    .sources
                    .values()
                    .filter(|source| source.group == *id)
                    .map(|source| source.frames)
                    .sum(),
                bytes: self
                    .sources
                    .values()
                    .filter(|source| source.group == *id)
                    .map(|source| source.bytes)
                    .sum(),
                official_ticker: runtime.official_ticker.clone(),
                book_markets: runtime.book_markets,
            })
            .collect();
        LiveSnapshot {
            running: self.running,
            session_id: self.session_id.clone(),
            session_path: self.session_path.clone(),
            started_unix_ms: self.started_unix_ms,
            stopped_unix_ms: self.stopped_unix_ms,
            total_frames: self.total_frames,
            total_bytes: self.total_bytes,
            groups,
            sources: self.sources.values().cloned().collect(),
            planned_sources: self.planned_sources.clone(),
        }
    }
}

pub fn unix_time_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
