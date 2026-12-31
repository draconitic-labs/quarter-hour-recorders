use crate::config::Config;
use crate::model::{
    now_ms, Admit, CollectorIdentity, Envelope, Identity, RuntimeState, Sequencer, SourceRecord,
};
use crate::store::Store;
use anyhow::Context;
use serde_json::Value;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use uuid::Uuid;

pub struct Recorder {
    pub cfg: Config,
    collector: CollectorIdentity,
    pub runtime: RuntimeState,
    sequence: Sequencer,
    store: Mutex<Store>,
    collector_session: String,
}

impl Recorder {
    pub fn new(
        cfg: Config,
        build_sha256: String,
        config_sha256: String,
    ) -> anyhow::Result<Arc<Self>> {
        let store = Store::open(&cfg, &build_sha256, &config_sha256)?;
        let last_receive_seq = store.last_receive_seq();
        let recent_dedupe_keys = store.recent_dedupe_keys(200_000)?;
        Ok(Arc::new(Self {
            collector: CollectorIdentity {
                generation: cfg.generation.clone(),
                build_sha256,
                config_sha256,
            },
            cfg,
            runtime: RuntimeState::with_dedupe_keys(recent_dedupe_keys),
            sequence: Sequencer::new(last_receive_seq),
            store: Mutex::new(store),
            collector_session: Uuid::new_v4().to_string(),
        }))
    }

    pub async fn start(self: &Arc<Self>) -> anyhow::Result<()> {
        self.runtime.mark_started().await;
        self.record_internal(
            "collector_start",
            serde_json::json!({
                "pid": std::process::id(),
                "read_only": true,
                "canonical_archive_root": self.cfg.canonical_archive_root,
                "sidecar_archive_root": self.cfg.generation_root(),
                "authenticated_enabled": self.cfg.kalshi_authenticated.enabled
            }),
            format!("collector-start:{}", self.collector_session),
        )
        .await?;
        let recovered = self.store.lock().await.recovered_files.clone();
        for file in recovered {
            self.record_internal(
                "recovery",
                serde_json::json!({"abandoned_open_chunk":file,"action":"finalized_complete_lines"}),
                format!("recovery:{file}"),
            )
            .await?;
        }
        Ok(())
    }

    pub async fn record(&self, source: SourceRecord) -> anyhow::Result<bool> {
        match self.runtime.admit(&source).await {
            Admit::Duplicate => return Ok(false),
            Admit::Gap { expected, current } => {
                self.record_internal(
                    "gap_begin",
                    serde_json::json!({
                        "source":source.source,
                        "reason":"source_sequence_gap",
                        "expected_sequence":expected,
                        "observed_sequence":current
                    }),
                    format!("sequence-gap:{}:{expected}:{current}:begin", source.source),
                )
                .await?;
                self.record_internal(
                    "gap_end",
                    serde_json::json!({
                        "source":source.source,
                        "reason":"next_observation_received",
                        "observed_sequence":current
                    }),
                    format!("sequence-gap:{}:{expected}:{current}:end", source.source),
                )
                .await?;
            }
            Admit::NonMonotonic { previous, current } => {
                self.record_internal(
                    "source_sequence_anomaly",
                    serde_json::json!({
                        "source":source.source,
                        "previous_sequence":previous,
                        "observed_sequence":current
                    }),
                    format!("sequence-anomaly:{}:{previous}:{current}", source.source),
                )
                .await?;
            }
            Admit::Accepted => {}
        }
        let kind = source.record_type.clone();
        self.write_source(source).await?;
        self.runtime.count(&kind).await;
        Ok(true)
    }

    pub async fn gap(
        &self,
        source: &str,
        session: &str,
        gap_id: &str,
        boundary: &str,
        reason: &str,
    ) -> anyhow::Result<()> {
        {
            let mut health = self.runtime.health.lock().await;
            let state = health.entry(source.to_owned()).or_default();
            if boundary == "begin" {
                state.connected = false;
                state.gaps += 1;
            } else {
                state.connected = true;
                state.reconnects += 1;
            }
        }
        self.record(SourceRecord {
            record_type: format!("gap_{boundary}"),
            source: source.into(),
            connection_session_id: session.into(),
            source_event_ts_ms: None,
            arrival_ts_ms: now_ms(),
            source_sequence: None,
            source_sequence_scope: None,
            identity: Identity::default(),
            dedupe_key: format!("{source}:{session}:{gap_id}:{boundary}"),
            payload: serde_json::json!({"gap_id":gap_id,"reason":reason}),
        })
        .await?;
        Ok(())
    }

    async fn record_internal(
        &self,
        record_type: &str,
        payload: Value,
        dedupe_key: String,
    ) -> anyhow::Result<()> {
        self.write_source(SourceRecord {
            record_type: record_type.into(),
            source: "sidecar".into(),
            connection_session_id: self.collector_session.clone(),
            source_event_ts_ms: None,
            arrival_ts_ms: now_ms(),
            source_sequence: None,
            source_sequence_scope: None,
            identity: Identity::default(),
            dedupe_key,
            payload,
        })
        .await?;
        self.runtime.count(record_type).await;
        Ok(())
    }

    async fn write_source(&self, source: SourceRecord) -> anyhow::Result<()> {
        let started = Instant::now();
        let mut store = self.store.lock().await;
        let envelope = Envelope::from_source(self.sequence.next(), self.collector.clone(), source)?;
        store
            .append(&envelope)
            .context("appending sidecar record")?;
        drop(store);
        self.runtime
            .note_write_latency(started.elapsed().as_micros().min(u64::MAX as u128) as u64)
            .await;
        Ok(())
    }

    pub async fn maintenance(&self) -> anyhow::Result<()> {
        let mut store = self.store.lock().await;
        store.flush()?;
        let _ = store.maybe_rotate(self.cfg.chunk_interval_s)?;
        Ok(())
    }

    pub async fn health(&self) -> anyhow::Result<()> {
        let store_payload = {
            let store = self.store.lock().await;
            let disk_free_bytes = fs2::available_space(self.cfg.generation_root()).ok();
            let minimum_free_bytes = (self.cfg.min_free_gb * 1_000_000_000.0) as u64;
            serde_json::json!({
                "disk_free_bytes":disk_free_bytes,
                "minimum_free_bytes":minimum_free_bytes,
                "below_minimum_free_space":disk_free_bytes
                    .map(|free| free < minimum_free_bytes),
                "open_chunk_age_ms":store.open_age_ms(),
                "closed_chunks":store.manifest().closed_chunks.len(),
                "open_chunk":store.manifest().open_chunk,
                "rotation_status":"healthy"
            })
        };
        let canonical = canonical_process_snapshot(&self.cfg.canonical_process_name);
        let mut payload = self.runtime.health_payload().await;
        if let Some(object) = payload.as_object_mut() {
            object.insert("storage".into(), store_payload);
            object.insert("canonical_recorder".into(), canonical);
            object.insert(
                "local_clock".into(),
                serde_json::json!({
                    "wall_ts_ms":now_ms(),
                    "monotonic_available":true,
                    "external_offset_ms":null,
                    "note":"no trusted external clock source configured"
                }),
            );
        }
        self.record_internal(
            "health_summary",
            payload,
            format!(
                "health:{}:{}",
                self.collector_session,
                now_ms() / (self.cfg.health_interval_s as i64 * 1000)
            ),
        )
        .await
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.record_internal(
            "collector_stop",
            serde_json::json!({"pid":std::process::id(),"graceful":true}),
            format!("collector-stop:{}", self.collector_session),
        )
        .await?;
        self.store.lock().await.finish()?;
        Ok(())
    }
}

fn canonical_process_snapshot(name: &str) -> Value {
    #[cfg(windows)]
    {
        let escaped = name.replace('\'', "''");
        let script = format!(
            "Get-Process -Name '{escaped}' -ErrorAction SilentlyContinue | Select-Object Id,ProcessName,StartTime,WorkingSet64,CPU | ConvertTo-Json -Compress"
        );
        match std::process::Command::new("powershell.exe")
            .args(["-NoProfile", "-NonInteractive", "-Command", &script])
            .output()
        {
            Ok(output) if output.status.success() => {
                let text = String::from_utf8_lossy(&output.stdout);
                serde_json::from_str(text.trim()).unwrap_or_else(
                    |_| serde_json::json!({"running":false,"probe":"no_visible_process"}),
                )
            }
            Ok(output) => serde_json::json!({
                "running":"unknown",
                "probe_exit":output.status.code()
            }),
            Err(error) => serde_json::json!({"running":"unknown","probe_error":error.to_string()}),
        }
    }
    #[cfg(not(windows))]
    {
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return serde_json::json!({"running":"unknown","probe":"proc_unavailable"});
        };
        for entry in entries.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|value| value.parse::<u32>().ok())
            else {
                continue;
            };
            let cmdline = std::fs::read(entry.path().join("cmdline")).unwrap_or_default();
            let executable = cmdline.split(|byte| *byte == 0).next().unwrap_or_default();
            let executable_text = String::from_utf8_lossy(executable);
            let process_name = std::path::Path::new(executable_text.as_ref())
                .file_name()
                .and_then(|value| value.to_str());
            if process_name == Some(name) {
                return serde_json::json!({"running":true,"probe":"proc_cmdline","pid":pid});
            }
        }
        serde_json::json!({"running":false,"probe":"proc_cmdline"})
    }
}
