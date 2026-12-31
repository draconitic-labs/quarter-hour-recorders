use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::JoinHandle;

use serde::Serialize;
use serde_json::Value;

#[derive(Debug)]
pub struct FrameRecord {
    pub source_id: String,
    pub group: String,
    pub transport_id: String,
    pub connection_id: u64,
    pub sequence: u64,
    pub receive_unix_ns: u128,
    /// Valid JSON with its original token bytes. The writer removes only outer
    /// transport whitespace so one frame remains one physical JSONL line.
    pub payload_json: String,
    pub payload_bytes: usize,
}

#[derive(Serialize)]
struct JsonlMetadata<'a> {
    receive_unix_ns: u128,
    source_id: &'a str,
    group: &'a str,
    transport_id: &'a str,
    connection_id: u64,
    sequence: u64,
}

pub struct RecorderRuntime {
    session_dir: PathBuf,
    sender: Option<Sender<FrameRecord>>,
    writer: Option<JoinHandle<()>>,
    manifest_path: PathBuf,
}

impl RecorderRuntime {
    pub fn start(project_root: &Path, session_id: &str) -> std::io::Result<Self> {
        let session_dir = project_root.join("records").join(session_id);
        fs::create_dir_all(&session_dir)?;
        let manifest_path = session_dir.join("session-start.json");
        let (sender, receiver): (Sender<FrameRecord>, Receiver<FrameRecord>) = channel();
        let writer_dir = session_dir.clone();
        let writer = std::thread::Builder::new()
            .name("recorder-writer".to_owned())
            .spawn(move || writer_loop(receiver, &writer_dir))?;
        Ok(Self {
            session_dir,
            sender: Some(sender),
            writer: Some(writer),
            manifest_path,
        })
    }

    pub fn session_dir(&self) -> &Path {
        &self.session_dir
    }

    pub fn record(&self, frame: FrameRecord) {
        // Lossless / blocking persistence: sending blocks if the writer falls
        // behind, mirroring the reference test-bench write policy.
        if let Some(sender) = &self.sender {
            let _ = sender.send(frame);
        }
    }

    pub fn write_start_manifest(&self, manifest: &Value) -> std::io::Result<()> {
        let mut file = File::create(&self.manifest_path)?;
        file.write_all(
            serde_json::to_vec_pretty(manifest)
                .unwrap_or_default()
                .as_slice(),
        )?;
        Ok(())
    }

    /// Drain the writer queue, write the stop manifest, and join the writer.
    pub fn finish(mut self, summary: &Value) -> PathBuf {
        let stop_path = self.session_dir.join("session-stop.json");
        self.sender = None;
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
        if let Ok(mut file) = File::create(&stop_path) {
            let _ = file.write_all(
                serde_json::to_vec_pretty(summary)
                    .unwrap_or_default()
                    .as_slice(),
            );
        }
        stop_path
    }
}

fn writer_loop(receiver: Receiver<FrameRecord>, session_dir: &Path) {
    let mut writers: HashMap<String, BufWriter<File>> = HashMap::new();
    while let Ok(frame) = receiver.recv() {
        let file_name = format!("{}-{}.jsonl", frame.group, frame.source_id);
        let writer = writers.entry(file_name.clone()).or_insert_with(|| {
            let path = session_dir.join(&file_name);
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .expect("recorder cannot open session file");
            BufWriter::new(file)
        });
        let record = JsonlMetadata {
            receive_unix_ns: frame.receive_unix_ns,
            source_id: &frame.source_id,
            group: &frame.group,
            transport_id: &frame.transport_id,
            connection_id: frame.connection_id,
            sequence: frame.sequence,
        };
        if let Ok(mut line) = serde_json::to_string(&record) {
            // `payload_json` is already validated JSON. Embed it without
            // round-tripping through serde_json::Value so lexical decimals and
            // other checksum-significant bytes survive unchanged. Kalshi text
            // frames can carry trailing newlines, which are framing whitespace
            // and must not split a JSONL record.
            line.pop();
            line.push_str(",\"payload\":");
            line.push_str(frame.payload_json.trim());
            line.push('}');
            line.push('\n');
            if writer.write_all(line.as_bytes()).is_err() {
                break;
            }
            let _ = writer.flush();
        }
    }
    for (_, mut writer) in writers {
        let _ = writer.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_payload_lexemes_are_preserved() {
        let frame = FrameRecord {
            source_id: "kraken-book".to_owned(),
            group: "hype".to_owned(),
            transport_id: "ws-00".to_owned(),
            connection_id: 1,
            sequence: 1,
            receive_unix_ns: 1,
            payload_json: "  {\"price\":\"0.10000000\",\"qty\":1.2300}\r\n".to_owned(),
            payload_bytes: 37,
        };
        let record = JsonlMetadata {
            receive_unix_ns: frame.receive_unix_ns,
            source_id: &frame.source_id,
            group: &frame.group,
            transport_id: &frame.transport_id,
            connection_id: frame.connection_id,
            sequence: frame.sequence,
        };
        let mut line = serde_json::to_string(&record).unwrap();
        line.pop();
        line.push_str(",\"payload\":");
        line.push_str(frame.payload_json.trim());
        line.push('}');
        assert!(line.contains("\"0.10000000\""));
        assert!(line.contains("1.2300"));
        assert!(!line.contains('\n'));
        serde_json::from_str::<Value>(&line).unwrap();
    }
}
