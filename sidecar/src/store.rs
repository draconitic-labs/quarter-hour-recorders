use crate::config::{self, Config};
use crate::model::{Envelope, SCHEMA_VERSION};
use anyhow::{bail, Context};
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ChunkEntry {
    pub file: String,
    pub sha256: String,
    pub bytes: u64,
    pub records: u64,
    #[serde(default)]
    pub min_receive_seq: Option<u64>,
    #[serde(default)]
    pub max_receive_seq: Option<u64>,
    pub start_arrival_ts_ms_inclusive: i64,
    pub end_arrival_ts_ms_exclusive: i64,
    pub min_source_event_ts_ms: Option<i64>,
    pub max_source_event_ts_ms: Option<i64>,
    pub schema_versions: Vec<u32>,
    pub record_counts: BTreeMap<String, u64>,
    pub sources: Vec<String>,
    pub recovered: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OpenChunk {
    pub file: String,
    pub created_ts_ms: i64,
    pub records: u64,
    pub last_flush_ts_ms: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoreManifest {
    pub format: String,
    pub version: u32,
    pub generation: String,
    pub build_sha256: String,
    pub config_sha256: String,
    pub canonical_archive_root_read_only: String,
    pub created_ts_ms: i64,
    pub updated_ts_ms: i64,
    pub closed_chunks: Vec<ChunkEntry>,
    pub open_chunk: Option<OpenChunk>,
}

pub struct Store {
    root: PathBuf,
    chunks: PathBuf,
    manifest: StoreManifest,
    active_path: PathBuf,
    active: File,
    active_started_ms: i64,
    active_records: u64,
    last_flush_ms: Option<i64>,
    chunk_index: u64,
    _lock: File,
    pub recovered_files: Vec<String>,
}

impl Store {
    pub fn open(cfg: &Config, build_sha256: &str, config_sha256: &str) -> anyhow::Result<Self> {
        let root = cfg.generation_root();
        let chunks = root.join("chunks");
        std::fs::create_dir_all(&chunks)?;
        std::fs::create_dir_all(root.join("state"))?;
        let lock_path = root.join("state").join("writer.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        lock.try_lock_exclusive()
            .context("another sidecar writer already holds this generation")?;

        let manifest_path = root.join("manifest.json");
        let mut manifest = if manifest_path.exists() {
            let value: StoreManifest = serde_json::from_slice(&std::fs::read(&manifest_path)?)
                .context("reading store manifest")?;
            if value.generation != cfg.generation
                || value.build_sha256 != build_sha256
                || value.config_sha256 != config_sha256
            {
                bail!("generation manifest identity differs; use a new generation name");
            }
            value
        } else {
            StoreManifest {
                format: "kalshi-archivist-sidecar-manifest".into(),
                version: 1,
                generation: cfg.generation.clone(),
                build_sha256: build_sha256.into(),
                config_sha256: config_sha256.into(),
                canonical_archive_root_read_only: cfg.canonical_archive_root.display().to_string(),
                created_ts_ms: now_ms(),
                updated_ts_ms: now_ms(),
                closed_chunks: Vec::new(),
                open_chunk: None,
            }
        };
        let mut recovered_files = Vec::new();
        let mut chunk_index = manifest.closed_chunks.len() as u64;
        let known_closed = manifest
            .closed_chunks
            .iter()
            .map(|entry| entry.file.clone())
            .collect::<BTreeSet<_>>();
        let mut orphan_closed = std::fs::read_dir(&chunks)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("gz"))
            .filter(|path| {
                path.file_name()
                    .map(|name| format!("chunks/{}", name.to_string_lossy()))
                    .is_some_and(|name| !known_closed.contains(&name))
            })
            .collect::<Vec<_>>();
        orphan_closed.sort();
        for path in orphan_closed {
            let recovered = inspect_closed_path(&path, true)?;
            recovered_files.push(format!(
                "{}:reconciled_orphan_closed_chunk",
                path.file_name().unwrap().to_string_lossy()
            ));
            manifest.closed_chunks.push(recovered);
            chunk_index += 1;
        }

        let mut abandoned_open = std::fs::read_dir(&chunks)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("open"))
            .collect::<Vec<_>>();
        abandoned_open.sort();
        for path in abandoned_open {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if !prepare_recovery_open(&root, &path)? {
                recovered_files.push(format!("{name}:quarantined_no_complete_lines"));
                continue;
            }
            let recovered = finalize_path(&chunks, &cfg.generation, &path, chunk_index, true)?;
            chunk_index += 1;
            recovered_files.push(format!("{name}:finalized_complete_lines"));
            manifest.closed_chunks.push(recovered);
        }

        let active_started_ms = now_ms();
        let active_name = format!(
            "{}_{}_{}.jsonl.open",
            cfg.generation,
            active_started_ms,
            std::process::id()
        );
        let active_path = chunks.join(&active_name);
        let active = OpenOptions::new()
            .create_new(true)
            .append(true)
            .read(true)
            .open(&active_path)?;
        manifest.open_chunk = Some(OpenChunk {
            file: format!("chunks/{active_name}"),
            created_ts_ms: active_started_ms,
            records: 0,
            last_flush_ts_ms: None,
        });
        manifest.updated_ts_ms = now_ms();
        write_manifest(&root, &manifest)?;
        Ok(Self {
            root,
            chunks,
            manifest,
            active_path,
            active,
            active_started_ms,
            active_records: 0,
            last_flush_ms: None,
            chunk_index,
            _lock: lock,
            recovered_files,
        })
    }

    pub fn append(&mut self, envelope: &Envelope) -> anyhow::Result<()> {
        serde_json::to_writer(&mut self.active, envelope)?;
        self.active.write_all(b"\n")?;
        self.active_records += 1;
        if let Some(open) = &mut self.manifest.open_chunk {
            open.records = self.active_records;
        }
        Ok(())
    }

    pub fn flush(&mut self) -> anyhow::Result<()> {
        self.active.flush()?;
        self.active.sync_data()?;
        self.last_flush_ms = Some(now_ms());
        if let Some(open) = &mut self.manifest.open_chunk {
            open.last_flush_ts_ms = self.last_flush_ms;
        }
        self.manifest.updated_ts_ms = now_ms();
        write_manifest(&self.root, &self.manifest)
    }

    pub fn maybe_rotate(&mut self, chunk_interval_s: u64) -> anyhow::Result<Option<ChunkEntry>> {
        if now_ms().saturating_sub(self.active_started_ms) < (chunk_interval_s as i64) * 1000 {
            return Ok(None);
        }
        self.rotate(false).map(Some)
    }

    pub fn rotate(&mut self, recovered: bool) -> anyhow::Result<ChunkEntry> {
        self.flush()?;
        let placeholder = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root.join("state").join("rotation.placeholder"))?;
        let old = std::mem::replace(&mut self.active, placeholder);
        drop(old);
        let entry = finalize_path(
            &self.chunks,
            &self.manifest.generation,
            &self.active_path,
            self.chunk_index,
            recovered,
        )?;
        self.chunk_index += 1;
        self.manifest.closed_chunks.push(entry.clone());

        self.active_started_ms = now_ms();
        self.active_records = 0;
        self.last_flush_ms = None;
        let active_name = format!(
            "{}_{}_{}.jsonl.open",
            self.manifest.generation,
            self.active_started_ms,
            std::process::id()
        );
        self.active_path = self.chunks.join(&active_name);
        self.active = OpenOptions::new()
            .create_new(true)
            .append(true)
            .read(true)
            .open(&self.active_path)?;
        self.manifest.open_chunk = Some(OpenChunk {
            file: format!("chunks/{active_name}"),
            created_ts_ms: self.active_started_ms,
            records: 0,
            last_flush_ts_ms: None,
        });
        self.manifest.updated_ts_ms = now_ms();
        write_manifest(&self.root, &self.manifest)?;
        Ok(entry)
    }

    pub fn finish(&mut self) -> anyhow::Result<Option<ChunkEntry>> {
        self.flush()?;
        if self.active_records == 0 {
            let placeholder = OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.root.join("state").join("finish.placeholder"))?;
            let old = std::mem::replace(&mut self.active, placeholder);
            drop(old);
            let _ = std::fs::remove_file(&self.active_path);
            self.manifest.open_chunk = None;
            self.manifest.updated_ts_ms = now_ms();
            write_manifest(&self.root, &self.manifest)?;
            return Ok(None);
        }
        let placeholder = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root.join("state").join("finish.placeholder"))?;
        let old = std::mem::replace(&mut self.active, placeholder);
        drop(old);
        let entry = finalize_path(
            &self.chunks,
            &self.manifest.generation,
            &self.active_path,
            self.chunk_index,
            false,
        )?;
        self.chunk_index += 1;
        self.manifest.closed_chunks.push(entry.clone());
        self.manifest.open_chunk = None;
        self.manifest.updated_ts_ms = now_ms();
        write_manifest(&self.root, &self.manifest)?;
        Ok(Some(entry))
    }

    pub fn manifest(&self) -> &StoreManifest {
        &self.manifest
    }

    pub fn open_age_ms(&self) -> i64 {
        now_ms().saturating_sub(self.active_started_ms)
    }

    pub fn last_receive_seq(&self) -> u64 {
        self.manifest
            .closed_chunks
            .iter()
            .filter_map(|chunk| chunk.max_receive_seq)
            .max()
            .unwrap_or(0)
    }

    pub fn recent_dedupe_keys(&self, limit: usize) -> anyhow::Result<Vec<String>> {
        let mut keys = Vec::with_capacity(limit.min(200_000));
        for chunk in self.manifest.closed_chunks.iter().rev() {
            let path = self.root.join(&chunk.file);
            let mut decoder = GzDecoder::new(File::open(path)?);
            let mut text = String::new();
            decoder.read_to_string(&mut text)?;
            for line in text.lines().rev() {
                if line.is_empty() {
                    continue;
                }
                let row: Envelope = serde_json::from_str(line)?;
                keys.push(row.dedupe_key);
                if keys.len() == limit {
                    return Ok(keys);
                }
            }
        }
        Ok(keys)
    }
}

fn finalize_path(
    chunks: &Path,
    generation: &str,
    open_path: &Path,
    chunk_index: u64,
    recovered: bool,
) -> anyhow::Result<ChunkEntry> {
    let metadata = scan_open(open_path)?;
    if metadata.records == 0 {
        std::fs::remove_file(open_path)?;
        bail!("refusing to finalize empty open chunk");
    }
    let end = metadata.end_arrival_ts_ms_exclusive.saturating_sub(1);
    let final_name = format!(
        "{}_{}_{:06}_{}_{}.jsonl.gz",
        generation,
        if recovered { "recovered" } else { "closed" },
        chunk_index,
        metadata.start_arrival_ts_ms_inclusive,
        end
    );
    let final_path = chunks.join(&final_name);
    let temp_path = chunks.join(format!("{final_name}.tmp"));
    if final_path.exists() || temp_path.exists() {
        bail!(
            "chunk finalization would overwrite {}",
            final_path.display()
        );
    }
    let input = File::open(open_path)?;
    let output = File::create(&temp_path)?;
    let mut encoder = GzEncoder::new(output, Compression::new(6));
    std::io::copy(&mut BufReader::new(input), &mut encoder)?;
    let output = encoder.finish()?;
    output.sync_all()?;
    std::fs::rename(&temp_path, &final_path)?;
    sync_dir(chunks)?;
    let bytes = std::fs::metadata(&final_path)?.len();
    let sha256 = hash_file(&final_path)?;
    std::fs::remove_file(open_path)?;
    Ok(ChunkEntry {
        file: format!("chunks/{final_name}"),
        sha256,
        bytes,
        records: metadata.records,
        min_receive_seq: metadata.min_receive_seq,
        max_receive_seq: metadata.max_receive_seq,
        start_arrival_ts_ms_inclusive: metadata.start_arrival_ts_ms_inclusive,
        end_arrival_ts_ms_exclusive: metadata.end_arrival_ts_ms_exclusive,
        min_source_event_ts_ms: metadata.min_source_event_ts_ms,
        max_source_event_ts_ms: metadata.max_source_event_ts_ms,
        schema_versions: metadata.schema_versions,
        record_counts: metadata.record_counts,
        sources: metadata.sources,
        recovered,
    })
}

fn prepare_recovery_open(root: &Path, path: &Path) -> anyhow::Result<bool> {
    let bytes = std::fs::read(path)?;
    let complete_len = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map(|index| index + 1)
        .unwrap_or(0);
    if complete_len < bytes.len() {
        let tails = root.join("state").join("recovery-tails");
        std::fs::create_dir_all(&tails)?;
        let tail = &bytes[complete_len..];
        let name = path.file_name().context("open chunk has no file name")?;
        let tail_path = tails.join(format!(
            "{}.{}.tail",
            name.to_string_lossy(),
            config::sha256(tail)
        ));
        let mut output = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tail_path)?;
        output.write_all(tail)?;
        output.sync_all()?;
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(complete_len as u64)?;
        file.sync_all()?;
    }
    if complete_len == 0 {
        let quarantine = root.join("state").join("quarantine");
        std::fs::create_dir_all(&quarantine)?;
        let name = path.file_name().context("open chunk has no file name")?;
        let destination = quarantine.join(format!(
            "{}.{}.empty",
            name.to_string_lossy(),
            config::sha256(&bytes)
        ));
        std::fs::rename(path, destination)?;
        return Ok(false);
    }
    Ok(true)
}

fn inspect_closed_path(path: &Path, recovered: bool) -> anyhow::Result<ChunkEntry> {
    let mut decoder = GzDecoder::new(File::open(path)?);
    let metadata = scan_reader(BufReader::new(&mut decoder), path)?;
    let file_name = path
        .file_name()
        .context("closed chunk has no file name")?
        .to_string_lossy();
    Ok(ChunkEntry {
        file: format!("chunks/{file_name}"),
        sha256: hash_file(path)?,
        bytes: std::fs::metadata(path)?.len(),
        records: metadata.records,
        min_receive_seq: metadata.min_receive_seq,
        max_receive_seq: metadata.max_receive_seq,
        start_arrival_ts_ms_inclusive: metadata.start_arrival_ts_ms_inclusive,
        end_arrival_ts_ms_exclusive: metadata.end_arrival_ts_ms_exclusive,
        min_source_event_ts_ms: metadata.min_source_event_ts_ms,
        max_source_event_ts_ms: metadata.max_source_event_ts_ms,
        schema_versions: metadata.schema_versions,
        record_counts: metadata.record_counts,
        sources: metadata.sources,
        recovered,
    })
}

struct Scan {
    records: u64,
    min_receive_seq: Option<u64>,
    max_receive_seq: Option<u64>,
    start_arrival_ts_ms_inclusive: i64,
    end_arrival_ts_ms_exclusive: i64,
    min_source_event_ts_ms: Option<i64>,
    max_source_event_ts_ms: Option<i64>,
    schema_versions: Vec<u32>,
    record_counts: BTreeMap<String, u64>,
    sources: Vec<String>,
}

fn scan_open(path: &Path) -> anyhow::Result<Scan> {
    scan_reader(BufReader::new(File::open(path)?), path)
}

fn scan_reader<R: BufRead>(input: R, path: &Path) -> anyhow::Result<Scan> {
    let mut records = 0_u64;
    let mut min_receive_seq = None;
    let mut max_receive_seq = None;
    let mut min_arrival = None;
    let mut max_arrival = None;
    let mut min_source = None;
    let mut max_source = None;
    let mut schemas = BTreeSet::new();
    let mut counts = BTreeMap::new();
    let mut sources = BTreeSet::new();
    for (line_no, line) in input.lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let envelope: Envelope = serde_json::from_str(&line).with_context(|| {
            format!(
                "invalid complete line {} in {}",
                line_no + 1,
                path.display()
            )
        })?;
        records += 1;
        min_receive_seq = Some(min_receive_seq.map_or(envelope.receive_seq, |old: u64| {
            old.min(envelope.receive_seq)
        }));
        max_receive_seq = Some(max_receive_seq.map_or(envelope.receive_seq, |old: u64| {
            old.max(envelope.receive_seq)
        }));
        min_arrival = Some(min_arrival.map_or(envelope.arrival_ts_ms, |old: i64| {
            old.min(envelope.arrival_ts_ms)
        }));
        max_arrival = Some(max_arrival.map_or(envelope.arrival_ts_ms, |old: i64| {
            old.max(envelope.arrival_ts_ms)
        }));
        if let Some(value) = envelope.source_event_ts_ms {
            min_source = Some(min_source.map_or(value, |old: i64| old.min(value)));
            max_source = Some(max_source.map_or(value, |old: i64| old.max(value)));
        }
        schemas.insert(envelope.schema_version);
        *counts.entry(envelope.record_type).or_default() += 1;
        sources.insert(envelope.source);
    }
    Ok(Scan {
        records,
        min_receive_seq,
        max_receive_seq,
        start_arrival_ts_ms_inclusive: min_arrival.unwrap_or(0),
        end_arrival_ts_ms_exclusive: max_arrival.unwrap_or(0).saturating_add(1),
        min_source_event_ts_ms: min_source,
        max_source_event_ts_ms: max_source,
        schema_versions: schemas.into_iter().collect(),
        record_counts: counts,
        sources: sources.into_iter().collect(),
    })
}

fn write_manifest(root: &Path, manifest: &StoreManifest) -> anyhow::Result<()> {
    let path = root.join("manifest.json");
    let temp = root.join(format!(".manifest.{}.tmp", std::process::id()));
    let mut file = File::create(&temp)?;
    serde_json::to_writer_pretty(&mut file, manifest)?;
    file.write_all(b"\n")?;
    file.flush()?;
    file.sync_all()?;
    std::fs::rename(&temp, &path)?;
    sync_dir(root)
}

fn sync_dir(path: &Path) -> anyhow::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        let directory = OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        if let Err(error) = directory.sync_all() {
            // Windows filesystems commonly reject FlushFileBuffers for directory
            // handles. Every file is synced before its atomic rename; the directory
            // flush remains best-effort on this platform.
            if error.kind() != std::io::ErrorKind::PermissionDenied {
                return Err(error.into());
            }
        }
    }
    #[cfg(not(windows))]
    File::open(path)?.sync_all()?;
    Ok(())
}

pub fn hash_file(path: &Path) -> anyhow::Result<String> {
    let mut file = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hash.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ExportManifest {
    pub format: String,
    pub version: u32,
    pub generated_ts_ms: i64,
    pub mode: String,
    pub source_generation: String,
    pub source_manifest_sha256: String,
    pub previous_export_manifest_sha256: Option<String>,
    pub coverage_arrival_ts_ms_inclusive: Option<i64>,
    pub coverage_arrival_ts_ms_exclusive: Option<i64>,
    pub schema_versions: Vec<u32>,
    pub record_count: u64,
    pub record_counts: BTreeMap<String, u64>,
    pub source_coverage: Vec<String>,
    pub gaps: u64,
    pub build_sha256: String,
    pub config_sha256: String,
    pub row_index_sha256: String,
    pub included_chunks: Vec<ChunkEntry>,
    #[serde(default)]
    pub source_chunks_seen: Vec<String>,
}

pub fn export(
    cfg: &Config,
    destination: &Path,
    previous: Option<&Path>,
) -> anyhow::Result<ExportManifest> {
    if destination.exists() {
        bail!(
            "export destination already exists: {}",
            destination.display()
        );
    }
    let root = cfg.generation_root();
    let source_manifest_path = root.join("manifest.json");
    let source_manifest_bytes = std::fs::read(&source_manifest_path)?;
    let source: StoreManifest = serde_json::from_slice(&source_manifest_bytes)?;
    let previous_export = match previous {
        Some(path) => Some((
            serde_json::from_slice::<ExportManifest>(&std::fs::read(path)?)?,
            hash_file(path)?,
        )),
        None => None,
    };
    let prior_hashes: BTreeSet<String> = previous_export
        .as_ref()
        .map(|(manifest, _)| {
            if manifest.source_chunks_seen.is_empty() {
                manifest
                    .included_chunks
                    .iter()
                    .map(|chunk| chunk.sha256.clone())
                    .collect()
            } else {
                manifest.source_chunks_seen.iter().cloned().collect()
            }
        })
        .unwrap_or_default();
    let selected: Vec<ChunkEntry> = source
        .closed_chunks
        .iter()
        .filter(|chunk| !prior_hashes.contains(&chunk.sha256))
        .cloned()
        .collect();

    std::fs::create_dir_all(destination.join("chunks"))?;
    let index_path = destination.join("row-index.jsonl.gz");
    let index_file = File::create(&index_path)?;
    let mut index = GzEncoder::new(index_file, Compression::new(6));
    let mut export_seq = 0_u64;
    for chunk in &selected {
        let source_path = root.join(&chunk.file);
        if hash_file(&source_path)? != chunk.sha256 {
            bail!("source chunk hash mismatch: {}", source_path.display());
        }
        let name = Path::new(&chunk.file)
            .file_name()
            .context("chunk has no file name")?;
        let copied = destination.join("chunks").join(name);
        std::fs::copy(&source_path, &copied)?;
        if hash_file(&copied)? != chunk.sha256 {
            bail!("copied chunk hash mismatch: {}", copied.display());
        }
        let mut decoder = GzDecoder::new(File::open(&source_path)?);
        let mut text = String::new();
        decoder.read_to_string(&mut text)?;
        for (line_index, line) in text.lines().enumerate() {
            if line.is_empty() {
                continue;
            }
            let row: Envelope = serde_json::from_str(line)?;
            export_seq += 1;
            serde_json::to_writer(
                &mut index,
                &serde_json::json!({
                    "export_seq":export_seq,
                    "source_file":chunk.file,
                    "source_line":line_index + 1,
                    "record_type":row.record_type,
                    "market_ticker":row.identity.market_ticker,
                    "source_event_ts_ms":row.source_event_ts_ms,
                    "arrival_ts_ms":row.arrival_ts_ms,
                    "payload_sha256":row.payload_sha256
                }),
            )?;
            index.write_all(b"\n")?;
        }
    }
    let index_file = index.finish()?;
    index_file.sync_all()?;
    let row_index_sha256 = hash_file(&index_path)?;

    let mut record_counts = BTreeMap::new();
    let mut schemas = BTreeSet::new();
    let mut sources = BTreeSet::new();
    let mut records = 0_u64;
    let mut gaps = 0_u64;
    for chunk in &selected {
        records += chunk.records;
        schemas.extend(&chunk.schema_versions);
        sources.extend(chunk.sources.iter().cloned());
        for (kind, count) in &chunk.record_counts {
            *record_counts.entry(kind.clone()).or_default() += count;
            if kind == "gap_begin" {
                gaps += count;
            }
        }
    }
    let mut source_chunks_seen = prior_hashes;
    source_chunks_seen.extend(selected.iter().map(|chunk| chunk.sha256.clone()));
    let export_manifest = ExportManifest {
        format: "kalshi-archivist-sidecar-export".into(),
        version: 1,
        generated_ts_ms: now_ms(),
        mode: if previous.is_some() {
            "incremental".into()
        } else {
            "full".into()
        },
        source_generation: source.generation,
        source_manifest_sha256: config::sha256(&source_manifest_bytes),
        previous_export_manifest_sha256: previous_export.map(|(_, hash)| hash),
        coverage_arrival_ts_ms_inclusive: selected
            .iter()
            .map(|chunk| chunk.start_arrival_ts_ms_inclusive)
            .min(),
        coverage_arrival_ts_ms_exclusive: selected
            .iter()
            .map(|chunk| chunk.end_arrival_ts_ms_exclusive)
            .max(),
        schema_versions: schemas.into_iter().collect(),
        record_count: records,
        record_counts,
        source_coverage: sources.into_iter().collect(),
        gaps,
        build_sha256: source.build_sha256,
        config_sha256: source.config_sha256,
        row_index_sha256,
        included_chunks: selected,
        source_chunks_seen: source_chunks_seen.into_iter().collect(),
    };
    let manifest_path = destination.join("export-manifest.json");
    let mut manifest_file = File::create(&manifest_path)?;
    serde_json::to_writer_pretty(&mut manifest_file, &export_manifest)?;
    manifest_file.write_all(b"\n")?;
    manifest_file.sync_all()?;
    Ok(export_manifest)
}

pub fn verify_store(cfg: &Config) -> anyhow::Result<(usize, u64)> {
    let root = cfg.generation_root();
    let manifest: StoreManifest =
        serde_json::from_slice(&std::fs::read(root.join("manifest.json"))?)?;
    let mut records = 0_u64;
    for chunk in &manifest.closed_chunks {
        let path = root.join(&chunk.file);
        if hash_file(&path)? != chunk.sha256 {
            bail!("chunk hash mismatch: {}", path.display());
        }
        let mut decoder = GzDecoder::new(File::open(&path)?);
        let mut text = String::new();
        decoder.read_to_string(&mut text)?;
        let mut count = 0_u64;
        for line in text.lines() {
            let row: Envelope = serde_json::from_str(line)?;
            if row.schema_version != SCHEMA_VERSION {
                bail!("unsupported schema version in {}", path.display());
            }
            count += 1;
        }
        if count != chunk.records {
            bail!("record-count mismatch in {}", path.display());
        }
        records += count;
    }
    Ok((manifest.closed_chunks.len(), records))
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{CollectorIdentity, Identity, SourceRecord};

    fn temp_config(name: &str) -> Config {
        let mut cfg: Config = toml::from_str(include_str!("../config.toml")).unwrap();
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-temp");
        cfg.archive_root = test_root.join(format!("{name}-{}-{}", std::process::id(), now_ms()));
        cfg.canonical_archive_root = test_root.join("canonical-never-written");
        cfg.generation = "test-generation".into();
        cfg
    }

    fn envelope(seq: u64, key: &str) -> Envelope {
        Envelope::from_source(
            seq,
            CollectorIdentity {
                generation: "test-generation".into(),
                build_sha256: "b".repeat(64),
                config_sha256: "c".repeat(64),
            },
            SourceRecord {
                record_type: "test".into(),
                source: "fixture".into(),
                connection_session_id: "session".into(),
                source_event_ts_ms: Some(100),
                arrival_ts_ms: 101 + seq as i64,
                source_sequence: Some(seq.to_string()),
                source_sequence_scope: Some("fixture".into()),
                identity: Identity::default(),
                dedupe_key: key.into(),
                payload: serde_json::json!({"seq":seq}),
            },
        )
        .unwrap()
    }

    #[test]
    fn finalized_chunks_are_atomic_hashed_and_exportable() {
        let cfg = temp_config("sidecar-store");
        let mut store = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        store.append(&envelope(1, "one")).unwrap();
        store.append(&envelope(2, "two")).unwrap();
        let chunk = store.rotate(false).unwrap();
        assert_eq!(chunk.records, 2);
        assert!(!cfg
            .generation_root()
            .join(&chunk.file)
            .with_extension("tmp")
            .exists());
        let destination = cfg.archive_root.join("export");
        let manifest = export(&cfg, &destination, None).unwrap();
        assert_eq!(manifest.record_count, 2);
        assert_eq!(verify_store(&cfg).unwrap(), (1, 2));
        drop(store);
        let _ = std::fs::remove_dir_all(cfg.archive_root);
    }

    #[test]
    fn abandoned_open_chunk_is_recovered_without_overwrite() {
        let cfg = temp_config("sidecar-recovery");
        let root = cfg.generation_root();
        let chunks = root.join("chunks");
        std::fs::create_dir_all(&chunks).unwrap();
        let path = chunks.join("abandoned.jsonl.open");
        let mut file = File::create(&path).unwrap();
        serde_json::to_writer(&mut file, &envelope(1, "one")).unwrap();
        writeln!(file).unwrap();
        drop(file);
        let store = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        assert_eq!(
            store.recovered_files,
            vec!["abandoned.jsonl.open:finalized_complete_lines"]
        );
        assert_eq!(store.manifest.closed_chunks.len(), 1);
        assert!(store.manifest.closed_chunks[0].recovered);
        drop(store);
        let _ = std::fs::remove_dir_all(cfg.archive_root);
    }

    #[test]
    fn restart_preserves_partial_tail_and_recovers_only_complete_rows() {
        let cfg = temp_config("sidecar-partial-recovery");
        let root = cfg.generation_root();
        let chunks = root.join("chunks");
        std::fs::create_dir_all(&chunks).unwrap();
        let path = chunks.join("partial.jsonl.open");
        let mut file = File::create(&path).unwrap();
        serde_json::to_writer(&mut file, &envelope(1, "one")).unwrap();
        file.write_all(b"\n{\"partial\":").unwrap();
        drop(file);

        let store = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        assert_eq!(store.manifest.closed_chunks.len(), 1);
        assert_eq!(store.manifest.closed_chunks[0].records, 1);
        assert!(root
            .join("state")
            .join("recovery-tails")
            .read_dir()
            .unwrap()
            .next()
            .is_some());
        drop(store);
        let _ = std::fs::remove_dir_all(cfg.archive_root);
    }

    #[test]
    fn restart_reconciles_closed_chunk_missing_from_manifest() {
        let cfg = temp_config("sidecar-orphan-recovery");
        let root = cfg.generation_root();
        let chunks = root.join("chunks");
        std::fs::create_dir_all(&chunks).unwrap();
        let path = chunks.join("orphan.jsonl.gz");
        let file = File::create(&path).unwrap();
        let mut encoder = GzEncoder::new(file, Compression::new(6));
        serde_json::to_writer(&mut encoder, &envelope(1, "one")).unwrap();
        encoder.write_all(b"\n").unwrap();
        encoder.finish().unwrap();

        let store = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        assert_eq!(store.manifest.closed_chunks.len(), 1);
        assert_eq!(
            store.manifest.closed_chunks[0].file,
            "chunks/orphan.jsonl.gz"
        );
        assert!(store.manifest.closed_chunks[0].recovered);
        drop(store);
        let _ = std::fs::remove_dir_all(cfg.archive_root);
    }

    #[test]
    fn incremental_exports_carry_a_cumulative_chunk_cursor() {
        let cfg = temp_config("sidecar-incremental");
        let mut store = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        store.append(&envelope(1, "one")).unwrap();
        store.rotate(false).unwrap();
        let full_path = cfg.archive_root.join("full");
        let full = export(&cfg, &full_path, None).unwrap();
        assert_eq!(full.source_chunks_seen.len(), 1);

        store.append(&envelope(2, "two")).unwrap();
        store.rotate(false).unwrap();
        let incremental_one_path = cfg.archive_root.join("incremental-one");
        let incremental_one = export(
            &cfg,
            &incremental_one_path,
            Some(&full_path.join("export-manifest.json")),
        )
        .unwrap();
        assert_eq!(incremental_one.record_count, 1);
        assert_eq!(incremental_one.source_chunks_seen.len(), 2);

        store.append(&envelope(3, "three")).unwrap();
        store.rotate(false).unwrap();
        let incremental_two_path = cfg.archive_root.join("incremental-two");
        let incremental_two = export(
            &cfg,
            &incremental_two_path,
            Some(&incremental_one_path.join("export-manifest.json")),
        )
        .unwrap();
        assert_eq!(incremental_two.record_count, 1);
        assert_eq!(incremental_two.included_chunks.len(), 1);
        assert_eq!(incremental_two.source_chunks_seen.len(), 3);
        drop(store);
        let _ = std::fs::remove_dir_all(cfg.archive_root);
    }

    #[test]
    fn restart_resumes_after_the_highest_durable_receive_sequence() {
        let cfg = temp_config("sidecar-sequence-resume");
        let mut store = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        store.append(&envelope(41, "forty-one")).unwrap();
        store.finish().unwrap();
        drop(store);

        let reopened = Store::open(&cfg, &"b".repeat(64), &"c".repeat(64)).unwrap();
        assert_eq!(reopened.last_receive_seq(), 41);
        assert_eq!(reopened.recent_dedupe_keys(1).unwrap(), ["forty-one"]);
        drop(reopened);
        let _ = std::fs::remove_dir_all(cfg.archive_root);
    }
}
