//! The recorder core: compact records, change-only gating, daily gzip files,
//! disk guards. Design goals, in order: (1) never lie, (2) never fill the disk,
//! (3) stay readable two months from now with zero context.
//!
//! Storage format — one directory per UTC day, one gzip'd JSONL per asset:
//!   data/2026-07-21/BTC.jsonl.gz     (concatenated gzip members — `zcat` reads it)
//!   data/2026-07-21/summary.json     (written at rotation; start here)
//!   data/SCHEMA.md                   (written once; documents every record type)
//!
//! Record vocabulary (short keys, self-describing in SCHEMA.md):
//!   {"t":"s",...}  spot tick (change-only)      {"t":"b",...}  book top (change-only)
//!   {"t":"w",...}  window open (ticker, K)      {"t":"r",...}  settlement result
//!   {"t":"l",...}  hourly ladder snapshot       {"t":"c",...}  checkpoint at τ∈{600,300,180,120,60}
//! Rough budget: ~5–15 MB/day compressed across 7 assets — a couple GB per year.

use crate::types::{BookTop, LadderPoint};
use chrono::{DateTime, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;
use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};

pub const SCHEMA_MD: &str = r#"# kalshi-archivist data schema (v1)

One directory per UTC day; one `{ASSET}.jsonl.gz` per asset (concatenated gzip
members — read with `zcat` / `gzip -dc` / any multi-member-aware reader), plus
`summary.json` per day. All timestamps are unix milliseconds UTC ("ts").
All prices on Kalshi books are integer cents. Spot prices are floats (USD).

| t | meaning | fields |
|---|---------|--------|
| s | spot trade tick (recorded on change) | a=asset, p=price |
| b | Kalshi book top (recorded on change) | a, yb=yes_bid, ya=yes_ask, ybq/yaq=top sizes |
| w | 15m window discovered | a, k=ticker, K=reference/strike, o=open_ms, c=close_ms |
| r | settlement result | a, k=ticker, y=1 if YES won else 0 (null if unresolved) |
| l | hourly ladder snapshot | a, c=close_ms, pts=[[strike,yes_bid,yes_ask],...] |
| c | checkpoint (standard snapshot) | a, k, tau=seconds-to-close, K, yb, ya, spot |

Checkpoints fire once per window at tau ≈ 600/300/180/120/60s — they exist so a
model's calibration can be scored later without replaying every tick.
"#;

/// Change-only gate for book tops (thin books are mostly silent — that's the win).
#[derive(Default)]
pub struct DeltaGate {
    last: Option<(Option<i64>, Option<i64>, i64, i64)>,
}

impl DeltaGate {
    pub fn changed(&mut self, b: &BookTop) -> bool {
        let sig = (b.yes_bid, b.yes_ask, b.yes_bid_qty, b.yes_ask_qty);
        if self.last.as_ref() == Some(&sig) {
            false
        } else {
            self.last = Some(sig);
            true
        }
    }
}

/// Change-only gate for spot (records every price change; skips exact repeats).
#[derive(Default)]
pub struct SpotGate {
    last: Option<f64>,
}

impl SpotGate {
    pub fn changed(&mut self, price: f64) -> bool {
        if self.last == Some(price) {
            false
        } else {
            self.last = Some(price);
            true
        }
    }
}

pub fn rec_spot(ts: DateTime<Utc>, asset: &str, price: f64) -> String {
    format!(r#"{{"t":"s","ts":{},"a":"{}","p":{}}}"#, ts.timestamp_millis(), asset, price)
}

pub fn rec_book(ts: DateTime<Utc>, asset: &str, b: &BookTop) -> String {
    serde_json::json!({"t":"b","ts":ts.timestamp_millis(),"a":asset,
        "yb":b.yes_bid,"ya":b.yes_ask,"ybq":b.yes_bid_qty,"yaq":b.yes_ask_qty})
    .to_string()
}

pub fn rec_window(ts: DateTime<Utc>, asset: &str, ticker: &str, strike: f64, open: DateTime<Utc>, close: DateTime<Utc>) -> String {
    serde_json::json!({"t":"w","ts":ts.timestamp_millis(),"a":asset,"k":ticker,"K":strike,
        "o":open.timestamp_millis(),"c":close.timestamp_millis()})
    .to_string()
}

pub fn rec_result(ts: DateTime<Utc>, asset: &str, ticker: &str, yes_won: Option<bool>) -> String {
    serde_json::json!({"t":"r","ts":ts.timestamp_millis(),"a":asset,"k":ticker,
        "y":yes_won.map(|b| if b {1} else {0})})
    .to_string()
}

pub fn rec_ladder(ts: DateTime<Utc>, asset: &str, close: DateTime<Utc>, pts: &[LadderPoint]) -> String {
    let compact: Vec<serde_json::Value> = pts
        .iter()
        .map(|p| serde_json::json!([p.strike, p.yes_bid, p.yes_ask]))
        .collect();
    serde_json::json!({"t":"l","ts":ts.timestamp_millis(),"a":asset,"c":close.timestamp_millis(),"pts":compact}).to_string()
}

pub fn rec_checkpoint(ts: DateTime<Utc>, asset: &str, ticker: &str, tau_s: i64, strike: f64, b: &BookTop, spot: Option<f64>) -> String {
    serde_json::json!({"t":"c","ts":ts.timestamp_millis(),"a":asset,"k":ticker,"tau":tau_s,"K":strike,
        "yb":b.yes_bid,"ya":b.yes_ask,"spot":spot})
    .to_string()
}

/// The standard checkpoint taus. Returns which checkpoint (if any) `tau` just
/// crossed, given the previously-fired one — each fires exactly once per window.
pub fn checkpoint_due(tau_s: i64, already_fired_below: i64) -> Option<i64> {
    const TAUS: [i64; 5] = [600, 300, 180, 120, 60];
    TAUS.iter().copied().find(|&t| tau_s <= t && t < already_fired_below)
}

/// Buffered day writer: per-asset buffers, gzip-member append on flush,
/// UTC-day rotation. Crash-safety: at most `flush_interval` of data is lost,
/// and previously flushed members remain valid gzip.
pub struct DayWriter {
    root: PathBuf,
    pub day: String,
    buffers: BTreeMap<String, String>,
}

impl DayWriter {
    pub fn new(root: &str, now: DateTime<Utc>) -> Self {
        let w = Self { root: PathBuf::from(root), day: now.format("%Y-%m-%d").to_string(), buffers: BTreeMap::new() };
        let _ = std::fs::create_dir_all(w.day_dir());
        let schema = w.root.join("SCHEMA.md");
        if !schema.exists() {
            let _ = std::fs::write(schema, SCHEMA_MD);
        }
        w
    }

    pub fn day_dir(&self) -> PathBuf {
        self.root.join(&self.day)
    }

    pub fn push(&mut self, asset: &str, line: String) {
        let buf = self.buffers.entry(asset.to_string()).or_default();
        buf.push_str(&line);
        buf.push('\n');
    }

    /// Compress each non-empty buffer as ONE gzip member appended to the day file.
    pub fn flush(&mut self) -> anyhow::Result<usize> {
        let mut wrote = 0;
        let dir = self.day_dir();
        std::fs::create_dir_all(&dir)?;
        for (asset, buf) in self.buffers.iter_mut() {
            if buf.is_empty() {
                continue;
            }
            let path = dir.join(format!("{asset}.jsonl.gz"));
            let f = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
            let mut enc = GzEncoder::new(f, Compression::new(6));
            enc.write_all(buf.as_bytes())?;
            enc.finish()?;
            wrote += buf.len();
            buf.clear();
        }
        Ok(wrote)
    }

    /// Rotate at UTC midnight. Returns the just-closed day's dir for summarizing.
    pub fn maybe_rotate(&mut self, now: DateTime<Utc>) -> anyhow::Result<Option<PathBuf>> {
        let today = now.format("%Y-%m-%d").to_string();
        if today == self.day {
            return Ok(None);
        }
        self.flush()?;
        let closed = self.day_dir();
        self.day = today;
        std::fs::create_dir_all(self.day_dir())?;
        Ok(Some(closed))
    }
}

/// Disk guards: refuse to write when free space is low or the archive is huge.
pub fn disk_ok(root: &Path, min_free_bytes: u64, max_data_bytes: u64) -> Result<(), String> {
    if let Ok(free) = fs2::available_space(root.parent().unwrap_or(root)) {
        if free < min_free_bytes {
            return Err(format!("free space {:.1} GB below floor", free as f64 / 1e9));
        }
    }
    let size = dir_size(root);
    if size > max_data_bytes {
        return Err(format!("archive {:.1} GB over cap", size as f64 / 1e9));
    }
    Ok(())
}

pub fn dir_size(p: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = std::fs::read_dir(p) {
        for e in entries.flatten() {
            let path = e.path();
            if path.is_dir() {
                total += dir_size(&path);
            } else if let Ok(m) = e.metadata() {
                total += m.len();
            }
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::MultiGzDecoder;
    use std::io::Read;

    #[test]
    fn delta_gates_suppress_repeats() {
        let mut g = DeltaGate::default();
        let b = BookTop { yes_bid: Some(50), yes_ask: Some(52), yes_bid_qty: 10, yes_ask_qty: 8, ts: None };
        assert!(g.changed(&b));
        assert!(!g.changed(&b));
        let mut b2 = b.clone();
        b2.yes_ask_qty = 7;
        assert!(g.changed(&b2));
        let mut s = SpotGate::default();
        assert!(s.changed(100.0));
        assert!(!s.changed(100.0));
        assert!(s.changed(100.5));
    }

    #[test]
    fn multi_member_gzip_roundtrips() {
        let dir = std::env::temp_dir().join(format!("arch_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let now = Utc::now();
        let mut w = DayWriter::new(dir.to_str().unwrap(), now);
        w.push("BTC", rec_spot(now, "BTC", 100000.5));
        w.flush().unwrap();
        w.push("BTC", rec_spot(now, "BTC", 100001.0)); // second flush = second gzip member
        w.flush().unwrap();
        let path = w.day_dir().join("BTC.jsonl.gz");
        let mut out = String::new();
        MultiGzDecoder::new(std::fs::File::open(path).unwrap()).read_to_string(&mut out).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains(r#""t":"s""#) && lines[0].contains("100000.5"));
        assert!(lines[1].contains("100001"));
        // schema written once at root
        assert!(dir.join("SCHEMA.md").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rotation_closes_the_old_day() {
        let dir = std::env::temp_dir().join(format!("arch_rot_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let d1 = "2026-07-20T23:59:00Z".parse::<DateTime<Utc>>().unwrap();
        let d2 = "2026-07-21T00:00:05Z".parse::<DateTime<Utc>>().unwrap();
        let mut w = DayWriter::new(dir.to_str().unwrap(), d1);
        w.push("ETH", rec_spot(d1, "ETH", 4000.0));
        assert!(w.maybe_rotate(d1).unwrap().is_none());
        let closed = w.maybe_rotate(d2).unwrap().expect("rotated");
        assert!(closed.ends_with("2026-07-20"));
        assert_eq!(w.day, "2026-07-21");
        assert!(closed.join("ETH.jsonl.gz").exists()); // pre-rotation data flushed
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn checkpoints_fire_once_each_in_order() {
        let mut fired_below = i64::MAX;
        let mut hits = Vec::new();
        for tau in (0..=900).rev() {
            if let Some(t) = checkpoint_due(tau, fired_below) {
                hits.push(t);
                fired_below = t;
            }
        }
        assert_eq!(hits, vec![600, 300, 180, 120, 60]);
    }

    #[test]
    fn disk_guard_math() {
        let dir = std::env::temp_dir().join(format!("arch_disk_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("x.bin"), vec![0u8; 10_000]).unwrap();
        assert!(dir_size(&dir) >= 10_000);
        // absurd cap: 1 byte max -> must refuse
        assert!(disk_ok(&dir, 0, 1).is_err());
        // generous caps -> ok (free-space check passes on any healthy machine)
        assert!(disk_ok(&dir, 1, u64::MAX).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
