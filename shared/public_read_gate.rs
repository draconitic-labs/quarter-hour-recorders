//! Cross-process pacing for Kalshi's public REST read budget.
//!
//! Every recorder must use the same path and state format. The API is
//! intentionally independent of HTTP so sibling crates can include this one
//! canonical module and wrap each public GET at its own boundary.

use anyhow::Context;
use fs2::FileExt;
use std::{
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};
use tokio::sync::Mutex;

/// The file every recorder on this computer shares to pace its requests.
pub const SHARED_PUBLIC_READ_GATE_PATH: &str =
    "/tmp/quarter-hour-public-read-gate-v1.lock";
/// Two reads a second. At one every 125 ms, fourteen discovery reads at once
/// still drew a 429.
pub const PUBLIC_READ_SPACING: std::time::Duration = std::time::Duration::from_millis(500);
const MAX_SHARED_GATE_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
const SHARED_BACKOFF_BASE: std::time::Duration = std::time::Duration::from_secs(1);
const SHARED_BACKOFF_RESET_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Debug)]
pub struct PublicReadGate {
    local: Mutex<()>,
    path: PathBuf,
}

impl PublicReadGate {
    pub fn new(path: PathBuf) -> Self {
        Self {
            local: Mutex::new(()),
            path,
        }
    }

    /// Reserve one default-cost public GET slot. File/lock failures fail closed.
    pub async fn acquire(&self) -> anyhow::Result<()> {
        self.refuse_production_path_in_tests()?;
        let _local = self.local.lock().await;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || pace_shared_read_file(&path))
            .await
            .context("join shared Kalshi read-rate gate")??;
        Ok(())
    }

    /// Publish a 429 to all participating processes. `server_delay` should be
    /// Retry-After when present or one second when the header is absent.
    pub async fn defer_429(&self, server_delay: std::time::Duration) -> anyhow::Result<()> {
        self.refuse_production_path_in_tests()?;
        let _local = self.local.lock().await;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || defer_shared_read_file(&path, server_delay))
            .await
            .context("join shared Kalshi 429 cooldown")??;
        Ok(())
    }

    #[cfg(test)]
    fn refuse_production_path_in_tests(&self) -> anyhow::Result<()> {
        if self.path == Path::new(SHARED_PUBLIC_READ_GATE_PATH) {
            anyhow::bail!("tests must inject a temporary public-read gate path");
        }
        Ok(())
    }

    #[cfg(not(test))]
    fn refuse_production_path_in_tests(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

pub fn shared() -> Arc<PublicReadGate> {
    static GATE: OnceLock<Arc<PublicReadGate>> = OnceLock::new();
    Arc::clone(GATE.get_or_init(|| {
        Arc::new(PublicReadGate::new(PathBuf::from(
            SHARED_PUBLIC_READ_GATE_PATH,
        )))
    }))
}

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(std::time::Duration::ZERO)
        .as_millis()
        .min(u64::MAX as u128) as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SharedGateState {
    deadline_ms: u64,
    next_backoff_ms: u64,
    last_429_ms: u64,
}

impl SharedGateState {
    fn conservative_repair(now_ms: u64) -> Self {
        Self {
            deadline_ms: now_ms.saturating_add(PUBLIC_READ_SPACING.as_millis() as u64),
            next_backoff_ms: SHARED_BACKOFF_BASE.as_millis() as u64,
            last_429_ms: 0,
        }
    }

    fn defer_for_429(&mut self, now_ms: u64, server_delay: std::time::Duration) {
        let reset_ms = SHARED_BACKOFF_RESET_AFTER.as_millis() as u64;
        let quiet = self.last_429_ms == 0 || now_ms.saturating_sub(self.last_429_ms) >= reset_ms;
        let exponential_ms = if quiet {
            SHARED_BACKOFF_BASE.as_millis() as u64
        } else {
            self.next_backoff_ms
                .max(SHARED_BACKOFF_BASE.as_millis() as u64)
        };
        let bounded_ms = (server_delay.as_millis() as u64)
            .max(exponential_ms)
            .min(MAX_SHARED_GATE_WAIT.as_millis() as u64);
        self.deadline_ms = self.deadline_ms.max(now_ms.saturating_add(bounded_ms));
        self.next_backoff_ms = bounded_ms
            .saturating_mul(2)
            .min(MAX_SHARED_GATE_WAIT.as_millis() as u64);
        self.last_429_ms = now_ms;
    }

    fn reset_backoff_if_quiet(&mut self, now_ms: u64) {
        if self.last_429_ms != 0
            && now_ms.saturating_sub(self.last_429_ms)
                >= SHARED_BACKOFF_RESET_AFTER.as_millis() as u64
        {
            self.next_backoff_ms = SHARED_BACKOFF_BASE.as_millis() as u64;
            self.last_429_ms = 0;
        }
    }
}

fn read_gate_state(file: &mut std::fs::File, now_ms: u64) -> std::io::Result<SharedGateState> {
    file.seek(SeekFrom::Start(0))?;
    let mut value = String::new();
    file.read_to_string(&mut value)?;
    let fields: Vec<&str> = value.split_whitespace().collect();
    let parsed = match fields.as_slice() {
        // Backward-compatible migration from the original single-deadline file.
        [legacy] => legacy
            .parse::<u64>()
            .ok()
            .map(|deadline_ms| SharedGateState {
                deadline_ms,
                next_backoff_ms: SHARED_BACKOFF_BASE.as_millis() as u64,
                last_429_ms: 0,
            }),
        ["v2", deadline, next_backoff, last_429] => match (
            deadline.parse::<u64>(),
            next_backoff.parse::<u64>(),
            last_429.parse::<u64>(),
        ) {
            (Ok(deadline_ms), Ok(next_backoff_ms), Ok(last_429_ms)) => Some(SharedGateState {
                deadline_ms,
                next_backoff_ms,
                last_429_ms,
            }),
            _ => None,
        },
        _ => None,
    };
    // Empty, partial, and malformed writes all wait one interval and self-heal;
    // a crash after truncate can never grant an immediate request.
    Ok(parsed.unwrap_or_else(|| SharedGateState::conservative_repair(now_ms)))
}

fn write_gate_state(file: &mut std::fs::File, state: SharedGateState) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(0))?;
    file.set_len(0)?;
    writeln!(
        file,
        "v2 {} {} {}",
        state.deadline_ms, state.next_backoff_ms, state.last_429_ms
    )?;
    file.flush()
}

fn open_shared_gate(path: &Path) -> std::io::Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
}

fn pace_shared_read_file(path: &Path) -> std::io::Result<()> {
    let mut file = open_shared_gate(path)?;
    file.lock_exclusive()?;
    let result = (|| {
        let now_ms = unix_millis();
        let mut state = read_gate_state(&mut file, now_ms)?;
        let wait_ms = state
            .deadline_ms
            .saturating_sub(now_ms)
            .min(MAX_SHARED_GATE_WAIT.as_millis() as u64);
        if wait_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(wait_ms));
        }
        let issued_ms = unix_millis();
        state.reset_backoff_if_quiet(issued_ms);
        state.deadline_ms = issued_ms.saturating_add(PUBLIC_READ_SPACING.as_millis() as u64);
        write_gate_state(&mut file, state)
    })();
    let unlock = FileExt::unlock(&file);
    result.and(unlock)
}

fn defer_shared_read_file(path: &Path, delay: std::time::Duration) -> std::io::Result<()> {
    let mut file = open_shared_gate(path)?;
    file.lock_exclusive()?;
    let result = (|| {
        let now_ms = unix_millis();
        let mut state = read_gate_state(&mut file, now_ms)?;
        state.defer_for_429(now_ms, delay);
        write_gate_state(&mut file, state)
    })();
    let unlock = FileExt::unlock(&file);
    result.and(unlock)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temporary_gate_path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "kalshi-public-read-gate-{}-{}.lock",
            std::process::id(),
            unix_millis()
        ))
    }

    #[tokio::test]
    async fn shared_file_paces_independent_clients_and_propagates_429_cooldown() {
        let path = temporary_gate_path();
        let first = PublicReadGate::new(path.clone());
        let second = PublicReadGate::new(path.clone());

        let empty_at = std::time::Instant::now();
        first.acquire().await.unwrap();
        assert!(empty_at.elapsed() >= std::time::Duration::from_millis(450));
        let spaced_at = std::time::Instant::now();
        second.acquire().await.unwrap();
        assert!(spaced_at.elapsed() >= std::time::Duration::from_millis(450));

        first
            .defer_429(std::time::Duration::from_millis(150))
            .await
            .unwrap();
        let deferred_at = std::time::Instant::now();
        second.acquire().await.unwrap();
        assert!(deferred_at.elapsed() >= std::time::Duration::from_millis(900));

        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn test_builds_refuse_the_production_coordination_path_before_io() {
        let gate = PublicReadGate::new(PathBuf::from(SHARED_PUBLIC_READ_GATE_PATH));
        let error = gate.acquire().await.unwrap_err();
        assert!(error
            .to_string()
            .contains("tests must inject a temporary public-read gate path"));
        let error = gate.defer_429(std::time::Duration::ZERO).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("tests must inject a temporary public-read gate path"));
    }

    #[test]
    fn shared_429_backoff_is_exponential_and_resets_after_a_quiet_minute() {
        let now_ms = 1_000_000;
        let mut state = SharedGateState::conservative_repair(now_ms);
        state.defer_for_429(now_ms, std::time::Duration::ZERO);
        assert_eq!(state.deadline_ms, now_ms + 1_000);
        assert_eq!(state.next_backoff_ms, 2_000);
        state.defer_for_429(now_ms + 100, std::time::Duration::ZERO);
        assert_eq!(state.deadline_ms, now_ms + 2_100);
        assert_eq!(state.next_backoff_ms, 4_000);
        state.defer_for_429(now_ms + 200, std::time::Duration::ZERO);
        assert_eq!(state.deadline_ms, now_ms + 4_200);
        assert_eq!(state.next_backoff_ms, 8_000);

        state.reset_backoff_if_quiet(now_ms + SHARED_BACKOFF_RESET_AFTER.as_millis() as u64 + 200);
        assert_eq!(
            state.next_backoff_ms,
            SHARED_BACKOFF_BASE.as_millis() as u64
        );
        assert_eq!(state.last_429_ms, 0);
    }
}
