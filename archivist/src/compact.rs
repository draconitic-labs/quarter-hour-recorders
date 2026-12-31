//! Conservative monthly compaction. Only calendar-closed UTC months older than
//! the configured retention window are archived; source days are deleted only
//! after a full archive read-back succeeds.

use chrono::{Datelike, NaiveDate, Utc};
use flate2::read::MultiGzDecoder;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Eq, PartialEq)]
struct EntryFingerprint {
    size: u64,
    sha256: [u8; 32],
}

pub fn compact_eligible_months(root: &Path, after_days: i64) -> anyhow::Result<Vec<PathBuf>> {
    std::fs::create_dir_all(root)?;
    let cutoff = Utc::now().date_naive() - chrono::Duration::days(after_days);
    compact_eligible_months_at(root, cutoff)
}

fn compact_eligible_months_at(root: &Path, cutoff: NaiveDate) -> anyhow::Result<Vec<PathBuf>> {
    let mut months: BTreeMap<String, Vec<(NaiveDate, PathBuf)>> = BTreeMap::new();
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        let Ok(day) = NaiveDate::parse_from_str(name, "%Y-%m-%d") else {
            continue;
        };
        months
            .entry(day.format("%Y-%m").to_string())
            .or_default()
            .push((day, path));
    }

    let mut written = Vec::new();
    for (month, mut days) in months {
        days.sort_by_key(|(day, _)| *day);
        let first = days[0].0;
        let next_month = if first.month() == 12 {
            NaiveDate::from_ymd_opt(first.year() + 1, 1, 1)
        } else {
            NaiveDate::from_ymd_opt(first.year(), first.month() + 1, 1)
        }
        .expect("valid next month");
        let month_end = next_month - chrono::Duration::days(1);
        if month_end > cutoff {
            continue;
        }
        let target = root.join(format!("{month}.tar.zst"));
        if target.exists() {
            recover_existing_archive(root, &target, &month, &days)?;
            written.push(target);
            continue;
        }
        compact_month(root, &target, &month, &days)?;
        written.push(target);
    }
    Ok(written)
}

fn compact_month(
    root: &Path,
    target: &Path,
    month: &str,
    days: &[(NaiveDate, PathBuf)],
) -> anyhow::Result<()> {
    let target_name = target
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| anyhow::anyhow!("invalid archive path {}", target.display()))?;
    let temp = target.with_file_name(format!(".{target_name}.tmp"));
    if temp.exists() {
        std::fs::remove_file(&temp)?;
    }

    let result = (|| -> anyhow::Result<()> {
        let expected = write_archive(&temp, days)?;
        verify_archive_exact(&temp, &expected)?;
        std::fs::rename(&temp, target)?;
        verify_archive_exact(target, &expected)?;
        validate_archive_month(&expected, month)?;
        reconcile_loose_summaries(root, days, &expected, &expected)?;
        remove_source_days(root, days)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

fn recover_existing_archive(
    root: &Path,
    target: &Path,
    month: &str,
    days: &[(NaiveDate, PathBuf)],
) -> anyhow::Result<()> {
    let expected_remaining = source_fingerprints(days)?;
    let archived = read_archive(target)?;
    validate_archive_month(&archived, month)?;
    for (name, expected) in &expected_remaining {
        match archived.get(name) {
            Some(found) if found == expected => {}
            Some(_) => anyhow::bail!("archive member {name} differs from remaining source data"),
            None => anyhow::bail!("archive is missing remaining source member {name}"),
        }
    }
    reconcile_loose_summaries(root, days, &archived, &expected_remaining)?;
    remove_source_days(root, days)
}

fn write_archive(
    path: &Path,
    days: &[(NaiveDate, PathBuf)],
) -> anyhow::Result<BTreeMap<String, EntryFingerprint>> {
    let file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    let encoder = zstd::Encoder::new(file, 10)?;
    let mut tar = tar::Builder::new(encoder);
    let mut expected = BTreeMap::new();
    visit_decoded_sources(days, |archive_name, decoded| {
        if expected
            .insert(archive_name.clone(), fingerprint(decoded))
            .is_some()
        {
            anyhow::bail!("duplicate archive member {archive_name}");
        }
        let mut header = tar::Header::new_gnu();
        header.set_size(decoded.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, archive_name, decoded)?;
        Ok(())
    })?;
    if expected.is_empty() {
        anyhow::bail!("refusing to create an empty monthly archive");
    }
    let encoder = tar.into_inner()?;
    let mut file = encoder.finish()?;
    file.flush()?;
    file.sync_all()?;
    Ok(expected)
}

fn source_fingerprints(
    days: &[(NaiveDate, PathBuf)],
) -> anyhow::Result<BTreeMap<String, EntryFingerprint>> {
    let mut expected = BTreeMap::new();
    visit_decoded_sources(days, |archive_name, decoded| {
        if expected
            .insert(archive_name.clone(), fingerprint(decoded))
            .is_some()
        {
            anyhow::bail!("duplicate source member {archive_name}");
        }
        Ok(())
    })?;
    Ok(expected)
}

fn visit_decoded_sources<F>(days: &[(NaiveDate, PathBuf)], mut visit: F) -> anyhow::Result<()>
where
    F: FnMut(String, &[u8]) -> anyhow::Result<()>,
{
    for (_, day_dir) in days {
        let day_name = day_dir
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| anyhow::anyhow!("invalid day directory"))?;
        for entry in std::fs::read_dir(day_dir)? {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
                continue;
            };
            if !name.ends_with(".jsonl.gz") {
                continue;
            }
            let mut decoded = Vec::new();
            MultiGzDecoder::new(std::fs::File::open(&path)?).read_to_end(&mut decoded)?;
            visit(
                format!("{day_name}/{}", name.trim_end_matches(".gz")),
                &decoded,
            )?;
        }
    }
    Ok(())
}

fn fingerprint(contents: &[u8]) -> EntryFingerprint {
    EntryFingerprint {
        size: contents.len() as u64,
        sha256: Sha256::digest(contents).into(),
    }
}

fn verify_archive_exact(
    path: &Path,
    expected: &BTreeMap<String, EntryFingerprint>,
) -> anyhow::Result<()> {
    let found = read_archive(path)?;
    if found != *expected {
        anyhow::bail!("monthly archive verification mismatch");
    }
    Ok(())
}

fn read_archive(path: &Path) -> anyhow::Result<BTreeMap<String, EntryFingerprint>> {
    let decoder = zstd::Decoder::new(std::fs::File::open(path)?)?;
    let mut archive = tar::Archive::new(decoder);
    let mut found = BTreeMap::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        if !entry.header().entry_type().is_file() {
            anyhow::bail!("monthly archive contains a non-file member");
        }
        let name = entry.path()?.to_string_lossy().replace('\\', "/");
        let mut hasher = Sha256::new();
        let mut size = 0_u64;
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let read = entry.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            size += read as u64;
        }
        if found
            .insert(
                name.clone(),
                EntryFingerprint {
                    size,
                    sha256: hasher.finalize().into(),
                },
            )
            .is_some()
        {
            anyhow::bail!("monthly archive contains duplicate member {name}");
        }
    }
    Ok(found)
}

fn validate_archive_month(
    entries: &BTreeMap<String, EntryFingerprint>,
    month: &str,
) -> anyhow::Result<()> {
    if entries.is_empty() {
        anyhow::bail!("monthly archive is empty");
    }
    for name in entries.keys() {
        let mut parts = name.split('/');
        let day = parts.next().unwrap_or_default();
        let file = parts.next().unwrap_or_default();
        if parts.next().is_some()
            || !file.ends_with(".jsonl")
            || chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")
                .ok()
                .is_none_or(|date| date.format("%Y-%m").to_string() != month)
        {
            anyhow::bail!("archive member {name} does not belong to {month}");
        }
    }
    Ok(())
}

fn reconcile_loose_summaries(
    root: &Path,
    days: &[(NaiveDate, PathBuf)],
    archived: &BTreeMap<String, EntryFingerprint>,
    remaining: &BTreeMap<String, EntryFingerprint>,
) -> anyhow::Result<()> {
    let loose_dir = root.join("summaries");
    for (_, day_dir) in days {
        let day_name = day_dir
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| anyhow::anyhow!("invalid day directory"))?;
        let summary = day_dir.join("summary.json");
        let prefix = format!("{day_name}/");
        let archived_names: Vec<&String> = archived
            .keys()
            .filter(|name| name.starts_with(&prefix))
            .collect();
        let remaining_names: Vec<&String> = remaining
            .keys()
            .filter(|name| name.starts_with(&prefix))
            .collect();
        let full_source = !archived_names.is_empty() && archived_names == remaining_names;
        std::fs::create_dir_all(&loose_dir)?;
        let loose = loose_dir.join(format!("{day_name}.json"));

        if full_source {
            crate::summary::ensure_summary_current(day_dir)?;
        } else if loose.exists()
            && crate::summary::summary_matches_day(&std::fs::read(&loose)?, day_name)
        {
            continue;
        } else if !summary.exists() {
            anyhow::bail!(
                "cannot remove partial source day {day_name} without a usable loose summary"
            );
        }
        let contents = std::fs::read(&summary)?;
        if !crate::summary::summary_matches_day(&contents, day_name) {
            anyhow::bail!("invalid daily summary {}", summary.display());
        }
        crate::summary::atomic_write(&loose, &contents)?;
    }
    Ok(())
}

fn remove_source_days(root: &Path, days: &[(NaiveDate, PathBuf)]) -> anyhow::Result<()> {
    let root = root.canonicalize()?;
    for (_, day_dir) in days {
        let canonical = day_dir.canonicalize()?;
        if canonical.parent() != Some(root.as_path()) {
            anyhow::bail!(
                "refusing to delete non-canonical day directory {}",
                canonical.display()
            );
        }
        std::fs::remove_dir_all(canonical)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recorder::{rec_spot, DayWriter};
    use chrono::{DateTime, Utc};

    fn create_day(root: &Path, timestamp: &str, trades: u64) -> PathBuf {
        let timestamp = timestamp.parse::<DateTime<Utc>>().unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), timestamp);
        writer.push("BTC", rec_spot(timestamp, "BTC", 100.0 + trades as f64));
        writer.flush().unwrap();
        let day = writer.day_dir();
        let summary = serde_json::json!({
            "day": day.file_name().unwrap().to_string_lossy(),
            "assets": {"BTC": {
                "gaps": {"count": 0, "duration_ms": 0},
                "trades": {"count": trades, "volume_contracts": trades as f64}
            }}
        });
        std::fs::write(
            day.join("summary.json"),
            serde_json::to_vec(&summary).unwrap(),
        )
        .unwrap();
        day
    }

    #[test]
    fn compaction_keeps_loose_summary_and_verifies_before_delete() {
        let root = std::env::temp_dir().join(format!("arch_compact_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let timestamp = "2020-01-03T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), timestamp);
        writer.push("BTC", rec_spot(timestamp, "BTC", 100.0));
        writer.flush().unwrap();
        std::fs::write(
            writer.day_dir().join("summary.json"),
            "{\"day\":\"2020-01-03\"}",
        )
        .unwrap();

        let results =
            compact_eligible_months_at(&root, NaiveDate::from_ymd_opt(2020, 2, 29).unwrap())
                .unwrap();
        assert_eq!(results.len(), 1);
        assert!(root.join("2020-01.tar.zst").exists());
        assert!(root.join("summaries/2020-01-03.json").exists());
        assert!(!root.join("2020-01-03").exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn compaction_builds_missing_digest_before_source_removal() {
        let root = std::env::temp_dir().join(format!("arch_compact_digest_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let timestamp = "2020-01-03T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let mut writer = DayWriter::new(root.to_str().unwrap(), timestamp);
        writer.push("BTC", rec_spot(timestamp, "BTC", 100.0));
        writer.flush().unwrap();
        assert!(!writer.day_dir().join("summary.json").exists());

        compact_eligible_months_at(&root, NaiveDate::from_ymd_opt(2020, 2, 29).unwrap()).unwrap();
        let loose = root.join("summaries/2020-01-03.json");
        let summary: serde_json::Value =
            serde_json::from_slice(&std::fs::read(loose).unwrap()).unwrap();
        assert_eq!(summary["day"], "2020-01-03");
        assert_eq!(summary["assets"]["BTC"]["records"]["spot"], 1);
        assert!(!writer.day_dir().exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn verified_archive_resumes_cleanup_of_empty_leftover_day() {
        let root = std::env::temp_dir().join(format!("arch_compact_empty_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let day = create_day(&root, "2020-01-03T12:00:00Z", 3);
        let cutoff = NaiveDate::from_ymd_opt(2020, 2, 29).unwrap();
        compact_eligible_months_at(&root, cutoff).unwrap();
        std::fs::create_dir_all(&day).unwrap();

        let recovered = compact_eligible_months_at(&root, cutoff).unwrap();
        assert_eq!(recovered, vec![root.join("2020-01.tar.zst")]);
        assert!(!day.exists());
        assert!(root.join("summaries/2020-01-03.json").exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn verified_archive_with_partially_deleted_sources_resumes_without_double_counting() {
        let root = std::env::temp_dir().join(format!("arch_compact_resume_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        create_day(&root, "2020-01-03T12:00:00Z", 3);
        let second = create_day(&root, "2020-01-04T12:00:00Z", 4);
        let second_gzip = std::fs::read(second.join("BTC.jsonl.gz")).unwrap();
        let second_summary = std::fs::read(second.join("summary.json")).unwrap();
        let cutoff = NaiveDate::from_ymd_opt(2020, 2, 29).unwrap();

        compact_eligible_months_at(&root, cutoff).unwrap();
        assert!(root.join("2020-01.tar.zst").exists());
        std::fs::create_dir_all(&second).unwrap();
        std::fs::write(second.join("BTC.jsonl.gz"), second_gzip).unwrap();
        std::fs::write(second.join("summary.json"), second_summary).unwrap();
        std::fs::write(root.join("summaries/2020-01-04.json"), b"{\"day\":").unwrap();

        let before = crate::report::report_month(&root, "2020-01").unwrap();
        let before = std::fs::read_to_string(before).unwrap();
        assert!(before.contains("Daily summaries: 2"));
        assert!(before.contains("Public trades: 7 (7.00 contracts)"));

        let recovered = compact_eligible_months_at(&root, cutoff).unwrap();
        assert_eq!(recovered, vec![root.join("2020-01.tar.zst")]);
        assert!(!second.exists());
        let reconciled: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("summaries/2020-01-04.json")).unwrap())
                .unwrap();
        assert_eq!(reconciled["day"], "2020-01-04");
        let after = crate::report::report_month(&root, "2020-01").unwrap();
        let after = std::fs::read_to_string(after).unwrap();
        assert!(after.contains("Daily summaries: 2"));
        assert!(after.contains("Public trades: 7 (7.00 contracts)"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn recovery_refuses_to_delete_source_that_differs_from_archive() {
        let root =
            std::env::temp_dir().join(format!("arch_compact_mismatch_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        create_day(&root, "2020-01-03T12:00:00Z", 3);
        let cutoff = NaiveDate::from_ymd_opt(2020, 2, 29).unwrap();
        compact_eligible_months_at(&root, cutoff).unwrap();

        let recreated = create_day(&root, "2020-01-03T12:00:00Z", 4);
        let error = compact_eligible_months_at(&root, cutoff).unwrap_err();
        assert!(error.to_string().contains("differs from remaining source"));
        assert!(recreated.exists());
        let _ = std::fs::remove_dir_all(root);
    }
}
