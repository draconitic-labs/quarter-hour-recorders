//! Append-only schema migration support.

use std::io::Write;
use std::path::Path;

const V2_MARKER: &str = "## Schema additions (v2)";
const V2_APPEND: &str = r#"

## Schema additions (v2)

V2 preserves fixed-point values exactly as decimal strings and adds explicit
gap/trade records. Existing v1 record shapes are unchanged.

| t | meaning | fields |
|---|---------|--------|
| b2 | fixed-point Kalshi book top (change-only) | a, yb/ya=dollar strings, ybq/yaq=count_fp strings, wire_ts |
| c2 | fixed-point checkpoint | a, k, tau, K, yb/ya=dollar strings, spot |
| g | completed missing-data window | a, src, start/end=unix ms, why |
| x | public trade print | a, k, id, p=yes-price dollars, q=count_fp, side=yes/no, block |
"#;

const V3_MARKER: &str = "## Schema additions (v3)";
const V3_APPEND: &str = r#"

## Schema additions (v3)

V3 bounds long-running storage while retaining complete trade-population
statistics and exact fixed-point hourly ladder prices.

| t | meaning | fields |
|---|---------|--------|
| l2 | fixed-point hourly ladder snapshot | a, c=close_ms, pts=[[strike,yes_bid_dollars,yes_ask_dollars],...] |
| xa | complete ticker-minute trade aggregate | a, k, n/q totals, yn/yq and nn/nq side totals, pq8/q2_8/p2q12 exact moments, p0_4/p1_4/plo_4/phi_4, maxq4, bn/bq block totals, first_ts/last_ts |

`x` remains an exact individual print, but from v3 onward is a deterministic
bounded sample: seven lowest trade-ID hashes plus the largest print per 15-minute
ticker. `xa` covers every deduplicated print, including complete block totals.
"#;

const V4_MARKER: &str = "## Schema additions (v4)";
const V4_APPEND: &str = r#"

## Schema additions (v4)

V4 makes deterministic ticker samples restart-idempotent.

| t | meaning | fields |
|---|---------|--------|
| xs | durable ticker-sample commit marker | a, k, n, selection |

An `xs` row follows its ticker's complete bounded `x` batch in the same gzip
member. Startup treats the marker as the commit key and never appends a second
sample batch for that ticker after replay.
"#;

pub fn ensure_current(root: &Path) -> anyhow::Result<()> {
    let path = root.join("SCHEMA.md");
    let mut current = std::fs::read_to_string(&path)?;
    let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
    if !current.contains(V2_MARKER) {
        file.write_all(V2_APPEND.as_bytes())?;
        current.push_str(V2_APPEND);
    }
    if !current.contains(V3_MARKER) {
        file.write_all(V3_APPEND.as_bytes())?;
        current.push_str(V3_APPEND);
    }
    if !current.contains(V4_MARKER) {
        file.write_all(V4_APPEND.as_bytes())?;
    }
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_is_append_only_and_idempotent() {
        let root = std::env::temp_dir().join(format!("arch_schema_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("SCHEMA.md"), crate::recorder::SCHEMA_MD).unwrap();
        ensure_current(&root).unwrap();
        ensure_current(&root).unwrap();
        let text = std::fs::read_to_string(root.join("SCHEMA.md")).unwrap();
        assert!(text.starts_with(crate::recorder::SCHEMA_MD));
        assert_eq!(text.matches(V2_MARKER).count(), 1);
        assert_eq!(text.matches(V3_MARKER).count(), 1);
        assert_eq!(text.matches(V4_MARKER).count(), 1);
        let _ = std::fs::remove_dir_all(root);
    }
}
