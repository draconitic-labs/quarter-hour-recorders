mod config;
mod model;
#[path = "../../shared/public_read_gate.rs"]
mod public_read_gate;
mod recorder;
mod sources;
mod store;

use anyhow::{bail, Context};
use config::Config;
use recorder::Recorder;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("run") => {
            let path = required_path(&args, 2, "configuration path")?;
            run(path, None).await
        }
        Some("run-for") => {
            let path = required_path(&args, 2, "configuration path")?;
            let seconds = args
                .get(3)
                .context("run-for requires a positive seconds value")?
                .parse::<u64>()
                .context("run-for seconds is not an integer")?;
            if seconds == 0 {
                bail!("run-for seconds must be positive");
            }
            run(path, Some(seconds)).await
        }
        Some("export") => {
            let cfg_path = required_path(&args, 2, "configuration path")?;
            let destination = required_path(&args, 3, "export destination")?;
            let (cfg, _) = Config::load(&cfg_path)?;
            let manifest = store::export(&cfg, &destination, None)?;
            println!(
                "exported {} closed records through exclusive arrival boundary {:?}",
                manifest.record_count, manifest.coverage_arrival_ts_ms_exclusive
            );
            Ok(())
        }
        Some("export-incremental") => {
            let cfg_path = required_path(&args, 2, "configuration path")?;
            let destination = required_path(&args, 3, "export destination")?;
            let previous = required_path(&args, 4, "previous export manifest")?;
            let (cfg, _) = Config::load(&cfg_path)?;
            let manifest = store::export(&cfg, &destination, Some(&previous))?;
            println!(
                "exported {} incremental closed records through exclusive arrival boundary {:?}",
                manifest.record_count, manifest.coverage_arrival_ts_ms_exclusive
            );
            Ok(())
        }
        Some("verify-store") => {
            let cfg_path = required_path(&args, 2, "configuration path")?;
            let (cfg, _) = Config::load(&cfg_path)?;
            let (chunks, records) = store::verify_store(&cfg)?;
            println!("verified {chunks} closed chunks and {records} records");
            Ok(())
        }
        _ => {
            eprintln!(
                "usage:\n  kalshi-archivist-sidecar run <config>\n  \
                 kalshi-archivist-sidecar run-for <config> <seconds>\n  \
                 kalshi-archivist-sidecar export <config> <destination>\n  \
                 kalshi-archivist-sidecar export-incremental <config> <destination> <previous-manifest>\n  \
                 kalshi-archivist-sidecar verify-store <config>"
            );
            std::process::exit(2);
        }
    }
}

fn required_path(args: &[String], index: usize, label: &str) -> anyhow::Result<PathBuf> {
    args.get(index)
        .map(PathBuf::from)
        .with_context(|| format!("missing {label}"))
}

async fn run(config_path: PathBuf, run_for_s: Option<u64>) -> anyhow::Result<()> {
    let (cfg, config_sha256) = Config::load(&config_path)?;
    ensure_canonical_is_read_only(&cfg)?;
    let build_sha256 = build_hash()?;
    let lanes = sources::load_lanes(&cfg.kalshi_public.series_cache)?;
    let recorder = Recorder::new(cfg.clone(), build_sha256, config_sha256)?;
    recorder.start().await?;
    let active: sources::ActiveMarkets = Default::default();
    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(sources::run_canonical_observer(
        Arc::clone(&recorder),
        lanes.clone(),
        Arc::clone(&active),
    )));
    tasks.push(tokio::spawn(sources::run_kalshi_public(
        Arc::clone(&recorder),
        lanes.clone(),
        Arc::clone(&active),
    )));
    if cfg.coinbase.enabled {
        tasks.push(tokio::spawn(sources::run_coinbase(
            Arc::clone(&recorder),
            lanes.clone(),
        )));
    }
    if cfg.kraken.enabled {
        tasks.push(tokio::spawn(sources::run_kraken(
            Arc::clone(&recorder),
            lanes.clone(),
        )));
    }
    tasks.push(tokio::spawn(sources::run_authenticated(
        Arc::clone(&recorder),
        lanes,
        Arc::clone(&active),
    )));

    let maintenance = tokio::spawn(maintenance_loop(Arc::clone(&recorder)));
    let health = tokio::spawn(health_loop(Arc::clone(&recorder)));
    match run_for_s {
        Some(seconds) => tokio::time::sleep(Duration::from_secs(seconds)).await,
        None => {
            tokio::signal::ctrl_c()
                .await
                .context("waiting for shutdown signal")?;
        }
    }
    for task in tasks {
        task.abort();
    }
    maintenance.abort();
    health.abort();
    recorder.shutdown().await?;
    Ok(())
}

async fn maintenance_loop(recorder: Arc<Recorder>) {
    let mut interval = tokio::time::interval(Duration::from_secs(recorder.cfg.flush_interval_s));
    loop {
        interval.tick().await;
        if let Err(error) = recorder.maintenance().await {
            eprintln!("[storage] maintenance failed: {error:#}");
            recorder
                .runtime
                .dropped
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

async fn health_loop(recorder: Arc<Recorder>) {
    let mut interval = tokio::time::interval(Duration::from_secs(recorder.cfg.health_interval_s));
    loop {
        interval.tick().await;
        if let Err(error) = recorder.health().await {
            eprintln!("[health] emission failed: {error:#}");
        }
    }
}

fn ensure_canonical_is_read_only(cfg: &Config) -> anyhow::Result<()> {
    let canonical = cfg.canonical_archive_root.canonicalize().with_context(|| {
        format!(
            "canonical archive root is unavailable: {}",
            cfg.canonical_archive_root.display()
        )
    })?;
    let series_cache = cfg
        .kalshi_public
        .series_cache
        .canonicalize()
        .context("canonical series cache is unavailable")?;
    if !series_cache.starts_with(&canonical) {
        bail!("series cache is not under the declared canonical read-only root");
    }
    if cfg.generation_root().starts_with(&canonical) {
        bail!("sidecar generation would overlap the canonical archive");
    }
    Ok(())
}

fn build_hash() -> anyhow::Result<String> {
    let executable = std::env::current_exe()?;
    store::hash_file(&executable)
        .with_context(|| format!("hashing collector executable {}", executable.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_surface_contains_no_exchange_write_verbs() {
        let source = include_str!("main.rs");
        let production = source.split("\n#[cfg(test)]").next().unwrap();
        for forbidden in [
            "create_order",
            "cancel_order",
            "amend_order",
            "/portfolio/",
            "reduce_only",
        ] {
            assert!(
                !production.contains(forbidden),
                "write-capable term leaked into command surface: {forbidden}"
            );
        }
    }

    #[test]
    fn production_sources_contain_no_http_mutation_or_private_exchange_endpoint() {
        for source in [
            include_str!("main.rs"),
            include_str!("sources.rs"),
            include_str!("recorder.rs"),
            include_str!("store.rs"),
        ] {
            let production = source.split("\n#[cfg(test)]").next().unwrap();
            for forbidden in [
                ".post(",
                ".put(",
                ".patch(",
                ".delete(",
                "/orders",
                "/portfolio/",
                "/api_keys",
            ] {
                assert!(
                    !production.contains(forbidden),
                    "exchange mutation capability found: {forbidden}"
                );
            }
        }
    }

    #[test]
    fn configuration_example_is_parseable() {
        let _: Config = toml::from_str(include_str!("../config.toml")).unwrap();
    }
}
