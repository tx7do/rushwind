//! Hot-reload smoke: a real process subscribes over a file sink,
//! rewrites the config mid-run, and the per-output level applies
//! without a restart. `cargo test -p rushwind-logging --test reload_smoke`.

use std::path::Path;
use std::time::Duration;

use rushwind_logging::{LoggingConfig, RuntimeContext};

fn config_text(dir: &Path, level: &str) -> String {
    format!(
        "logger:\n  reload_interval: 1s\n  outputs:\n    - kind: file\n      \
         dir: {}\n      filename_prefix: smoke\n      filename_suffix: .log\n      \
         rotation: never\n      level: {}\n",
        dir.to_string_lossy().replace('\\', "\\\\"),
        level
    )
}

fn file_contents(dir: &Path) -> String {
    let mut out = String::new();
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return out,
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.starts_with("smoke.") {
            if let Ok(text) = std::fs::read_to_string(&path) {
                out.push_str(&text);
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn level_change_applies_without_restart() {
    let directory = tempfile::tempdir().expect("tempdir");
    let dir = directory.path().to_path_buf();
    let config_path = directory.path().join("logger.yaml");
    std::fs::write(&config_path, config_text(&dir, "info")).expect("seed config");

    let registry = rushwind_logging::PluginRegistry::new();
    let registry = rushwind_logging_file::register(registry);
    let mut logging = rushwind_logging::init_from_file(&config_path, registry).expect("init");
    logging
        .start(&RuntimeContext {
            database_source: None,
        })
        .await;

    tracing::info!(target: "smoke.reload", "info-before-reload");
    tracing::warn!(target: "smoke.reload", "warn-before-reload");

    // Tighten the file output to warn; the watcher picks it up within
    // the 1s interval. The budget is generous on purpose: the poll is a
    // 1s sleep, and a loaded runner (the whole workspace running
    // concurrently) can stretch scheduler wakeups well past that.
    std::fs::write(&config_path, config_text(&dir, "warn")).expect("rewrite config");

    // Give the watcher time to pick the rewrite up. The poll interval
    // is 1s, but a runner carrying the whole workspace concurrently
    // stretches scheduler wakeups unpredictably — the budget is
    // deliberately far past it. The wait *polls* rather than sleeping
    // once: a probe line that lands before the new filter is installed
    // must not decide the outcome, and a reload that took longer than
    // one interval still passes.
    // Each probe carries its own ordinal: a probe that lands before the
    // new filter is installed writes its own line, so re-testing the
    // same string would never observe the change.
    //
    // Absence alone is a weak signal: the sink's writer thread lags its
    // queue, so a read can see a probe missing simply because it has not
    // been written yet, and would declare the reload applied early —
    // letting `info-after-reload` through the old filter.
    //
    // The fix is a flush barrier after each probe: a probe is judged
    // dropped only once the *warn* marker emitted after it is on disk.
    // Warns pass either filter, so a landed marker proves the writer
    // reached that point, and everything written before it is durable —
    // the probe's absence is then real, not lag.
    let mut applied = false;
    for tick in 0..100 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let probe = format!("probe-{tick}");
        let marker = format!("marker-{tick}");
        tracing::info!(target: "smoke.reload", "{}", probe);
        tracing::warn!(target: "smoke.reload", "{}", marker);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !file_contents(&dir).contains(&marker) {
            assert!(
                std::time::Instant::now() < deadline,
                "the marker for {probe} never landed"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if !file_contents(&dir).contains(&probe) {
            applied = true;
            break;
        }
    }
    assert!(
        applied,
        "the reload watcher never applied the tightened level within 20s"
    );

    // The filter is in place; a warn must still reach the sink. Its
    // arrival proves the output is live and flushed, so the following
    // info line is judged by the new level and not by a lagging writer.
    tracing::warn!(target: "smoke.reload", "sentinel-after-reload");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !file_contents(&dir).contains("sentinel-after-reload") {
        assert!(
            std::time::Instant::now() < deadline,
            "the sink went quiet after the reload"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    tracing::info!(target: "smoke.reload", "info-after-reload");
    tracing::warn!(target: "smoke.reload", "warn-after-reload");

    logging.shutdown().await;

    let contents = file_contents(&dir);
    assert!(contents.contains("info-before-reload"), "{contents}");
    assert!(contents.contains("warn-before-reload"), "{contents}");
    assert!(contents.contains("warn-after-reload"), "{contents}");
    assert!(
        !contents.contains("info-after-reload"),
        "the tightened level must drop new info lines: {contents}"
    );

    let _ = LoggingConfig::from_optional_yaml(None).expect("config type is load-bearing");
}
