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
    // the 1s interval plus one poll of slack.
    std::fs::write(&config_path, config_text(&dir, "warn")).expect("rewrite config");
    tokio::time::sleep(Duration::from_millis(2_500)).await;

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
