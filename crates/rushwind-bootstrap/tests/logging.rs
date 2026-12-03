//! Feature-gated smoke test for the logging facade: the `logging-all`
//! registry installs a file sink, one event lands on disk, shutdown
//! flushes the non-blocking guard.

#![cfg(feature = "logging-all")]

use std::fs;

#[tokio::test]
async fn logging_all_installs_a_file_sink() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "logger:\n  outputs:\n    - kind: file\n      level: info\n      dir: \"{path}\"\n      rotation: never\n      max_files: 1\n"
    );
    let logging =
        rushwind_bootstrap::logging::init_from_optional_yaml(Some(&yaml)).expect("install logging");

    tracing::warn!(target: "rushwind.logging.test", answer = 42, "hello-bootstrap");

    logging.shutdown().await;

    let mut content = String::new();
    for entry in fs::read_dir(directory.path()).expect("read dir") {
        let path = entry.expect("entry").path();
        content.push_str(&fs::read_to_string(path).expect("read log"));
    }
    assert!(
        content.contains("hello-bootstrap"),
        "log content: {content}"
    );
    assert!(content.contains("answer=42"), "log content: {content}");
}

#[tokio::test]
async fn unknown_kind_lists_registered_sinks() {
    let error = match rushwind_bootstrap::logging::init_from_optional_yaml(Some(
        "logger:\n  outputs:\n    - kind: no_such_sink\n",
    )) {
        Ok(_) => panic!("unknown kind must fail"),
        Err(error) => error,
    };
    assert!(
        error.contains("unknown log sink kind `no_such_sink`"),
        "{error}"
    );
    assert!(error.contains("database"), "{error}");
    assert!(error.contains("file"), "{error}");
}
