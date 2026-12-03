//! Compressed rotating archive sink: one JSON line per record, rotated
//! hourly or daily, compressed with gzip/zstd (or written plain), with a
//! `max_files` retention cap. Finished files can optionally be uploaded
//! to S3/MinIO with a SigV4-signed PutObject.

mod s3;

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rushwind_logging::{
    record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle, PluginOutput,
    PluginRegistry, QueueSink, RuntimeContext, TaskHandle,
};
use s3::{UploadSettings, Uploader};
use serde::Deserialize;
use tokio::sync::{mpsc, watch};

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
struct Settings {
    dir: String,
    #[serde(default = "default_prefix")]
    filename_prefix: String,
    #[serde(default)]
    rotation: Rotation,
    #[serde(default)]
    compression: Compression,
    #[serde(default = "default_max_files")]
    max_files: usize,
    #[serde(default)]
    max_size_mb: Option<u64>,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(default)]
    upload: Option<UploadSettings>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Rotation {
    Hourly,
    #[default]
    Daily,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Compression {
    #[default]
    Gzip,
    Zstd,
    None,
}

/// The archive plugin (`kind: archive`).
pub struct ArchivePlugin;

impl LogPlugin for ArchivePlugin {
    fn kind(&self) -> &'static str {
        "archive"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.dir.trim().is_empty() {
            return Err("dir is empty".to_owned());
        }
        if settings.filename_prefix.trim().is_empty() {
            return Err("filename_prefix is empty".to_owned());
        }
        if settings.max_files == 0 {
            return Err("max_files must be > 0".to_owned());
        }
        if settings.max_size_mb == Some(0) {
            return Err("max_size_mb must be > 0".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if let Some(upload) = &settings.upload {
            upload.validate()?;
        }

        let (sink, receiver) = QueueSink::channel(settings.queue_capacity, "archive");
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(ArchiveHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct ArchiveHandle {
    receiver: Option<mpsc::Receiver<LogRecord>>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for ArchiveHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "archive sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(receiver, stop_rx, settings));
        self.task = Some(TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
    }
}

async fn run(
    mut receiver: mpsc::Receiver<LogRecord>,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
) {
    let uploader = match &settings.upload {
        Some(upload) => match Uploader::new(upload) {
            Ok(uploader) => Some(uploader),
            Err(error) => {
                warn_throttled(&LAST_WARN, "archive upload", &format!("disabled: {error}"));
                None
            }
        },
        None => None,
    };
    let mut writer = ArchiveWriter::new(settings);
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => {
                    let closed = tokio::task::block_in_place(|| writer.write(&record));
                    handle_closed(&uploader, closed).await;
                }
            },
        }
    }
    // Shutdown drains the queue into local files; the final upload gets a
    // short budget so a slow endpoint cannot hold the process open.
    while let Ok(record) = receiver.try_recv() {
        let closed = tokio::task::block_in_place(|| writer.write(&record));
        if let Err(error) = closed {
            warn_throttled(&LAST_WARN, "archive sink", &error);
        }
    }
    match tokio::task::block_in_place(|| writer.finish()) {
        Ok(Some(path)) => {
            if let Some(uploader) = &uploader {
                match tokio::time::timeout(Duration::from_secs(2), uploader.put_file(&path)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => warn_throttled(&LAST_WARN, "archive upload", &error),
                    Err(_) => warn_throttled(
                        &LAST_WARN,
                        "archive upload",
                        &format!("{}: timed out during shutdown", path.display()),
                    ),
                }
            }
        }
        Ok(None) => {}
        Err(error) => warn_throttled(&LAST_WARN, "archive sink", &error),
    }
}

async fn handle_closed(uploader: &Option<Uploader>, closed: Result<Option<PathBuf>, String>) {
    match closed {
        Ok(Some(path)) => {
            if let Some(uploader) = uploader {
                if let Err(error) = uploader.put_file(&path).await {
                    warn_throttled(&LAST_WARN, "archive upload", &error);
                }
            }
        }
        Ok(None) => {}
        Err(error) => warn_throttled(&LAST_WARN, "archive sink", &error),
    }
}

enum Encoder {
    Gzip(flate2::write::GzEncoder<File>),
    Zstd(zstd::stream::write::Encoder<'static, File>),
    Plain(File),
}

impl Encoder {
    fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Gzip(encoder) => encoder.write_all(bytes),
            Self::Zstd(encoder) => encoder.write_all(bytes),
            Self::Plain(file) => file.write_all(bytes),
        }
    }

    fn finish(self) -> std::io::Result<()> {
        match self {
            Self::Gzip(encoder) => encoder.finish().map(|_| ()),
            Self::Zstd(encoder) => encoder.finish().map(|_| ()),
            Self::Plain(mut file) => file.flush(),
        }
    }
}

struct ArchiveWriter {
    settings: Settings,
    current_key: Option<String>,
    encoder: Option<Encoder>,
    current_path: Option<PathBuf>,
    seq: u32,
    current_size: u64,
}

impl ArchiveWriter {
    fn new(settings: Settings) -> Self {
        Self {
            settings,
            current_key: None,
            encoder: None,
            current_path: None,
            seq: 0,
            current_size: 0,
        }
    }

    fn write(&mut self, record: &LogRecord) -> Result<Option<PathBuf>, String> {
        let key = key_of(record.timestamp, self.settings.rotation);
        let mut closed = None;
        if self.current_key.as_deref() != Some(&key) {
            closed = self.finish()?;
            self.open(&key, 0)?;
        }
        let mut line =
            serde_json::to_vec(record).unwrap_or_else(|_| record.message.as_bytes().to_vec());
        line.push(b'\n');
        if let Some(limit_mb) = self.settings.max_size_mb {
            let limit = limit_mb.saturating_mul(1024 * 1024);
            if self.current_size > 0 && self.current_size + line.len() as u64 > limit {
                closed = self.finish()?;
                self.open(&key, self.seq + 1)?;
            }
        }
        self.current_size += line.len() as u64;
        self.encoder
            .as_mut()
            .ok_or_else(|| "archive encoder not open".to_owned())?
            .write_all(&line)
            .map_err(|error| format!("write archive: {error}"))?;
        Ok(closed)
    }

    fn open(&mut self, key: &str, seq: u32) -> Result<(), String> {
        std::fs::create_dir_all(&self.settings.dir)
            .map_err(|error| format!("create {}: {error}", self.settings.dir))?;
        let path = self.path_for(key, seq);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|error| format!("open {}: {error}", path.display()))?;
        let encoder = match self.settings.compression {
            Compression::Gzip => Encoder::Gzip(flate2::write::GzEncoder::new(
                file,
                flate2::Compression::default(),
            )),
            Compression::Zstd => Encoder::Zstd(
                zstd::stream::write::Encoder::new(file, 3)
                    .map_err(|error| format!("zstd encoder: {error}"))?,
            ),
            Compression::None => Encoder::Plain(file),
        };
        self.encoder = Some(encoder);
        self.current_key = Some(key.to_owned());
        self.current_path = Some(path);
        self.seq = seq;
        self.current_size = 0;
        self.prune();
        Ok(())
    }

    fn finish(&mut self) -> Result<Option<PathBuf>, String> {
        if let Some(encoder) = self.encoder.take() {
            encoder
                .finish()
                .map_err(|error| format!("finish archive: {error}"))?;
        }
        let path = self.current_path.take();
        self.current_key = None;
        self.current_size = 0;
        Ok(path)
    }

    fn path_for(&self, key: &str, seq: u32) -> PathBuf {
        let extension = match self.settings.compression {
            Compression::Gzip => "log.gz",
            Compression::Zstd => "log.zst",
            Compression::None => "log",
        };
        let seq = if seq == 0 {
            String::new()
        } else {
            format!(".{seq}")
        };
        Path::new(&self.settings.dir).join(format!(
            "{}.{key}{seq}.{extension}",
            self.settings.filename_prefix
        ))
    }

    fn prune(&self) {
        let Ok(entries) = std::fs::read_dir(&self.settings.dir) else {
            return;
        };
        let prefix = format!("{}.", self.settings.filename_prefix);
        let mut files: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(&prefix))
            })
            .collect();
        files.sort();
        let keep = self.settings.max_files;
        if files.len() > keep {
            for path in &files[..files.len() - keep] {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

fn key_of(timestamp: DateTime<Utc>, rotation: Rotation) -> String {
    match rotation {
        Rotation::Hourly => timestamp.format("%Y-%m-%dT%H").to_string(),
        Rotation::Daily => timestamp.format("%Y-%m-%d").to_string(),
    }
}

/// Registers the archive plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(ArchivePlugin)
}

fn default_prefix() -> String {
    "rushwind".to_owned()
}

fn default_max_files() -> usize {
    14
}

fn default_queue_capacity() -> usize {
    8_192
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Map;

    fn settings(dir: &Path, compression: Compression) -> Settings {
        Settings {
            dir: dir.to_string_lossy().into_owned(),
            filename_prefix: "admin".to_owned(),
            rotation: Rotation::Daily,
            compression,
            max_files: 2,
            max_size_mb: None,
            queue_capacity: 8,
            upload: None,
        }
    }

    fn record(message: &str) -> LogRecord {
        LogRecord {
            timestamp: Utc::now(),
            level: "INFO".to_owned(),
            target: "rushwind.test".to_owned(),
            message: message.to_owned(),
            fields: Map::new(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn gzip_archive_round_trips_json_lines() {
        let directory = tempfile::tempdir().expect("tempdir");
        let mut writer = ArchiveWriter::new(settings(directory.path(), Compression::Gzip));
        writer.write(&record("hello")).expect("write");
        writer.finish().expect("finish");

        let mut content = String::new();
        for entry in std::fs::read_dir(directory.path()).expect("read dir") {
            let path = entry.expect("entry").path();
            let file = File::open(path).expect("open");
            let mut decoder = flate2::read::GzDecoder::new(file);
            std::io::Read::read_to_string(&mut decoder, &mut content).expect("decode");
        }
        assert!(content.contains("\"message\":\"hello\""), "{content}");
    }

    #[test]
    fn register_exposes_the_archive_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["archive"]);
    }
}
