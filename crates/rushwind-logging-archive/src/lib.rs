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
    PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use s3::{UploadSettings, Uploader};
use serde::Deserialize;
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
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

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "archive", output.label.clone());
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
    receiver: Option<QueueReceiver>,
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

async fn run(mut receiver: QueueReceiver, mut stop: watch::Receiver<bool>, settings: Settings) {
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
    let markers = if uploader.is_some() {
        match UploadedMarkers::prepare(&settings.dir) {
            Ok(markers) => Some(markers),
            Err(error) => {
                warn_throttled(&LAST_WARN, "archive upload", &error);
                None
            }
        }
    } else {
        None
    };
    let sweep_dir = settings.dir.clone();
    let sweep_prefix = settings.filename_prefix.clone();
    let backfill = settings
        .upload
        .as_ref()
        .is_some_and(|upload| upload.backfill);
    let retry_interval = settings
        .upload
        .as_ref()
        .map_or(Duration::from_secs(300), |upload| upload.retry_interval);
    let mut writer = ArchiveWriter::new(settings);
    if backfill {
        sweep(&uploader, &markers, &sweep_dir, &sweep_prefix, None).await;
    }
    let mut retry = tokio::time::interval(retry_interval);
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    retry.tick().await;
    loop {
        tokio::select! {
            _ = retry.tick() => {
                let skip = writer.current_path().map(Path::to_path_buf);
                sweep(&uploader, &markers, &sweep_dir, &sweep_prefix, skip).await;
            }
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => {
                    let closed = tokio::task::block_in_place(|| writer.write(&record));
                    handle_closed(&uploader, &markers, closed).await;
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
                    Ok(Ok(())) => {
                        tokio::task::block_in_place(|| {
                            record_upload(uploader, markers.as_ref(), &path)
                        });
                    }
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

async fn handle_closed(
    uploader: &Option<Uploader>,
    markers: &Option<UploadedMarkers>,
    closed: Result<Option<PathBuf>, String>,
) {
    match closed {
        Ok(Some(path)) => {
            if let Some(uploader) = uploader {
                match uploader.put_file(&path).await {
                    Ok(()) => {
                        tokio::task::block_in_place(|| {
                            record_upload(uploader, markers.as_ref(), &path)
                        });
                    }
                    Err(error) => warn_throttled(&LAST_WARN, "archive upload", &error),
                }
            }
        }
        Ok(None) => {}
        Err(error) => warn_throttled(&LAST_WARN, "archive sink", &error),
    }
}

async fn sweep(
    uploader: &Option<Uploader>,
    markers: &Option<UploadedMarkers>,
    dir: &str,
    prefix: &str,
    skip: Option<PathBuf>,
) {
    let (Some(uploader), Some(markers)) = (uploader, markers) else {
        return;
    };
    let files = match tokio::task::block_in_place(|| archive_files(dir, prefix)) {
        Ok(files) => files,
        Err(error) => {
            warn_throttled(&LAST_WARN, "archive upload", &error);
            return;
        }
    };
    for file in files {
        if skip.as_deref() == Some(file.as_path()) {
            continue;
        }
        if tokio::task::block_in_place(|| markers.is_marked(&file)) {
            continue;
        }
        match uploader.put_file(&file).await {
            Ok(()) => tokio::task::block_in_place(|| record_upload(uploader, Some(markers), &file)),
            Err(error) => warn_throttled(&LAST_WARN, "archive upload", &error),
        }
    }
}

/// Marks a shipped file, or removes it when `delete_after_upload` is on.
fn record_upload(uploader: &Uploader, markers: Option<&UploadedMarkers>, path: &Path) {
    if uploader.delete_after_upload() {
        let _ = std::fs::remove_file(path);
        if let Some(markers) = markers {
            markers.unmark(path);
        }
    } else if let Some(markers) = markers {
        markers.mark(path);
    }
}

/// Sidecar markers under `<dir>/.uploaded/`, one empty file per object
/// already shipped, so restarts and retry sweeps skip them.
struct UploadedMarkers {
    dir: PathBuf,
}

impl UploadedMarkers {
    fn prepare(archive_dir: &str) -> Result<Self, String> {
        let dir = Path::new(archive_dir).join(".uploaded");
        std::fs::create_dir_all(&dir)
            .map_err(|error| format!("create {}: {error}", dir.display()))?;
        Ok(Self { dir })
    }

    fn path(&self, file: &Path) -> Option<PathBuf> {
        file.file_name().map(|name| self.dir.join(name))
    }

    fn is_marked(&self, file: &Path) -> bool {
        self.path(file).is_some_and(|path| path.exists())
    }

    fn mark(&self, file: &Path) {
        if let Some(path) = self.path(file) {
            let _ = std::fs::write(path, b"");
        }
    }

    fn unmark(&self, file: &Path) {
        if let Some(path) = self.path(file) {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn archive_files(dir: &str, prefix: &str) -> Result<Vec<PathBuf>, String> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("read {dir}: {error}")),
    };
    let prefix = format!("{prefix}.");
    let mut files: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.starts_with(&prefix)
                            && (name.ends_with(".log")
                                || name.ends_with(".log.gz")
                                || name.ends_with(".log.zst"))
                    })
                && path.metadata().is_ok_and(|metadata| metadata.len() > 0)
        })
        .collect();
    files.sort();
    Ok(files)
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
        self.current_size = std::fs::metadata(&path)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        self.current_path = Some(path);
        self.seq = seq;
        self.prune();
        Ok(())
    }

    fn current_path(&self) -> Option<&Path> {
        self.current_path.as_deref()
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
            let markers = UploadedMarkers {
                dir: Path::new(&self.settings.dir).join(".uploaded"),
            };
            for path in &files[..files.len() - keep] {
                let _ = std::fs::remove_file(path);
                markers.unmark(path);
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

    #[test]
    fn archive_files_filters_prefix_and_extensions() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        for name in [
            "admin.2026-12-03.log.gz",
            "admin.2026-12-03.log.zst",
            "admin.2026-12-03.log",
            "other.2026-12-03.log.gz",
            "admin.2026-12-03.log.gz.tmp",
        ] {
            std::fs::write(dir.join(name), b"x").expect("fixture");
        }
        std::fs::write(dir.join("admin.empty.log.gz"), b"").expect("fixture");
        let files = archive_files(dir.to_str().expect("utf8"), "admin").expect("files");
        assert_eq!(files.len(), 3, "{files:?}");
    }

    #[test]
    fn markers_round_trip() {
        let directory = tempfile::tempdir().expect("tempdir");
        let markers =
            UploadedMarkers::prepare(directory.path().to_str().expect("utf8")).expect("markers");
        let file = directory.path().join("admin.2026-12-03.log.gz");
        std::fs::write(&file, b"x").expect("fixture");
        assert!(!markers.is_marked(&file));
        markers.mark(&file);
        assert!(markers.is_marked(&file));
        markers.unmark(&file);
        assert!(!markers.is_marked(&file));
    }

    #[test]
    fn prune_drops_markers_with_old_files() {
        let directory = tempfile::tempdir().expect("tempdir");
        let dir = directory.path();
        let names = [
            "admin.2026-12-01.log.gz",
            "admin.2026-12-02.log.gz",
            "admin.2026-12-03.log.gz",
        ];
        for name in names {
            std::fs::write(dir.join(name), b"x").expect("fixture");
        }
        let markers = UploadedMarkers::prepare(dir.to_str().expect("utf8")).expect("markers");
        for name in names {
            markers.mark(&dir.join(name));
        }

        let writer = ArchiveWriter::new(settings(dir, Compression::Gzip));
        writer.prune();

        assert!(!dir.join(names[0]).exists());
        assert!(!dir.join(".uploaded").join(names[0]).exists());
        assert!(dir.join(".uploaded").join(names[2]).exists());
    }
}
