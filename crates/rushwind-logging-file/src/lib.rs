//! The rolling-file sink plugin: a non-blocking layered writer with
//! text/JSON lines, time rotation, optional size splits and a retention
//! cap. Records never block the emitting thread.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;

use async_trait::async_trait;
use chrono::Utc;
use rushwind_logging::{
    register_stream_stats, Format, LogPlugin, OutputConfig, PluginHandle, PluginOutput,
    PluginRegistry, RedactingFields, RedactingJson, StreamDropCounter,
};
use serde::Deserialize;
use tracing_appender::non_blocking::{ErrorCounter, WorkerGuard, DEFAULT_BUFFERED_LINES_LIMIT};
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default)]
    format: Format,
    #[serde(default)]
    ansi: bool,
    #[serde(default = "default_dir")]
    dir: String,
    #[serde(default = "default_prefix")]
    filename_prefix: String,
    #[serde(default = "default_suffix")]
    filename_suffix: String,
    #[serde(default)]
    rotation: RotationConfig,
    #[serde(default = "default_max_files")]
    max_files: Option<usize>,
    #[serde(default)]
    max_size_mb: Option<u64>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            format: Format::Text,
            ansi: false,
            dir: default_dir(),
            filename_prefix: default_prefix(),
            filename_suffix: default_suffix(),
            rotation: RotationConfig::Daily,
            max_files: default_max_files(),
            max_size_mb: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum RotationConfig {
    Minutely,
    Hourly,
    #[default]
    Daily,
    Never,
}

/// The file sink plugin (`kind: file`).
pub struct FilePlugin;

impl LogPlugin for FilePlugin {
    fn kind(&self) -> &'static str {
        "file"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.dir.trim().is_empty() {
            return Err("dir is empty".to_owned());
        }
        if settings.filename_prefix.trim().is_empty() {
            return Err("filename_prefix is empty".to_owned());
        }
        if settings.max_files == Some(0) {
            return Err("max_files must be > 0".to_owned());
        }
        if settings.max_size_mb == Some(0) {
            return Err("max_size_mb must be > 0".to_owned());
        }

        // Accept both `log` and `.log` spellings; the writer joins parts
        // with dots and never emits a double dot.
        let suffix = settings.filename_suffix.trim_start_matches('.');
        let max_size = settings
            .max_size_mb
            .map(|mb| mb.saturating_mul(1024 * 1024));
        let writer = RollingWriter::new(
            settings.dir.clone(),
            settings.filename_prefix.clone(),
            suffix.to_owned(),
            settings.rotation,
            max_size,
            settings.max_files,
        );
        let (writer, guard) = tracing_appender::non_blocking(writer);
        register_stream_stats(
            "file",
            output.label.clone(),
            DEFAULT_BUFFERED_LINES_LIMIT,
            std::sync::Arc::new(StreamErrors(writer.error_counter())),
        );

        let layer: Box<dyn Layer<Registry> + Send + Sync> = match settings.format {
            Format::Text => {
                let layer = tracing_subscriber::fmt::layer::<Registry>()
                    .with_ansi(settings.ansi)
                    .with_writer(writer);
                if output.redact_fields.is_empty() {
                    Box::new(layer)
                } else {
                    Box::new(layer.fmt_fields(RedactingFields::new(output.redact_fields.clone())))
                }
            }
            Format::Json if output.redact_fields.is_empty() => Box::new(
                tracing_subscriber::fmt::layer::<Registry>()
                    .json()
                    .with_writer(writer),
            ),
            Format::Json => Box::new(
                tracing_subscriber::fmt::layer::<Registry>()
                    .json()
                    .with_writer(writer)
                    .event_format(RedactingJson::new(output.redact_fields.clone())),
            ),
        };
        Ok(PluginOutput {
            layer,
            handle: Some(Box::new(GuardHandle(Some(guard)))),
        })
    }
}

struct GuardHandle(Option<WorkerGuard>);

struct StreamErrors(ErrorCounter);

impl StreamDropCounter for StreamErrors {
    fn dropped(&self) -> u64 {
        self.0.dropped_lines() as u64
    }
}

#[async_trait]
impl PluginHandle for GuardHandle {
    async fn shutdown(&mut self) {
        self.0.take();
    }
}

/// A file writer that rotates on a time key and, when `max_size` is set,
/// splits a key into `.NNN` parts.
struct RollingWriter {
    dir: PathBuf,
    prefix: String,
    suffix: String,
    rotation: RotationConfig,
    max_size: Option<u64>,
    max_files: Option<usize>,
    file: Option<File>,
    key: Option<String>,
    seq: u32,
    size: u64,
}

impl RollingWriter {
    fn new(
        dir: String,
        prefix: String,
        suffix: String,
        rotation: RotationConfig,
        max_size: Option<u64>,
        max_files: Option<usize>,
    ) -> Self {
        Self {
            dir: PathBuf::from(dir),
            prefix,
            suffix,
            rotation,
            max_size,
            max_files,
            file: None,
            key: None,
            seq: 0,
            size: 0,
        }
    }

    fn ensure_open(&mut self) -> io::Result<()> {
        let key = self.key_for_now();
        if self.file.is_none() || self.key != key {
            self.close()?;
            self.open_for(key.as_deref())?;
        }
        Ok(())
    }

    /// The rotation key; `None` means the file never carries a date.
    fn key_for_now(&self) -> Option<String> {
        match self.rotation {
            RotationConfig::Never => None,
            RotationConfig::Minutely => Some(Utc::now().format("%Y-%m-%d-%H-%M").to_string()),
            RotationConfig::Hourly => Some(Utc::now().format("%Y-%m-%d-%H").to_string()),
            RotationConfig::Daily => Some(Utc::now().format("%Y-%m-%d").to_string()),
        }
    }

    fn close(&mut self) -> io::Result<()> {
        if let Some(file) = &mut self.file {
            file.flush()?;
        }
        self.file = None;
        Ok(())
    }

    fn open_for(&mut self, key: Option<&str>) -> io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let mut seq = self.latest_seq(key);
        let mut path = self.path_for(key, seq);
        if let Some(limit) = self.max_size {
            let size = std::fs::metadata(&path)
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            if size >= limit {
                seq += 1;
                path = self.path_for(key, seq);
            }
        }
        self.open_at(key, seq, path)
    }

    fn open_at(&mut self, key: Option<&str>, seq: u32, path: PathBuf) -> io::Result<()> {
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        self.size = file.metadata()?.len();
        self.file = Some(file);
        self.key = key.map(str::to_owned);
        self.seq = seq;
        self.prune();
        Ok(())
    }

    fn latest_seq(&self, key: Option<&str>) -> u32 {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return 0;
        };
        let mut latest = 0;
        for entry in entries.filter_map(Result::ok) {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some((parsed_key, seq)) = self.parse_parts(&name) else {
                continue;
            };
            let matches = key.map_or(parsed_key.is_empty(), |key| parsed_key == key);
            if matches {
                latest = latest.max(seq);
            }
        }
        latest
    }

    fn path_for(&self, key: Option<&str>, seq: u32) -> PathBuf {
        let stem = match key {
            Some(key) => format!("{}.{}", self.prefix, key),
            None => self.prefix.clone(),
        };
        let name = match (seq, self.suffix.is_empty()) {
            (0, true) => stem,
            (0, false) => format!("{stem}.{}", self.suffix),
            (_, true) => format!("{stem}.{seq:03}"),
            (_, false) => format!("{stem}.{seq:03}.{}", self.suffix),
        };
        self.dir.join(name)
    }

    /// Parses `{prefix}.{key}.{seq}.{suffix}` (or the never-rotation
    /// shape) back into its key and sequence.
    fn parse_parts(&self, name: &str) -> Option<(String, u32)> {
        let middle = name.strip_prefix(&self.prefix)?;
        let middle = if self.suffix.is_empty() {
            middle
        } else {
            middle.strip_suffix(&format!(".{}", self.suffix))?
        };
        if self.rotation == RotationConfig::Never {
            let rest = middle.strip_prefix('.').unwrap_or("");
            if rest.is_empty() {
                return Some((String::new(), 0));
            }
            if !rest.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            return Some((String::new(), rest.parse().ok()?));
        }
        let key = middle.strip_prefix('.')?;
        if key.is_empty() {
            return None;
        }
        match key.rsplit_once('.') {
            Some((key, seq)) if !seq.is_empty() && seq.chars().all(|c| c.is_ascii_digit()) => {
                Some((key.to_owned(), seq.parse().ok()?))
            }
            _ => Some((key.to_owned(), 0)),
        }
    }

    fn prune(&self) {
        let Some(keep) = self.max_files else {
            return;
        };
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return;
        };
        let mut files: Vec<(String, u32, PathBuf)> = entries
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_type()
                    .map(|kind| kind.is_file())
                    .unwrap_or(false)
            })
            .filter_map(|entry| {
                let name = entry.file_name().to_str()?.to_owned();
                let (key, seq) = self.parse_parts(&name)?;
                Some((key, seq, entry.path()))
            })
            .collect();
        files.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        if files.len() > keep {
            for (_, _, path) in &files[..files.len() - keep] {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

impl Write for RollingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.ensure_open()?;
        if let Some(limit) = self.max_size {
            if self.size > 0 && self.size + buf.len() as u64 > limit {
                self.close()?;
                let key = self.key_for_now();
                self.seq += 1;
                let seq = self.seq;
                let path = self.path_for(key.as_deref(), seq);
                self.open_at(key.as_deref(), seq, path)?;
            }
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("file sink writer is not open"))?;
        file.write_all(buf)?;
        self.size += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.file {
            Some(file) => file.flush(),
            None => Ok(()),
        }
    }
}

/// Registers the file plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(FilePlugin)
}

fn default_dir() -> String {
    "./logs".to_owned()
}

fn default_prefix() -> String {
    "rushwind".to_owned()
}

fn default_suffix() -> String {
    ".log".to_owned()
}

fn default_max_files() -> Option<usize> {
    Some(14)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn defaults_are_generic_and_rounded() {
        let settings = Settings::default();
        assert_eq!(settings.filename_prefix, "rushwind");
        assert_eq!(settings.filename_suffix, ".log");
        assert_eq!(settings.rotation, RotationConfig::Daily);
        assert_eq!(settings.max_files, Some(14));
        assert_eq!(settings.max_size_mb, None);
    }

    #[test]
    fn register_exposes_the_file_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["file"]);
    }

    fn writer(
        directory: &Path,
        rotation: RotationConfig,
        max_size: Option<u64>,
        max_files: Option<usize>,
    ) -> RollingWriter {
        RollingWriter::new(
            directory.to_string_lossy().into_owned(),
            "admin".to_owned(),
            "log".to_owned(),
            rotation,
            max_size,
            max_files,
        )
    }

    #[test]
    fn size_split_creates_numbered_parts_and_prunes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let mut writer = writer(directory.path(), RotationConfig::Never, Some(16), Some(2));
        for _ in 0..5 {
            writer.write_all(b"0123456789").expect("write");
        }
        writer.flush().expect("flush");

        let names: Vec<String> = std::fs::read_dir(directory.path())
            .expect("read")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 2, "{names:?}");
        assert!(
            names.iter().any(|name| name == "admin.003.log"),
            "{names:?}"
        );
        assert!(
            names.iter().any(|name| name == "admin.004.log"),
            "{names:?}"
        );
    }

    #[test]
    fn time_rotation_uses_the_key_in_the_name() {
        let directory = tempfile::tempdir().expect("tempdir");
        let mut writer = writer(directory.path(), RotationConfig::Daily, None, None);
        writer.write_all(b"line\n").expect("write");
        writer.flush().expect("flush");

        let names: Vec<String> = std::fs::read_dir(directory.path())
            .expect("read")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
        let key = names[0]
            .strip_prefix("admin.")
            .expect("prefix")
            .strip_suffix(".log")
            .expect("suffix");
        assert_eq!(key.len(), 10, "{names:?}");
        assert!(
            key.chars().all(|c| c.is_ascii_digit() || c == '-'),
            "{names:?}"
        );
    }

    #[test]
    fn parse_parts_round_trips_both_shapes() {
        let keyed = writer(Path::new("."), RotationConfig::Daily, None, None);
        assert_eq!(
            keyed.parse_parts("admin.2026-12-03.log"),
            Some(("2026-12-03".to_owned(), 0))
        );
        assert_eq!(
            keyed.parse_parts("admin.2026-12-03.007.log"),
            Some(("2026-12-03".to_owned(), 7))
        );
        assert_eq!(keyed.parse_parts("other.2026-12-03.log"), None);

        let never = writer(Path::new("."), RotationConfig::Never, None, None);
        assert_eq!(never.parse_parts("admin.log"), Some((String::new(), 0)));
        assert_eq!(never.parse_parts("admin.003.log"), Some((String::new(), 3)));
    }

    #[test]
    fn restart_resumes_the_latest_part() {
        let directory = tempfile::tempdir().expect("tempdir");
        let mut first = writer(directory.path(), RotationConfig::Never, Some(16), None);
        for _ in 0..3 {
            first.write_all(b"0123456789").expect("write");
        }
        first.flush().expect("flush");
        drop(first);

        let mut second = writer(directory.path(), RotationConfig::Never, Some(16), None);
        second.write_all(b"ab").expect("write");
        second.flush().expect("flush");

        let mut names: Vec<String> = std::fs::read_dir(directory.path())
            .expect("read")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(names, vec!["admin.001.log", "admin.002.log", "admin.log"]);
    }
}
