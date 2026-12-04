//! The `logger.yaml` wire: an ordered output list, each tagged by
//! `kind` and carrying its own level/target exclusions. Sink-specific
//! fields stay in `settings` for the plugin to deserialize.

use std::str::FromStr;

use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer};
use serde_yaml::{Mapping, Value};
use tracing::level_filters::LevelFilter;

/// The `logger.yaml` root: the logger section is optional.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LoggingFile {
    /// The logger section; absent keeps the default stdout output.
    #[serde(default)]
    pub logger: Option<LoggingConfig>,
}

/// The logging configuration: zero or more outputs.
#[derive(Debug, Clone, Deserialize)]
pub struct LoggingConfig {
    /// The output list, in the order the layers are installed.
    #[serde(default)]
    pub outputs: Vec<OutputConfig>,
    /// How often the config file is re-polled for per-output level and
    /// exclusion changes (file entry points only). `0s` disables the
    /// watcher; output topology changes still need a restart.
    #[serde(default = "default_reload_interval", deserialize_with = "de_duration")]
    pub reload_interval: std::time::Duration,
}

fn default_reload_interval() -> std::time::Duration {
    std::time::Duration::from_secs(5)
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            outputs: vec![OutputConfig::stdout()],
            reload_interval: default_reload_interval(),
        }
    }
}

/// One output declaration: the common fields plus the plugin's raw
/// settings node.
#[derive(Debug, Clone)]
pub struct OutputConfig {
    /// The sink plugin kind (`stdout`, `file`, `database`, …).
    pub kind: String,
    /// The output label used in diagnostics and `sink_stats()`; defaults
    /// to `kind` and only needs setting when one kind appears twice.
    pub label: String,
    /// This output's maximum level (narrows `RUST_LOG`).
    pub level: LevelFilter,
    /// Event targets this output must never receive (prefix match).
    pub exclude_targets: Vec<String>,
    /// Event field names whose values are masked (`[REDACTED]`). Record
    /// sinks redact before enqueueing; stdout/file redact through a
    /// custom text field formatter or a redacting JSON event formatter.
    pub redact_fields: Vec<String>,
    /// The plugin's own settings, as the YAML mapping that declared the
    /// output (common fields included; plugins ignore the keys they do
    /// not own).
    pub settings: Value,
}

impl OutputConfig {
    /// The default stdout output used when `logger.yaml` is absent.
    pub fn stdout() -> Self {
        let mut map = Mapping::new();
        map.insert(
            Value::String("kind".to_owned()),
            Value::String("stdout".to_owned()),
        );
        Self {
            kind: "stdout".to_owned(),
            label: "stdout".to_owned(),
            level: LevelFilter::INFO,
            exclude_targets: Vec::new(),
            redact_fields: Vec::new(),
            settings: Value::Mapping(map),
        }
    }

    /// Deserializes the plugin-specific settings with the common output
    /// keys removed, so sink structs can `deny_unknown_fields` and turn
    /// config typos into startup errors.
    pub fn settings_as<T: DeserializeOwned>(&self) -> Result<T, String> {
        let mut value = self.settings.clone();
        if let Value::Mapping(mapping) = &mut value {
            for key in ["kind", "label", "level", "exclude_targets", "redact_fields"] {
                mapping.remove(Value::String(key.to_owned()));
            }
        }
        serde_yaml::from_value(value).map_err(|error| format!("parse settings: {error}"))
    }
}

impl<'de> Deserialize<'de> for OutputConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let Value::Mapping(mapping) = &value else {
            return Err(de::Error::custom(
                "log output must be a mapping with `kind`",
            ));
        };
        let kind_key = Value::String("kind".to_owned());
        let kind = mapping
            .get(&kind_key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|kind| !kind.is_empty())
            .ok_or_else(|| de::Error::custom("log output is missing a non-empty `kind`"))?
            .to_owned();

        let label = match mapping.get(Value::String("label".to_owned())) {
            None | Some(Value::Null) => kind.clone(),
            Some(Value::String(text)) if !text.trim().is_empty() => text.trim().to_owned(),
            Some(Value::String(_)) => {
                return Err(de::Error::custom("log output `label` must not be empty"));
            }
            Some(_) => return Err(de::Error::custom("log output `label` must be a string")),
        };

        let level = match mapping.get(Value::String("level".to_owned())) {
            None | Some(Value::Null) => LevelFilter::INFO,
            Some(Value::String(text)) => LevelFilter::from_str(text.trim()).map_err(|_| {
                de::Error::custom(format!(
                    "invalid log level `{text}` (trace|debug|info|warn|error|off)"
                ))
            })?,
            Some(_) => {
                return Err(de::Error::custom("log output `level` must be a string"));
            }
        };

        let exclude_targets = match mapping.get(Value::String("exclude_targets".to_owned())) {
            None | Some(Value::Null) => Vec::new(),
            Some(value) => {
                serde_yaml::from_value::<Vec<String>>(value.clone()).map_err(de::Error::custom)?
            }
        };
        let redact_fields = match mapping.get(Value::String("redact_fields".to_owned())) {
            None | Some(Value::Null) => Vec::new(),
            Some(value) => {
                serde_yaml::from_value::<Vec<String>>(value.clone()).map_err(de::Error::custom)?
            }
        };

        Ok(Self {
            kind,
            label,
            level,
            exclude_targets,
            redact_fields,
            settings: value,
        })
    }
}

impl LoggingConfig {
    /// Parses the optional `logger.yaml` text. A missing file keeps the
    /// default stdout output; a malformed file is a startup error.
    pub fn from_optional_yaml(text: Option<&str>) -> Result<Self, String> {
        let mut config = match text {
            None => Self::default(),
            Some(text) => {
                let file: LoggingFile = serde_yaml::from_str(text)
                    .map_err(|error| format!("parse logger.yaml: {error}"))?;
                file.logger.unwrap_or_default()
            }
        };
        config.normalize();
        config.validate()?;
        Ok(config)
    }

    /// Empty output lists fall back to stdout instead of going blind.
    pub fn normalize(&mut self) {
        if self.outputs.is_empty() {
            self.outputs = Self::default().outputs;
        }
    }

    /// Validates the common output fields before any plugin is built.
    pub fn validate(&self) -> Result<(), String> {
        for (index, output) in self.outputs.iter().enumerate() {
            if output.kind.trim().is_empty() {
                return Err(format!("logger.outputs[{index}]: kind is empty"));
            }
            if output
                .exclude_targets
                .iter()
                .any(|target| target.trim().is_empty())
            {
                return Err(format!(
                    "logger.outputs[{index}] ({}): exclude_targets carries an empty entry",
                    output.kind
                ));
            }
            if output
                .redact_fields
                .iter()
                .any(|field| field.trim().is_empty())
            {
                return Err(format!(
                    "logger.outputs[{index}] ({}): redact_fields carries an empty entry",
                    output.kind
                ));
            }
        }
        Ok(())
    }
}

/// The line format of a stream/file output.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    /// Human-readable text.
    #[default]
    Text,
    /// One JSON object per line.
    Json,
}

/// Parses `500ms`, `1s`, `2m`, `1h` or a bare seconds count. Zero is a
/// valid result — fields that cannot mean zero validate on their own.
pub fn parse_duration(text: &str) -> Result<std::time::Duration, String> {
    let text = text.trim();
    if text.is_empty() {
        return Err("empty duration".to_owned());
    }
    let (number, unit) = if let Some(value) = text.strip_suffix("ms") {
        (value, 1_000u64)
    } else if let Some(value) = text.strip_suffix('s') {
        (value, 1u64)
    } else if let Some(value) = text.strip_suffix('m') {
        (value, 60u64)
    } else if let Some(value) = text.strip_suffix('h') {
        (value, 3_600u64)
    } else {
        (text, 1u64)
    };
    let amount: u64 = number
        .trim()
        .parse()
        .map_err(|_| format!("invalid duration `{text}`"))?;
    let millis = if unit == 1_000 {
        amount
    } else {
        amount
            .checked_mul(unit)
            .and_then(|seconds| seconds.checked_mul(1_000))
            .ok_or_else(|| format!("duration `{text}` overflows"))?
    };
    Ok(std::time::Duration::from_millis(millis))
}

/// Serde helper for plugin settings: accepts a duration string or a
/// bare seconds count.
pub fn de_duration<'de, D>(deserializer: D) -> Result<std::time::Duration, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Seconds(u64),
        Text(String),
    }

    match Raw::deserialize(deserializer)? {
        Raw::Seconds(seconds) => Ok(std::time::Duration::from_secs(seconds)),
        Raw::Text(text) => parse_duration(&text).map_err(de::Error::custom),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> LoggingConfig {
        LoggingConfig::from_optional_yaml(Some(text)).expect("config parses")
    }

    #[test]
    fn missing_file_keeps_the_default_stdout_output() {
        let config = LoggingConfig::from_optional_yaml(None).expect("default");
        assert_eq!(config.outputs.len(), 1);
        assert_eq!(config.outputs[0].kind, "stdout");
        assert_eq!(config.outputs[0].level, LevelFilter::INFO);
        assert!(config.outputs[0].exclude_targets.is_empty());
    }

    #[test]
    fn parses_multiple_outputs_and_keeps_raw_settings() {
        let config = parse(
            r#"
logger:
  outputs:
    - kind: stdout
      level: warn
      format: json
    - kind: file
      label: audit-file
      level: debug
      exclude_targets: [sqlx]
      dir: /tmp/rw
"#,
        );
        assert_eq!(config.outputs.len(), 2);
        assert_eq!(config.outputs[0].kind, "stdout");
        assert_eq!(config.outputs[0].label, "stdout");
        assert_eq!(config.outputs[1].label, "audit-file");
        assert_eq!(config.outputs[0].level, LevelFilter::WARN);
        assert_eq!(config.outputs[1].exclude_targets, vec!["sqlx"]);
        assert!(config.outputs[0].redact_fields.is_empty());
        let settings: serde_yaml::Value = config.outputs[1].settings.clone();
        assert_eq!(
            settings.get("dir").and_then(|v| v.as_str()),
            Some("/tmp/rw")
        );
    }

    #[test]
    fn empty_outputs_fall_back_to_stdout() {
        let config = parse("logger:\n  outputs: []\n");
        assert_eq!(config.outputs[0].kind, "stdout");
    }

    #[test]
    fn rejects_bad_level_kind_and_exclusions() {
        assert!(LoggingConfig::from_optional_yaml(Some(
            "logger:\n  outputs:\n    - kind: stdout\n      level: verbose\n"
        ))
        .is_err());
        assert!(LoggingConfig::from_optional_yaml(Some(
            "logger:\n  outputs:\n    - level: info\n"
        ))
        .is_err());
        assert!(LoggingConfig::from_optional_yaml(Some(
            "logger:\n  outputs:\n    - kind: stdout\n      exclude_targets: [\"\"]\n"
        ))
        .is_err());
        assert!(LoggingConfig::from_optional_yaml(Some(
            "logger:\n  outputs:\n    - kind: stdout\n      label: \"\"\n"
        ))
        .is_err());
    }

    #[test]
    fn duration_parser_handles_units_and_bare_seconds() {
        assert_eq!(
            parse_duration("250ms").unwrap(),
            std::time::Duration::from_millis(250)
        );
        assert_eq!(
            parse_duration("2m").unwrap(),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(parse_duration("0").unwrap(), std::time::Duration::ZERO);
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StrictSettings {
        dir: String,
    }

    #[test]
    fn settings_as_strips_common_keys_and_rejects_typos() {
        let config =
            parse("logger:\n  outputs:\n    - kind: file\n      level: info\n      dir: ./logs\n");
        let settings: StrictSettings = config.outputs[0].settings_as().expect("stripped");
        assert_eq!(settings.dir, "./logs");

        let config =
            parse("logger:\n  outputs:\n    - kind: file\n      dir: ./logs\n      dirr: ./typo\n");
        assert!(config.outputs[0].settings_as::<StrictSettings>().is_err());
    }
}
