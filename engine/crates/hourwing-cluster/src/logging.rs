//! Process logs: `tracing` events from Hourwing and the embedded OpenRaft, written to stderr as
//! text lines (`key=value` fields) or JSON lines with the fields at the top level.
//!
//! `--log-format` and `--log-level` take precedence over `HOURWING_LOG_FORMAT` and
//! `HOURWING_LOG`. A filter is a default level, `target=level` pairs or both, separated by
//! commas, such as `info,openraft=warn` or `hourwing_cluster::control_plane=debug,info`.
//! Whitespace is ignored. `tracing` would read a misspelt level as a target to trace and an
//! empty entry as "trace everything", so both are refused instead.

use std::str::FromStr;

use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::Layer as _;

pub const FORMAT_ENV: &str = "HOURWING_LOG_FORMAT";
pub const FILTER_ENV: &str = "HOURWING_LOG";
/// Hourwing and OpenRaft at `info`: lifecycle, placement, elections and membership changes.
/// OpenRaft retries replication to an unreachable voter several times a second and warns on
/// every attempt; its heartbeat log already reports the first failure and the recovery, so the
/// two replication targets keep only errors.
pub const DEFAULT_FILTER: &str =
    "info,openraft::replication=error,openraft::engine::handler::replication_handler=error";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl FromStr for LogFormat {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        match name {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => Err(format!("log format {name:?} is not text or json")),
        }
    }
}

/// The format and filter from the flags, then the environment, then the defaults.
pub fn settings(
    format: Option<&str>,
    filter: Option<&str>,
) -> Result<(LogFormat, Targets), String> {
    let env = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
    let format = match format.map(str::to_owned).or_else(|| env(FORMAT_ENV)) {
        Some(name) => name.parse()?,
        None => LogFormat::default(),
    };
    let spec = filter
        .map(str::to_owned)
        .or_else(|| env(FILTER_ENV))
        .unwrap_or_else(|| DEFAULT_FILTER.to_owned());
    Ok((format, targets(&spec)?))
}

fn targets(spec: &str) -> Result<Targets, String> {
    let compact = spec
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>();
    for directive in compact.split(',') {
        if directive.is_empty()
            || (!directive.contains('=') && directive.parse::<LevelFilter>().is_err())
        {
            return Err(format!(
                "log filter {spec:?}: {directive:?} is neither a level nor target=level"
            ));
        }
    }
    compact
        .parse::<Targets>()
        .map_err(|error| format!("log filter {spec:?}: {error}"))
}

/// Installs the process-wide subscriber. Call once, before the first event worth keeping.
pub fn init(format: Option<&str>, filter: Option<&str>) -> Result<(), String> {
    let (format, targets) = settings(format, filter)?;
    let lines = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(false);
    let layer: Box<dyn tracing_subscriber::Layer<_> + Send + Sync> = match format {
        LogFormat::Text => lines.boxed(),
        LogFormat::Json => lines
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .with_span_list(false)
            .boxed(),
    };
    tracing_subscriber::registry()
        .with(targets)
        .with(layer)
        .try_init()
        .map_err(|error| format!("cannot install the log subscriber: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::Level;

    #[test]
    fn flags_override_defaults_and_filters_keep_per_target_levels() {
        let (format, targets) = settings(
            Some("json"),
            Some("warn,openraft=error,hourwing_cluster::control_plane=debug"),
        )
        .unwrap();
        assert_eq!(format, LogFormat::Json);
        assert!(targets.would_enable("hourwing_cluster::control_plane::repair", &Level::DEBUG));
        assert!(!targets.would_enable("hourwing_cluster::product", &Level::INFO));
        assert!(targets.would_enable("hourwing_cluster::product", &Level::WARN));
        assert!(!targets.would_enable("openraft::core", &Level::WARN));
        let (format, targets) = settings(Some("text"), Some(DEFAULT_FILTER)).unwrap();
        assert_eq!(format, LogFormat::Text);
        assert!(targets.would_enable("openraft::core::raft_core", &Level::INFO));
        assert!(!targets.would_enable("openraft::core::raft_core", &Level::DEBUG));
        assert!(targets.would_enable("openraft::core::heartbeat::failure_log", &Level::WARN));
        assert!(!targets.would_enable("openraft::replication", &Level::WARN));
        assert!(targets.would_enable("openraft::replication::stream_state", &Level::ERROR));
        assert!(!targets.would_enable(
            "openraft::engine::handler::replication_handler",
            &Level::WARN
        ));
        assert!(targets.would_enable("hourwing_cluster::product", &Level::INFO));
        let (_, targets) = settings(None, Some(" warn , openraft = debug ")).unwrap();
        assert!(targets.would_enable("openraft::core", &Level::DEBUG));
        assert!(!targets.would_enable("hourwing_cluster::product", &Level::INFO));
    }

    #[test]
    fn unknown_formats_levels_and_empty_entries_are_refused() {
        assert!(settings(Some("logfmt"), Some("info")).is_err());
        assert!(settings(Some("text"), Some("inf")).is_err());
        assert!(settings(Some("text"), Some("info,")).is_err());
        assert!(settings(Some("text"), Some("")).is_err());
        assert!(settings(Some("text"), Some("openraft=sometimes")).is_err());
    }
}
