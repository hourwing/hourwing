//! Process logs: `tracing` events from Hourwing and the embedded OpenRaft, written to stderr as
//! text lines (`key=value` fields) or JSON lines with the fields at the top level.
//!
//! `--log-format` and `--log-level` take precedence over `HOURWING_LOG_FORMAT` and
//! `HOURWING_LOG`. A filter is a default level, `target=level` pairs or both, separated by
//! commas, such as `info,openraft=warn` or `hourwing_cluster::control_plane=debug,info`.
//! Whitespace is ignored. `tracing` would read a misspelt level as a target to trace and an
//! empty entry as "trace everything", so both are refused instead.

use crate::runtime::WRITE_TRACE;
use std::io::{self, Write};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};

use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::fmt::writer::MakeWriterExt as _;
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
    subscriber(format, targets, std::io::stderr)?
        .try_init()
        .map_err(|error| format!("cannot install the log subscriber: {error}"))
}

const ATTEMPT_CAPACITY: usize = 256;

struct AttemptQueue {
    sender: mpsc::SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
}

impl AttemptQueue {
    fn start<W: Write>(output: impl Fn() -> W + Send + 'static) -> Result<Arc<Self>, String> {
        let (sender, receiver) = mpsc::sync_channel::<Vec<u8>>(ATTEMPT_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let pending = dropped.clone();
        std::thread::Builder::new()
            .name("write-attempt".into())
            .spawn(move || {
                for line in receiver {
                    if output().write_all(&line).is_err() {
                        pending.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    let dropped = pending.swap(0, Ordering::Relaxed);
                    if dropped != 0 {
                        tracing::warn!(target: WRITE_TRACE, parent: None, dropped, "write attempt events dropped");
                    }
                }
            })
            .map_err(|e| format!("cannot start write attempt logging: {e}"))?;
        Ok(Arc::new(Self { sender, dropped }))
    }
}

// The fmt layer supplies a complete formatted line, including the event's
// original timestamp. Backpressure must never reach the retry or WAL path.
struct AttemptWriter(Option<Arc<AttemptQueue>>);

impl Write for AttemptWriter {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        if let Some(queue) = &self.0 {
            if queue.sender.try_send(line.to_vec()).is_err() {
                queue.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn subscriber<W: Write + Send + 'static>(
    format: LogFormat,
    targets: Targets,
    output: impl Fn() -> W + Clone + Send + Sync + 'static,
) -> Result<impl tracing::Subscriber + Send + Sync, String> {
    let enabled = targets.would_enable(WRITE_TRACE, &tracing::Level::TRACE);
    let queue = enabled
        .then(|| AttemptQueue::start(output.clone()))
        .transpose()?;
    let output = output
        .with_filter(move |meta| {
            !enabled || meta.target() != WRITE_TRACE || *meta.level() != tracing::Level::TRACE
        })
        .or_else(move || AttemptWriter(queue.clone()));
    let lines = tracing_subscriber::fmt::layer()
        .with_writer(output)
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
    Ok(tracing_subscriber::registry().with(targets).with(layer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;
    use tracing::Level;

    struct BlockedOutput(mpsc::Sender<(thread::ThreadId, Vec<u8>, mpsc::Sender<()>)>);

    impl std::io::Write for BlockedOutput {
        fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
            let (release, wait) = mpsc::channel();
            self.0
                .send((thread::current().id(), line.to_vec(), release))
                .unwrap();
            let _ = wait.recv();
            Ok(line.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn write_attempt_does_not_wait_for_blocked_output() {
        for format in [LogFormat::Text, LogFormat::Json] {
            let (sink, lines) = mpsc::channel();
            let (done, returned) = mpsc::channel();
            let (next, ready) = mpsc::channel();
            let logs = subscriber(
                format,
                targets("info,hourwing_cluster::write_attempt=trace").unwrap(),
                move || BlockedOutput(sink.clone()),
            )
            .unwrap();
            let caller = thread::spawn(move || {
                tracing::subscriber::with_default(logs, || {
                    tracing::trace!(target: crate::runtime::WRITE_TRACE, parent: None, job = 7, "primary started");
                    if done.send(()).is_err() || ready.recv().is_err() {
                        return;
                    }
                    tracing::info!(parent: None, "ordinary event");
                })
            });
            let timeout = Duration::from_secs(5);
            let (writer, line, release) = lines.recv_timeout(timeout).unwrap();
            assert_ne!(
                writer,
                caller.thread().id(),
                "write_attempt is blocked inside the subscriber's output"
            );
            returned.recv_timeout(timeout).unwrap();
            next.send(()).unwrap();
            release.send(()).unwrap();
            let (ordinary, _, resume) = lines.recv_timeout(timeout).unwrap();
            assert_eq!(ordinary, caller.thread().id());
            resume.send(()).unwrap();
            caller.join().unwrap();
            let text = std::str::from_utf8(&line).unwrap();
            match format {
                LogFormat::Text => {
                    assert!(text
                        .contains("TRACE hourwing_cluster::write_attempt: primary started job=7"))
                }
                LogFormat::Json => {
                    let event: serde_json::Value = serde_json::from_str(text).unwrap();
                    assert_eq!(event["job"], 7);
                    assert_eq!(event["message"], "primary started");
                    assert_eq!(event["target"], crate::runtime::WRITE_TRACE);
                    assert!(event["timestamp"].is_string());
                }
            }
        }
    }

    #[test]
    fn write_attempt_queue_counts_overflow_while_output_is_blocked() {
        let (sink, lines) = mpsc::channel();
        let queue = AttemptQueue::start(move || BlockedOutput(sink.clone())).unwrap();
        let dropped = queue.dropped.clone();
        let (start, ready) = mpsc::channel();
        let (done, filled) = mpsc::channel();
        let producer = thread::spawn(move || {
            let mut writer = AttemptWriter(Some(queue));
            writer.write_all(b"first").unwrap();
            ready.recv().unwrap();
            for _ in 0..ATTEMPT_CAPACITY + 3 {
                writer.write_all(b"queued").unwrap();
            }
            done.send(()).unwrap();
        });
        let timeout = Duration::from_secs(5);
        let (_, first, release) = lines.recv_timeout(timeout).unwrap();
        assert_eq!(first, b"first");
        start.send(()).unwrap();
        filled.recv_timeout(timeout).unwrap();
        assert_eq!(dropped.load(Ordering::Relaxed), 3);
        release.send(()).unwrap();
        for _ in 0..ATTEMPT_CAPACITY {
            let (_, line, resume) = lines.recv_timeout(timeout).unwrap();
            assert_eq!(line, b"queued");
            assert_eq!(dropped.load(Ordering::Relaxed), 0);
            resume.send(()).unwrap();
        }
        producer.join().unwrap();
        assert!(matches!(
            lines.recv_timeout(timeout),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }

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
        assert!(!targets.would_enable(WRITE_TRACE, &Level::TRACE));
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
