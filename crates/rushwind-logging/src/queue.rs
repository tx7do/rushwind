//! The bounded emitter-to-writer queue. Emitters call `try_send`; a
//! full or closed queue drops the record instead of blocking. Every
//! queue registers live counters, and stream sinks can register their
//! non-blocking writer's drop counter, both surfaced by `sink_stats()`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde::Serialize;
use tokio::sync::mpsc;

use crate::layer::RecordSink;
use crate::record::LogRecord;

/// A point-in-time snapshot of one sink's counters.
#[derive(Debug, Clone, Serialize)]
pub struct SinkStats {
    /// The sink kind (for example `http`).
    pub name: &'static str,
    /// The output label (unique per `logger.yaml` output when set).
    pub label: String,
    /// Queue or non-blocking buffer capacity in records.
    pub capacity: usize,
    /// Records currently waiting in the queue (`None` for stream sinks).
    pub queued: Option<usize>,
    /// Records accepted since process start (`None` for stream sinks).
    pub enqueued: Option<u64>,
    /// Records dropped because the queue or buffer was full.
    pub dropped: u64,
}

/// A source of dropped-line counts for a non-blocking stream writer.
pub trait StreamDropCounter: Send + Sync {
    /// The number of lines dropped so far.
    fn dropped(&self) -> u64;
}

trait StatsSource: Send + Sync {
    fn snapshot(&self) -> SinkStats;
}

struct QueueStats {
    name: &'static str,
    label: String,
    capacity: usize,
    enqueued: AtomicU64,
    dequeued: AtomicU64,
    dropped: AtomicU64,
}

impl QueueStats {
    fn snapshot(&self) -> SinkStats {
        let enqueued = self.enqueued.load(Ordering::Relaxed);
        let dequeued = self.dequeued.load(Ordering::Relaxed);
        SinkStats {
            name: self.name,
            label: self.label.clone(),
            capacity: self.capacity,
            queued: Some(usize::try_from(enqueued.saturating_sub(dequeued)).unwrap_or(usize::MAX)),
            enqueued: Some(enqueued),
            dropped: self.dropped.load(Ordering::Relaxed),
        }
    }
}

impl StatsSource for QueueStats {
    fn snapshot(&self) -> SinkStats {
        QueueStats::snapshot(self)
    }
}

struct StreamStats {
    name: &'static str,
    label: String,
    capacity: usize,
    counter: Arc<dyn StreamDropCounter>,
}

impl StatsSource for StreamStats {
    fn snapshot(&self) -> SinkStats {
        SinkStats {
            name: self.name,
            label: self.label.clone(),
            capacity: self.capacity,
            queued: None,
            enqueued: None,
            dropped: self.counter.dropped(),
        }
    }
}

enum Entry {
    Queue(Weak<QueueStats>),
    Stream(Arc<StreamStats>),
}

static REGISTRY: OnceLock<Mutex<Vec<Entry>>> = OnceLock::new();

fn registry() -> &'static Mutex<Vec<Entry>> {
    REGISTRY.get_or_init(|| Mutex::new(Vec::new()))
}

/// A `RecordSink` that forwards into a bounded mpsc channel.
pub struct QueueSink {
    tx: mpsc::Sender<LogRecord>,
    stats: Arc<QueueStats>,
    warned: AtomicBool,
}

impl QueueSink {
    /// Creates the sink and its receiver.
    pub fn channel(
        capacity: usize,
        name: &'static str,
        label: String,
    ) -> (Arc<Self>, QueueReceiver) {
        let (tx, rx) = mpsc::channel(capacity);
        let stats = Arc::new(QueueStats {
            name,
            label,
            capacity,
            enqueued: AtomicU64::new(0),
            dequeued: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        });
        registry()
            .lock()
            .expect("logging stats lock")
            .push(Entry::Queue(Arc::downgrade(&stats)));
        (
            Arc::new(Self {
                tx,
                stats: stats.clone(),
                warned: AtomicBool::new(false),
            }),
            QueueReceiver { rx, stats },
        )
    }
}

impl RecordSink for QueueSink {
    fn send(&self, record: LogRecord) {
        match self.tx.try_send(record) {
            Ok(()) => {
                self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                if !self.warned.swap(true, Ordering::Relaxed) {
                    eprintln!(
                        "[rushwind.logging] {} sink queue full or closed; dropping records",
                        self.stats.label
                    );
                }
            }
        }
    }
}

/// The receiving half of a queue-backed sink, carrying its counters so
/// queue depth stays observable.
pub struct QueueReceiver {
    rx: mpsc::Receiver<LogRecord>,
    stats: Arc<QueueStats>,
}

impl QueueReceiver {
    /// Receives the next record, or `None` once every sender is gone.
    pub async fn recv(&mut self) -> Option<LogRecord> {
        let record = self.rx.recv().await;
        if record.is_some() {
            self.stats.dequeued.fetch_add(1, Ordering::Relaxed);
        }
        record
    }

    /// Non-blocking receive for shutdown drains.
    pub fn try_recv(&mut self) -> Result<LogRecord, mpsc::error::TryRecvError> {
        let record = self.rx.try_recv();
        if record.is_ok() {
            self.stats.dequeued.fetch_add(1, Ordering::Relaxed);
        }
        record
    }
}

/// Registers a stream sink's non-blocking drop counter (stdout/file).
pub fn register_stream_stats(
    name: &'static str,
    label: String,
    capacity: usize,
    counter: Arc<dyn StreamDropCounter>,
) {
    let stats = Arc::new(StreamStats {
        name,
        label,
        capacity,
        counter,
    });
    registry()
        .lock()
        .expect("logging stats lock")
        .push(Entry::Stream(stats));
}

/// A snapshot of every live sink, sorted by label then kind.
pub fn sink_stats() -> Vec<SinkStats> {
    let mut registry = registry().lock().expect("logging stats lock");
    registry.retain(|entry| match entry {
        Entry::Queue(stats) => stats.strong_count() > 0,
        Entry::Stream(_) => true,
    });
    let mut stats: Vec<SinkStats> = registry
        .iter()
        .filter_map(|entry| match entry {
            Entry::Queue(stats) => stats.upgrade().map(|stats| stats.snapshot()),
            Entry::Stream(stats) => Some(stats.snapshot()),
        })
        .collect();
    stats.sort_by(|left, right| left.label.cmp(&right.label).then(left.name.cmp(right.name)));
    stats
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_owned(),
            target: "test".to_owned(),
            message: "hello".to_owned(),
            fields: Default::default(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[tokio::test]
    async fn counters_track_enqueue_receive_and_drop() {
        let (sink, mut receiver) = QueueSink::channel(1, "test_stats", "queue-test".to_owned());
        sink.send(record());
        sink.send(record());
        receiver.recv().await.expect("record");

        let stats = sink_stats()
            .into_iter()
            .find(|stats| stats.label == "queue-test")
            .expect("registered");
        assert_eq!(stats.name, "test_stats");
        assert_eq!(stats.capacity, 1);
        assert_eq!(stats.enqueued, Some(1));
        assert_eq!(stats.dropped, 1);
        assert_eq!(stats.queued, Some(0));
    }

    struct FixedCounter(u64);

    impl StreamDropCounter for FixedCounter {
        fn dropped(&self) -> u64 {
            self.0
        }
    }

    #[test]
    fn stream_counters_report_drops_without_queue_fields() {
        register_stream_stats(
            "test_stream",
            "stream-test".to_owned(),
            128_000,
            Arc::new(FixedCounter(7)),
        );

        let stats = sink_stats()
            .into_iter()
            .find(|stats| stats.label == "stream-test")
            .expect("registered");
        assert_eq!(stats.name, "test_stream");
        assert_eq!(stats.dropped, 7);
        assert_eq!(stats.queued, None);
        assert_eq!(stats.enqueued, None);
        assert_eq!(stats.capacity, 128_000);
    }
}
