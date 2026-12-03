//! The bounded emitter-to-writer queue. Emitters call `try_send`; a
//! full or closed queue drops the record instead of blocking. Every
//! queue registers live counters for `sink_stats()`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use serde::Serialize;
use tokio::sync::mpsc;

use crate::layer::RecordSink;
use crate::record::LogRecord;

/// A point-in-time snapshot of one queue-backed sink.
#[derive(Debug, Clone, Serialize)]
pub struct SinkStats {
    /// The sink kind (for example `http`).
    pub name: &'static str,
    /// The queue capacity in records.
    pub capacity: usize,
    /// Records currently waiting in the queue.
    pub queued: usize,
    /// Records accepted into the queue since process start.
    pub enqueued: u64,
    /// Records dropped because the queue was full or closed.
    pub dropped: u64,
}

struct QueueStats {
    name: &'static str,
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
            capacity: self.capacity,
            queued: usize::try_from(enqueued.saturating_sub(dequeued)).unwrap_or(usize::MAX),
            enqueued,
            dropped: self.dropped.load(Ordering::Relaxed),
        }
    }
}

static REGISTRY: OnceLock<Mutex<Vec<Weak<QueueStats>>>> = OnceLock::new();

/// A `RecordSink` that forwards into a bounded mpsc channel.
pub struct QueueSink {
    tx: mpsc::Sender<LogRecord>,
    stats: Arc<QueueStats>,
    warned: AtomicBool,
}

impl QueueSink {
    /// Creates the sink and its receiver.
    pub fn channel(capacity: usize, name: &'static str) -> (Arc<Self>, QueueReceiver) {
        let (tx, rx) = mpsc::channel(capacity);
        let stats = Arc::new(QueueStats {
            name,
            capacity,
            enqueued: AtomicU64::new(0),
            dequeued: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        });
        REGISTRY
            .get_or_init(|| Mutex::new(Vec::new()))
            .lock()
            .expect("logging stats lock")
            .push(Arc::downgrade(&stats));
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
                        self.stats.name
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

/// A snapshot of every live queue-backed sink, sorted by kind.
pub fn sink_stats() -> Vec<SinkStats> {
    let Some(registry) = REGISTRY.get() else {
        return Vec::new();
    };
    let mut registry = registry.lock().expect("logging stats lock");
    registry.retain(|stats| stats.strong_count() > 0);
    let mut stats: Vec<SinkStats> = registry
        .iter()
        .filter_map(Weak::upgrade)
        .map(|stats| stats.snapshot())
        .collect();
    stats.sort_by(|left, right| left.name.cmp(right.name));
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
        let (sink, mut receiver) = QueueSink::channel(1, "test-stats");
        sink.send(record());
        sink.send(record());
        receiver.recv().await.expect("record");

        let stats = sink_stats()
            .into_iter()
            .find(|stats| stats.name == "test-stats")
            .expect("registered");
        assert_eq!(stats.capacity, 1);
        assert_eq!(stats.enqueued, 1);
        assert_eq!(stats.dropped, 1);
        assert_eq!(stats.queued, 0);
    }
}
