//! The bounded emitter-to-writer queue. Emitters call `try_send`; a
//! full or closed queue drops the record instead of blocking.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::mpsc;

use crate::layer::RecordSink;
use crate::record::LogRecord;

/// A `RecordSink` that forwards into a bounded mpsc channel.
pub struct QueueSink {
    tx: mpsc::Sender<LogRecord>,
    name: &'static str,
    dropped: AtomicBool,
}

impl QueueSink {
    /// Creates the sink and its receiver.
    pub fn channel(capacity: usize, name: &'static str) -> (Arc<Self>, mpsc::Receiver<LogRecord>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Arc::new(Self {
                tx,
                name,
                dropped: AtomicBool::new(false),
            }),
            rx,
        )
    }
}

impl RecordSink for QueueSink {
    fn send(&self, record: LogRecord) {
        if self.tx.try_send(record).is_err() && !self.dropped.swap(true, Ordering::Relaxed) {
            eprintln!(
                "[rushwind.logging] {} sink queue full or closed; dropping records",
                self.name
            );
        }
    }
}
