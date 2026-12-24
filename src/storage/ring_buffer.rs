use crate::storage::key::StreamKey;
use crate::types::DataValue;
use crate::types::Record;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn now_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Acknowledgement failure. Kept structured so the flusher's authoritative
/// index-budget rejection survives the channel as `IndexRamLimitExceeded`
/// instead of degrading to a `Storage(String)`.
#[derive(Debug, Clone)]
pub enum AckError {
    IndexRam {
        max_bytes: u64,
        current_bytes: u64,
        /// Set for a batch-level rejection so the caller can name the key.
        key: Option<String>,
        /// Set when the rejection is a per-namespace quota (names the namespace).
        namespace: Option<String>,
    },
    Message(String),
}

/// Sentinel value to signal flusher thread shutdown.
#[derive(Debug, Clone, Copy)]
pub struct ShutdownSentinel;

/// Represents write operations enqueued in the group-commit ring buffer.
pub(crate) enum LogEntry {
    Single {
        /// Namespace path (empty for the default namespace).
        namespace: Vec<String>,
        /// Per-namespace index-RAM counter, looked up once by the caller.
        ns_ram: Arc<AtomicU64>,
        stream_name: String,
        key: StreamKey,
        value: DataValue,
        is_tombstone: bool,
        response_tx: SyncSender<Result<Record, AckError>>,
    },
    TombstoneBatch {
        namespace: Vec<String>,
        ns_ram: Arc<AtomicU64>,
        stream_name: String,
        keys: Vec<StreamKey>,
        response_tx: SyncSender<Result<Vec<Record>, AckError>>,
    },
    /// Persistent stream-drop marker. Recovery removes the stream from the
    /// stream registry when it sees this frame, while historical frames stay
    /// readable through `history()`.
    DropStream {
        namespace: Vec<String>,
        ns_ram: Arc<AtomicU64>,
        stream_name: String,
        response_tx: SyncSender<Result<(), AckError>>,
    },
    /// All-or-nothing active-record batch. The flusher validates every new key
    /// against the index budget before writing any frame, so a single
    /// over-budget key rejects the whole batch and nothing is applied.
    Batch {
        namespace: Vec<String>,
        ns_ram: Arc<AtomicU64>,
        records: Vec<(String, StreamKey, DataValue)>,
        response_tx: SyncSender<Result<Vec<Record>, AckError>>,
    },
    /// One-frame replacement of an existing key. A single active frame (no
    /// tombstone) makes upsert/update atomic with respect to torn tails: the
    /// old frame stays live until the new frame is durable.
    Replace {
        namespace: Vec<String>,
        ns_ram: Arc<AtomicU64>,
        stream_name: String,
        key: StreamKey,
        value: DataValue,
        response_tx: SyncSender<Result<Record, AckError>>,
    },
    /// Shutdown signal for clean flusher thread termination.
    Shutdown,
}

/// Thread-safe client interface to enqueue writes into the background flusher.
#[derive(Clone)]
pub struct LogRingBuffer {
    tx: std::sync::mpsc::SyncSender<LogEntry>,
    pending: Arc<AtomicU64>,
    last_progress_ms: Arc<AtomicU64>,
}

impl LogRingBuffer {
    pub(crate) fn new(
        tx: std::sync::mpsc::SyncSender<LogEntry>,
        pending: Arc<AtomicU64>,
        last_progress_ms: Arc<AtomicU64>,
    ) -> Self {
        Self {
            tx,
            pending,
            last_progress_ms,
        }
    }

    fn note_enqueued(&self) {
        let previous = self.pending.fetch_add(1, Ordering::SeqCst);
        if previous == 0 {
            self.last_progress_ms.store(now_ms_u64(), Ordering::SeqCst);
        }
    }

    /// Enqueues a write transaction and blocks until execution by the background flusher.
    /// This provides a synchronous API with high-throughput group-commits under the hood.
    pub fn append(
        &self,
        stream_name: &str,
        key: StreamKey,
        value: DataValue,
        is_tombstone: bool,
    ) -> crate::error::Result<Record> {
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        let entry = LogEntry::Single {
            namespace: Vec::new(),
            ns_ram: Arc::new(AtomicU64::new(0)),
            stream_name: stream_name.to_string(),
            key,
            value,
            is_tombstone,
            response_tx,
        };

        self.tx_send(entry)?;

        rx.recv()
            .map_err(|e| {
                crate::error::LivenError::Internal(format!(
                    "LogRingBuffer coordination error: {}",
                    e
                ))
            })?
            .map_err(Into::into)
    }

    /// Enqueues a transaction without waiting for response.
    pub(crate) fn tx_send(&self, entry: LogEntry) -> crate::error::Result<()> {
        self.note_enqueued();
        self.tx.send(entry).map_err(|_| {
            self.pending.fetch_sub(1, Ordering::SeqCst);
            crate::error::LivenError::FlusherTerminated
        })
    }

    /// Sends the shutdown sentinel to the flusher thread.
    pub fn send_shutdown(&self) -> crate::error::Result<()> {
        self.tx
            .send(LogEntry::Shutdown)
            .map_err(|_| crate::error::LivenError::FlusherTerminated)
    }
}
