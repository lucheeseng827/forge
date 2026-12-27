//! The one error type the whole coordinator speaks.

/// Errors surfaced by the queue, workers, store, ingest, and the run loop.
///
/// Backend crates wrap their native errors into the `String`-carrying variants so
/// `forge-core` stays free of backend dependencies.
#[derive(Debug, thiserror::Error)]
pub enum ForgeError {
    #[error("queue: {0}")]
    Queue(String),

    #[error("worker: {0}")]
    Worker(String),

    /// The **endpoint** failed, not the item: it refused or dropped the connection, or
    /// it answered errors while its own health check was failing too. Kept apart from
    /// [`Worker`](ForgeError::Worker) because the two want opposite handling — an item
    /// that failed is quarantined, an item whose worker died is handed back to the
    /// queue for another worker. Also what [`BatchRun`](crate::BatchRun) returns when
    /// the whole fleet stays down past its grace; the work is still pending, so a
    /// resume is correct.
    #[error("worker unavailable: {reason}")]
    WorkerUnavailable {
        reason: String,
        /// Whether the item had been sent when the worker went away. An item that was
        /// still waiting for a slot cannot be what killed it, and is never counted as a
        /// suspect however often that happens.
        item_sent: bool,
    },

    #[error("store: {0}")]
    Store(String),

    #[error("ingest: {0}")]
    Ingest(String),

    #[error("config: {0}")]
    Config(String),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}
