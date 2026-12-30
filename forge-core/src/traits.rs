//! The three seams the brain drives. Concrete backends (SQLite queue, HTTP
//! worker, JSONL store) live in sibling crates and implement these. `forge-core`
//! depends only on the traits, never the impls — so the CLI, the agent, and any
//! other embedder all reuse the same loop.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::error::ForgeError;
use crate::models::ModelList;
use crate::types::{Item, ItemResult, Shard, TerminalBatch, WorkerSpec};

/// A snapshot of queue cardinalities, for `forge status` and the loop's
/// drain-complete check.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueCounts {
    pub pending: u64,
    pub leased: u64,
    pub done: u64,
    pub dead: u64,
}

impl QueueCounts {
    pub fn total(&self) -> u64 {
        self.pending + self.leased + self.done + self.dead
    }

    /// The run is drained when nothing is pending or in flight.
    pub fn is_drained(&self) -> bool {
        self.pending == 0 && self.leased == 0
    }

    /// Seconds until nothing is left, if items go on finishing at this rate. `None` when
    /// nothing is left, or nothing is finishing.
    pub fn eta_secs(&self, items_per_sec: f64) -> Option<u64> {
        let left = self.pending + self.leased;
        (left > 0 && items_per_sec > 0.0).then(|| (left as f64 / items_per_sec).ceil() as u64)
    }
}

/// A durable, **single-writer** work queue with lease/visibility-timeout
/// semantics. The single-writer rule is what makes the lease transaction safe
/// without row locks — there is exactly one coordinator.
pub trait Queue {
    /// Idempotent hydrate: insert one `Pending` row per `custom_id`, skipping ids
    /// already present (so re-ingest on resume is a no-op). Returns rows inserted.
    async fn enqueue(&self, items: &[Item]) -> Result<u64, ForgeError>;

    /// Atomically lease up to `limit` `Pending` (or expired-`Leased`) items:
    /// set `status = Leased`, `leased_until = now + lease_for`, `attempts += 1`.
    async fn lease(&self, limit: usize, lease_for: Duration) -> Result<Vec<Item>, ForgeError>;

    /// The distinct `model`s named by the items not finished yet, `""` standing for an
    /// item that names none. A run asks once, and only when a worker says what it serves.
    ///
    /// The default is `None`: this backend cannot say, and items are then leased to any
    /// worker, whatever they name.
    async fn models(&self) -> Result<Option<Vec<String>>, ForgeError> {
        Ok(None)
    }

    /// [`lease`](Queue::lease), of `Pending` items naming one of `models` (as
    /// [`models`](Queue::models) reports them), those of the first model first. Called only
    /// on a backend that reports them.
    async fn lease_models(
        &self,
        _models: &[String],
        _limit: usize,
        _lease_for: Duration,
    ) -> Result<Vec<Item>, ForgeError> {
        Err(ForgeError::Queue(
            "this queue reports models but cannot lease by them".into(),
        ))
    }

    /// `Leased → Done`. Called **only after** the result is durably in the store.
    ///
    /// **Lease-fenced:** `attempt` is the lease generation returned by [`lease`]
    /// (the post-increment `attempts`). The transition applies only while the row
    /// still carries that generation, so a stale worker whose lease expired and was
    /// re-leased to a newer attempt cannot close it. Returns `true` if the row was
    /// transitioned, `false` if the lease was stale (a harmless no-op — the store
    /// write already de-duplicated the result).
    async fn ack(&self, custom_id: &str, attempt: u32) -> Result<bool, ForgeError>;

    /// Reaper: `Leased → Pending` for every item whose `leased_until < now`.
    /// Returns the count re-queued. This is the entire spot-survival mechanism on
    /// the coordinator side — no heartbeat needed in the OSS core.
    async fn reap(&self) -> Result<u64, ForgeError>;

    /// Lease each of these for `lease_for` from now, if the caller still has it: `(custom_id,
    /// attempt)`, fenced like [`ack`](Queue::ack). For items that wait their turn on a busy
    /// worker, which nobody is slow with yet.
    ///
    /// The default does nothing. Their leases may then run out while they wait, and the
    /// reaper gives them to someone a second time.
    async fn renew(&self, _held: &[(String, u32)], _lease_for: Duration) -> Result<(), ForgeError> {
        Ok(())
    }

    /// `Leased → DeadLetter` once retries are exhausted, recording `error`.
    /// Lease-fenced on `attempt` exactly like [`ack`](Queue::ack); returns whether
    /// the (still-current) lease was transitioned.
    async fn dead_letter(
        &self,
        custom_id: &str,
        attempt: u32,
        error: &str,
    ) -> Result<bool, ForgeError>;

    /// `Leased → Pending`, recording `error`: hand an item back because its **worker**
    /// failed, not the item. Lease-fenced on `attempt` exactly like
    /// [`ack`](Queue::ack), and `attempts` is **not** rolled back — it is the lease
    /// generation the fence compares, and it is what bounds how often an item that
    /// takes engines down with it can be tried.
    ///
    /// The default does nothing and returns `false`, which is correct for a backend
    /// that has not implemented it: the item stays leased and the reaper re-queues it
    /// when the lease expires. The cost is only that wait.
    async fn release(
        &self,
        _custom_id: &str,
        _attempt: u32,
        _error: &str,
    ) -> Result<bool, ForgeError> {
        Ok(false)
    }

    /// Current cardinalities by state.
    async fn counts(&self) -> Result<QueueCounts, ForgeError>;

    /// Record an ingest checkpoint — a contiguous [`Shard`] of the input that has been
    /// durably hydrated. Called by `forge_shard::ingest_jsonl` **after** the batch's
    /// [`enqueue`](Queue::enqueue) commits, so a recorded shard is always ≤ what is
    /// actually hydrated. Default: a no-op (a backend without a seek index simply
    /// re-scans from the start on a re-ingest — correct, just not seek-optimized).
    async fn record_shard(&self, _shard: &Shard) -> Result<(), ForgeError> {
        Ok(())
    }

    /// The ingest high-water mark: `(byte_offset, line_no)` through which the input has
    /// been durably hydrated (the max over recorded [`Shard`]s), or `None` if nothing
    /// has been recorded. A re-ingest **seeks** to `byte_offset` instead of re-reading
    /// the hydrated prefix (`enqueue` is idempotent, so re-reading is only wasted work).
    /// Default `None` keeps every existing backend correct (a full re-scan).
    async fn hydrated_through(&self) -> Result<Option<(u64, u64)>, ForgeError> {
        Ok(None)
    }

    /// A run is starting on this queue. What [`record_progress`](Self::record_progress)
    /// kept for an earlier one says nothing about its speed. Default: a no-op.
    async fn start_progress(&self) -> Result<(), ForgeError> {
        Ok(())
    }

    /// `finished` items reached a terminal state since this was last called. A run calls
    /// it every [`PROGRESS_EVERY`](crate::PROGRESS_EVERY), so that another process can
    /// tell how fast it is going. Default: a no-op, and the speed is then not known.
    async fn record_progress(&self, _finished: u64) -> Result<(), ForgeError> {
        Ok(())
    }

    /// The items naming these models are waiting for a worker that is down. Replaces what
    /// was recorded before, so that another process can tell what a run is waiting for.
    /// Default: a no-op.
    async fn record_waiting(&self, _models: &[String]) -> Result<(), ForgeError> {
        Ok(())
    }
}

/// One interchangeable, black-box, OpenAI-compatible engine endpoint. A `Worker`
/// answers *which* endpoint serves an identical request — never *how* a task runs
/// (that distinction is the dagron `Executor` boundary).
pub trait Worker {
    /// The declared capability of this endpoint.
    fn spec(&self) -> &WorkerSpec;

    /// Cached readiness, updated out-of-band by a health probe. Synchronous so the
    /// dispatch loop can pick a worker without awaiting.
    fn is_ready(&self) -> bool;

    /// Why it is not ready, when that is more than that it is down. For the operator.
    fn why_not_ready(&self) -> Option<String> {
        None
    }

    /// Cached queue-depth signal for **load-aware dispatch** (ROADMAP B3): lower =
    /// less loaded, `None` = unknown. Synchronous and cached exactly like
    /// [`is_ready`](Worker::is_ready) (refreshed out-of-band by
    /// [`probe`](Worker::probe)), so the dispatch pick stays a plain index — no await
    /// inside the fan-out. This is pure **flow control**: the loop biases toward the
    /// least-loaded *interchangeable* worker; it is never a per-item routing decision
    /// (that would cross the dagron boundary). Default `None` keeps every existing
    /// impl source-compatible and degrades dispatch to round-robin.
    fn load(&self) -> Option<u32> {
        None
    }

    /// The models this worker says it serves, or `None` when it has not said. Cached like
    /// [`load`](Worker::load), and the same `Arc` until the list changes. An item that
    /// names a model is given to a worker that serves it. Default: `None`, and the worker
    /// is given any item.
    fn models(&self) -> Option<Arc<ModelList>> {
        None
    }

    /// How many requests this worker will actually run at once **right now**. The run
    /// loop sizes leases from it, so a worker that has backed off is given only what it
    /// can start on, instead of holding leases it cannot serve while its peers sit
    /// idle. Default: the declared cap, which is right for a worker with no adaptive
    /// limiter.
    fn window(&self) -> usize {
        self.spec().concurrency_limit.max(1)
    }

    /// Refresh and return readiness (a health probe, for impls that have one). The
    /// run loop calls this at startup, on a timer
    /// ([`RunConfig::probe_every`](crate::RunConfig::probe_every)) and whenever the
    /// whole fleet looks down. An implementation must bound its own wait: a probe that
    /// never returns is a worker whose state never changes.
    /// Default: a no-op that returns the current [`is_ready`](Worker::is_ready).
    async fn probe(&self) -> bool {
        self.is_ready()
    }

    /// Submit one item to the engine and return its result. The implementation
    /// owns the in-flight semaphore (= `concurrency_limit`) and the
    /// backoff-with-full-jitter retry; it returns `Err` only when retries are
    /// exhausted (→ the caller dead-letters the item) — or
    /// [`ForgeError::WorkerUnavailable`] as soon as it knows the **endpoint** is what
    /// failed (→ the caller hands the item back to the queue).
    async fn submit(&self, item: &Item) -> Result<ItemResult, ForgeError>;

    /// [`submit`](Worker::submit), calling `started` once the item has stopped waiting for a
    /// slot: neither its lease nor its latency counts from before that. Default: at once,
    /// which is right for a worker that has a slot for everything its
    /// [`window`](Worker::window) lets in.
    async fn submit_telling(
        &self,
        item: &Item,
        started: &(dyn Fn() + Sync),
    ) -> Result<ItemResult, ForgeError> {
        started();
        self.submit(item).await
    }
}

/// The result sink, keyed by `custom_id`, order-independent. Writes must be
/// idempotent (a re-run after an expired lease writes the same id again).
pub trait ResultStore {
    /// Persist a successful result, idempotently keyed by `custom_id`. Returns
    /// after the write is durable — the loop acks the queue only once this
    /// resolves.
    async fn put(&self, result: &ItemResult) -> Result<(), ForgeError>;

    /// Persist a terminal failure to the dead-letter sink.
    async fn dead_letter(&self, result: &ItemResult) -> Result<(), ForgeError>;

    /// The set of `custom_id`s already emitted, for dedup-on-resume. (Local JSONL:
    /// scan the file; object store: a sidecar manifest so this stays O(emitted)
    /// rather than re-reading object storage.)
    async fn emitted_ids(&self) -> Result<HashSet<String>, ForgeError>;
}

/// A pull reader over the terminal records a result store already holds, successes
/// and dead-letters kept apart — the recovery seam `forge rebuild` drives.
///
/// This exists because [`ResultStore::emitted_ids`] is the wrong shape for recovery
/// twice over: it merges `done` and `dead` into one set, and it materializes that set
/// in RAM. A rebuild of a 50M-item run needs neither. Pages come out one bounded
/// chunk at a time, so peak memory is the chunk, not the run.
///
/// A reader is a *snapshot in intent*: it is driven to exhaustion against a store
/// nothing is writing to (the run whose checkpoint was lost is, by definition, not
/// running). It makes no promise about a store being appended to concurrently.
pub trait TerminalReader {
    /// The next page of at most `max.max(1)` records. An **empty** page means the
    /// store is exhausted; a short page does not, so the caller must loop until empty
    /// rather than until short.
    ///
    /// `max` is clamped to 1 rather than honoured, because the alternatives are both
    /// worse: returning an empty page for `max == 0` would read as exhaustion and
    /// silently truncate a recovery, and erroring would push a check into every
    /// caller for an argument none of them has a reason to pass. One record is the
    /// smallest answer that still means "there is more".
    async fn next_batch(&mut self, max: usize) -> Result<TerminalBatch, ForgeError>;
}
