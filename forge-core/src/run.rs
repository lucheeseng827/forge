//! [`BatchRun`] — the embeddable fan-out loop. The whole point of forge in one
//! type: lease independent items, dispatch each to a ready interchangeable worker,
//! write the result to the store **then** ack the queue, and let the reaper
//! re-queue anything a dead/spot-killed worker left leased. No task graph, no
//! sequencing, no successors — a homogeneous work-distribution loop.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::future::{join, join_all, select, Either};
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Notify;

use crate::error::ForgeError;
use crate::models::{place, Candidate, Placement};
use crate::now_ms;
use crate::reserve::Reserve;
use crate::retry::RetryPolicy;
use crate::traits::{Queue, ResultStore, Worker};
use crate::types::{Item, ItemResult, JobTotals, TokenUsage};

/// Multiplier applied to the peak observed per-item latency when growing the lease
/// TTL — enough headroom that a slow-but-healthy generation isn't re-queued under it.
const LEASE_LATENCY_FACTOR: u64 = 2;

/// Blocking-pool ceiling for every forge process. See [`runtime`].
pub const MAX_BLOCKING_THREADS: usize = 16;

/// The runtime every forge binary runs on — one place decides how a forge process is
/// scheduled, the way `init_logging` decides how one logs.
///
/// It exists for one line: `max_blocking_threads`. Tokio's default is **512**, and
/// every queue operation is a `spawn_blocking` (SQLite is synchronous) that then takes
/// the queue's single `Mutex<Connection>`. The window below keeps up to
/// `Σ worker concurrency` items in flight — 1024 in the scale bench — so ~1024 blocking
/// closures queue at once and tokio answers by spawning threads until it hits its
/// ceiling. Measured at N=50k, 64 workers: 518 threads and **349 MiB** peak RSS, of
/// which 5.4 GiB/1M-items' worth was glibc per-thread malloc arenas (one 64 MiB arena
/// per thread, capped at `8 × ncores`, dirty pages never returned to the OS — so it
/// climbs with core count, not with N, which is why CI never saw it).
///
/// The threads bought **nothing**: throughput is flat from 2 to 512 (251–269 items/s)
/// because the connection mutex serialises them anyway. At 16 the same run peaks at
/// 46 MiB and is marginally the *fastest* of the set, while leaving ~8× headroom over
/// the measured need (~2) for the other blocking users — `tokio::fs` writes in
/// forge-store and a multi-tenant intake — so nothing queues behind queue ops.
pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(MAX_BLOCKING_THREADS)
        .build()
        .expect("tokio runtime")
}

/// The effective lease TTL for the next round. Grows the configured `base` toward
/// `max` once observed latency suggests the fixed TTL would expire while a slow
/// generation is still in flight (which would wastefully re-dispatch a healthy
/// item). `peak_ms` is the longest a *successful* item has taken so far — 0 before
/// any completes, so the first rounds just use `base`. Tolerates a `max < base`
/// misconfiguration by treating `base` as the floor.
fn adaptive_lease(base: Duration, max: Duration, peak_ms: u64) -> Duration {
    let ceiling = max.max(base);
    let grown = Duration::from_millis(peak_ms.saturating_mul(LEASE_LATENCY_FACTOR));
    grown.clamp(base, ceiling)
}

/// The leases a run has out.
///
/// A lease is how long an item may take once a worker has begun on it. One that still waits
/// for a slot, because other batches have the endpoint, keeps its lease however long that
/// takes: let go, it would be leased and run a second time.
#[derive(Default)]
struct Leases(Mutex<HashMap<String, Lease>>);

struct Lease {
    attempt: u32,
    until: Instant,
    started: Option<Instant>,
}

impl Leases {
    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn take(&self, items: &[Item], until: Instant) {
        let mut out = self.0.lock().unwrap();
        for item in items {
            let lease = Lease {
                attempt: item.attempts,
                until,
                started: None,
            };
            out.insert(item.custom_id.clone(), lease);
        }
    }

    /// Unless it has been leased again since.
    fn with(&self, item: &Item, then: impl FnOnce(&mut HashMap<String, Lease>)) {
        let mut out = self.0.lock().unwrap();
        let current = out.get(&item.custom_id);
        if current.is_some_and(|l| l.attempt == item.attempts) {
            then(&mut out);
        }
    }

    fn start(&self, item: &Item, now: Instant) {
        self.with(item, |out| {
            let lease = out.get_mut(&item.custom_id).expect("checked present");
            lease.started = Some(now);
        });
    }

    fn end(&self, item: &Item) {
        self.with(item, |out| {
            out.remove(&item.custom_id);
        });
    }

    /// Those to be renewed for `lease_for`, taken as renewed: past half of it, and not long
    /// enough for an item that begins now, or began only after a wait.
    fn due(&self, now: Instant, lease_for: Duration) -> Vec<(String, u32)> {
        let mut out = self.0.lock().unwrap();
        let mut due = Vec::new();
        for (id, lease) in out.iter_mut() {
            let owed = lease.started.unwrap_or(now) + lease_for.mul_f32(0.9);
            if owed > lease.until && lease.until < now + lease_for / 2 {
                lease.until = now + lease_for;
                due.push((id.clone(), lease.attempt));
            }
        }
        due
    }
}

/// What a single item's dispatch resolved to (folded into [`JobTotals`]).
enum Dispatched {
    Done(TokenUsage),
    Dead,
    /// The worker failed, not the item: it went back to the queue for another worker.
    Returned,
}

/// Tunables for a run. Defaults are conservative; the CLI overrides from flags.
#[derive(Debug, Clone, Copy)]
pub struct RunConfig {
    /// Visibility timeout floor: the lease TTL the reaper uses before any latency is
    /// observed. The effective TTL grows from here toward [`lease_max`](Self::lease_max)
    /// as the run learns how long items actually take, so a slow generation isn't
    /// re-queued mid-flight.
    pub lease_for: Duration,
    /// Cap on the (adaptive) lease TTL. Bounds how long a genuinely dead worker's
    /// items stay leased before the reaper reclaims them.
    pub lease_max: Duration,
    /// How many items to lease per round trip to the queue.
    pub lease_batch: usize,
    /// How long to wait before re-polling when nothing is leasable yet.
    pub poll_interval: Duration,
    /// How long to wait for at least one worker to become ready before giving up
    /// (so a transient fleet outage is survived, but a misconfigured endpoint
    /// errors out instead of hanging forever).
    pub ready_grace: Duration,
    /// The **worker** owns the retry loop within one lease
    /// ([`Worker::submit`](crate::Worker::submit) returns `Err` only once its own
    /// `RetryPolicy` is exhausted), so set the policy on each worker (e.g.
    /// `HttpWorker::with_retry`) to change that.
    ///
    /// The dispatch loop reads one thing from it: `max_attempts` also bounds how many
    /// **leases** an item gets when its worker keeps dying under it. An item handed back
    /// that many times is dead-lettered, because the likeliest reading by then is that
    /// the item is what is killing the engines.
    pub retry: RetryPolicy,
    /// Bias dispatch toward the least-loaded ready worker using each engine's own
    /// queue-depth metric ([`Worker::load`](crate::Worker::load)), instead of flat
    /// round-robin (ROADMAP B3). Default `true`; it is a no-op when no worker exposes
    /// a load (every `load()` is `None` → exact round-robin), so it's safe on by
    /// default. Set `false` to force round-robin regardless.
    pub load_aware: bool,
    /// How often to emit a progress line while the run is working.
    ///
    /// A multi-hour job used to log nothing at all between "starting" and "done", so an
    /// operator watching a log stream could not tell a working run from a wedged one —
    /// the "your batch jobs run at 2am alone" complaint, in the one place forge is
    /// supposed to answer it. The heartbeat is what makes a silent stream diagnosable.
    ///
    /// `Duration::ZERO` disables it.
    pub progress_every: Duration,
    /// How often to re-probe every worker while the run is working.
    ///
    /// This is what lets the dispatcher notice a worker that died, one that came back,
    /// and how deep each engine's queue is *now* rather than at startup. Probes run
    /// beside the dispatch loop, so a slow one never holds it up.
    ///
    /// `Duration::ZERO` disables it: workers are then probed only at the start and when
    /// none is ready.
    pub probe_every: Duration,
}

/// How often a run records how much it has finished ([`Queue::record_progress`]).
pub const PROGRESS_EVERY: Duration = Duration::from_secs(5);

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            lease_for: Duration::from_secs(300),
            lease_max: Duration::from_secs(1800),
            lease_batch: 256,
            poll_interval: Duration::from_millis(250),
            ready_grace: Duration::from_secs(60),
            retry: RetryPolicy::default(),
            load_aware: true,
            // 30s: frequent enough that a stalled run is obvious within a coffee break,
            // rare enough that a 10-hour job adds ~1200 lines rather than drowning the
            // stream. It is wall-clock, not per-item, so a fast job stays quiet.
            progress_every: Duration::from_secs(30),
            // Short against anything a GPU box does (dying, rebooting, loading a model)
            // and nothing against its load: one small GET per worker.
            probe_every: Duration::from_secs(5),
        }
    }
}

/// Compute the per-item worker assignment for one dispatched batch — the **B3
/// load-aware** pick, factored out as a pure function so it's deterministic and
/// unit-testable without real workers.
///
/// `loads[w]`/`caps[w]` are the cached load (lower = less loaded, `None` = unknown)
/// and in-flight capacity of ready worker `w`; `base` rotates round-robin across
/// rounds. Returns `assign` of length `n_items` where `assign[i]` is the index into
/// the ready slice for item `i`.
///
/// - **Fallback (no-op guarantee):** if `load_aware` is off *or* every worker's load
///   is unknown, this is exactly the prior flat round-robin `(base + i) % n` — so B3
///   changes nothing on a fleet that exposes no metric.
/// - **Biased:** otherwise fill workers **least-loaded first, up to each worker's
///   capacity** (unknown-load workers sort last). Each worker's own AIMD semaphore is
///   still the hard in-flight cap, so this only decides *order/share*, never
///   oversubscribes — and a small batch lands entirely on the idlest engine(s).
fn dispatch_assignment(
    loads: &[Option<u32>],
    caps: &[usize],
    base: usize,
    n_items: usize,
    load_aware: bool,
) -> Vec<usize> {
    let n = loads.len();
    debug_assert!(n >= 1 && caps.len() == n);

    let any_known = load_aware && loads.iter().any(Option::is_some);
    if !any_known {
        // No load signal → rotation-fair round-robin, but **capacity-bounded**: a
        // worker whose `caps[w]` (its currently-free slots, when the caller passes
        // free slots rather than full capacity) is exhausted is skipped, so a busy
        // worker never accumulates a backlog that head-of-line-blocks the window.
        // If the caller leases more than the total capacity (legacy callers passing
        // full caps), fall back to the exact flat `(base + i) % n` rotation.
        let total: usize = caps.iter().sum();
        if n_items > total {
            return (0..n_items).map(|i| (base + i) % n).collect();
        }
        let mut free = caps.to_vec();
        let mut assign = Vec::with_capacity(n_items);
        let mut cursor = base;
        while assign.len() < n_items {
            // Next worker in rotation with a free slot (total ≥ n_items guarantees one).
            let mut w = cursor % n;
            while free[w] == 0 {
                w = (w + 1) % n;
            }
            free[w] -= 1;
            assign.push(w);
            cursor = w + 1;
        }
        return assign;
    }

    // Order ready workers by (load asc, round-robin-rotated tiebreak) so equal-load
    // workers still rotate fairly across rounds. Unknown load sorts last (u32::MAX).
    let rot = base % n;
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&w| (loads[w].unwrap_or(u32::MAX), (w + n - rot) % n));

    // Fill least-loaded first, bounded by each worker's capacity. A worker with no
    // capacity left (the caller passes FREE slots) is skipped outright — assigning
    // it anyway would queue the item behind its semaphore and reintroduce
    // head-of-line blocking inside the window.
    let mut assign = Vec::with_capacity(n_items);
    for &w in &order {
        if assign.len() == n_items {
            break;
        }
        let take = caps[w].min(n_items - assign.len());
        for _ in 0..take {
            assign.push(w);
        }
    }
    // Guard: if total capacity somehow underflows the batch (the caller leases
    // ≤ capacity, so this is dead-code insurance), round-robin the remainder.
    while assign.len() < n_items {
        assign.push(order[assign.len() % n]);
    }
    assign
}

/// The next completion in the window, or `None` once a probe round lands first (or the
/// window is empty). Dropping `StreamExt::next` loses nothing — the futures stay in the
/// window — so racing it is safe.
async fn next_or_probed<F: std::future::Future>(
    window: &mut FuturesUnordered<F>,
    probed: &Notify,
) -> Option<F::Output> {
    let probed = std::pin::pin!(probed.notified());
    match select(window.next(), probed).await {
        Either::Left((completion, _)) => completion,
        Either::Right(_) => None,
    }
}

/// Who may take what, kept while a run goes on. See [`BatchRun::refresh`].
#[derive(Default)]
struct Placed {
    /// The fleet the rest was worked out for.
    fleet: Vec<Candidate>,
    /// The models the items name; `None` until a worker says what it serves.
    named: Option<Vec<String>>,
    now: Placement,
    /// Workers the operator has been told get nothing.
    told_idle: Vec<usize>,
    /// How many items to give to the workers that are a reserve.
    reserve_takes: u64,
    told_reserve: bool,
}

/// Drives a queue, a set of interchangeable workers, and a result store to
/// completion. Generic over the three traits so the same loop runs over SQLite +
/// HTTP + JSONL today and other backends later, with zero `dyn` dispatch.
pub struct BatchRun<Q, W, S> {
    queue: Q,
    workers: Vec<W>,
    store: S,
    cfg: RunConfig,
    /// Longest a *successful* item has taken (ms) — drives the adaptive lease TTL.
    /// Monotonic (conservative: errs toward a longer lease, never a premature
    /// re-queue), bounded by `cfg.lease_max`.
    peak_latency_ms: AtomicU64,
    /// Items finished since the last [`Queue::record_progress`].
    finished: AtomicU64,
    leases: Leases,
    /// Set when some workers are only there to meet a deadline, and there is one.
    reserve: Option<Mutex<Reserve>>,
    /// Cooperative stop signal. See [`BatchRun::with_shutdown`].
    shutdown: Option<Arc<AtomicBool>>,
}

impl<Q, W, S> BatchRun<Q, W, S>
where
    Q: Queue,
    W: Worker,
    S: ResultStore,
{
    /// Construct a run. Hydrate the queue first (e.g. via `forge_shard::ingest_jsonl`);
    /// `run` drains whatever is already enqueued.
    pub fn new(queue: Q, workers: Vec<W>, store: S) -> Self {
        Self {
            queue,
            workers,
            store,
            cfg: RunConfig::default(),
            peak_latency_ms: AtomicU64::new(0),
            finished: AtomicU64::new(0),
            leases: Leases::default(),
            reserve: None,
            shutdown: None,
        }
    }

    /// Override the run configuration.
    pub fn with_config(mut self, cfg: RunConfig) -> Self {
        self.cfg = cfg;
        self
    }

    /// Attach a cooperative stop signal — the graceful-drain seam.
    ///
    /// When the flag flips, [`run`](Self::run) stops leasing **new** work and lets
    /// everything already in flight finish, result-before-ack, exactly as it would
    /// have. It then returns normally with the totals it achieved. Items that were
    /// never leased are still `Pending`, so [`JobTotals`] reports work remaining and a
    /// `resume` picks up precisely where this left off.
    ///
    /// This is what a SIGTERM should do. Being killed instead is *correct* — leases
    /// expire, the reaper reclaims them, the store write is idempotent — but it is not
    /// free: every in-flight item is GPU time already spent that has to be spent again,
    /// and nothing can be reclaimed until the lease TTL elapses. On a spot preemption
    /// (a ~30s warning) or a rolling deploy, draining turns that loss into nothing.
    ///
    /// Deliberately **not** a hard abort: dropping the run mid-flight is what the
    /// caller can already do by dropping the future. The point of this seam is the
    /// opposite — to finish what was started.
    pub fn with_shutdown(mut self, flag: Arc<AtomicBool>) -> Self {
        self.shutdown = Some(flag);
        self
    }

    /// When the job is due, in epoch milliseconds: what the workers that are a
    /// [`reserve`](crate::WorkerSpec::reserve) go by. They are given as many items as the
    /// others will not get to by then, going by how fast those have been. Without a deadline
    /// they are given only items that no other worker may take.
    ///
    /// Nothing is stopped when the time has passed. A fleet that is all reserve is an
    /// ordinary fleet.
    pub fn with_deadline(mut self, due: i64) -> Self {
        let reserve = |w: &W| w.spec().reserve;
        let mixed = self.workers.iter().any(reserve) && !self.workers.iter().all(reserve);
        self.reserve = mixed.then(|| Mutex::new(Reserve::new(due, now_ms())));
        self
    }

    /// How many more items the reserve is to be given now. `left` are not finished, and `wf`
    /// is what each worker has of them.
    fn reserve_takes(&self, left: u64, wf: &[usize]) -> u64 {
        let Some(reserve) = &self.reserve else {
            return 0;
        };
        let has = |reserve: bool| -> usize {
            let those = self.workers.iter().zip(wf);
            those
                .filter(|(w, _)| w.spec().reserve == reserve)
                .map(|(_, n)| n)
                .sum()
        };
        let slowest = self.peak_latency_ms.load(Ordering::Relaxed) as i64;
        let left = left.saturating_sub(has(true) as u64);
        let mut reserve = reserve.lock().unwrap();
        reserve.takes(now_ms(), left, has(false), slowest)
    }

    /// Fold one completed dispatch into the run's totals, or stop the run on a fatal error.
    fn tally(
        &self,
        worker: usize,
        outcome: Result<Dispatched, ForgeError>,
        totals: &mut JobTotals,
    ) -> Result<(), ForgeError> {
        match outcome? {
            Dispatched::Done(usage) => totals.record_done(&usage),
            Dispatched::Dead => totals.items_dead += 1,
            // Not terminal: it is counted when some worker finishes it.
            Dispatched::Returned => return Ok(()),
        }
        if let Some(reserve) = &self.reserve {
            if !self.workers[worker].spec().reserve {
                reserve.lock().unwrap().others_finished_one();
            }
        }
        Ok(())
    }

    /// Why nothing is ready, for the operator.
    fn why_none_ready(&self) -> String {
        let why: Vec<String> = self
            .workers
            .iter()
            .filter_map(|w| Some(format!("{}: {}", w.spec().worker_id, w.why_not_ready()?)))
            .collect();
        match why.is_empty() {
            true => "check --workers / engine health".into(),
            false => why.join("; "),
        }
    }

    /// Whether a cooperative stop has been requested.
    fn stopping(&self) -> bool {
        self.shutdown
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Relaxed))
    }

    /// Adaptive TTL: grow with observed latency so a slow generation isn't re-queued
    /// mid-flight, capped at `lease_max`.
    fn lease_for(&self) -> Duration {
        adaptive_lease(
            self.cfg.lease_for,
            self.cfg.lease_max,
            self.peak_latency_ms.load(Ordering::Relaxed),
        )
    }

    /// Borrow the queue (e.g. for a `status`/`sweep` command sharing the handle).
    pub fn queue(&self) -> &Q {
        &self.queue
    }

    /// Whether any worker is currently marked ready.
    pub fn any_ready(&self) -> bool {
        self.workers.iter().any(|w| w.is_ready())
    }

    /// Whether any worker is up, also one that takes nothing for a
    /// [reason of its own](Worker::why_not_ready).
    pub fn any_up(&self) -> bool {
        let up = |w: &W| w.is_ready() || w.why_not_ready().is_some();
        self.workers.iter().any(up)
    }

    /// Probe every worker (best-effort) to refresh cached readiness and load. At once,
    /// not in turn: in a fleet with one unreachable box, probing in turn makes every
    /// other worker's state as stale as that box's timeout.
    async fn probe_all(&self) {
        join_all(self.workers.iter().map(|w| w.probe())).await;
    }

    /// Re-probe the fleet every `probe_every`, forever, waking the dispatch loop after
    /// each round so a worker that recovered is given work now rather than whenever the
    /// next in-flight item happens to finish.
    async fn probe_forever(&self, probed: &Notify) {
        if self.cfg.probe_every.is_zero() {
            return std::future::pending().await;
        }
        loop {
            tokio::time::sleep(self.cfg.probe_every).await;
            self.probe_all().await;
            probed.notify_one();
        }
    }

    /// Record what this run has finished every [`PROGRESS_EVERY`], forever. Beside the
    /// dispatch loop, which can wait longer than that for one slow item. A failure costs
    /// only a reading of the speed, so it never stops the run.
    async fn record_progress_forever(&self) {
        self.finished.store(0, Ordering::Relaxed);
        let mut recorded = self.queue.start_progress().await;
        loop {
            if let Err(e) = recorded {
                tracing::debug!(error = %e, "could not record progress");
            }
            tokio::time::sleep(PROGRESS_EVERY).await;
            let finished = self.finished.swap(0, Ordering::Relaxed);
            recorded = self.queue.record_progress(finished).await;
        }
    }

    /// Bring `placed` up to date with the fleet. Almost always there is nothing to do.
    async fn refresh(&self, placed: &mut Placed) -> Result<(), ForgeError> {
        let fleet: Vec<Candidate> = self
            .workers
            .iter()
            .map(|w| Candidate {
                ready: w.is_ready(),
                held_back: w.spec().reserve && placed.reserve_takes == 0,
                models: w.models(),
            })
            .collect();
        if fleet == placed.fleet {
            return Ok(());
        }
        // Reading what the items name means reading all of them. Workers that all serve the
        // same can do without: every item may go to any of them.
        let differ = fleet.iter().any(|w| w.models != fleet[0].models);
        if placed.named.is_none() && differ {
            placed.named = Some(self.queue.models().await?.unwrap_or_default());
        }
        placed.fleet = fleet;
        self.place_again(placed).await
    }

    async fn place_again(&self, placed: &mut Placed) -> Result<(), ForgeError> {
        let named = placed.named.as_deref().unwrap_or_default();
        let mut now = place(named, &placed.fleet);
        if !now.waiting.is_empty() {
            // The items of that model may be finished by now.
            let left = self.queue.models().await?.unwrap_or_default();
            now.waiting.retain(|m| left.contains(m));
        }
        for &g in &now.idle {
            if !placed.told_idle.contains(&g) {
                placed.told_idle.push(g);
                tracing::info!(
                    worker = %self.workers[g].spec().worker_id,
                    serves = ?placed.fleet[g].models.as_ref().map(|m| &m.names),
                    "worker is given nothing: no item left names a model it serves"
                );
            }
        }
        if now.waiting != placed.now.waiting {
            if !now.waiting.is_empty() {
                tracing::warn!(
                    models = ?now.waiting,
                    "no worker that is up serves these; their items wait"
                );
            }
            self.note_waiting(&now.waiting).await;
        }
        placed.now = now;
        Ok(())
    }

    /// For `forge status`, so failing to costs only that.
    async fn note_waiting(&self, models: &[String]) {
        if let Err(e) = self.queue.record_waiting(models).await {
            tracing::debug!(error = %e, "could not record what the run is waiting for");
        }
    }

    /// Submit one item, checkpoint its result, and ack/dead-letter it. The unit of
    /// concurrency — many of these run at once, throttled by each worker's own
    /// in-flight semaphore. Returns `Err` only on a queue/store failure (a fatal,
    /// stop-the-run condition). A failed item is dead-lettered here; an item whose
    /// *worker* failed goes back to the queue.
    async fn dispatch_one(&self, worker: &W, item: &Item) -> Result<Dispatched, ForgeError> {
        let done = self.dispatch_leased(worker, item).await;
        self.leases.end(item);
        done
    }

    async fn dispatch_leased(&self, worker: &W, item: &Item) -> Result<Dispatched, ForgeError> {
        // Time the WHOLE submit (retries + backoff included), not just a successful
        // result's reported latency. `Worker::submit` owns the retry loop and only
        // returns `Err` after exhaustion, so a slow retry storm or a slow terminal
        // failure must still raise the observed peak — otherwise `lease_for` stays too
        // short, the reaper reclaims a still-running item, and the coordinator
        // dispatches a duplicate. Fed on both branches. From when the item's turn came: a
        // wait for a slot says nothing of how long an item takes.
        let began = OnceLock::new();
        let leases = &self.leases;
        let started = || {
            let now = Instant::now();
            let _ = began.set(now);
            leases.start(item, now);
        };
        let outcome = worker.submit_telling(item, &started).await;
        if let Some(began) = began.get() {
            self.peak_latency_ms
                .fetch_max(began.elapsed().as_millis() as u64, Ordering::Relaxed);
        }
        match outcome {
            Ok(mut result) => {
                result.zone = worker.spec().zone.clone();
                // Checkpoint BEFORE ack — the load-bearing exactly-once-effect ordering.
                self.store.put(&result).await?;
                // Lease-fenced by the item's lease generation. A `false` here means
                // our lease went stale (expired + re-leased); the store write already
                // de-duped, so it's a harmless no-op.
                let acked = self.queue.ack(&item.custom_id, item.attempts).await?;
                if !acked {
                    tracing::debug!(custom_id = %item.custom_id, "ack skipped — lease was stale");
                }
                self.finished.fetch_add(u64::from(acked), Ordering::Relaxed);
                Ok(Dispatched::Done(result.usage))
            }
            // The endpoint failed, not the item. Hand it back for another worker —
            // unless it has already been through its share of dead workers, when the
            // likelier story is that the item is what kills them. An item that was only
            // waiting its turn is no suspect, so it always goes back.
            Err(ForgeError::WorkerUnavailable {
                reason: why,
                item_sent,
            }) if !item_sent || item.attempts < self.cfg.retry.max_attempts.max(1) => {
                tracing::debug!(
                    custom_id = %item.custom_id,
                    worker = %worker.spec().worker_id,
                    lease = item.attempts,
                    error = %why,
                    "worker unavailable; item returned to the queue"
                );
                self.queue
                    .release(&item.custom_id, item.attempts, &why)
                    .await?;
                Ok(Dispatched::Returned)
            }
            Err(err) => {
                // Every other Err means the worker's RetryPolicy is exhausted → this
                // item is poison; quarantine it. (Its latency already fed the adaptive
                // lease above, before this match.)
                let err = match err {
                    ForgeError::WorkerUnavailable { reason, item_sent } => {
                        ForgeError::WorkerUnavailable {
                            reason: format!(
                                "gave up after {} lease(s), each on a worker that failed: {reason}",
                                item.attempts
                            ),
                            item_sent,
                        }
                    }
                    other => other,
                };
                tracing::warn!(custom_id = %item.custom_id, error = %err, "dead-lettering item");
                let mut dead = ItemResult::failed(item, worker.spec().worker_id.clone(), &err);
                dead.zone = worker.spec().zone.clone();
                self.store.dead_letter(&dead).await?;
                let quarantined = self
                    .queue
                    .dead_letter(&item.custom_id, item.attempts, &err.to_string())
                    .await?;
                self.finished
                    .fetch_add(u64::from(quarantined), Ordering::Relaxed);
                Ok(Dispatched::Dead)
            }
        }
    }

    /// Drain the queue to terminal states and return aggregate totals.
    ///
    /// Dispatch is a **sliding window**, not batched waves: up to the fleet's total
    /// capacity (Σ `concurrency_limit` over ready workers) items are in flight at
    /// once, and every completion immediately frees a slot that is topped up with a
    /// fresh lease — so a slow worker only ever occupies *its own* slots and can
    /// never gate the rest of the fleet (no head-of-line blocking at batch
    /// boundaries on heterogeneous fleets). Each worker's own in-flight semaphore
    /// remains the hard throttle, so no engine is oversubscribed.
    ///
    /// Loop invariant — the exactly-once-*effect* ordering: each result is written
    /// to the store **before** its item is acked. A crash in between leaves the
    /// item `Leased`; its lease expires; the reaper re-queues it; the re-run's
    /// idempotent store write is a harmless no-op.
    ///
    /// Workers are re-probed every [`RunConfig::probe_every`] while this runs, so the
    /// fleet it schedules onto is the one that exists now. An item whose worker dies
    /// goes back to the queue instead of being charged with the failure.
    pub async fn run(&self) -> Result<JobTotals, ForgeError> {
        if self.workers.is_empty() {
            return Err(ForgeError::Config("no workers configured".into()));
        }
        // Refresh readiness once before we start handing out leases.
        self.probe_all().await;

        // Beside the loop rather than inside it: the in-flight futures only make
        // progress while the loop awaits them, so a probe awaited there would freeze
        // every item in the window for as long as a dead box takes to time out.
        let probed = Notify::new();
        let beside = std::pin::pin!(join(
            self.probe_forever(&probed),
            self.record_progress_forever()
        ));
        let dispatch = std::pin::pin!(self.dispatch_all(&probed));
        match select(dispatch, beside).await {
            Either::Left((totals, _)) => totals,
            Either::Right(_) => unreachable!("neither ever returns"),
        }
    }

    /// The dispatch loop behind [`run`](Self::run). `probed` fires after each re-probe.
    async fn dispatch_all(&self, probed: &Notify) -> Result<JobTotals, ForgeError> {
        let mut totals = JobTotals::default();
        // Of an earlier call that ended with items in flight, which are nobody's now.
        self.leases.clear();
        let mut rr: usize = 0;
        // When the fleet first went unready; we give up once `ready_grace` of
        // wall-clock has actually elapsed (not a rounded count of poll cycles).
        let mut idle_since: Option<Instant> = None;
        // When all that was left began to wait for workers that are down.
        let mut waiting_since: Option<Instant> = None;
        let mut placed = Placed::default();
        self.note_waiting(&[]).await;
        // The sliding window of in-flight dispatches. Futures borrow `&self`, so
        // there is still no spawn / Arc / Send requirement. Each future resolves to
        // `(worker index, outcome)` so the per-worker in-flight ledger below stays
        // exact as completions land.
        let mut in_flight = FuturesUnordered::new();
        // Per-worker in-flight count (global index into `self.workers`). New leases
        // are assigned only against a worker's FREE slots — this is what prevents a
        // slow worker's backlog from silting up the window and re-creating
        // head-of-line blocking one layer down (at its semaphore).
        let mut wf: Vec<usize> = vec![0; self.workers.len()];
        // Reap on a wall-clock cadence instead of once per wave — topping up happens
        // on every completion, and a queue round-trip per completion is fine, but a
        // reap sweep per completion is not.
        let mut last_reap: Option<Instant> = None;
        // Progress heartbeat state. `started` anchors the rate so an ETA reflects the
        // whole run rather than the last few seconds' jitter.
        let started = Instant::now();
        let mut last_progress = Instant::now();
        let at_start = self.queue.counts().await?;

        loop {
            // A cooperative stop means: lease nothing more, finish what is in flight.
            // Draining the window here (rather than falling through to the readiness
            // and leasing logic below) keeps the shutdown path short and makes it
            // impossible to lease one more item on the way out.
            if self.stopping() {
                if let Some((widx, outcome)) = in_flight.next().await {
                    wf[widx] -= 1;
                    self.tally(widx, outcome, &mut totals)?;
                    continue;
                }
                // Window empty: every dispatched item reached a terminal state and was
                // stored-then-acked. Anything never leased is still Pending, so the
                // caller's totals report work remaining and `resume` is correct.
                tracing::info!(
                    done = totals.items_done,
                    dead = totals.items_dead,
                    "shutdown requested; in-flight work drained, exiting resumable"
                );
                break;
            }

            // Re-queue anything a dead worker left leased, on a poll-interval cadence
            // (and always on the first pass / when the window has fully drained).
            if last_reap.is_none_or(|t| t.elapsed() >= self.cfg.poll_interval)
                || in_flight.is_empty()
            {
                let due = self.leases.due(Instant::now(), self.lease_for());
                if !due.is_empty() {
                    self.queue.renew(&due, self.lease_for()).await?;
                }
                let reaped = self.queue.reap().await?;
                if reaped > 0 {
                    tracing::debug!(reaped, "re-queued expired leases");
                }
                last_reap = Some(Instant::now());
            }

            // Don't lease work no worker can serve; re-probe and wait for the fleet.
            if !self.any_ready() {
                self.probe_all().await;
                if !self.any_ready() {
                    // Let anything already in flight land first (its worker accepted
                    // it before going unready; readiness only gates NEW leases) — or
                    // stop waiting as soon as a probe has looked at the fleet again.
                    if !in_flight.is_empty() {
                        if let Some((widx, outcome)) = next_or_probed(&mut in_flight, probed).await
                        {
                            wf[widx] -= 1;
                            self.tally(widx, outcome, &mut totals)?;
                        }
                        continue;
                    }
                    if self.queue.counts().await?.is_drained() {
                        break;
                    }
                    if idle_since.is_none() {
                        // Once, and not at every poll: it can take until the next day.
                        tracing::warn!(
                            why = %self.why_none_ready(),
                            "no ready worker; waiting for the fleet"
                        );
                    }
                    let waited = idle_since.get_or_insert_with(Instant::now).elapsed();
                    if waited >= self.cfg.ready_grace {
                        return Err(ForgeError::WorkerUnavailable {
                            reason: format!(
                                "no worker became ready within {:?}; {}",
                                self.cfg.ready_grace,
                                self.why_none_ready()
                            ),
                            item_sent: false,
                        });
                    }
                    tokio::time::sleep(self.cfg.poll_interval).await;
                    continue;
                }
            }
            idle_since = None; // a worker is ready

            // Top the window up, one group of workers that may take the same items at a
            // time. Nearly every fleet is one group.
            let left = (at_start.pending + at_start.leased)
                .saturating_sub(totals.items_done + totals.items_dead);
            placed.reserve_takes = self.reserve_takes(left, &wf);
            if placed.reserve_takes > 0 && !placed.told_reserve {
                placed.told_reserve = true;
                tracing::info!(
                    items = placed.reserve_takes,
                    "the job would not be done in time without the reserve; giving it some"
                );
            }
            self.refresh(&mut placed).await?;
            let mut to_reserve = usize::try_from(placed.reserve_takes).unwrap_or(usize::MAX);
            let mut leased = 0;
            for group in &placed.now.groups {
                // Each member's FREE slots right now — its current window minus what it
                // already has in flight. The window and not the declared cap: a worker that
                // has backed off to one request at a time would otherwise still be leased a
                // full cap's worth, and those items would sit behind its limiter, lease
                // clocks running, while its peers idle.
                let mut allowed = to_reserve;
                let free: Vec<usize> = group
                    .workers
                    .iter()
                    .map(|&g| {
                        let free = self.workers[g].window().max(1).saturating_sub(wf[g]);
                        // Held back, and in a group: it takes what nobody else may.
                        if !self.workers[g].spec().reserve || placed.reserve_takes == 0 {
                            return free;
                        }
                        let free = free.min(allowed);
                        allowed -= free;
                        free
                    })
                    .collect();
                // Lease only what has a free slot to start on RIGHT NOW, so no leased item
                // sits idle (with its lease clock running) behind a busy worker's
                // semaphore. `lease_batch` is the per-round-trip ceiling.
                let deficit = free.iter().sum::<usize>().min(self.cfg.lease_batch);
                if deficit == 0 {
                    continue;
                }
                let lease_for = self.lease_for();
                if lease_for > self.cfg.lease_for {
                    tracing::debug!(?lease_for, "lease TTL grown to cover observed latency");
                }
                let batch = match &group.models {
                    None => self.queue.lease(deficit, lease_for).await?,
                    Some(models) => self.queue.lease_models(models, deficit, lease_for).await?,
                };
                leased += batch.len();
                self.leases.take(&batch, Instant::now() + lease_for);

                // The per-item worker pick is the **load-aware** assignment (B3) — a
                // synchronous pre-computed index over each worker's FREE slots (never its
                // full capacity), biased toward the least-loaded engine when metrics are
                // available and capacity-bounded round-robin otherwise — so a saturated
                // worker is skipped, not queued behind.
                let loads: Vec<Option<u32>> = group
                    .workers
                    .iter()
                    .map(|&g| self.workers[g].load())
                    .collect();
                let assign =
                    dispatch_assignment(&loads, &free, rr, batch.len(), self.cfg.load_aware);
                rr = rr.wrapping_add(batch.len());
                for (i, item) in batch.into_iter().enumerate() {
                    let g = group.workers[assign[i]];
                    let worker = &self.workers[g];
                    wf[g] += 1;
                    // What it was given, not what it could have had: there may be nothing
                    // left of this group's models, and more of the next one's.
                    if worker.spec().reserve {
                        to_reserve = to_reserve.saturating_sub(1);
                    }
                    in_flight.push(async move { (g, self.dispatch_one(worker, &item).await) });
                }
            }

            if leased > 0 {
                waiting_since = None;
            } else if in_flight.is_empty() {
                let counts = self.queue.counts().await?;
                if counts.is_drained() {
                    break;
                }
                if counts.leased == 0 && waiting_since.is_none() && placed.named.is_some() {
                    // Enqueued since the models were read, perhaps.
                    placed.named = self.queue.models().await?;
                    self.place_again(&mut placed).await?;
                }
                // Nothing is leased, and nobody took what is pending: it is all for workers
                // that are down. If a reserve could take it, its time will come, but only with
                // a deadline.
                let waiting = &placed.now.waiting;
                let stuck = match &self.reserve {
                    Some(_) => !waiting.is_empty() && !placed.now.in_reserve,
                    None => !waiting.is_empty() || placed.now.groups.is_empty(),
                };
                if counts.leased == 0 && stuck {
                    let waited = waiting_since.get_or_insert_with(Instant::now).elapsed();
                    if waited >= self.cfg.ready_grace {
                        let what = match waiting.is_empty() || placed.now.in_reserve {
                            true => "are only for workers that are down: one that is up is a \
                                     reserve, which gets them only when there is a deadline"
                                .into(),
                            false => format!(
                                "name a model that no worker which is up serves ({})",
                                waiting.join(", ")
                            ),
                        };
                        return Err(ForgeError::WorkerUnavailable {
                            reason: format!(
                                "{} item(s) {what}, and none that may serve them came back \
                                 within {:?}; check --workers / engine health",
                                counts.pending, self.cfg.ready_grace
                            ),
                            item_sent: false,
                        });
                    }
                    self.probe_all().await;
                }
                // Or work is leased elsewhere (e.g. an expired-but-unreaped lease); wait,
                // then reap + re-poll.
                tokio::time::sleep(self.cfg.poll_interval).await;
                continue;
            }

            // Heartbeat. Emitted from the top of the window loop so it fires while the
            // run is genuinely working; a run blocked on an unready fleet reports that
            // separately above, which is the distinction an operator needs.
            if !self.cfg.progress_every.is_zero()
                && last_progress.elapsed() >= self.cfg.progress_every
            {
                last_progress = Instant::now();
                let done = totals.items_done + totals.items_dead;
                let elapsed = started.elapsed().as_secs_f64();
                let rate = if elapsed > 0.0 {
                    done as f64 / elapsed
                } else {
                    0.0
                };
                // ETA only when there is something to divide by: a rate of zero would
                // otherwise print `inf`, which reads as a bug rather than as "no idea
                // yet".
                // What was left when this run started: a resume finds much of the job
                // done already, and is not going to do it again.
                let left = (at_start.pending + at_start.leased).saturating_sub(done);
                let eta_secs = (rate > 0.0 && left > 0).then_some((left as f64 / rate) as u64);
                tracing::info!(
                    done = totals.items_done,
                    dead = totals.items_dead,
                    total = at_start.total(),
                    in_flight = in_flight.len(),
                    items_per_sec = format_args!("{rate:.1}"),
                    eta_secs,
                    tokens = totals.tokens_total(),
                    "progress"
                );
            }

            // Consume exactly ONE completion, then loop to top the freed slot back up
            // — this is what makes the window slide instead of draining in waves. A
            // probe round ends the wait too: it may have found a worker to give work to.
            if let Some((widx, outcome)) = next_or_probed(&mut in_flight, probed).await {
                wf[widx] -= 1;
                self.tally(widx, outcome, &mut totals)?;
            }
        }

        // Authoritative final tally from the queue (covers prior-run progress on a
        // resume); token totals are this run's accumulation.
        let counts = self.queue.counts().await?;
        totals.items_total = counts.total();
        totals.items_done = counts.done;
        totals.items_dead = counts.dead;
        Ok(totals)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::{EndpointKind, ModelList, QueueCounts, WorkerSpec};

    #[test]
    fn adaptive_lease_grows_with_latency_and_caps() {
        let base = Duration::from_secs(300);
        let max = Duration::from_secs(1800);

        // No data yet → the base floor.
        assert_eq!(adaptive_lease(base, max, 0), base);
        // A fast item (100ms × 2 = 200ms) stays at the base.
        assert_eq!(adaptive_lease(base, max, 100), base);
        // A 250s item → 500s lease (2×), between base and cap.
        assert_eq!(adaptive_lease(base, max, 250_000), Duration::from_secs(500));
        // A very slow item is capped at lease_max, not 2× unbounded.
        assert_eq!(adaptive_lease(base, max, 1_000_000), max);
    }

    #[test]
    fn adaptive_lease_tolerates_max_below_base() {
        // Misconfigured lease_max < lease_for: the base is still honored as the floor.
        let base = Duration::from_secs(300);
        let max = Duration::from_secs(100);
        assert_eq!(adaptive_lease(base, max, 0), base);
        assert_eq!(adaptive_lease(base, max, 10_000_000), base);
    }

    /// A queue, worker and store in one. Every transition answers `lease_is_current`, and
    /// the worker fails the item called `poison`.
    struct Fake {
        spec: WorkerSpec,
        lease_is_current: bool,
        models: Option<Arc<ModelList>>,
    }

    fn fake(lease_is_current: bool, models: Option<&str>) -> Fake {
        Fake {
            spec: WorkerSpec::new("w", "http://unused", EndpointKind::Chat),
            lease_is_current,
            models: models.map(|m| {
                Arc::new(ModelList {
                    names: vec![m.to_string()],
                    refuses_others: true,
                })
            }),
        }
    }

    impl Queue for Fake {
        async fn enqueue(&self, _: &[Item]) -> Result<u64, ForgeError> {
            Ok(0)
        }
        async fn lease(&self, _: usize, _: Duration) -> Result<Vec<Item>, ForgeError> {
            Ok(Vec::new())
        }
        async fn ack(&self, _: &str, _: u32) -> Result<bool, ForgeError> {
            Ok(self.lease_is_current)
        }
        async fn reap(&self) -> Result<u64, ForgeError> {
            Ok(0)
        }
        async fn dead_letter(&self, _: &str, _: u32, _: &str) -> Result<bool, ForgeError> {
            Ok(self.lease_is_current)
        }
        async fn counts(&self) -> Result<QueueCounts, ForgeError> {
            Ok(QueueCounts::default())
        }
        async fn models(&self) -> Result<Option<Vec<String>>, ForgeError> {
            Ok(Some(vec!["a".to_string()]))
        }
    }

    impl Worker for Fake {
        fn models(&self) -> Option<Arc<ModelList>> {
            self.models.clone()
        }
        fn spec(&self) -> &WorkerSpec {
            &self.spec
        }
        fn is_ready(&self) -> bool {
            true
        }
        async fn submit(&self, item: &Item) -> Result<ItemResult, ForgeError> {
            let failed = ItemResult::failed(item, "w", &ForgeError::Config("no".into()));
            match item.custom_id.as_str() {
                "poison" => Err(ForgeError::Config("no".into())),
                _ => Ok(failed),
            }
        }
    }

    impl ResultStore for Fake {
        async fn put(&self, _: &ItemResult) -> Result<(), ForgeError> {
            Ok(())
        }
        async fn dead_letter(&self, _: &ItemResult) -> Result<(), ForgeError> {
            Ok(())
        }
        async fn emitted_ids(&self) -> Result<HashSet<String>, ForgeError> {
            Ok(HashSet::new())
        }
    }

    /// An item whose lease ran out is finished by whoever holds it now. Counting it here
    /// too would make the run look faster than it is.
    #[tokio::test]
    async fn an_item_finished_on_a_stale_lease_is_not_counted_as_progress() {
        for (lease_is_current, counted) in [(true, 2), (false, 0)] {
            let fake = || fake(lease_is_current, None);
            let run = BatchRun::new(fake(), vec![fake()], fake());
            for id in ["good", "poison"] {
                let item = serde_json::json!({"custom_id": id, "body": {}});
                let item: Item = serde_json::from_value(item).unwrap();
                run.dispatch_one(&run.workers[0], &item).await.unwrap();
            }
            assert_eq!(run.finished.load(Ordering::Relaxed), counted);
        }
    }

    /// It takes a look at every item, and most fleets have no use for the answer.
    #[tokio::test]
    async fn what_the_items_name_is_read_only_for_workers_that_differ() {
        for (serves, read) in [
            ([None, None], false),
            ([Some("a"), Some("a")], false),
            ([Some("a"), Some("b")], true),
            ([Some("a"), None], true),
        ] {
            let fleet = serves.map(|m| fake(true, m)).into();
            let run = BatchRun::new(fake(true, None), fleet, fake(true, None));
            let mut placed = Placed::default();
            run.refresh(&mut placed).await.unwrap();
            assert_eq!(placed.named.is_some(), read, "{serves:?}");
        }
    }

    // ── B3 load-aware dispatch ──

    #[test]
    fn all_unknown_load_falls_back_to_round_robin() {
        // The no-op regression guard: with no engine exposing a metric, the
        // assignment is byte-for-byte the prior flat round-robin.
        let loads = [None, None, None];
        let caps = [4, 4, 4];
        for base in 0..6 {
            let got = dispatch_assignment(&loads, &caps, base, 5, true);
            let want: Vec<usize> = (0..5).map(|i| (base + i) % 3).collect();
            assert_eq!(got, want, "base={base}");
        }
    }

    #[test]
    fn load_aware_off_is_round_robin_even_with_known_loads() {
        // Explicit opt-out forces round-robin regardless of known loads.
        let loads = [Some(0), Some(99)];
        let caps = [8, 8];
        let got = dispatch_assignment(&loads, &caps, 0, 4, false);
        assert_eq!(got, vec![0, 1, 0, 1]);
    }

    #[test]
    fn load_biased_fills_least_loaded_first() {
        // loads [10, 0, unknown], caps 4 each, a 4-item batch → all 4 land on the
        // idle (load 0) worker; the busy and the unknown get nothing this round.
        let loads = [Some(10), Some(0), None];
        let caps = [4, 4, 4];
        let got = dispatch_assignment(&loads, &caps, 0, 4, true);
        assert_eq!(got, vec![1, 1, 1, 1]);
    }

    #[test]
    fn load_biased_respects_capacity_then_spills_to_next() {
        // Idle worker (load 0) cap 2, busier worker (load 5) cap 3: a 4-item batch
        // fills the idle one to its cap (2), then spills the rest to the next.
        let loads = [Some(5), Some(0)];
        let caps = [3, 2];
        let got = dispatch_assignment(&loads, &caps, 0, 4, true);
        assert_eq!(got, vec![1, 1, 0, 0]); // worker1 (load0) ×2, then worker0 ×2
    }

    #[test]
    fn unknown_load_sorts_after_known_idle() {
        // A mix: a known-idle worker is preferred over an unknown-load one.
        let loads = [None, Some(0)];
        let caps = [4, 4];
        let got = dispatch_assignment(&loads, &caps, 0, 3, true);
        assert_eq!(got, vec![1, 1, 1]); // all to the known-idle worker
    }

    #[test]
    fn equal_loads_rotate_with_base_for_fairness() {
        // Two equally-loaded workers, one item each round: the tiebreak rotates with
        // `base` so neither is favored across rounds.
        let loads = [Some(2), Some(2)];
        let caps = [1, 1];
        assert_eq!(dispatch_assignment(&loads, &caps, 0, 1, true), vec![0]);
        assert_eq!(dispatch_assignment(&loads, &caps, 1, 1, true), vec![1]);
    }

    #[test]
    fn dispatch_scales_to_a_150_worker_fleet() {
        // The scheduling half of the 100+-worker stress: the pure assignment stays
        // correct at fleet scale — strict least-loaded-first, capacity-bounded, and an
        // exact round-robin fallback.
        const N: usize = 150;
        // Distinct loads (worker i has load i) so the ordering is unambiguous.
        let loads: Vec<Option<u32>> = (0..N).map(|i| Some(i as u32)).collect();

        // cap 1 each, 100-item batch → the 100 idlest workers, each once, in load order.
        let caps1 = vec![1usize; N];
        let got = dispatch_assignment(&loads, &caps1, 0, 100, true);
        assert_eq!(
            got,
            (0..100).collect::<Vec<_>>(),
            "fills the 100 idlest, cap 1"
        );

        // Round-robin fallback at scale is still byte-for-byte `(base + i) % n`.
        let rr = dispatch_assignment(&loads, &caps1, 7, 300, false);
        let want_rr: Vec<usize> = (0..300).map(|i| (7 + i) % N).collect();
        assert_eq!(rr, want_rr, "round-robin fallback exact at 150 workers");

        // cap 4 each, 500-item batch → the 125 idlest fill to cap (125 × 4 = 500), the
        // busiest 25 get nothing, and no worker is ever oversubscribed.
        let caps4 = vec![4usize; N];
        let assign = dispatch_assignment(&loads, &caps4, 3, 500, true);
        assert_eq!(assign.len(), 500);
        let mut counts = vec![0usize; N];
        for &w in &assign {
            counts[w] += 1;
        }
        assert!(
            counts.iter().all(|&c| c <= 4),
            "no worker over its cap of 4"
        );
        assert!(
            counts[..125].iter().all(|&c| c == 4),
            "the 125 idlest each filled to cap"
        );
        assert!(
            counts[125..].iter().all(|&c| c == 0),
            "the busiest 25 got nothing this round"
        );
    }
}
