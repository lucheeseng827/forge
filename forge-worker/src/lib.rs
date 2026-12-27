//! forge-worker — the [`Worker`] over a black-box OpenAI-compatible HTTP engine.
//!
//! One persistent keep-alive [`reqwest::Client`] per `base_url`; an **AIMD
//! adaptive** in-flight limiter ceilinged at the engine's own concurrency cap (so
//! forge never oversubscribes into an OOM, and backs off when the engine signals
//! overload — converging on real throughput without hand-tuning); and
//! backoff-with-full-jitter retry owned here — [`Worker::submit`] returns `Err`
//! only once the [`RetryPolicy`] is exhausted, so the loop sees terminal
//! success/failure. [`Worker::probe`] does a health-`GET` and caches readiness.
//!
//! TLS is `rustls` (so `https://` engines work and the static-musl build stays
//! pure-Rust); see the workspace `reqwest` features.

mod pace;

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_core::{
    now_ms, EndpointKind, EngineHint, ForgeError, Item, ItemResponse, ItemResult, ResponseCheck,
    RetryPolicy, Worker, WorkerSpec,
};

use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

use pace::{EngineLoad, Event, Pace, Reading, Sample};

/// Sentinel stored in [`HttpWorker`]'s cached load when the engine's queue depth is
/// unknown (no metric endpoint, or the fetch failed). Maps back to `None`.
const LOAD_UNKNOWN: u32 = u32::MAX;

/// The direct, un-keyed GCRA rate limiter (a single global token bucket, no per-key
/// state). Only compiled with the `governor` feature.
#[cfg(feature = "governor")]
type WorkerRateLimiter = governor::DefaultDirectRateLimiter;

/// Additive increase: grow the effective in-flight cap by 1 after this many
/// consecutive successes (gentle, TCP-congestion-control style).
const AIMD_INCREASE_AFTER: usize = 8;

/// Overall bound on one request. Generous, since batch generations can legitimately run
/// for minutes; an engine that dies is noticed long before this by other means.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(600);

/// How long one health probe may take. Without a bound of its own a probe inherits the
/// client's request timeout, which is sized for a generation (minutes), so a hung engine
/// would hold its last known state for that long.
const PROBE_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_millis(200)
} else {
    Duration::from_secs(5)
};

/// Looks at an engine's queue per probe, and the pause before each, when a [`Pace`] is
/// set from them. The pause is also how stale an engine's figures may be before forge
/// takes a request it has just finished for someone else's. SGLang's can be 15 decode
/// steps old, but it refreshes them with every request it admits; a longer pause for it
/// was measured, and only made the window slower to settle.
const SAMPLES: usize = 3;
const SAMPLE_GAP: Duration = Duration::from_millis(if cfg!(test) { 5 } else { 100 });

/// The shortest `--probe-secs`. Several batches may probe one endpoint, each in its own
/// time, and a reading newer than this does for all of them: a [`Pace`] counts readings,
/// so it would run fast on more.
const READING_KEEPS: Duration = Duration::from_secs(if cfg!(test) { 0 } else { 1 });

/// How long a health route may go **unanswered** before the engine counts as down. A
/// refused connection or an error status is an answer and is believed at once; silence
/// is not, because an engine saturated with work can be slow to answer `/health` and
/// is the last one that should be written off for it.
const HEALTH_SILENCE: Duration = Duration::from_secs(10);

/// TCP keepalive on engine connections. A host that vanishes without closing its sockets
/// (a reclaimed spot box, a pulled cable) sends nothing, ever, so a request in flight to
/// it would wait out the full request timeout. This notices in about 30 s, at the kernel,
/// without touching a generation that is merely slow: a live host answers the probe.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(15);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
const KEEPALIVE_RETRIES: u32 = 3;

/// What an engine's health route said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Health {
    Up,
    /// It refused, reset, or answered an error: evidence, not absence of it.
    Down,
    /// No answer inside [`PROBE_TIMEOUT`].
    Silent,
}

/// AIMD adaptive in-flight limiter (the §7 backpressure control). Starts at the
/// declared ceiling and **multiplicatively decreases** on a transient overload
/// signal (429 / 5xx / timeout), then **additively increases** back toward the
/// ceiling on a streak of successes — converging on the engine's real throughput
/// **without hand-tuning**. Bounded to `[floor, ceiling]`, so it never oversubscribes
/// past the worker's `concurrency_limit`.
///
/// Built on a `tokio::Semaphore`: a decrease that can't immediately reclaim in-flight
/// permits records a `debt` that is paid down as those permits return (a permit owed
/// to the debt is *forgotten* rather than returned to the pool). Invariant:
/// `available + in_flight == effective + debt`.
struct AimdLimit {
    sem: Arc<Semaphore>,
    inner: Mutex<AimdInner>,
    floor: usize,
}

struct AimdInner {
    /// Fixed at the declared cap, unless a [`Pace`] moves it.
    ceiling: usize,
    /// What congestion cut the cap to, until it has climbed back to the ceiling. Kept
    /// apart from `effective` because the ceiling can dip below it and return.
    cut: Option<usize>,
    /// The lower of the two.
    effective: usize,
    debt: usize,
    streak: usize,
}

impl AimdLimit {
    fn new(ceiling: usize) -> Arc<Self> {
        let ceiling = ceiling.max(1);
        Arc::new(Self {
            sem: Arc::new(Semaphore::new(ceiling)),
            inner: Mutex::new(AimdInner {
                ceiling,
                cut: None,
                effective: ceiling,
                debt: 0,
                streak: 0,
            }),
            floor: 1,
        })
    }

    /// Acquire one in-flight slot, waiting if the effective cap is reached. The
    /// returned guard pays down `debt` (if any) when it drops.
    async fn acquire(self: &Arc<Self>) -> Result<AimdPermit, ForgeError> {
        let permit = Arc::clone(&self.sem)
            .acquire_owned()
            .await
            .map_err(|e| ForgeError::Worker(format!("semaphore closed: {e}")))?;
        Ok(AimdPermit {
            limit: Arc::clone(self),
            permit: Some(permit),
        })
    }

    /// Record one request's congestion signal: `true` for a clean 2xx (additive
    /// increase after a streak), `false` for a transient overload (multiplicative
    /// decrease). Terminal 4xx / content-validation failures are NOT congestion and
    /// must not be recorded.
    fn record(&self, success: bool) {
        let mut st = self.inner.lock().unwrap();
        if success {
            st.streak += 1;
            if st.streak >= AIMD_INCREASE_AFTER && st.debt == 0 && st.effective < st.ceiling {
                st.effective += 1;
                st.cut = (st.effective < st.ceiling).then_some(st.effective);
                st.streak = 0;
                self.sem.add_permits(1);
            }
        } else {
            st.streak = 0;
            if st.effective > self.floor {
                let target = (st.effective / 2).max(self.floor);
                st.cut = Some(target);
                self.shrink(&mut st, target);
            }
        }
    }

    /// Move the ceiling, and the cap with it up to where congestion has cut it. From there
    /// it climbs as it always does.
    fn set_ceiling(&self, ceiling: usize) {
        let mut st = self.inner.lock().unwrap();
        st.ceiling = ceiling.max(self.floor);
        let target = st.cut.map_or(st.ceiling, |cut| cut.min(st.ceiling));
        if target < st.effective {
            self.shrink(&mut st, target);
        } else {
            let more = target - st.effective;
            st.effective = target;
            // Permits still owed are let off before new ones are made.
            let let_off = more.min(st.debt);
            st.debt -= let_off;
            self.sem.add_permits(more - let_off);
        }
    }

    fn shrink(&self, st: &mut AimdInner, target: usize) {
        st.debt += st.effective - target;
        st.effective = target;
        // Forget as many free permits as we can now; the rest are paid as
        // in-flight permits return (AimdPermit::drop).
        while st.debt > 0 {
            match self.sem.try_acquire() {
                Ok(p) => {
                    p.forget();
                    st.debt -= 1;
                }
                Err(_) => break,
            }
        }
    }

    /// The cap in force right now, somewhere in `[floor, ceiling]`.
    fn effective(&self) -> usize {
        self.inner.lock().unwrap().effective
    }
    #[cfg(test)]
    fn debt(&self) -> usize {
        self.inner.lock().unwrap().debt
    }
}

/// An in-flight slot from an [`AimdLimit`]. On drop it returns the permit to the
/// pool — unless there is outstanding `debt`, in which case it is forgotten (paying
/// the debt) so the multiplicative decrease actually takes effect.
struct AimdPermit {
    limit: Arc<AimdLimit>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for AimdPermit {
    fn drop(&mut self) {
        let mut st = self.limit.inner.lock().unwrap();
        if st.debt > 0 {
            st.debt -= 1;
            if let Some(p) = self.permit.take() {
                p.forget();
            }
        }
        // else: the OwnedSemaphorePermit drops normally, returning to the pool.
    }
}

/// A [`Pace`], and when it was last given a reading and what that saw. Locked for as long
/// as a reading takes: it empties the peaks in [`OnWire`], so two at once would each miss
/// requests the other had counted, and take them for someone else's.
struct Paced {
    pace: Pace,
    last: Option<(Instant, Option<EngineLoad>)>,
}

/// What forge has in the engine at this moment. Not the limiter's count: a request keeps
/// its permit while it backs off or waits out a cooldown, when the engine knows nothing
/// of it.
#[derive(Default)]
struct OnWire(Mutex<WireCount>);

#[derive(Default)]
struct WireCount {
    items: usize,
    seqs: usize,
    /// The most of each since they were last asked for.
    peak_items: usize,
    peak_seqs: usize,
}

impl OnWire {
    fn enter(&self, seqs: usize) -> WireGuard<'_> {
        let mut n = self.0.lock().unwrap();
        n.items += 1;
        n.seqs += seqs;
        n.peak_items = n.peak_items.max(n.items);
        n.peak_seqs = n.peak_seqs.max(n.seqs);
        WireGuard { wire: self, seqs }
    }

    /// The most items, and the most sequences, at once since this was last asked.
    fn take_peak(&self) -> (usize, usize) {
        let mut n = self.0.lock().unwrap();
        let peak = (n.peak_items, n.peak_seqs);
        (n.peak_items, n.peak_seqs) = (n.items, n.seqs);
        peak
    }
}

struct WireGuard<'a> {
    wire: &'a OnWire,
    seqs: usize,
}

impl Drop for WireGuard<'_> {
    fn drop(&mut self) {
        let mut n = self.wire.0.lock().unwrap();
        n.items -= 1;
        n.seqs -= self.seqs;
    }
}

/// How many sequences an engine makes of one request: `n` completions for each prompt.
/// Its queue counts these, so forge has to as well to recognise its own.
fn sequences(kind: EndpointKind, body: &serde_json::Value) -> usize {
    let inputs = match kind {
        EndpointKind::Completions => &body["prompt"],
        EndpointKind::Embeddings => &body["input"],
        EndpointKind::Chat | EndpointKind::Messages => &serde_json::Value::Null,
    };
    let prompts = match inputs.as_array() {
        // A list of numbers is one prompt, already tokenized.
        Some(list) if list.first().is_some_and(|p| !p.is_number()) => list.len(),
        _ => 1,
    };
    let n = match kind {
        EndpointKind::Chat | EndpointKind::Completions => body["n"].as_u64().unwrap_or(1),
        EndpointKind::Embeddings | EndpointKind::Messages => 1,
    };
    // An absurd `n` is the engine's to refuse; here it only must not overflow.
    prompts * n.clamp(1, 1 << 16) as usize
}

/// A worker bound to one OpenAI-compatible endpoint.
#[derive(Clone)]
pub struct HttpWorker {
    spec: WorkerSpec,
    client: reqwest::Client,
    /// AIMD-adaptive in-flight limiter, ceilinged at `spec.concurrency_limit`
    /// (= the engine's own `max-num-seqs` / `--max-running-requests` / `--parallel`).
    inflight: Arc<AimdLimit>,
    /// Cached readiness; updated by [`Worker::probe`], and cleared the moment a request
    /// finds the endpoint dead. Optimistic at start so a run can begin before the first
    /// probe lands.
    ready: Arc<AtomicBool>,
    /// Epoch-ms start of the first unanswered health probe in the current run of them;
    /// zero when the last probe was answered. See [`HEALTH_SILENCE`].
    silent_since_ms: Arc<AtomicI64>,
    /// Epoch-ms start of the last health probe the endpoint answered well. The start and
    /// not the end, so it can be compared with the moment a request failed: only a probe
    /// begun after that says anything about it.
    alive_at_ms: Arc<AtomicI64>,
    /// Held while one request checks whether the endpoint is dead. When a box dies its
    /// whole window fails at once; one of those requests asks, the rest wait for the
    /// answer instead of sending a few hundred probes of their own.
    verify: Arc<AsyncMutex<()>>,
    /// Cached engine queue depth for **load-aware dispatch** (B3); `LOAD_UNKNOWN`
    /// until/unless a probe reads the engine's metric. Lower = less loaded.
    load: Arc<AtomicU32>,
    /// Sets the limiter's ceiling from the engine's queue, when the spec asks for that.
    pace: Option<Arc<tokio::sync::Mutex<Paced>>>,
    wire: Arc<OnWire>,
    /// The engine has refused a request for carrying a `priority`, so none is sent.
    priority_refused: Arc<AtomicBool>,
    /// Optional **global request-rate ceiling** (GCRA). `None` = unlimited. Compiled
    /// only with the `governor` feature; orthogonal to the AIMD concurrency limiter.
    #[cfg(feature = "governor")]
    rate: Option<Arc<WorkerRateLimiter>>,
    /// Provider-advised cooldown: the epoch-ms instant this worker should hold new
    /// requests until, **learned from the responses themselves** — `Retry-After` on a
    /// 429/503, or an `x-ratelimit-reset-*` when the matching `x-ratelimit-remaining-*`
    /// hits 0. Zero = no cooldown. Every `submit` waits out any live cooldown at entry,
    /// so the *whole fleet* backs off in lockstep with what the endpoint told us —
    /// proactively, instead of each item re-discovering the limit with its own 429.
    cooldown_until_ms: Arc<AtomicI64>,
    retry: RetryPolicy,
    /// Opt-in content validation of a 2xx body. A failure is a *soft* failure: it
    /// retries like a 5xx, then dead-letters — so bad data is never silently emitted.
    check: ResponseCheck,
}

fn w(e: impl std::fmt::Display) -> ForgeError {
    ForgeError::Worker(e.to_string())
}

/// Build a direct GCRA limiter at `per_second` cells/sec (burst == rate). `0` is
/// clamped to `1` so the `NonZeroU32` never panics.
#[cfg(feature = "governor")]
fn make_rate_limiter(per_second: u32) -> Arc<WorkerRateLimiter> {
    let q = governor::Quota::per_second(std::num::NonZeroU32::new(per_second.max(1)).unwrap());
    Arc::new(governor::RateLimiter::direct(q))
}

/// 429, request-timeout, and any 5xx are transient → retry. Other 4xx are a bad
/// request → terminal, no retry.
fn is_retryable_status(s: reqwest::StatusCode) -> bool {
    s == reqwest::StatusCode::TOO_MANY_REQUESTS
        || s == reqwest::StatusCode::REQUEST_TIMEOUT
        || s.is_server_error()
}

fn truncate(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// The maximum cooldown a single response can request — a malformed or hostile
/// `Retry-After: 999999` must not strand a worker. Longer waits still happen, just
/// re-armed a chunk at a time as the endpoint keeps saying "not yet".
const MAX_COOLDOWN: Duration = Duration::from_secs(120);

/// A `<digits>[unit]` rate-limit duration → `Duration`. OpenAI-style resets look like
/// `1s`, `6m0s`, `2m59.56s`, or a bare number of seconds. Returns `None` if unparseable.
fn parse_reset_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    // Bare number → seconds (float tolerated).
    if let Ok(secs) = s.parse::<f64>() {
        return (secs.is_finite() && secs >= 0.0).then(|| Duration::from_secs_f64(secs));
    }
    // `<num><unit>` segments: h / m / s / ms.
    let mut total = 0f64;
    let mut num = String::new();
    let mut chars = s.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_ascii_digit() || c == '.' {
            num.push(c);
            chars.next();
        } else {
            let mut unit = String::new();
            while let Some(&u) = chars.peek() {
                if u.is_ascii_alphabetic() {
                    unit.push(u);
                    chars.next();
                } else {
                    break;
                }
            }
            let v: f64 = num.parse().ok()?;
            num.clear();
            total += match unit.as_str() {
                "h" => v * 3600.0,
                "m" => v * 60.0,
                "s" => v,
                "ms" => v / 1000.0,
                _ => return None,
            };
        }
    }
    (total > 0.0).then(|| Duration::from_secs_f64(total))
}

/// Learn a cooldown from a response's rate-limit signals (adaptive rate control):
/// honor an explicit `Retry-After`
/// (seconds only — HTTP-date form is rare on these APIs and treated as absent), else
/// pause for `x-ratelimit-reset-{requests,tokens}` when the matching `-remaining-*`
/// reached 0. Returns the longest such signal, clamped to [`MAX_COOLDOWN`].
fn cooldown_from_headers(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let get = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());

    let mut cooldown = get("retry-after")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs);

    // A reset only bites when the paired budget is actually spent.
    for (remaining, reset) in [
        (
            "x-ratelimit-remaining-requests",
            "x-ratelimit-reset-requests",
        ),
        ("x-ratelimit-remaining-tokens", "x-ratelimit-reset-tokens"),
    ] {
        let spent = get(remaining)
            .and_then(|v| v.trim().parse::<f64>().ok())
            .is_some_and(|r| r <= 0.0);
        if spent {
            if let Some(d) = get(reset).and_then(parse_reset_duration) {
                cooldown = Some(cooldown.map_or(d, |c| c.max(d)));
            }
        }
    }
    cooldown.map(|c| c.min(MAX_COOLDOWN))
}

/// The API key for one worker: `FORGE_WORKER_API_KEY_<WORKER_ID>` if set, else the
/// global `FORGE_WORKER_API_KEY`.
///
/// The id is normalized the way environment variables have to be — upper-cased, with
/// every non-alphanumeric byte replaced by `_` — so a worker named `gpu-1` reads
/// `FORGE_WORKER_API_KEY_GPU_1`.
fn worker_api_key(worker_id: &str) -> Result<String, std::env::VarError> {
    std::env::var(worker_api_key_var(worker_id)).or_else(|_| std::env::var("FORGE_WORKER_API_KEY"))
}

fn worker_api_key_var(worker_id: &str) -> String {
    // BYTES, not chars — `docs/CONFIG.md` documents "every non-alphanumeric byte → `_`",
    // and `chars()` disagreed for any non-ASCII id: `gpué` mapped to `GPU_` where the
    // documented rule gives `GPU__`. An operator following the docs would export a name
    // the lookup never tries, and the miss falls back to the GLOBAL key — which in a
    // two-provider fleet is the other provider's key. That silent fallback is the exact
    // thing per-worker keys exist to prevent.
    let suffix: String = worker_id
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() {
                b.to_ascii_uppercase() as char
            } else {
                '_'
            }
        })
        .collect();
    format!("FORGE_WORKER_API_KEY_{suffix}")
}

/// The keep-alive HTTP client for one endpoint, credentials included. See
/// [`HttpWorker::new`] for where the key comes from.
fn build_client(spec: &WorkerSpec) -> Result<reqwest::Client, ForgeError> {
    let mut headers = reqwest::header::HeaderMap::new();
    if let Ok(key) = worker_api_key(&spec.worker_id) {
        if !key.is_empty() && spec.engine_hint.is_hosted() {
            use reqwest::header::{HeaderName, HeaderValue};
            let mut put = |name: &'static str, value: String| -> Result<(), ForgeError> {
                let mut v = HeaderValue::from_str(&value)
                    .map_err(|e| ForgeError::Worker(format!("bad worker api key: {e}")))?;
                v.set_sensitive(true); // keep it out of debug/log output
                headers.insert(HeaderName::from_static(name), v);
                Ok(())
            };
            if spec.engine_hint == forge_core::EngineHint::AnthropicApi {
                put("x-api-key", key)?;
                put("anthropic-version", "2023-06-01".to_string())?;
            } else {
                put("authorization", format!("Bearer {key}"))?;
            }
        }
    }
    reqwest::Client::builder()
        .default_headers(headers)
        .pool_max_idle_per_host(spec.concurrency_limit.max(1))
        // Bound stalls: a dead/hung engine must not pin a semaphore permit
        // forever. `connect_timeout` is tight; the overall request timeout is
        // generous since batch generations can legitimately run minutes.
        .connect_timeout(Duration::from_secs(10))
        .timeout(REQUEST_TIMEOUT)
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
        .build()
        .map_err(w)
}

impl HttpWorker {
    /// Arm the shared cooldown to `now + d` if that is later than the current arm
    /// (monotonic max — a stronger signal never gets shortened by a weaker later one
    /// within the same window). `None`/zero is a no-op.
    fn arm_cooldown(&self, d: Option<Duration>) {
        if let Some(d) = d {
            let until = now_ms().saturating_add(d.as_millis() as i64);
            self.cooldown_until_ms.fetch_max(until, Ordering::Relaxed);
        }
    }

    /// Sleep out any live cooldown (capped per-nap at [`MAX_COOLDOWN`] so a long arm is
    /// re-checked rather than held in one un-cancellable sleep).
    async fn wait_out_cooldown(&self) {
        loop {
            let until = self.cooldown_until_ms.load(Ordering::Relaxed);
            let now = now_ms();
            if until <= now {
                return;
            }
            let nap = (until - now).min(MAX_COOLDOWN.as_millis() as i64);
            tokio::time::sleep(Duration::from_millis(nap as u64)).await;
        }
    }

    /// Build a worker from its spec: a keep-alive HTTP client and an in-flight
    /// semaphore sized to the declared concurrency.
    ///
    /// **Worker auth (env-only, never a flag, never logged):** self-hosted engines
    /// stay credential-free — forge sends no auth headers by default. Set
    /// `FORGE_WORKER_API_KEY` to drive a hosted endpoint: the OpenAI-compatible
    /// hints send it as `Authorization: Bearer`, the Anthropic hint as `x-api-key`
    /// plus the required `anthropic-version` header.
    ///
    /// **Per-worker keys.** `FORGE_WORKER_API_KEY_<WORKER_ID>` (id upper-cased, any
    /// non-alphanumeric byte becoming `_`) wins over the global variable for that one
    /// worker. Without this a single run cannot span two hosted providers, because one
    /// process-global key cannot be both an OpenAI key and an Anthropic key — which is
    /// exactly the fleet you want when spilling from a dying spot fleet onto a hosted
    /// endpoint. The global variable remains the fallback, so existing single-provider
    /// setups are untouched.
    pub fn new(spec: WorkerSpec) -> Result<Self, ForgeError> {
        let client = build_client(&spec)?;
        let pace = Pace::new(&spec);
        let inflight = AimdLimit::new(match &pace {
            Some(p) => p.window(),
            None if spec.auto_concurrency => pace::AUTO_UNREAD,
            None => spec.concurrency_limit,
        });
        // Build the rate limiter from the spec (when the feature is on) before `spec`
        // is moved into the struct.
        #[cfg(feature = "governor")]
        let rate = spec.rate_limit_per_second.map(make_rate_limiter);
        Ok(Self {
            spec,
            client,
            inflight,
            ready: Arc::new(AtomicBool::new(true)),
            silent_since_ms: Arc::new(AtomicI64::new(0)),
            alive_at_ms: Arc::new(AtomicI64::new(0)),
            verify: Arc::new(AsyncMutex::new(())),
            load: Arc::new(AtomicU32::new(LOAD_UNKNOWN)),
            pace: pace.map(|pace| Arc::new(tokio::sync::Mutex::new(Paced { pace, last: None }))),
            wire: Arc::default(),
            priority_refused: Arc::default(),
            #[cfg(feature = "governor")]
            rate,
            cooldown_until_ms: Arc::new(AtomicI64::new(0)),
            retry: RetryPolicy::default(),
            check: ResponseCheck::default(),
        })
    }

    /// Set a global request-rate ceiling (req/sec). Orthogonal to the AIMD concurrency
    /// limiter: that bounds in-flight requests, this bounds the emission *rate* (e.g.
    /// against a shared engine or a cloud Batch API's documented RPS cap).
    #[cfg(feature = "governor")]
    pub fn with_rate_limit(mut self, per_second: u32) -> Self {
        self.rate = Some(make_rate_limiter(per_second));
        self
    }

    /// Override the retry policy (defaults to [`RetryPolicy::default`]).
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Require a content check on every 2xx response (defaults to
    /// [`ResponseCheck::Any`], i.e. no check). A failing body is retried and then
    /// dead-lettered instead of being emitted as a (silently bad) result.
    pub fn with_validation(mut self, check: ResponseCheck) -> Self {
        self.check = check;
        self
    }

    /// A second handle on the same endpoint for a **different runtime**: its own HTTP
    /// client, and everything that is a fact about the endpoint — the in-flight limiter,
    /// readiness, load, cooldown, rate ceiling — shared with this one.
    ///
    /// `clone()` is not enough for that. A pooled connection is driven by a task on the
    /// runtime that opened it, so a clone used from another runtime can pick up a
    /// connection whose driver died with the first, and fail a request the engine never
    /// saw.
    pub fn sibling(&self) -> Result<Self, ForgeError> {
        Ok(Self {
            client: build_client(&self.spec)?,
            ..self.clone()
        })
    }

    /// Test/manual override of the cached readiness flag.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Relaxed);
    }

    /// Ask the endpoint whether it is alive.
    ///
    /// A hosted API has no health route, so *any* HTTP answer to its base URL counts,
    /// a 401 or a 404 included: the question is only whether something is there.
    async fn health(&self) -> Health {
        let base = self.spec.base_url.trim_end_matches('/');
        let hosted = self.spec.engine_hint.is_hosted();
        let url = if hosted {
            base.to_string()
        } else {
            self.spec.server_url(&self.spec.health_path)
        };
        match self.client.get(&url).timeout(PROBE_TIMEOUT).send().await {
            Ok(resp) if hosted || resp.status().is_success() => Health::Up,
            Ok(_) => Health::Down,
            Err(e) if e.is_timeout() => Health::Silent,
            Err(_) => Health::Down,
        }
    }

    /// Record a good answer to a health probe that began at `asked_ms`.
    fn mark_up(&self, asked_ms: i64) {
        self.alive_at_ms.fetch_max(asked_ms, Ordering::Relaxed);
        self.silent_since_ms.store(0, Ordering::Relaxed);
        self.ready.store(true, Ordering::Relaxed);
    }

    fn mark_down(&self) {
        self.silent_since_ms.store(0, Ordering::Relaxed);
        // A depth read while it was alive says nothing about it now.
        self.load.store(LOAD_UNKNOWN, Ordering::Relaxed);
        if self.ready.swap(false, Ordering::Relaxed) {
            tracing::warn!(
                worker = %self.spec.worker_id,
                url = %self.spec.shown_url(),
                "worker is down; its items go back to the queue"
            );
        }
    }

    /// A health probe begun at `asked_ms` went unanswered. Mark the endpoint down if that
    /// has gone on for [`HEALTH_SILENCE`], or at once if it has never answered at all:
    /// the benefit of the doubt is for an engine known to work, and one that has never
    /// been seen is more likely a wrong address. Returns whether it is now down.
    fn note_silence(&self, asked_ms: i64) -> bool {
        let since = match self.silent_since_ms.compare_exchange(
            0,
            asked_ms,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => asked_ms,
            Err(earlier) => earlier,
        };
        let never_seen = self.alive_at_ms.load(Ordering::Relaxed) == 0;
        let down = never_seen || now_ms() - since >= HEALTH_SILENCE.as_millis() as i64;
        if down {
            self.mark_down();
        }
        down
    }

    /// A request has just failed in a way that could be the endpoint's fault. What does
    /// the endpoint say?
    ///
    /// Asked rather than assumed, because both guesses are wrong somewhere. Calling every
    /// dropped connection a death benches a healthy engine over one reset; calling none
    /// of them a death is how good items used to be quarantined against a dead one.
    ///
    /// [`Health::Silent`] means undecided: a saturated engine can reset one connection and
    /// be slow to answer `/health`, so the worker stays in the pool until the silence has
    /// lasted. It is not a clean bill of health either, so no item is condemned on it.
    async fn verify(&self) -> Health {
        let failed_ms = now_ms();
        let _one_at_a_time = self.verify.lock().await;
        if !self.is_ready() {
            return Health::Down;
        }
        if self.alive_at_ms.load(Ordering::Relaxed) >= failed_ms {
            return Health::Up; // another request has asked since this one failed
        }
        let asked = now_ms();
        match self.health().await {
            Health::Up => {
                self.mark_up(asked);
                Health::Up
            }
            Health::Down => {
                self.mark_down();
                Health::Down
            }
            Health::Silent if self.note_silence(asked) => Health::Down,
            Health::Silent => Health::Silent,
        }
    }

    /// Best-effort read of the engine's queue. `None` when there is nothing to read for
    /// this engine, the GET fails, or the body doesn't parse. Short-circuited by a tight
    /// timeout so a slow metrics endpoint can't stall the probe.
    async fn fetch_load(&self) -> Option<EngineLoad> {
        let path = self.spec.engine_hint.metrics_path()?;
        let url = self.spec.server_url(path);
        let resp = self
            .client
            .get(&url)
            .timeout(Duration::from_secs(2))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body = resp.text().await.ok()?;
        parse_load(self.spec.engine_hint, &body)
    }

    /// Read the engine's queue, and set the window from it where the spec asks for that.
    /// `health_silent`: it has just left `/health` unanswered.
    async fn read_engine(&self, health_silent: bool) -> Option<EngineLoad> {
        let Some(paced) = &self.pace else {
            return self.fetch_load().await;
        };
        let asked = Instant::now();
        let mut paced = paced.lock().await;
        if let Some((read, load)) = paced.last {
            // Another batch's, from a moment ago or from while this one waited.
            if read + READING_KEEPS > asked {
                return load;
            }
        }
        let mut peak = self.wire.take_peak().0;
        let mut samples = Vec::with_capacity(SAMPLES);
        while samples.len() < SAMPLES {
            tokio::time::sleep(SAMPLE_GAP).await;
            let Some(engine) = self.fetch_load().await else {
                break;
            };
            let (items, seqs) = self.wire.take_peak();
            peak = peak.max(items);
            samples.push(Sample {
                engine,
                items,
                seqs,
            });
        }
        let latest = samples.last().map(|s| s.engine);
        let reading = Reading::of(samples, peak);
        let mut event = paced.pace.next(reading);
        if health_silent && reading.usual.is_none() {
            // Two questions unanswered say as much as two readings missed.
            event = event.or_else(|| paced.pace.next(reading));
        }
        let window = paced.pace.window();
        paced.last = Some((Instant::now(), latest));
        self.inflight.set_ceiling(window);
        tracing::debug!(worker = %self.spec.worker_id, window, ?reading, "paced");
        if let Some(event) = event {
            self.tell(event, window);
        }
        latest
    }

    fn tell(&self, event: Event, window: usize) {
        let worker = &self.spec.worker_id;
        match event {
            Event::Yielding(others) => tracing::info!(
                %worker, others, window,
                "the engine has requests that are not forge's; giving way"
            ),
            Event::Resuming => tracing::info!(
                %worker, window,
                "only forge's requests are left on the engine; growing back"
            ),
            Event::Full(window) => {
                tracing::info!(%worker, window, "found how many requests the engine runs at once")
            }
            Event::Unread => tracing::warn!(
                %worker, window,
                path = self.spec.engine_hint.metrics_path(),
                "cannot read the engine's queue, so --concurrency auto and --yield are \
                 guessing; is --engine right?"
            ),
        }
    }

    /// The body to send for `item`: its own, with the priority asked for if it has none.
    fn body_for<'a>(&self, item: &'a Item) -> Cow<'a, serde_json::Value> {
        let stamp = self
            .spec
            .engine_priority
            .filter(|_| self.spec.engine_hint == EngineHint::Vllm)
            .filter(|_| !self.priority_refused.load(Ordering::Relaxed));
        match (stamp, item.body.as_object()) {
            (Some(priority), Some(own)) if !own.contains_key("priority") => {
                let mut body = own.clone();
                body.insert("priority".into(), priority.into());
                Cow::Owned(body.into())
            }
            _ => Cow::Borrowed(&item.body),
        }
    }

    /// Ask the endpoint what it is, before giving it any work. Sends no inference, and
    /// leaves this worker's readiness and load as they were. Its window is then the one a
    /// run would start with.
    pub async fn inspect(&self) -> Inspection {
        let hosted = self.spec.engine_hint.is_hosted();
        if !hosted {
            let path = &self.spec.health_path;
            match self.get(&self.spec.server_url(path)).await {
                Ok(r) if r.status().is_success() => {}
                Ok(r) => {
                    let hint = match r.status() {
                        reqwest::StatusCode::SERVICE_UNAVAILABLE => {
                            " (an engine still loading its model does this)".to_string()
                        }
                        // A gateway, often. The hosted hints are not asked for their health.
                        reqwest::StatusCode::NOT_FOUND => format!(
                            ": if it has no health route, declare it `openai-api:{}`",
                            self.spec.shown_url()
                        ),
                        _ => String::new(),
                    };
                    return Inspection::unusable(format!("{path} answered {}{hint}", r.status()));
                }
                Err(why) => return Inspection::unusable(why),
            }
        }
        let mut found = Inspection::default();
        match self.get(&self.spec.server_url("/v1/models")).await {
            Ok(r) if r.status().is_success() => {
                let body = r.json::<serde_json::Value>().await.unwrap_or_default();
                found.engine = engine_of(&body);
                found.models = model_ids(&body).ok_or_else(|| "/v1/models lists none".into());
            }
            // Every item would get the same answer. A 403 from a hosted API may only mean
            // that this key cannot list models.
            Ok(r)
                if r.status() == reqwest::StatusCode::UNAUTHORIZED
                    || (r.status() == reqwest::StatusCode::FORBIDDEN && !hosted) =>
            {
                return Inspection::unusable(self.why_refused(r.status().as_u16()));
            }
            // For a hosted API this was the first contact, so being down shows here. An
            // engine has passed its health check, and may simply not have this route.
            Err(why) if hosted => return Inspection::unusable(why),
            Ok(r)
                if hosted
                    && r.status().is_server_error()
                    && r.status() != reqwest::StatusCode::NOT_IMPLEMENTED =>
            {
                return Inspection::unusable(format!("/v1/models answered {}", r.status()));
            }
            Ok(r) => found.models = Err(format!("/v1/models answered {}", r.status())),
            Err(why) => found.models = Err(format!("/v1/models: {why}")),
        }
        found.queue_depth = self.read_engine(false).await.and_then(depth);
        found
    }

    async fn get(&self, url: &str) -> Result<reqwest::Response, String> {
        let sent = self.client.get(url).timeout(PROBE_TIMEOUT).send().await;
        sent.map_err(|e| {
            if e.is_timeout() {
                return format!("no answer within {} s", PROBE_TIMEOUT.as_secs());
            }
            // reqwest's own message stops at "error sending request"; the reason an
            // operator can act on (refused, no such host, bad certificate) is the root.
            let mut root: &dyn std::error::Error = &e;
            while let Some(source) = root.source() {
                root = source;
            }
            root.to_string()
        })
    }

    fn why_refused(&self, status: u16) -> String {
        let own = worker_api_key_var(&self.spec.worker_id);
        if !self.spec.engine_hint.is_hosted() {
            return format!(
                "it wants an API key ({status}), and forge sends one only to the hosted hints: \
                 declare it `openai-api:{}` and set {own}",
                self.spec.shown_url()
            );
        }
        match worker_api_key(&self.spec.worker_id) {
            Ok(k) if !k.is_empty() => {
                format!(
                    "it refused the API key ({status}); forge read {own}, then FORGE_WORKER_API_KEY"
                )
            }
            _ => format!("it wants an API key ({status}): set {own} or FORGE_WORKER_API_KEY"),
        }
    }
}

/// What [`HttpWorker::inspect`] found at an endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inspection {
    /// Why no item could succeed here. `None` when nothing stands in the way.
    pub problem: Option<String>,
    /// The engine it says it is, when it says.
    pub engine: Option<EngineHint>,
    /// The model ids it serves, or why they are not known.
    pub models: Result<Vec<String>, String>,
    /// Requests waiting in the engine now, where the declared engine has a metric for it.
    pub queue_depth: Option<u32>,
}

impl Default for Inspection {
    fn default() -> Self {
        Self {
            problem: None,
            engine: None,
            models: Err("not asked".into()),
            queue_depth: None,
        }
    }
}

impl Inspection {
    fn unusable(why: String) -> Self {
        Self {
            problem: Some(why),
            ..Self::default()
        }
    }
}

/// The engine named by `owned_by` in a `/v1/models` body. Each of the three writes its
/// own name there. Anything else (a gateway, a hosted API) is not one forge can name.
fn engine_of(models: &serde_json::Value) -> Option<EngineHint> {
    match models["data"][0]["owned_by"].as_str()? {
        "vllm" => Some(EngineHint::Vllm),
        "sglang" => Some(EngineHint::Sglang),
        "llamacpp" => Some(EngineHint::LlamaCpp),
        _ => None,
    }
}

fn model_ids(models: &serde_json::Value) -> Option<Vec<String>> {
    let ids: Vec<String> = models["data"]
        .as_array()?
        .iter()
        .filter_map(|m| m["id"].as_str().map(str::to_string))
        .collect();
    (!ids.is_empty()).then_some(ids)
}

/// Requests waiting in the engine, or the nearest thing it reports: the busy slots of one
/// that says nothing about its queue.
fn depth(load: EngineLoad) -> Option<u32> {
    load.waiting.or(load.running)
}

/// Parse what `hint` reports about its queue from a raw response body. Pure +
/// dependency-free (Prometheus text is hand-scanned; JSON via the existing
/// `serde_json`), so no new crate touches the lean binary. Best-effort: any shape it
/// doesn't recognize yields `None` (→ load unknown → round-robin for that worker).
fn parse_load(hint: EngineHint, body: &str) -> Option<EngineLoad> {
    let json = || serde_json::from_str::<serde_json::Value>(body).ok();
    match hint {
        EngineHint::Vllm => parse_vllm(body),
        EngineHint::LlamaCpp => parse_llamacpp(&json()?),
        EngineHint::Sglang => parse_sglang(&json()?),
        EngineHint::Router | EngineHint::OpenAiApi | EngineHint::AnthropicApi => None,
    }
}

/// vLLM `/metrics` (Prometheus text): two gauges, each with one line per data-parallel
/// engine behind the endpoint.
fn parse_vllm(metrics: &str) -> Option<EngineLoad> {
    Some(EngineLoad {
        running: sum_gauge(metrics, "vllm:num_requests_running"),
        waiting: Some(sum_gauge(metrics, "vllm:num_requests_waiting")?),
        slots: None,
    })
}

/// The sum of every sample of the gauge called exactly `name`. `None` when it has none, or
/// one that is not a count.
fn sum_gauge(metrics: &str, name: &str) -> Option<u32> {
    let mut sum = None;
    for line in metrics.lines() {
        // `name{labels} value [timestamp]`. A label can hold spaces, so the value is the
        // first field after the closing brace, and never simply the last on the line.
        let Some(rest) = line.trim().strip_prefix(name) else {
            continue;
        };
        let value = match rest.strip_prefix('{') {
            Some(labelled) => labelled.rsplit_once('}')?.1,
            None if rest.starts_with(char::is_whitespace) => rest,
            None => continue, // a longer name
        };
        let n = value.split_whitespace().next()?.parse::<f64>().ok()?;
        if !n.is_finite() || n < 0.0 {
            return None;
        }
        sum = Some(sum.unwrap_or(0u32).saturating_add(n.round() as u32));
    }
    sum
}

/// llama.cpp `/slots`: a JSON array of slot objects, busy when `is_processing` (or, on
/// older builds, when `state` is not zero). What waits for a slot is not in it.
fn parse_llamacpp(slots: &serde_json::Value) -> Option<EngineLoad> {
    let slots = slots.as_array()?;
    let busy = slots.iter().filter(|s| match s["is_processing"].as_bool() {
        Some(busy) => busy,
        None => s["state"].as_u64().unwrap_or(0) != 0,
    });
    Some(EngineLoad {
        running: Some(busy.count() as u32),
        waiting: None,
        slots: Some(slots.len() as u32),
    })
}

/// SGLang `/v1/loads`: one entry per data-parallel rank.
fn parse_sglang(report: &serde_json::Value) -> Option<EngineLoad> {
    let ranks = report["loads"].as_array().filter(|r| !r.is_empty())?;
    let sum = |field: &str| {
        ranks.iter().try_fold(0u32, |sum, rank| {
            let n = u32::try_from(rank[field].as_u64()?).ok()?;
            Some(sum.saturating_add(n))
        })
    };
    Some(EngineLoad {
        running: sum("num_running_reqs"),
        waiting: Some(sum("num_waiting_reqs")?),
        slots: sum("max_running_requests").filter(|&n| n > 0),
    })
}

impl Worker for HttpWorker {
    fn spec(&self) -> &WorkerSpec {
        &self.spec
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }

    fn load(&self) -> Option<u32> {
        match self.load.load(Ordering::Relaxed) {
            LOAD_UNKNOWN => None,
            n => Some(n),
        }
    }

    fn window(&self) -> usize {
        self.inflight.effective()
    }

    async fn probe(&self) -> bool {
        // Hosted provider APIs expose no health route: assume ready and let real
        // responses (429s/errors → AIMD + cooldown) drive behavior instead. Only one that
        // a request has already found unreachable is asked anything.
        if self.spec.engine_hint.is_hosted() && self.is_ready() {
            self.load.store(LOAD_UNKNOWN, Ordering::Relaxed);
            return true;
        }
        let started = now_ms();
        let was_ready = self.is_ready();
        match self.health().await {
            Health::Up => {
                self.mark_up(started);
                if !was_ready {
                    tracing::info!(worker = %self.spec.worker_id, "worker is up");
                }
                // Best-effort load refresh for B3 dispatch bias — strictly a side
                // channel: readiness above is never coupled to it, and any failure
                // leaves the load `LOAD_UNKNOWN` (so a stale value never sticks and
                // dispatch falls back to round-robin for this worker).
                let load = self.read_engine(false).await.and_then(depth);
                self.load
                    .store(load.unwrap_or(LOAD_UNKNOWN), Ordering::Relaxed);
            }
            Health::Down => self.mark_down(),
            Health::Silent => {
                if !self.note_silence(started) {
                    self.load.store(LOAD_UNKNOWN, Ordering::Relaxed);
                    // Still in the pool and still given work, so its window has to be
                    // right: too busy to answer is when other people need the room most.
                    if self.pace.is_some() {
                        self.read_engine(true).await;
                    }
                }
            }
        }
        self.is_ready()
    }

    async fn submit(&self, item: &Item) -> Result<ItemResult, ForgeError> {
        // Bound in-flight requests for the whole submit (including backoff waits).
        let _permit = self
            .inflight
            .acquire()
            .await
            .map_err(|e| ForgeError::Worker(format!("semaphore closed: {e}")))?;

        // Provider-advised cooldown, learned from prior responses (Retry-After /
        // x-ratelimit-reset). Waited out once at entry so a `429`/exhausted-budget
        // signal one item saw makes every *other* item hold too — the fleet tracks the
        // endpoint's real limit instead of hammering it into repeated 429s. Not an AIMD
        // signal (the concurrency controller is orthogonal to the rate ceiling).
        self.wait_out_cooldown().await;

        // Global rate ceiling (GCRA), if configured. Gated **once per submit**, after
        // the AIMD permit and before the retry loop — so a slow rate cap doesn't
        // separately throttle this item's retries, and the rate ceiling (not the
        // concurrency cap) is the global bottleneck by design. A rate wait is *not* an
        // overload signal, so it never touches the AIMD controller.
        #[cfg(feature = "governor")]
        if let Some(rl) = &self.rate {
            rl.until_ready().await;
        }

        // Validated at the dispatch boundary: a bad `url` is a terminal item error,
        // never an outbound request. See `WorkerSpec::request_url`.
        let url = self.spec.request_url(&item.url)?;
        // Validate against the *item's* endpoint (a run may carry a per-line mix of
        // chat / completions / embeddings), falling back to the worker's declared
        // kind when the item left `url` blank.
        let kind = EndpointKind::from_path(&item.url).unwrap_or(self.spec.endpoint_kind);
        let mut body = self.body_for(item);
        // An error that may be about the priority forge put on the item.
        let mut blames_priority = None;
        let seqs = sequences(kind, &body);
        let started = Instant::now();
        let attempts = self.retry.max_attempts.max(1);
        let mut last_err = String::from("worker went down before this item was sent");
        // Set when an attempt failed in a way a dying engine would also produce.
        let mut suspect = false;

        let mut tries = 0..attempts;
        while let Some(attempt) = tries.next() {
            // Re-check the shared cooldown before every attempt, not just at submit() entry —
            // a prior attempt in *this* retry loop can arm it (a 429 or exhausted budget on
            // attempt N must not be retried on the same fleet-wide backoff-less schedule as
            // attempt N+1). A no-op fast path when nothing is armed.
            self.wait_out_cooldown().await;
            // The endpoint went down while this item waited for a slot or backed off.
            // Trying it anyway can only spend the item's retries on a box that cannot
            // answer.
            if !self.is_ready() {
                return Err(ForgeError::WorkerUnavailable {
                    reason: last_err,
                    item_sent: attempt > 0,
                });
            }
            let sent = Instant::now();
            let on_wire = self.wire.enter(seqs);
            match self.client.post(&url).json(&*body).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    // Learn from the response's rate-limit headers regardless of status
                    // — a near-exhausted budget on an otherwise-clean 2xx still tells us
                    // to slow down before the endpoint has to 429 us.
                    self.arm_cooldown(cooldown_from_headers(resp.headers()));
                    if status.is_success() {
                        if let Some(error) = blames_priority.take() {
                            if !self.priority_refused.swap(true, Ordering::Relaxed) {
                                tracing::warn!(
                                    worker = %self.spec.worker_id, %error,
                                    "the engine takes no --engine-priority (vLLM needs \
                                     --scheduling-policy priority); sending without it"
                                );
                            }
                        }
                        let request_id = resp
                            .headers()
                            .get("x-request-id")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        // Read, then parse: a connection lost halfway through the body is
                        // the engine dying mid-answer, and a body that arrives whole but
                        // does not parse is a bad answer. Only the first is worth another
                        // try, and only the second is the item's to answer for.
                        let bytes = resp.bytes().await;
                        drop(on_wire);
                        let bytes = match bytes {
                            Ok(b) => b,
                            Err(e) => {
                                last_err = format!("request error: reading response: {e}");
                                suspect = true;
                                if self.verify().await == Health::Down {
                                    return Err(ForgeError::WorkerUnavailable {
                                        reason: last_err,
                                        item_sent: true,
                                    });
                                }
                                self.inflight.record(false);
                                if attempt + 1 < attempts {
                                    tokio::time::sleep(self.retry.backoff(attempt)).await;
                                }
                                continue;
                            }
                        };
                        let body: serde_json::Value = serde_json::from_slice(&bytes)
                            .map_err(|e| ForgeError::Worker(format!("decoding response: {e}")))?;
                        // Opt-in content validation: a structurally-bad 2xx (empty
                        // generation / non-JSON when JSON was required) is a *soft*
                        // failure — fall through to retry like a 5xx rather than emit
                        // it. Re-sampling may produce a good output; if not, the item
                        // dead-letters with this reason instead of corrupting results.
                        if let Err(reason) = self.check.validate(kind, &body) {
                            last_err = format!("validation failed: {reason}");
                            suspect = false;
                        } else {
                            // AIMD: a clean 2xx is the "increase" signal.
                            self.inflight.record(true);
                            // `usage` is captured free from every response body —
                            // parsed per the *item's* endpoint shape, so Anthropic
                            // Messages tokens price identically in `forge cost`.
                            let usage = match body.get("usage") {
                                Some(u) => match kind {
                                    EndpointKind::Messages => {
                                        forge_core::TokenUsage::from_anthropic_usage(u)
                                    }
                                    _ => forge_core::TokenUsage::from_openai_usage(u),
                                },
                                // No `usage` object at all. Some engines — llama.cpp's
                                // native completion route — report token counts at the
                                // TOP LEVEL of the response instead, so parse the body
                                // itself rather than defaulting to zero and silently
                                // zeroing the cost ledger. A body with no counts
                                // anywhere still yields zeros, exactly as before.
                                None => forge_core::TokenUsage::from_openai_usage(&body),
                            };
                            return Ok(ItemResult {
                                custom_id: item.custom_id.clone(),
                                response: Some(ItemResponse {
                                    status_code: status.as_u16(),
                                    request_id,
                                    body,
                                }),
                                error: None,
                                usage,
                                worker_id: self.spec.worker_id.clone(),
                                latency_ms: started.elapsed().as_millis() as u64,
                                attempt: item.attempts,
                                completed_at: now_ms(),
                            });
                        }
                    } else if is_retryable_status(status) {
                        drop(on_wire);
                        last_err = format!("HTTP {status}");
                        // A 429 is a live engine talking. A 5xx may be a live API in
                        // front of a dead one, so it is worth asking before giving up.
                        suspect = status.is_server_error();
                        // AIMD: 429/5xx is a transient-overload signal → decrease.
                        self.inflight.record(false);
                    } else {
                        // Terminal client error (400/401/403/404/422/…) — never retry.
                        let answer = resp.text().await.unwrap_or_default();
                        let why = format!("HTTP {status} (terminal): {}", truncate(&answer, 200));
                        // The engine may have been started without priority scheduling, and
                        // then it refuses every item of the job for what forge added. Or it
                        // is quoting a request that is wrong in itself. Sent as it was
                        // written, the item answers that, and it costs it no attempt.
                        if matches!(body, Cow::Owned(_))
                            && answer.to_ascii_lowercase().contains("priority")
                        {
                            blames_priority = Some(why);
                            body = Cow::Borrowed(&item.body);
                            tries = attempt..attempts;
                            continue;
                        }
                        return Err(ForgeError::Worker(why));
                    }
                }
                Err(e) => {
                    drop(on_wire);
                    last_err = format!("request error: {e}");
                    // Refused, reset, unreachable: either a blip or a dead box, and only
                    // the endpoint can say which. Not congestion if it is dead, so the
                    // limiter is told only about the blips — a restarted engine gets its
                    // window back instead of climbing to it one slot at a time.
                    //
                    // A request that merely ran out of time is left alone: the engine
                    // took it, and a generation too long for the timeout would look the
                    // same on every other worker.
                    let ran_long = e.is_timeout() && sent.elapsed() >= REQUEST_TIMEOUT;
                    if !ran_long && self.verify().await == Health::Down {
                        return Err(ForgeError::WorkerUnavailable {
                            reason: last_err,
                            item_sent: true,
                        });
                    }
                    suspect = true;
                    // AIMD: a connection/timeout error is also an overload signal.
                    self.inflight.record(false);
                }
            }

            if attempt + 1 < attempts {
                tokio::time::sleep(self.retry.backoff(attempt)).await;
            }
        }

        // Before blaming the item, make sure there is still an engine to have failed it.
        // Undecided is not good enough: the item goes back, which its lease count bounds.
        if suspect && self.verify().await != Health::Up {
            return Err(ForgeError::WorkerUnavailable {
                reason: last_err,
                item_sent: true,
            });
        }
        Err(ForgeError::Worker(format!(
            "retries exhausted after {attempts} attempt(s): {last_err}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_core::{EndpointKind, ItemState};
    use serde_json::json;
    use std::time::Duration;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn worker(base: &str) -> HttpWorker {
        HttpWorker::new(WorkerSpec::new("w0", base, EndpointKind::Chat).concurrency(4))
            .unwrap()
            .with_retry(RetryPolicy {
                max_attempts: 3,
                base: Duration::from_millis(1),
                cap: Duration::from_millis(4),
            })
    }

    fn item() -> Item {
        Item {
            custom_id: "req-1".into(),
            method: "POST".into(),
            url: "/v1/chat/completions".into(),
            body: json!({"model": "m", "messages": []}),
            status: ItemState::Leased,
            attempts: 1,
            leased_until: None,
            leased_by: None,
            last_error: None,
        }
    }

    #[test]
    fn builds_from_spec() {
        let spec = WorkerSpec::new("gpu1", "http://gpu1:8000", EndpointKind::Chat).concurrency(64);
        let w = HttpWorker::new(spec).expect("build");
        assert_eq!(w.spec().worker_id, "gpu1");
        assert_eq!(w.spec().concurrency_limit, 64);
        assert!(w.is_ready()); // optimistic until first probe
        w.set_ready(false);
        assert!(!w.is_ready());
    }

    #[tokio::test]
    async fn submit_success_parses_usage() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "hi"}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let r = worker(&server.uri()).submit(&item()).await.unwrap();
        assert!(r.is_success());
        assert_eq!(r.usage.total_tokens, 15);
        assert_eq!(r.response.unwrap().status_code, 200);
    }

    #[tokio::test]
    async fn anthropic_messages_item_drives_a_messages_endpoint() {
        // An item in the Anthropic Messages shape (as `forge import` emits for an
        // Anthropic batch file) hits /v1/messages verbatim; the response's
        // content/usage shapes are parsed natively into the common types.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "content": [{"type": "text", "text": "hello"}],
                "usage": {"input_tokens": 320, "output_tokens": 48,
                          "cache_read_input_tokens": 100}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let mut it = item();
        it.url = "/v1/messages".into();
        it.body = json!({"model": "m", "max_tokens": 64,
                         "messages": [{"role": "user", "content": "hi"}]});
        let w = HttpWorker::new(
            WorkerSpec::new("w0", server.uri(), EndpointKind::Chat)
                .engine_hint(forge_core::EngineHint::AnthropicApi),
        )
        .unwrap()
        .with_validation(forge_core::ResponseCheck::NonEmpty);
        let r = w.submit(&it).await.unwrap();
        assert!(r.is_success());
        // prompt_tokens folds in the cache-read bucket (320 input + 100 cache-read).
        assert_eq!(r.usage.prompt_tokens, 420);
        assert_eq!(r.usage.total_tokens, 468); // derived
        assert_eq!(r.usage.cached_tokens, 100);
    }

    #[tokio::test]
    async fn hosted_hint_skips_probe_and_assumes_ready() {
        // No /health route anywhere — a hosted-hint worker must still probe true.
        let server = MockServer::start().await;
        let w = HttpWorker::new(
            WorkerSpec::new("w0", server.uri(), EndpointKind::Chat)
                .engine_hint(forge_core::EngineHint::OpenAiApi),
        )
        .unwrap();
        w.set_ready(false);
        assert!(w.probe().await);
        assert!(w.is_ready());
    }

    #[tokio::test]
    async fn self_hosted_hint_never_sends_the_worker_api_key() {
        // FORGE_WORKER_API_KEY is process-global, not per-worker. A self-hosted hint
        // (Vllm/Sglang/LlamaCpp/Router) must never attach it, even when it happens to
        // be set for a sibling hosted worker in the same process — the "self-hosted
        // engines stay credential-free" guarantee must hold regardless of env state.
        std::env::set_var("FORGE_WORKER_API_KEY", "super-secret");
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "hi"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let w = HttpWorker::new(
            WorkerSpec::new("w0", server.uri(), EndpointKind::Chat)
                .engine_hint(forge_core::EngineHint::Vllm),
        )
        .unwrap();
        let r = w.submit(&item()).await.unwrap();
        assert!(r.is_success());

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        assert!(
            !received[0].headers.contains_key("authorization"),
            "self-hosted worker must never send the hosted-provider api key"
        );
        std::env::remove_var("FORGE_WORKER_API_KEY");
    }

    #[tokio::test]
    async fn submit_retries_then_exhausts_on_persistent_5xx() {
        let server = MockServer::start().await;
        // Healthy, so the 503s are about the item: a server with no good /health is one
        // forge treats as down, and hands the item back instead.
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        // max_attempts = 3 → the POST is tried exactly 3 times before giving up.
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503))
            .expect(3)
            .mount(&server)
            .await;

        let err = worker(&server.uri()).submit(&item()).await.unwrap_err();
        assert!(matches!(err, ForgeError::Worker(_)), "got: {err}");
        assert!(format!("{err}").contains("exhausted"), "got: {err}");
        // server drop verifies the .expect(3)
    }

    #[tokio::test]
    async fn submit_retries_then_succeeds_on_transient_outage() {
        // A flaky endpoint: 503 for the first two calls, then 200. With max_attempts=3
        // the item recovers on attempt 3 instead of dead-lettering — the spot/engine
        // "briefly down" case must not lose good work.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
            })))
            .with_priority(2)
            .mount(&server)
            .await;

        let r = worker(&server.uri()).submit(&item()).await.unwrap();
        assert!(r.is_success(), "should recover on the 3rd attempt");
        assert_eq!(r.usage.total_tokens, 2);
    }

    #[tokio::test]
    async fn submit_terminal_4xx_does_not_retry() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_string("bad request"))
            .expect(1) // exactly one call — no retry on a terminal 4xx
            .mount(&server)
            .await;

        let err = worker(&server.uri()).submit(&item()).await.unwrap_err();
        assert!(format!("{err}").contains("400"), "got: {err}");
    }

    #[test]
    fn parse_reset_duration_forms() {
        assert_eq!(parse_reset_duration("1s"), Some(Duration::from_secs(1)));
        assert_eq!(parse_reset_duration("6m0s"), Some(Duration::from_secs(360)));
        assert_eq!(
            parse_reset_duration("500ms"),
            Some(Duration::from_millis(500))
        );
        assert_eq!(parse_reset_duration("2"), Some(Duration::from_secs(2)));
        assert_eq!(parse_reset_duration(""), None);
        assert_eq!(parse_reset_duration("soon"), None);
    }

    #[test]
    fn cooldown_prefers_retry_after_and_honors_exhausted_budget() {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        fn hm(pairs: &[(&str, &str)]) -> HeaderMap {
            let mut h = HeaderMap::new();
            for (k, v) in pairs {
                h.insert(
                    k.parse::<HeaderName>().unwrap(),
                    HeaderValue::from_str(v).unwrap(),
                );
            }
            h
        }
        // Retry-After (seconds) is honored.
        assert_eq!(
            cooldown_from_headers(&hm(&[("retry-after", "3")])),
            Some(Duration::from_secs(3))
        );
        // A reset only bites when the paired remaining budget is 0.
        assert_eq!(
            cooldown_from_headers(&hm(&[
                ("x-ratelimit-remaining-requests", "42"),
                ("x-ratelimit-reset-requests", "10s"),
            ])),
            None,
            "reset with budget left must not cool down"
        );
        assert_eq!(
            cooldown_from_headers(&hm(&[
                ("x-ratelimit-remaining-tokens", "0"),
                ("x-ratelimit-reset-tokens", "5s"),
            ])),
            Some(Duration::from_secs(5))
        );
        // Overlong Retry-After is clamped, never strands the worker.
        assert_eq!(
            cooldown_from_headers(&hm(&[("retry-after", "999999")])),
            Some(MAX_COOLDOWN)
        );
        assert_eq!(cooldown_from_headers(&hm(&[])), None);
    }

    #[tokio::test]
    async fn a_429_with_retry_after_arms_the_shared_cooldown() {
        // First POST returns 429 + Retry-After; the retry succeeds. The worker must learn a
        // cooldown from the 429 *and* honor it before its own next attempt — not just leave
        // it armed for other items to discover while this one hammers straight through.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("retry-after", "1")
                    .set_body_string("slow down"),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
            })))
            .mount(&server)
            .await;

        let w = worker(&server.uri());
        let started = Instant::now();
        w.submit(&item()).await.unwrap();
        // The retry loop must have waited out the armed cooldown before its own next
        // attempt, not raced straight through on the item's (much shorter) backoff alone.
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "retry must honor the armed cooldown before re-attempting, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn probe_reflects_health() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let w = worker(&server.uri());
        w.set_ready(false);
        assert!(w.probe().await);
        assert!(w.is_ready());
    }

    #[tokio::test]
    async fn probe_marks_unreachable_unready() {
        // Nothing listening on this port → probe fails → unready.
        let w = worker("http://127.0.0.1:1");
        assert!(!w.probe().await);
        assert!(!w.is_ready());
    }

    #[tokio::test]
    async fn a_dead_endpoint_is_reported_as_unavailable_without_burning_retries() {
        // Nothing listens here. The first refusal plus a failed health check settles it.
        let w = HttpWorker::new(
            WorkerSpec::new("w0", "http://127.0.0.1:1", EndpointKind::Chat).concurrency(4),
        )
        .unwrap()
        .with_retry(RetryPolicy {
            max_attempts: 5,
            // Long enough that sleeping even once would show in the elapsed time.
            base: Duration::from_secs(20),
            cap: Duration::from_secs(20),
        });
        let started = Instant::now();
        let err = w.submit(&item()).await.unwrap_err();
        assert!(
            matches!(
                err,
                ForgeError::WorkerUnavailable {
                    item_sent: true,
                    ..
                }
            ),
            "the endpoint failed, not the item: {err}"
        );
        assert!(!w.is_ready(), "and it is out of the pool at once");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(
            w.window(),
            4,
            "a death is not congestion: the window is intact for when it returns"
        );
    }

    #[tokio::test]
    async fn the_window_the_dispatcher_sees_is_the_one_in_force() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&server)
            .await;
        let w = worker(&server.uri()); // declares 4, tries 3 times
        assert_eq!(w.window(), 4);
        let err = w.submit(&item()).await.unwrap_err();
        assert!(
            matches!(err, ForgeError::Worker(_)),
            "a 429 is a live engine talking, whatever its health route says: {err}"
        );
        assert_eq!(w.window(), 1, "4 → 2 → 1, and leases must follow it down");
    }

    #[tokio::test]
    async fn an_unready_worker_hands_the_item_back_without_sending_it() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let w = worker(&server.uri());
        w.set_ready(false);
        assert!(matches!(
            w.submit(&item()).await.unwrap_err(),
            ForgeError::WorkerUnavailable {
                item_sent: false,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn a_silent_health_route_is_not_believed_on_the_first_silence() {
        // Busy engines answer /health late. One unanswered probe is not a death.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(
                ResponseTemplate::new(200).set_delay(PROBE_TIMEOUT + Duration::from_secs(5)),
            )
            .mount(&server)
            .await;
        let w = worker(&server.uri());
        assert!(!w.probe().await, "never seen alive: silence is not trusted");
        w.mark_up(now_ms());
        assert!(w.probe().await, "still in the pool after one silence");
        // Wind the clock back rather than wait out the rest of the grace.
        w.silent_since_ms.store(
            now_ms() - HEALTH_SILENCE.as_millis() as i64,
            Ordering::Relaxed,
        );
        assert!(!w.probe().await, "but silence past the grace is a death");
    }

    #[tokio::test]
    async fn a_busy_engine_that_drops_one_connection_is_neither_benched_nor_trusted() {
        // Saturated: it resets requests, and `/health` is too slow to answer in time.
        // One item's bad luck must not take the engine from every other item, and must
        // not be held against the item either.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (mut s, _) = listener.accept().await.unwrap();
                let mut head = [0u8; 4];
                let _ = tokio::io::AsyncReadExt::read(&mut s, &mut head).await;
                if &head == b"GET " {
                    held.push(s); // never answered
                } // a POST is dropped: a reset
            }
        });
        let w = worker(&url);
        w.mark_up(now_ms() - 1_000); // known to work
        let err = w.submit(&item()).await.unwrap_err();
        assert!(
            matches!(
                err,
                ForgeError::WorkerUnavailable {
                    item_sent: true,
                    ..
                }
            ),
            "undecided, so the item goes back rather than to the dead letters: {err}"
        );
        assert!(w.is_ready(), "and the engine keeps its place meanwhile");
    }

    #[tokio::test]
    async fn an_unreachable_hosted_endpoint_returns_when_anything_answers_there() {
        // No health route on a hosted API. A worker found dead stays out until its host
        // answers *something*; a 404 for the bare URL is a perfectly good sign of life.
        let hosted = |url: &str| {
            HttpWorker::new(
                WorkerSpec::new("w0", url, EndpointKind::Chat)
                    .engine_hint(forge_core::EngineHint::OpenAiApi),
            )
            .unwrap()
        };
        let gone = hosted("http://127.0.0.1:1");
        gone.set_ready(false);
        assert!(!gone.probe().await, "nothing there: must not flap back");
        let server = MockServer::start().await;
        let back = hosted(&server.uri());
        back.set_ready(false);
        assert!(back.probe().await);
    }

    #[tokio::test]
    async fn validation_failure_retries_then_dead_letters() {
        let server = MockServer::start().await;
        // A 200 whose content is NOT valid JSON. With `--require json` this is a soft
        // failure: the worker re-POSTs up to max_attempts (3), then surfaces Err so
        // the item dead-letters — it is never emitted as a good result.
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "sure, here is your answer!"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}
            })))
            .expect(3)
            .mount(&server)
            .await;

        let w = worker(&server.uri()).with_validation(ResponseCheck::Json);
        let err = w.submit(&item()).await.unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("validation failed"), "got: {msg}");
        assert!(msg.contains("not valid JSON"), "got: {msg}");
    }

    #[tokio::test]
    async fn aimd_halves_on_failure_then_recovers_on_success() {
        let l = AimdLimit::new(8);
        assert_eq!(l.effective(), 8);

        // No permits held → a failure halves 8→4 and the 4 freed permits are
        // forgotten immediately (debt fully paid).
        l.record(false);
        assert_eq!(l.effective(), 4);
        assert_eq!(l.debt(), 0);
        assert_eq!(l.sem.available_permits(), 4);

        // Another failure: 4→2.
        l.record(false);
        assert_eq!(l.effective(), 2);
        assert_eq!(l.sem.available_permits(), 2);

        // Successes additively increase, one step per AIMD_INCREASE_AFTER.
        for _ in 0..AIMD_INCREASE_AFTER {
            l.record(true);
        }
        assert_eq!(l.effective(), 3);
        assert_eq!(l.sem.available_permits(), 3);

        // Never grows past the ceiling.
        for _ in 0..(AIMD_INCREASE_AFTER * 100) {
            l.record(true);
        }
        assert_eq!(l.effective(), 8);
        assert_eq!(l.sem.available_permits(), 8);
    }

    #[tokio::test]
    async fn aimd_debt_is_paid_as_in_flight_permits_return() {
        let l = AimdLimit::new(4);
        // Hold all 4 permits in flight.
        let held: Vec<_> = [
            l.acquire().await.unwrap(),
            l.acquire().await.unwrap(),
            l.acquire().await.unwrap(),
            l.acquire().await.unwrap(),
        ]
        .into();
        assert_eq!(l.sem.available_permits(), 0);

        // A failure halves 4→2, but nothing is free to forget yet → debt 2.
        l.record(false);
        assert_eq!(l.effective(), 2);
        assert_eq!(l.debt(), 2);
        assert_eq!(l.sem.available_permits(), 0);

        // Drop two in-flight permits → they pay the debt (forgotten, not returned).
        let mut held = held;
        held.pop();
        held.pop();
        assert_eq!(l.debt(), 0);
        assert_eq!(l.sem.available_permits(), 0);

        // The remaining two return normally → available climbs to the new cap of 2.
        held.clear();
        assert_eq!(l.sem.available_permits(), 2);
        assert_eq!(l.effective(), 2);
    }

    #[tokio::test]
    async fn a_moved_ceiling_takes_the_cap_with_it() {
        let l = AimdLimit::new(4);
        l.set_ceiling(6);
        assert_eq!((l.effective(), l.sem.available_permits()), (6, 6));
        l.set_ceiling(1);
        assert_eq!((l.effective(), l.sem.available_permits()), (1, 1));
        l.set_ceiling(3);
        assert_eq!((l.effective(), l.sem.available_permits()), (3, 3));
    }

    #[tokio::test]
    async fn a_ceiling_that_returns_lets_off_the_permits_still_owed() {
        let l = AimdLimit::new(4);
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(l.acquire().await.unwrap());
        }
        l.set_ceiling(1);
        assert_eq!(
            (l.effective(), l.debt()),
            (1, 3),
            "nothing was free to take"
        );
        l.set_ceiling(3);
        assert_eq!((l.effective(), l.debt()), (3, 1));
        held.clear();
        assert_eq!((l.debt(), l.sem.available_permits()), (0, 3));
    }

    #[tokio::test]
    async fn a_cap_cut_by_congestion_does_not_jump_with_the_ceiling() {
        let l = AimdLimit::new(8);
        l.record(false);
        l.set_ceiling(16);
        assert_eq!(l.effective(), 4, "the engine said no at 8");
        for _ in 0..(AIMD_INCREASE_AFTER * 100) {
            l.record(true);
        }
        assert_eq!((l.effective(), l.sem.available_permits()), (16, 16));
    }

    #[tokio::test]
    async fn a_cut_is_remembered_while_the_ceiling_is_below_it() {
        let l = AimdLimit::new(64);
        l.record(false);
        l.set_ceiling(1);
        l.record(false); // nothing left to cut, so nothing learned about 32
        for (ceiling, cap) in [(1, 1), (8, 8), (64, 32)] {
            l.set_ceiling(ceiling);
            assert_eq!((l.effective(), l.sem.available_permits()), (cap, cap));
        }
        for _ in 0..(AIMD_INCREASE_AFTER * 100) {
            l.record(true);
        }
        assert_eq!(l.effective(), 64);
        l.set_ceiling(80);
        assert_eq!(
            l.effective(),
            80,
            "climbed back, so nothing is cut any more"
        );
    }

    #[tokio::test]
    async fn validation_uses_item_endpoint_not_worker_default() {
        // A Chat-default worker handling an embeddings item (per-line url) must
        // validate it as an embedding — not look for chat `choices`.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"embedding": [0.1, -0.2, 0.3]}],
                "usage": {"prompt_tokens": 4, "completion_tokens": 0, "total_tokens": 4}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let mut emb = item();
        emb.url = "/v1/embeddings".into();
        let w = worker(&server.uri()).with_validation(ResponseCheck::Json);
        // Passes: an embedding vector is present (Json degrades to NonEmpty here).
        assert!(w.submit(&emb).await.unwrap().is_success());
    }

    #[tokio::test]
    async fn validation_success_emits_result() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "{\"answer\": 42}"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}
            })))
            .expect(1) // valid on the first try — no retry
            .mount(&server)
            .await;

        let w = worker(&server.uri()).with_validation(ResponseCheck::Json);
        let r = w.submit(&item()).await.unwrap();
        assert!(r.is_success());
        assert_eq!(r.usage.total_tokens, 7);
    }

    // ── B3 load-aware dispatch ──

    fn worker_hint(base: &str, hint: EngineHint) -> HttpWorker {
        HttpWorker::new(WorkerSpec::new("w0", base, EndpointKind::Chat).engine_hint(hint)).unwrap()
    }

    #[test]
    fn vllm_gauges_are_read_by_exact_name() {
        let body = "\
# HELP vllm:num_requests_waiting Number of requests waiting.
# TYPE vllm:num_requests_waiting gauge
vllm:num_requests_running{model_name=\"x\"} 2.0
vllm:num_requests_waiting{model_name=\"x\"} 7.0
vllm:num_requests_waiting_by_reason{model_name=\"x\",reason=\"capacity\"} 100.0
";
        let load = parse_vllm(body).unwrap();
        assert_eq!((load.running, load.waiting), (Some(2), Some(7)));

        let waiting = |line: &str| parse_vllm(line).and_then(|l| l.waiting);
        assert_eq!(waiting("vllm:num_requests_waiting 3"), Some(3), "no labels");
        // The value, and not the timestamp that may follow it.
        assert_eq!(
            waiting("vllm:num_requests_waiting 7 1718000000000"),
            Some(7)
        );
        // A label can hold spaces and braces.
        assert_eq!(
            waiting("vllm:num_requests_waiting{model_name=\"my {big} model\"} 7.0 1718"),
            Some(7)
        );
        for not_there in [
            "vllm:num_requests_running 1.0",
            "vllm:num_requests_waiting NaNish",
            "vllm:num_requests_waiting NaN",
            "vllm:num_requests_waiting -1",
            "vllm:num_requests_waiting",
            "",
        ] {
            assert_eq!(parse_vllm(not_there), None, "{not_there:?}");
        }
    }

    #[test]
    fn every_engine_behind_a_vllm_endpoint_is_counted() {
        // --data-parallel-size 2: one line each.
        let load = parse_vllm(
            "vllm:num_requests_running{engine=\"0\",model_name=\"m\"} 8.0\n\
             vllm:num_requests_running{engine=\"1\",model_name=\"m\"} 5.0\n\
             vllm:num_requests_waiting{engine=\"0\",model_name=\"m\"} 0.0\n\
             vllm:num_requests_waiting{engine=\"1\",model_name=\"m\"} 4.0\n",
        );
        let load = load.unwrap();
        assert_eq!((load.running, load.waiting), (Some(13), Some(4)));
    }

    #[test]
    fn llamacpp_reports_slots_and_no_queue() {
        let load = parse_llamacpp(&json!([
            {"id": 0, "is_processing": true},
            {"id": 1, "is_processing": false},
            {"id": 2, "is_processing": true},
        ]))
        .unwrap();
        assert_eq!(
            (load.running, load.waiting, load.slots),
            (Some(2), None, Some(3))
        );
        // Older builds expose a `state` int (non-zero = busy).
        let old = parse_llamacpp(&json!([{"state": 1}, {"state": 0}])).unwrap();
        assert_eq!((old.running, old.slots), (Some(1), Some(2)));
        // Not an array → unknown.
        assert_eq!(parse_llamacpp(&json!({"slots": 1})), None);
    }

    #[test]
    fn sglang_ranks_are_summed() {
        let rank = |running: u32, waiting: u32| {
            json!({"dp_rank": 0, "num_running_reqs": running, "num_waiting_reqs": waiting,
                   "max_running_requests": 64})
        };
        let load = parse_sglang(&json!({"version": "1.0.1", "loads": [rank(5, 1), rank(3, 2)]}));
        let load = load.unwrap();
        assert_eq!(
            (load.running, load.waiting, load.slots),
            (Some(8), Some(3), Some(128))
        );
        for not_there in [json!({"version": "0.4"}), json!({"loads": []}), json!([])] {
            assert_eq!(parse_sglang(&not_there), None, "{not_there}");
        }
    }

    #[test]
    fn a_request_is_counted_as_the_sequences_it_makes() {
        use EndpointKind::*;
        for (kind, body, expected) in [
            (Chat, json!({"messages": []}), 1),
            (Chat, json!({"messages": [], "n": 4}), 4),
            (Chat, json!({"messages": [], "n": 0}), 1),
            (Completions, json!({"prompt": "a"}), 1),
            (Completions, json!({"prompt": ["a", "b"], "n": 3}), 6),
            // One prompt, already tokenized; then two of them.
            (Completions, json!({"prompt": [1, 2, 3]}), 1),
            (Completions, json!({"prompt": [[1, 2], [3]]}), 2),
            (Embeddings, json!({"input": ["a", "b", "c"]}), 3),
            (Embeddings, json!({"input": []}), 1),
            (Messages, json!({"messages": []}), 1),
        ] {
            assert_eq!(sequences(kind, &body), expected, "{kind:?} {body}");
        }
        // Refusing this is the engine's business; surviving it is ours.
        let absurd = json!({"prompt": ["a", "b"], "n": u64::MAX});
        assert!(sequences(Completions, &absurd) > 1);
    }

    #[tokio::test]
    async fn probe_updates_load_for_vllm() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/metrics"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("vllm:num_requests_waiting{model_name=\"m\"} 4.0\n"),
            )
            .mount(&server)
            .await;

        let w = worker_hint(&server.uri(), EngineHint::Vllm);
        assert!(w.probe().await);
        assert_eq!(w.load(), Some(4));
    }

    #[tokio::test]
    async fn probe_updates_load_for_llamacpp() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/slots"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([
                {"id": 0, "is_processing": true},
                {"id": 1, "is_processing": true},
                {"id": 2, "is_processing": false},
            ])))
            .mount(&server)
            .await;

        let w = worker_hint(&server.uri(), EngineHint::LlamaCpp);
        assert!(w.probe().await);
        assert_eq!(w.load(), Some(2));
    }

    #[tokio::test]
    async fn load_unknown_when_metrics_missing_but_health_ok() {
        // /health 200, /metrics 404 → ready stays true, load stays unknown. Readiness
        // must NOT be coupled to the (best-effort) load fetch.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/metrics"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let w = worker_hint(&server.uri(), EngineHint::Vllm);
        assert!(w.probe().await);
        assert!(w.is_ready());
        assert_eq!(w.load(), None);
    }

    #[tokio::test]
    async fn router_hint_never_fetches_load() {
        // A router self-balances → no metrics_path → probe never reads a load.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let w = worker_hint(&server.uri(), EngineHint::Router);
        assert!(w.probe().await);
        assert_eq!(w.load(), None);
    }

    #[tokio::test]
    async fn unready_clears_stale_load() {
        // A previously-known load must not stick once the worker goes unready.
        let w = worker_hint("http://127.0.0.1:1", EngineHint::Vllm);
        w.load.store(5, Ordering::Relaxed);
        assert!(!w.probe().await); // unreachable → unready
        assert_eq!(w.load(), None); // stale load cleared
    }

    // ── auto concurrency, yielding, engine priority ──

    /// Answers `/health`, and `/metrics` with these two counts.
    async fn vllm(server: &MockServer, running: usize, waiting: usize) {
        server.reset().await;
        Mock::given(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(server)
            .await;
        Mock::given(path("/metrics"))
            .respond_with(ResponseTemplate::new(200).set_body_string(format!(
                "vllm:num_requests_running {running}\nvllm:num_requests_waiting {waiting}\n"
            )))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn a_probe_sets_the_window_the_dispatcher_sees() {
        let server = MockServer::start().await;
        let spec = WorkerSpec::new("w0", server.uri(), EndpointKind::Chat);
        let w = HttpWorker::new(spec.concurrency(32).yield_floor(2)).unwrap();
        // Another batch's handle on the same endpoint.
        let sibling = w.sibling().unwrap();
        vllm(&server, 1, 0).await;
        assert!(w.probe().await);
        assert_eq!((w.window(), sibling.window()), (2, 2), "someone is there");
        vllm(&server, 0, 0).await;
        let _forge_fills_it = [w.wire.enter(1), w.wire.enter(1)];
        w.probe().await;
        assert_eq!((w.window(), sibling.window()), (4, 4), "and has gone");
    }

    #[tokio::test]
    async fn batches_probing_one_engine_do_not_take_its_requests_for_someone_elses() {
        let server = MockServer::start().await;
        vllm(&server, 0, 0).await;
        // What the engine had in it when the first probe asked, told slowly.
        Mock::given(path("/metrics"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_millis(200))
                    .set_body_string("vllm:num_requests_running 2\nvllm:num_requests_waiting 0\n"),
            )
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
        let spec = WorkerSpec::new("w0", server.uri(), EndpointKind::Chat);
        let w = HttpWorker::new(spec.concurrency(32).yield_floor(1)).unwrap();
        let sibling = w.sibling().unwrap();

        let ours = [w.wire.enter(1), w.wire.enter(1)];
        let first = {
            let w = w.clone();
            tokio::spawn(async move { w.probe().await })
        };
        let asked = || async {
            let seen = server.received_requests().await.unwrap();
            seen.iter().filter(|r| r.url.path() == "/metrics").count()
        };
        while asked().await == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Both finish while the answer is on its way, and another batch probes.
        drop(ours);
        sibling.probe().await;
        first.await.unwrap();
        assert_eq!(w.window(), 32, "both requests were forge's");
        assert_eq!(asked().await, SAMPLES, "one reading does for both batches");
    }

    #[tokio::test]
    async fn an_engine_too_busy_to_answer_health_is_still_given_way_to() {
        for metrics in [
            // It says someone is there, or it says nothing at all.
            ResponseTemplate::new(200)
                .set_body_string("vllm:num_requests_running 5\nvllm:num_requests_waiting 0\n"),
            ResponseTemplate::new(503),
        ] {
            let server = MockServer::start().await;
            let late = PROBE_TIMEOUT + Duration::from_secs(5);
            Mock::given(path("/health"))
                .respond_with(ResponseTemplate::new(200).set_delay(late))
                .mount(&server)
                .await;
            Mock::given(path("/metrics"))
                .respond_with(metrics)
                .mount(&server)
                .await;
            let spec = WorkerSpec::new("w0", server.uri(), EndpointKind::Chat);
            let w = HttpWorker::new(spec.concurrency(32).yield_floor(1)).unwrap();
            w.mark_up(now_ms());
            assert!(
                w.probe().await,
                "one silence does not take it out of the pool"
            );
            assert_eq!(w.window(), 1);
        }
    }

    /// Visitors saturate the engine, so it refuses even the few requests forge has left
    /// there. That is a cut like any other, and once they go it costs a delay and not the
    /// climb of one slot at a time all the way up: the window restarts from the floor.
    #[tokio::test]
    async fn a_refusal_while_yielding_only_delays_the_way_back() {
        // Requests answered until forge has all 64 places again.
        let way_back = |refused: bool| {
            let spec = WorkerSpec::new("w0", "http://gpu", EndpointKind::Chat);
            let mut pace = Pace::new(&spec.concurrency(64).yield_floor(4)).unwrap();
            let limit = AimdLimit::new(64);
            let look = |pace: &mut Pace, others: u32| {
                let own = limit.effective();
                let engine = EngineLoad {
                    running: Some(own as u32 + others),
                    waiting: Some(0),
                    slots: None,
                };
                let sample = Sample {
                    engine,
                    items: own,
                    seqs: own,
                };
                pace.next(Reading::of(vec![sample], own));
                limit.set_ceiling(pace.window());
            };
            look(&mut pace, 9);
            if refused {
                limit.record(false);
                assert_eq!(limit.effective(), 2);
            }
            let mut answered = 0;
            while limit.effective() < 64 {
                look(&mut pace, 0);
                // Slow work: each request is answered once between two probes.
                for _ in 0..limit.effective() {
                    limit.record(true);
                    answered += 1;
                }
                assert!(answered < 1000, "never got back");
            }
            answered
        };
        let (calm, refused) = (way_back(false), way_back(true));
        assert!(refused < 3 * calm, "{refused} answers, against {calm}");
    }

    #[tokio::test]
    async fn auto_where_there_is_no_queue_to_read_is_todays_default() {
        for hint in [EngineHint::Router, EngineHint::OpenAiApi] {
            let spec = WorkerSpec::new("w0", "http://gw", EndpointKind::Chat);
            let w = HttpWorker::new(spec.engine_hint(hint).auto_concurrency()).unwrap();
            assert_eq!(w.window(), 256);
        }
    }

    #[tokio::test]
    async fn a_request_is_on_the_wire_only_while_the_engine_has_it() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500).set_delay(Duration::from_millis(50)))
            .mount(&server)
            .await;
        Mock::given(path("/health"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let w = worker(&server.uri()).with_retry(RetryPolicy {
            max_attempts: 2,
            base: Duration::from_secs(30),
            cap: Duration::from_secs(30),
        });
        let submitted = {
            let w = w.clone();
            tokio::spawn(async move { w.submit(&item()).await })
        };
        let on_wire = || w.wire.0.lock().unwrap().items;
        while on_wire() == 0 {
            tokio::task::yield_now().await;
        }
        // Refused, and now waiting out its backoff with its permit in hand.
        while on_wire() == 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!submitted.is_finished());
        assert_eq!(w.wire.take_peak(), (1, 1));
        assert_eq!(w.wire.take_peak(), (0, 0), "since it was last asked");
        submitted.abort();
    }

    #[tokio::test]
    async fn the_priority_goes_to_vllm_and_never_over_the_items_own() {
        let spec = |hint| {
            WorkerSpec::new("w0", "http://gpu", EndpointKind::Chat)
                .engine_hint(hint)
                .engine_priority(10)
        };
        let vllm = HttpWorker::new(spec(EngineHint::Vllm)).unwrap();
        let mut it = item();
        assert_eq!(vllm.body_for(&it)["priority"], 10);
        // SGLang reads the same field the other way up, and a hosted API refuses it.
        for hint in [EngineHint::Sglang, EngineHint::OpenAiApi] {
            let other = HttpWorker::new(spec(hint)).unwrap();
            assert_eq!(*other.body_for(&it), it.body, "{hint:?}");
        }
        it.body["priority"] = json!(3);
        assert_eq!(vllm.body_for(&it)["priority"], 3);
    }

    #[tokio::test]
    async fn an_engine_without_priority_scheduling_does_not_cost_the_job() {
        use wiremock::matchers::body_partial_json;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(body_partial_json(json!({"priority": 10})))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_string("Got priority 10 but Priority scheduling is not enabled."),
            )
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "ok"}}]
            })))
            .mount(&server)
            .await;
        let spec = WorkerSpec::new("w0", server.uri(), EndpointKind::Chat).engine_priority(10);
        let w = HttpWorker::new(spec).unwrap();
        // One try each: finding out must not use up an item's retries.
        let w = w.with_retry(RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        });
        assert!(w.submit(&item()).await.unwrap().is_success());
        assert!(w.submit(&item()).await.unwrap().is_success());
        let sent = server.received_requests().await.unwrap().len();
        assert_eq!(
            sent, 3,
            "refused once, sent as written, and then never stamped"
        );
    }

    #[tokio::test]
    async fn a_bad_item_does_not_turn_the_priority_off() {
        // vLLM's validation errors quote the request, so this one holds the word too.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                "[{'type': 'missing', 'loc': ('body', 'model'), 'input': {'priority': 10}}]",
            ))
            .mount(&server)
            .await;
        let spec = WorkerSpec::new("w0", server.uri(), EndpointKind::Chat).engine_priority(10);
        let w = HttpWorker::new(spec).unwrap();
        let err = w.submit(&item()).await.unwrap_err();
        assert!(
            matches!(err, ForgeError::Worker(_)),
            "the item's own: {err}"
        );
        assert_eq!(w.body_for(&item())["priority"], 10, "and still sent");
    }

    // ── governor GCRA rate ceiling (feature-gated; CI runs --features governor) ──

    #[cfg(feature = "governor")]
    #[test]
    fn gcra_bounds_rate_deterministically() {
        // Drive the exact limiter the worker uses with a fake clock — no wall-clock,
        // no flakiness. 2 cells/sec ⇒ a burst of 2, then one cell per 500ms.
        use governor::clock::FakeRelativeClock;
        use governor::{Quota, RateLimiter};

        let clock = FakeRelativeClock::default();
        let q = Quota::per_second(std::num::NonZeroU32::new(2).unwrap());
        let rl = RateLimiter::direct_with_clock(q, clock.clone());

        assert!(rl.check().is_ok(), "cell 1 (burst)");
        assert!(rl.check().is_ok(), "cell 2 (burst)");
        assert!(rl.check().is_err(), "burst exhausted → throttled");

        clock.advance(Duration::from_millis(500)); // replenish exactly one cell
        assert!(rl.check().is_ok(), "one cell back after 500ms");
        assert!(rl.check().is_err(), "and throttled again");
    }

    #[cfg(feature = "governor")]
    #[tokio::test]
    async fn worker_with_rate_limit_still_submits() {
        // A generous ceiling never blocks, so submit succeeds through the gate.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
            })))
            .mount(&server)
            .await;

        let w = worker(&server.uri()).with_rate_limit(1000);
        assert!(w.submit(&item()).await.unwrap().is_success());
    }

    #[cfg(feature = "governor")]
    #[tokio::test]
    async fn rate_limit_is_orthogonal_to_aimd() {
        // A rate wait must NOT be read as overload — the AIMD effective limit stays at
        // the ceiling across a run of clean 2xx (the two controls are independent).
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"total_tokens": 1}
            })))
            .mount(&server)
            .await;

        let w = worker(&server.uri()).with_rate_limit(1000); // worker() => concurrency(4)
        for _ in 0..3 {
            assert!(w.submit(&item()).await.unwrap().is_success());
        }
        assert_eq!(w.inflight.effective(), 4, "AIMD untouched by the rate gate");
        assert_eq!(w.inflight.debt(), 0);
    }
}

#[cfg(test)]
mod per_worker_key_tests {
    use super::*;
    use forge_core::{EndpointKind, EngineHint};

    /// Env vars are process-global, so these run under one lock and clean up after
    /// themselves rather than racing each other.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn hosted(id: &str) -> WorkerSpec {
        WorkerSpec::new(id, "https://api.example.com/v1", EndpointKind::Chat)
            .engine_hint(EngineHint::OpenAiApi)
    }

    #[test]
    fn a_per_worker_key_overrides_the_global_one() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("FORGE_WORKER_API_KEY", "global");
        std::env::set_var("FORGE_WORKER_API_KEY_SPILL", "specific");

        assert_eq!(worker_api_key("spill").unwrap(), "specific");
        // A worker with no key of its own still gets the global one, so a
        // single-provider fleet behaves exactly as before.
        assert_eq!(worker_api_key("gpu1").unwrap(), "global");

        std::env::remove_var("FORGE_WORKER_API_KEY");
        std::env::remove_var("FORGE_WORKER_API_KEY_SPILL");
    }

    #[test]
    fn the_id_is_normalized_the_way_env_vars_must_be() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // `gpu-1` cannot appear verbatim in a variable name, so it becomes GPU_1.
        std::env::set_var("FORGE_WORKER_API_KEY_GPU_1", "dashed");
        assert_eq!(worker_api_key("gpu-1").unwrap(), "dashed");
        assert_eq!(worker_api_key("GPU.1").unwrap(), "dashed");
        std::env::remove_var("FORGE_WORKER_API_KEY_GPU_1");
    }

    #[test]
    fn two_hosted_workers_can_hold_different_keys_in_one_fleet() {
        // The point of the whole feature: one process-global key cannot be both an
        // OpenAI key and an Anthropic key, so without per-worker keys a run could not
        // span two hosted providers — which is exactly the spill-to-hosted fleet.
        let _g = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::remove_var("FORGE_WORKER_API_KEY");
        std::env::set_var("FORGE_WORKER_API_KEY_OAI", "sk-openai");
        std::env::set_var("FORGE_WORKER_API_KEY_ANT", "sk-anthropic");

        assert_eq!(worker_api_key("oai").unwrap(), "sk-openai");
        assert_eq!(worker_api_key("ant").unwrap(), "sk-anthropic");
        // A third worker with neither gets nothing rather than borrowing a neighbour's.
        assert!(worker_api_key("gpu1").is_err());

        // And both build into real workers carrying their own headers.
        assert!(HttpWorker::new(hosted("oai")).is_ok());
        assert!(HttpWorker::new(hosted("ant")).is_ok());

        std::env::remove_var("FORGE_WORKER_API_KEY_OAI");
        std::env::remove_var("FORGE_WORKER_API_KEY_ANT");
    }
}

#[cfg(test)]
mod engine_shape_tests {
    use super::*;
    use forge_core::{EndpointKind, EngineHint, Item, ItemState};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn item(url: &str) -> Item {
        Item {
            custom_id: "req-1".into(),
            method: "POST".into(),
            url: url.into(),
            body: serde_json::json!({"prompt": "hi"}),
            status: ItemState::Pending,
            attempts: 0,
            leased_until: None,
            leased_by: None,
            last_error: None,
        }
    }

    /// llama.cpp's native completion route reports token counts at the TOP LEVEL of
    /// the response, with its own field names, and no `usage` object at all. Both
    /// facts were documented as supported and neither was handled, so a llama.cpp run
    /// recorded zero tokens — silently zeroing the ledger `forge cost` invoices from.
    #[tokio::test]
    async fn llamacpp_native_response_still_bills_tokens() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/completion"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "content": "hello",
                "tokens_evaluated": 42,
                "tokens_predicted": 8,
                "stop": true,
            })))
            .mount(&server)
            .await;

        let spec = WorkerSpec::new("llama", server.uri(), EndpointKind::Completions)
            .engine_hint(EngineHint::LlamaCpp);
        let w = HttpWorker::new(spec).unwrap();
        let r = w.submit(&item("/completion")).await.unwrap();

        assert_eq!(r.usage.prompt_tokens, 42, "prompt tokens must not be zero");
        assert_eq!(r.usage.completion_tokens, 8);
        assert_eq!(r.usage.total_tokens, 50, "derived, not billed as zero");
    }

    /// The standard shape must be untouched by that fallback.
    #[tokio::test]
    async fn a_normal_openai_usage_object_is_unaffected() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 4, "total_tokens": 7},
            })))
            .mount(&server)
            .await;

        let spec = WorkerSpec::new("vllm", server.uri(), EndpointKind::Chat);
        let w = HttpWorker::new(spec).unwrap();
        let r = w.submit(&item("/v1/chat/completions")).await.unwrap();
        assert_eq!(
            (
                r.usage.prompt_tokens,
                r.usage.completion_tokens,
                r.usage.total_tokens
            ),
            (3, 4, 7)
        );
    }
}
