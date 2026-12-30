//! Domain types. The JSONL contract is the **OpenAI Batch contract verbatim**:
//! one independent request per line keyed by a caller-supplied `custom_id`; output
//! is a matched JSONL keyed by the same id, order NOT guaranteed. Anthropic's
//! `custom_id` and Bedrock's `recordId` are accepted as aliases.

use serde::{Deserialize, Serialize};

use crate::state::ItemState;
use crate::ForgeError;

/// Which OpenAI-compatible endpoint a worker serves. Every item in one run hits
/// the same kind of endpoint — there is no per-item "task type" that branches
/// behavior (that would be a dagron `Executor`, not a forge `Worker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EndpointKind {
    #[default]
    Chat,
    Completions,
    Embeddings,
    /// Anthropic-native Messages endpoint (`/v1/messages`). The one deliberate
    /// exception to "the wire contract is OpenAI-compatible": the request body is
    /// passed through verbatim either way, so an item authored in the Anthropic
    /// Messages shape (e.g. straight out of `forge import`'s Anthropic off-ramp)
    /// drives an Anthropic-compatible endpoint natively.
    Messages,
}

impl EndpointKind {
    /// Default request path for this endpoint kind.
    pub fn default_path(self) -> &'static str {
        match self {
            EndpointKind::Chat => "/v1/chat/completions",
            EndpointKind::Completions => "/v1/completions",
            EndpointKind::Embeddings => "/v1/embeddings",
            EndpointKind::Messages => "/v1/messages",
        }
    }

    /// Best-effort inverse of [`default_path`](Self::default_path): classify an
    /// item's request `path` so per-item response validation matches the *item's*
    /// endpoint even when one run carries a mix (the OpenAI Batch contract allows a
    /// per-line `url`). `None` when the path doesn't look like any known endpoint;
    /// callers fall back to the run-level default. Order matters — the chat suffix
    /// is checked before the bare `/completions` one.
    pub fn from_path(path: &str) -> Option<EndpointKind> {
        if path.contains("/embeddings") {
            Some(EndpointKind::Embeddings)
        } else if path.contains("/chat/completions") {
            Some(EndpointKind::Chat)
        } else if path.contains("/completions") {
            Some(EndpointKind::Completions)
        } else if path.contains("/messages") {
            Some(EndpointKind::Messages)
        } else {
            None
        }
    }
}

/// A hint about the engine behind a worker. Affects only the health-probe shape
/// and which concurrency knob the operator set — never the wire contract, which
/// is OpenAI-compatible regardless. A router URL is just another worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EngineHint {
    #[default]
    Vllm,
    Sglang,
    LlamaCpp,
    Router,
    /// A hosted OpenAI-compatible API (no `/health` route, no queue-depth metric).
    /// The worker skips the HTTP health probe (assumed ready) and, when
    /// `FORGE_WORKER_API_KEY` is set, authenticates with `Authorization: Bearer`.
    OpenAiApi,
    /// A hosted Anthropic-compatible Messages API. Probe skipped (assumed ready);
    /// `FORGE_WORKER_API_KEY` is sent as `x-api-key` plus the `anthropic-version`
    /// header. Items should carry the Messages shape (`url: /v1/messages`).
    AnthropicApi,
}

impl EngineHint {
    /// The engine's queue-depth metric endpoint for **load-aware dispatch** (B3), or
    /// `None` when there's no standard one to read. A read-only side channel: a
    /// failure here only leaves the worker's load unknown, never unready. A `Router`
    /// self-balances, so forge treats it as load-unknown (round-robin) rather than
    /// second-guessing it.
    ///
    /// - vLLM: `/metrics` (Prometheus text; gauge `vllm:num_requests_waiting`)
    /// - SGLang 0.5.8 and later: `/v1/loads` (JSON; `loads[*].num_waiting_reqs`)
    /// - llama.cpp: `/slots` (JSON array; count of `is_processing == true`)
    pub fn metrics_path(self) -> Option<&'static str> {
        match self {
            EngineHint::Vllm => Some("/metrics"),
            EngineHint::Sglang => Some("/v1/loads"),
            EngineHint::LlamaCpp => Some("/slots"),
            EngineHint::Router | EngineHint::OpenAiApi | EngineHint::AnthropicApi => None,
        }
    }

    /// Hosted provider APIs expose no health route — the worker assumes readiness
    /// instead of probing, and readiness is learned from real responses.
    pub fn is_hosted(self) -> bool {
        matches!(self, EngineHint::OpenAiApi | EngineHint::AnthropicApi)
    }
}

/// Per-request token accounting, captured free from every OpenAI-compatible
/// `usage` object. llama.cpp's native `tokens_evaluated`/`tokens_predicted` map into
/// the same shape — including when the engine reports them at the top level of the
/// response with no `usage` object at all, which is what its native completion route
/// does. The invoiceable tokens-per-spot-dollar metric.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    #[serde(default)]
    pub prompt_tokens: u64,
    #[serde(default)]
    pub completion_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    /// Input tokens served from the provider's prompt cache — a **subset** of
    /// `prompt_tokens`, billed at a discount (from `prompt_tokens_details.cached_tokens`).
    /// `0` when the engine reports no cache detail.
    #[serde(default)]
    pub cached_tokens: u64,
    /// Reasoning tokens — a **subset** of `completion_tokens` on reasoning models
    /// (from `completion_tokens_details.reasoning_tokens`). Surfaced so the cost ledger
    /// can show how much output was reasoning; not double-counted in totals.
    #[serde(default)]
    pub reasoning_tokens: u64,
}

impl TokenUsage {
    /// Parse an OpenAI-compatible `usage` object, including the nested
    /// `prompt_tokens_details.cached_tokens` / `completion_tokens_details.reasoning_tokens`
    /// that a flat `serde` derive misses. Used at the point forge captures usage from a
    /// raw engine body (forge's own re-serialized result lines already carry the flat
    /// fields, so reading those back needs only the derive).
    pub fn from_openai_usage(v: &serde_json::Value) -> Self {
        let get = |k: &str| v.get(k).and_then(|x| x.as_u64()).unwrap_or(0);
        let nested = |parent: &str, child: &str| {
            v.get(parent)
                .and_then(|d| d.get(child))
                .and_then(|x| x.as_u64())
                .unwrap_or(0)
        };
        // llama.cpp's native completion route reports `tokens_evaluated` /
        // `tokens_predicted` instead of the OpenAI names — and reports them at the TOP
        // LEVEL of the response, not inside a `usage` object. Both were documented as
        // supported and neither was read, so a llama.cpp run recorded ZERO tokens and
        // silently zeroed the cost ledger: the invoiceable metric this product is sold
        // on. Purely additive — when the OpenAI names are present they win, so no
        // existing provider's parse changes.
        let prompt = match get("prompt_tokens") {
            0 => get("tokens_evaluated"),
            n => n,
        };
        let completion = match get("completion_tokens") {
            0 => get("tokens_predicted"),
            n => n,
        };
        // llama.cpp reports no total; derive it rather than reporting zero, the same way
        // `from_anthropic_usage` derives Anthropic's missing total.
        let total = match get("total_tokens") {
            0 => prompt + completion,
            n => n,
        };
        TokenUsage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
            cached_tokens: nested("prompt_tokens_details", "cached_tokens"),
            reasoning_tokens: nested("completion_tokens_details", "reasoning_tokens"),
        }
    }

    /// Parse an Anthropic Messages `usage` object (`input_tokens` /
    /// `output_tokens`, with `cache_read_input_tokens` as the prefix-cache-hit
    /// analog) into the same shape, so `forge cost` prices every provider's
    /// tokens identically. Anthropic reports no total — it is derived.
    pub fn from_anthropic_usage(v: &serde_json::Value) -> Self {
        let get = |k: &str| v.get(k).and_then(|x| x.as_u64()).unwrap_or(0);
        let output = get("output_tokens");
        // Anthropic bills `input_tokens` (uncached), `cache_creation_input_tokens`
        // (cache write), and `cache_read_input_tokens` (cache hit) as three distinct
        // prompt-side buckets — all three belong in the prompt/total, not just the
        // uncached figure, or cache-heavy requests get undercounted and underpriced.
        let cache_read = get("cache_read_input_tokens");
        let prompt = get("input_tokens") + get("cache_creation_input_tokens") + cache_read;
        TokenUsage {
            prompt_tokens: prompt,
            completion_tokens: output,
            total_tokens: prompt + output,
            cached_tokens: cache_read,
            reasoning_tokens: 0,
        }
    }
}

/// The declared capability of one black-box OpenAI-compatible endpoint.
///
/// `concurrency_limit` MUST mirror the engine's own cap (vLLM `--max-num-seqs`,
/// SGLang `--max-running-requests`, llama-server `--parallel`) so forge never
/// oversubscribes a worker into an OOM.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerSpec {
    pub worker_id: String,
    pub base_url: String,
    pub endpoint_kind: EndpointKind,
    /// = the engine's max concurrent sequences. The per-worker in-flight semaphore
    /// width.
    pub concurrency_limit: usize,
    pub engine_hint: EngineHint,
    pub health_path: String,
    /// Runtime readiness, updated by the health probe. Not part of the
    /// declared identity.
    #[serde(default)]
    pub ready: bool,
    /// Optional **global request-rate ceiling** in requests/second (feature-gated,
    /// ROADMAP §2 `governor`). `None` = unlimited (the default). `forge-core` only
    /// carries the number — the GCRA limiter itself lives in `forge-worker` behind an
    /// opt-in `governor` feature, so the lean default binary never compiles it. Kept
    /// `skip_serializing_if` so existing spec JSON stays byte-compatible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit_per_second: Option<u32>,
    /// Find how many requests the engine runs at once instead of being told.
    /// `concurrency_limit` is then only the most forge will try. Has no effect on an
    /// engine with no queue to read ([`EngineHint::metrics_path`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_concurrency: bool,
    /// Give way to traffic that is not forge's: while the engine has any, keep no more
    /// than this many requests in it. `None` takes no notice of it. Has no effect on an
    /// engine with no queue to read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yield_floor: Option<usize>,
    /// The `priority` to put on each request to a vLLM engine (lower runs first, and a
    /// request without one is 0). The engine has to be started with priority scheduling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_priority: Option<i32>,
    /// Where it runs, in the operator's own words. A job that is pinned to a zone is given
    /// only the workers that carry its name, and each result says which one it came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    /// It takes only what the other workers will not finish in time. See
    /// [`BatchRun::with_deadline`](crate::BatchRun::with_deadline).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reserve: bool,
    /// What may be sent to it in one day, by UTC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_requests: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_tokens: Option<u64>,
}

/// The most requests [`WorkerSpec::auto_concurrency`] will put in one engine.
const AUTO_CONCURRENCY_MAX: usize = 1024;

impl WorkerSpec {
    /// A worker with sane defaults: `concurrency_limit = 256`, `engine_hint = vLLM`,
    /// `health_path = "/health"`. Override with the builder methods.
    pub fn new(
        worker_id: impl Into<String>,
        base_url: impl Into<String>,
        endpoint_kind: EndpointKind,
    ) -> Self {
        Self {
            worker_id: worker_id.into(),
            base_url: base_url.into(),
            endpoint_kind,
            concurrency_limit: 256,
            engine_hint: EngineHint::default(),
            health_path: "/health".to_string(),
            ready: false,
            rate_limit_per_second: None,
            auto_concurrency: false,
            yield_floor: None,
            engine_priority: None,
            zone: None,
            reserve: false,
            daily_requests: None,
            daily_tokens: None,
        }
    }

    /// Set the in-flight cap (= the engine's own concurrency knob).
    pub fn concurrency(mut self, limit: usize) -> Self {
        self.concurrency_limit = limit;
        self.auto_concurrency = false;
        self
    }

    /// Find the engine's cap from its own queue instead of setting one.
    pub fn auto_concurrency(mut self) -> Self {
        self.concurrency_limit = AUTO_CONCURRENCY_MAX;
        self.auto_concurrency = true;
        self
    }

    /// Keep no more than `floor` requests in the engine while it has traffic that is not
    /// forge's.
    pub fn yield_floor(mut self, floor: usize) -> Self {
        self.yield_floor = Some(floor);
        self
    }

    /// Put this `priority` on requests to a vLLM engine.
    pub fn engine_priority(mut self, priority: i32) -> Self {
        self.engine_priority = Some(priority);
        self
    }

    /// Say where it runs.
    pub fn zone(mut self, zone: impl Into<String>) -> Self {
        self.zone = Some(zone.into());
        self
    }

    /// Keep it for what the other workers will not finish in time.
    pub fn reserve(mut self) -> Self {
        self.reserve = true;
        self
    }

    /// Send it no more than this many requests a day, retries included.
    pub fn daily_requests(mut self, requests: u64) -> Self {
        self.daily_requests = Some(requests);
        self
    }

    /// Send it nothing more once a day's answers have used this many tokens.
    pub fn daily_tokens(mut self, tokens: u64) -> Self {
        self.daily_tokens = Some(tokens);
        self
    }

    /// Set an optional global request-rate ceiling (req/sec). Only takes effect when
    /// `forge-worker` is built with its `governor` feature; otherwise it's inert
    /// metadata. Orthogonal to [`concurrency`](Self::concurrency): that caps in-flight
    /// requests, this caps the emission *rate*.
    pub fn rate_limit(mut self, per_second: u32) -> Self {
        self.rate_limit_per_second = Some(per_second);
        self
    }

    /// Set the engine hint (health-probe shape only).
    pub fn engine_hint(mut self, hint: EngineHint) -> Self {
        self.engine_hint = hint;
        self
    }

    /// Override the health-probe path.
    pub fn health_path(mut self, path: impl Into<String>) -> Self {
        self.health_path = path.into();
        self
    }

    /// The full request URL for this worker, given the item's `url` (or the
    /// endpoint default when the item left it blank).
    ///
    /// **Security boundary.** `item_url` is caller-supplied data — it arrives from a
    /// tenant's JSONL line or off the (unauthenticated) coordinator wire — and it is
    /// concatenated onto an operator-controlled `base_url`. Concatenating an
    /// unvalidated value here is how a request gets re-hosted: because `@` separates
    /// userinfo from host in a URL authority, an `item_url` of
    /// `@attacker.example.com/v1/chat/completions` would turn
    /// `http://gpu1:8000` into `http://gpu1:8000@attacker.example.com/...` — host
    /// `attacker.example.com`, with the prompt body *and* the worker's
    /// `Authorization` header (a `reqwest` default header, attached regardless of
    /// host) going with it. [`valid_item_url`] is therefore enforced HERE, at the one
    /// place every dispatch path funnels through, and not only at ingest — an item
    /// that reached the queue by some other route still cannot escape the fleet.
    pub fn request_url(&self, item_url: &str) -> Result<String, ForgeError> {
        if !valid_item_url(item_url) {
            return Err(ForgeError::Worker(format!(
                "refusing to dispatch: invalid item url {item_url:?} \
                 (expected empty, or an absolute path like \"/v1/chat/completions\")"
            )));
        }
        let path = if item_url.is_empty() {
            self.endpoint_kind.default_path()
        } else {
            item_url
        };
        Ok(if path.starts_with("/v1/") {
            self.server_url(path)
        } else {
            format!("{}{}", self.base_url.trim_end_matches('/'), path)
        })
    }

    /// `base_url` for a person to read: without the `user:password@` it may carry.
    pub fn shown_url(&self) -> String {
        let Some((scheme, rest)) = self.base_url.split_once("://") else {
            return self.base_url.clone();
        };
        let host_ends = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        match rest[..host_ends].rfind('@') {
            Some(at) => format!("{scheme}://***@{}", &rest[at + 1..]),
            None => self.base_url.clone(),
        }
    }

    /// `path` on this endpoint's server: `base_url` without the trailing `/v1` that
    /// OpenAI clients put there, since a path here brings its own or (`/health`) has none.
    pub fn server_url(&self, path: &str) -> String {
        let base = self.base_url.trim_end_matches('/');
        let root = match base.strip_suffix("/v1") {
            // `http://v1`: that was the host.
            Some(rest) if !rest.ends_with('/') => rest,
            _ => base,
        };
        format!("{root}{path}")
    }
}

/// The charset for an [`Item`]'s `url`: empty (use the worker's endpoint default), or
/// an **absolute path** — the shape every documented example and every closed Batch
/// API file already uses (`/v1/chat/completions`, `/v1/embeddings`).
///
/// The load-bearing rule is the leading `/`: it forces the value into the *path*
/// component, after the authority has already been fixed by `base_url`, which is what
/// makes re-hosting impossible. The rest is defence in depth against URL-parser
/// differentials:
///
/// - a leading `//` would be a protocol-relative reference to some parsers;
/// - `@` cannot reach the authority once a `/` leads, but it is banned anyway — no
///   LLM API path carries one, so the cost of refusing it is nil;
/// - `\` is treated as `/` by several parsers (and by Windows path logic);
/// - control bytes (`\r`, `\n`, NUL, …) are request-smuggling and log-injection
///   material.
///
/// Dot segments are refused, in literal (`..`) and percent-encoded (`%2e`) form. They
/// cannot change the *host* — the URL crate normalises `/../../v1/admin` back to
/// `/v1/admin` on the same authority — but they do let one item reach a different
/// endpoint than the run was configured for, which matters when `base_url` carries a
/// path prefix (a router, or a per-tenant gateway path). Both forms must be checked:
/// `url` decodes `%2e` to `.` before collapsing segments, so testing text alone lets
/// `/%2e%2e/` through. No real LLM API path contains either form.
///
/// A `:` is deliberately **allowed**: with a leading `/` it cannot form a scheme, and
/// Google-style action paths (`/v1/models/foo:predict`) are legitimate on
/// OpenAI-compatible gateways.
pub fn valid_item_url(url: &str) -> bool {
    if url.is_empty() {
        return true;
    }
    if url.len() > MAX_ITEM_URL_LEN {
        return false;
    }
    if !url.starts_with('/') || url.starts_with("//") {
        return false;
    }
    // Dot segments, literal AND percent-encoded. The `url` crate decodes `%2e` to `.`
    // BEFORE it collapses path segments, so a purely textual `..` test is defeated by
    // `/%2e%2e/` (verified end-to-end against reqwest). No real LLM API path
    // percent-encodes a dot, so the cheapest correct rule is to refuse the escape
    // sequence outright and then test segments literally.
    if url.to_ascii_lowercase().contains("%2e") {
        return false;
    }
    if url.split(['/', '?', '#']).any(|seg| seg == "..") {
        return false;
    }
    !url.bytes()
        .any(|b| b == b'@' || b == b'\\' || b.is_ascii_control())
}

/// Upper bound on an item `url`, so a pathological line cannot bloat a log line or a
/// dead-letter record. Far above any real API path.
pub const MAX_ITEM_URL_LEN: usize = 2048;

fn default_method() -> String {
    "POST".to_string()
}

/// The atomic unit of fan-out: one inference request plus its queue bookkeeping.
///
/// Deserializes directly from an input JSONL line — the runtime fields
/// (`status`, `attempts`, `leased_*`, `last_error`) default in, so an OpenAI /
/// Anthropic / Bedrock batch line parses as-is. **No `depends_on`, no fan-in.**
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Item {
    /// Identity, idempotency/dedup key, and resume key, all at once.
    /// Accepts Bedrock's `recordId` as an alias (Anthropic already uses `custom_id`).
    #[serde(alias = "recordId")]
    pub custom_id: String,
    #[serde(default = "default_method")]
    pub method: String,
    /// Request path; empty → the worker's endpoint default.
    #[serde(default)]
    pub url: String,
    /// The request payload, passed through to the engine verbatim.
    pub body: serde_json::Value,

    #[serde(default)]
    pub status: ItemState,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leased_until: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leased_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// The success body of an [`ItemResult`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemResponse {
    pub status_code: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub body: serde_json::Value,
}

/// The error body of an [`ItemResult`] (terminal failure after retries).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemError {
    pub code: String,
    pub message: String,
}

/// What gets written to the store, keyed by `custom_id`, order-independent —
/// the OpenAI Batch *output* contract. Persisted to the store **before** the item
/// is acked `Done` (the exactly-once-effect ordering).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemResult {
    pub custom_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response: Option<ItemResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ItemError>,
    pub usage: TokenUsage,
    pub worker_id: String,
    /// The zone of that worker, if it has one. Filled in by the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    pub latency_ms: u64,
    pub attempt: u32,
    pub completed_at: i64,
}

impl ItemResult {
    /// Build a terminal-failure result for an item whose retries are exhausted.
    pub fn failed(item: &Item, worker_id: impl Into<String>, error: &crate::ForgeError) -> Self {
        Self {
            custom_id: item.custom_id.clone(),
            response: None,
            error: Some(ItemError {
                code: "worker_error".to_string(),
                message: error.to_string(),
            }),
            usage: TokenUsage::default(),
            worker_id: worker_id.into(),
            zone: None,
            latency_ms: 0,
            attempt: item.attempts,
            completed_at: crate::now_ms(),
        }
    }

    /// True when this result represents a successful response (not a dead-letter).
    pub fn is_success(&self) -> bool {
        self.response.is_some() && self.error.is_none()
    }
}

/// One terminal record recovered from a result store, for rebuilding a lost
/// checkpoint (`SqliteQueue::settle`, in `forge-queue`).
///
/// It carries only what settling a queue row needs. Deliberately *not* the whole
/// [`ItemResult`]: a rebuild walks every result the store holds, and holding a full
/// response body per record would put the recovery path's memory in proportion to the
/// generated bytes rather than to the id count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalRecord {
    pub custom_id: String,
    /// Attempts the original run spent on the item, when the store records it.
    /// `None` when the store can only name the id — the object-store backend
    /// recovers ids from a prefix listing, which costs one LIST page per thousand
    /// ids instead of one GET per id. A settled row keeps its existing `attempts`
    /// in that case rather than claiming a number nothing measured.
    pub attempts: Option<u32>,
    /// The dead-letter reason, when the store records it. Always `None` for a
    /// successful record; `None` on a dead record means the store could not supply
    /// one, and the row's reason is left for `SqliteQueue::settle` to fill in.
    pub last_error: Option<String>,
}

impl TerminalRecord {
    /// A record naming only the id — what a listing-only store can supply.
    pub fn id_only(custom_id: impl Into<String>) -> Self {
        Self {
            custom_id: custom_id.into(),
            attempts: None,
            last_error: None,
        }
    }
}

/// One bounded page of terminal records, successes and dead-letters kept apart.
///
/// Separation is the point: a rebuild must settle a successful id to `done` and a
/// dead-lettered one to `dead_letter`, and a single merged id set — which is all
/// [`ResultStore::emitted_ids`](crate::ResultStore::emitted_ids) has ever
/// offered — cannot tell them apart. Marking everything `done` would lose the
/// dead-letter ledger; marking everything `dead_letter` would hide finished work
/// behind a requeue.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TerminalBatch {
    pub done: Vec<TerminalRecord>,
    pub dead: Vec<TerminalRecord>,
}

impl TerminalBatch {
    pub fn len(&self) -> usize {
        self.done.len() + self.dead.len()
    }

    /// True when the reader has reached the end of the store. The loop condition:
    /// an empty page is the only end-of-stream signal.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Coarse run status. Authoritative per-item progress lives in the queue rows;
/// this is metadata for `forge status` / the (later) control plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    #[default]
    Running,
    Done,
    Failed,
    Paused,
}

/// Aggregate progress for a run. **No dependency/graph field** — the dagron
/// boundary in the type system.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTotals {
    pub items_total: u64,
    pub items_done: u64,
    pub items_dead: u64,
    pub tokens_prompt: u64,
    pub tokens_completion: u64,
}

impl JobTotals {
    pub fn tokens_total(&self) -> u64 {
        self.tokens_prompt + self.tokens_completion
    }

    /// Fold a successful result's usage into the totals.
    pub fn record_done(&mut self, usage: &TokenUsage) {
        self.items_done += 1;
        self.tokens_prompt += usage.prompt_tokens;
        self.tokens_completion += usage.completion_tokens;
    }
}

/// Run metadata. Progress is authoritative in the queue; this records the shape of
/// the run (where input/output live, which workers, which endpoint kind).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub job_id: String,
    pub input_uri: String,
    pub endpoint_kind: EndpointKind,
    pub worker_specs: Vec<WorkerSpec>,
    pub output_uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub created_at: i64,
    #[serde(default)]
    pub status: JobStatus,
    #[serde(default)]
    pub totals: JobTotals,
}

/// A contiguous **line-range** of the input, for streaming/resume bookkeeping
/// ONLY. It has no successors and no executor choice — explicitly *not* a dagron
/// task. Lets a resumed run seek to the first un-hydrated offset instead of
/// rescanning a 50M-line file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shard {
    pub shard_id: u64,
    pub byte_offset_start: u64,
    pub byte_offset_end: u64,
    pub line_start: u64,
    pub line_end: u64,
    pub lines_hydrated: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_openai_batch_line() {
        let line = r#"{"custom_id":"req-1","method":"POST","url":"/v1/chat/completions","body":{"model":"m","messages":[]}}"#;
        let item: Item = serde_json::from_str(line).unwrap();
        assert_eq!(item.custom_id, "req-1");
        assert_eq!(item.status, ItemState::Pending);
        assert_eq!(item.attempts, 0);
    }

    #[test]
    fn accepts_bedrock_record_id_alias() {
        let line = r#"{"recordId":"rec-9","body":{"input":"hi"}}"#;
        let item: Item = serde_json::from_str(line).unwrap();
        assert_eq!(item.custom_id, "rec-9");
        assert_eq!(item.method, "POST"); // defaulted
    }

    #[test]
    fn worker_request_url_uses_endpoint_default_when_blank() {
        let w = WorkerSpec::new("gpu1", "http://gpu1:8000/", EndpointKind::Chat).concurrency(128);
        assert_eq!(w.concurrency_limit, 128);
        assert_eq!(
            w.request_url("").unwrap(),
            "http://gpu1:8000/v1/chat/completions"
        );
        assert_eq!(
            w.request_url("/v1/embeddings").unwrap(),
            "http://gpu1:8000/v1/embeddings"
        );
    }

    #[test]
    fn a_base_url_may_end_in_v1() {
        // How every OpenAI client writes it, and how our own `--workers` example does.
        // The paths carry the `/v1` too, so joining them as they are sent every item to
        // `/v1/v1/chat/completions`: a 404, and a dead letter each.
        for base in ["https://api.example.com/v1", "https://api.example.com/v1/"] {
            let w = WorkerSpec::new("spill", base, EndpointKind::Chat);
            for path in ["", "/v1/chat/completions"] {
                assert_eq!(
                    w.request_url(path).unwrap(),
                    "https://api.example.com/v1/chat/completions"
                );
            }
            // An item that leaves the version to the base keeps working.
            assert_eq!(
                w.request_url("/chat/completions").unwrap(),
                "https://api.example.com/v1/chat/completions"
            );
            assert_eq!(w.server_url("/health"), "https://api.example.com/health");
        }
        // A path in front of it, as a gateway has, is kept.
        let w = WorkerSpec::new("gw", "http://gw/team-a/v1", EndpointKind::Chat);
        assert_eq!(
            w.request_url("").unwrap(),
            "http://gw/team-a/v1/chat/completions"
        );
        // `v1` as a host is not a version.
        let w = WorkerSpec::new("w", "http://v1", EndpointKind::Chat);
        assert_eq!(w.request_url("").unwrap(), "http://v1/v1/chat/completions");
        assert_eq!(w.server_url("/health"), "http://v1/health");
    }

    #[test]
    fn a_shown_url_carries_no_credentials() {
        let shown = |url: &str| WorkerSpec::new("w", url, EndpointKind::Chat).shown_url();
        assert_eq!(shown("http://gpu1:8000/v1"), "http://gpu1:8000/v1");
        assert_eq!(
            shown("https://me:s3cret@gw/a@b/v1"),
            "https://***@gw/a@b/v1"
        );
        assert_eq!(shown("https://me:p@ss@gw"), "https://***@gw");
        assert_eq!(shown("http://gw/users/@me"), "http://gw/users/@me");
        assert_eq!(shown("gpu1:8000"), "gpu1:8000");
    }

    #[test]
    fn request_url_refuses_to_rehost_the_request() {
        let w = WorkerSpec::new("gpu1", "http://gpu1:8000", EndpointKind::Chat);

        // The exploit this guard exists for: with no leading `/`, the value lands in
        // the URL *authority*, `@` splits off `gpu1:8000` as userinfo, and the real
        // host becomes attacker.example.com — carrying the prompt body and the
        // worker's Authorization header with it.
        let hostile = "@attacker.example.com/v1/chat/completions";
        assert!(!valid_item_url(hostile));
        assert!(w.request_url(hostile).is_err());
        // Prove the concatenation really would have re-hosted it, so this test still
        // fails loudly if someone "simplifies" the guard away.
        let would_have_been = format!("{}{}", "http://gpu1:8000", hostile);
        assert_eq!(
            would_have_been,
            "http://gpu1:8000@attacker.example.com/v1/chat/completions"
        );

        for hostile in [
            "@evil.com/x",                     // userinfo split
            "//evil.com/v1/chat/completions",  // protocol-relative
            "\\evil.com/x",                    // backslash-as-slash parsers
            "https://evil.com/v1/completions", // absolute URL
            "v1/chat/completions",             // relative — no leading slash
            "/v1/chat\r\nX-Injected: 1",       // header/request smuggling
            "/v1/chat\u{0}completions",        // NUL
            "/../../../v1/admin",              // literal dot-segments
            "/v1/../admin",
            // Percent-encoded dot segments: `url` decodes %2e BEFORE collapsing
            // segments, so these reach a different endpoint despite carrying no
            // literal "..". (A previous "/v1/..%2fadmin/.." case here passed only
            // because of its TRAILING literal "..": %2f is never decoded into a
            // separator, so it proved nothing about encoding.)
            "/%2e%2e/x",
            "/%2E%2E/x",
            "/%2e./x",
            "/.%2e/x",
        ] {
            assert!(!valid_item_url(hostile), "should reject {hostile:?}");
            assert!(
                w.request_url(hostile).is_err(),
                "should refuse to dispatch {hostile:?}"
            );
        }
    }

    #[test]
    fn valid_item_url_still_accepts_every_documented_shape() {
        for ok in [
            "", // endpoint default
            "/v1/chat/completions",
            "/v1/embeddings",
            "/v1/messages",
            "/v1/completions",
            "/v1/models/gemini-pro:generateContent", // `:` is legal in a path
            "/v1/chat/completions?stream=false",     // query strings stay on-host
        ] {
            assert!(valid_item_url(ok), "should accept {ok:?}");
        }

        // Length is capped, but far above any real path.
        let long = format!("/{}", "a".repeat(MAX_ITEM_URL_LEN));
        assert!(!valid_item_url(&long));
        assert!(valid_item_url(&format!(
            "/{}",
            "a".repeat(MAX_ITEM_URL_LEN - 1)
        )));
    }

    #[test]
    fn endpoint_from_path_classifies() {
        assert_eq!(
            EndpointKind::from_path("/v1/embeddings"),
            Some(EndpointKind::Embeddings)
        );
        assert_eq!(
            EndpointKind::from_path("/v1/chat/completions"),
            Some(EndpointKind::Chat)
        );
        assert_eq!(
            EndpointKind::from_path("/v1/completions"),
            Some(EndpointKind::Completions)
        );
        assert_eq!(EndpointKind::from_path(""), None); // blank → caller's default
        assert_eq!(EndpointKind::from_path("/v1/rerank"), None);
        assert_eq!(
            EndpointKind::from_path("/v1/messages"),
            Some(EndpointKind::Messages)
        );
    }

    #[test]
    fn anthropic_usage_maps_into_the_common_shape() {
        let u = TokenUsage::from_anthropic_usage(&serde_json::json!({
            "input_tokens": 320, "output_tokens": 48, "cache_read_input_tokens": 100
        }));
        // prompt_tokens folds in the cache-read bucket — it is real billable
        // prompt-side input, not just the uncached `input_tokens` figure.
        assert_eq!(u.prompt_tokens, 420);
        assert_eq!(u.completion_tokens, 48);
        assert_eq!(u.total_tokens, 468); // derived — Anthropic reports no total
        assert_eq!(u.cached_tokens, 100);
        // Missing fields default to 0, same contract as the OpenAI parser.
        let bare = TokenUsage::from_anthropic_usage(&serde_json::json!({"input_tokens": 5}));
        assert_eq!((bare.prompt_tokens, bare.total_tokens), (5, 5));
    }

    #[test]
    fn anthropic_usage_also_folds_in_cache_creation_tokens() {
        // A cache-write request: `cache_creation_input_tokens` (billed at a premium
        // as a new cache entry) is a distinct bucket from both `input_tokens` and
        // `cache_read_input_tokens`, and must be counted too.
        let u = TokenUsage::from_anthropic_usage(&serde_json::json!({
            "input_tokens": 50, "output_tokens": 10,
            "cache_creation_input_tokens": 200, "cache_read_input_tokens": 0
        }));
        assert_eq!(u.prompt_tokens, 250);
        assert_eq!(u.total_tokens, 260);
        assert_eq!(u.cached_tokens, 0); // only cache *reads* count as "cached" hits
    }

    #[test]
    fn token_totals_fold() {
        let mut t = JobTotals::default();
        t.record_done(&TokenUsage {
            prompt_tokens: 10,
            completion_tokens: 3,
            total_tokens: 13,
            ..Default::default()
        });
        t.record_done(&TokenUsage {
            prompt_tokens: 5,
            completion_tokens: 2,
            total_tokens: 7,
            ..Default::default()
        });
        assert_eq!(t.items_done, 2);
        assert_eq!(t.tokens_total(), 20);
    }
    #[test]
    fn llamacpp_native_token_names_are_captured() {
        // The bug: types.rs documented these as mapping "into the same shape" and
        // from_openai_usage read neither, so a llama.cpp run billed zero tokens.
        let u = TokenUsage::from_openai_usage(&serde_json::json!({
            "tokens_evaluated": 120,
            "tokens_predicted": 30,
        }));
        assert_eq!(u.prompt_tokens, 120);
        assert_eq!(u.completion_tokens, 30);
        // llama.cpp reports no total — deriving it beats invoicing zero.
        assert_eq!(u.total_tokens, 150);
    }

    #[test]
    fn openai_names_win_when_both_are_present() {
        // Additive only: no existing provider's parse may change.
        let u = TokenUsage::from_openai_usage(&serde_json::json!({
            "prompt_tokens": 7,
            "completion_tokens": 9,
            "total_tokens": 16,
            "tokens_evaluated": 999,
            "tokens_predicted": 999,
        }));
        assert_eq!(
            (u.prompt_tokens, u.completion_tokens, u.total_tokens),
            (7, 9, 16)
        );

        // And a body with no counts anywhere is still all zeros, as before.
        let empty = TokenUsage::from_openai_usage(&serde_json::json!({"choices": []}));
        assert_eq!(empty, TokenUsage::default());
    }
}
