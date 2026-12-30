//! `forge` — the single static CLI binary, a thin driver over `forge-core`.
//!
//! Subcommands: `run` (hydrate + fan out), `resume` (continue from a checkpoint),
//! `status` (queue cardinalities + retry metrics), `sweep` (re-queue expired
//! leases), `fleet` (what the endpoints are, before a run), `import` (normalize an
//! OpenAI/Anthropic/Bedrock batch file), `cost` (the token cost-arbitrage report), and
//! `verify` (bounded-RAM completeness sweep).
//! forge is a batch-inference work distributor — it has no DAG, cron, or fleet
//! provisioning.

mod entry;
mod fleet;
mod hooks;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use forge_batch::{serve_batch, BatchConfig, HttpFleet};
use forge_core::{
    compute_cost, BatchRun, CostInputs, CostReport, EndpointKind, EngineHint, ForgeError,
    JobTotals, Queue, ResponseCheck, RetryPolicy, RunConfig, UsageSplit, UsageTotals, Worker,
    WorkerSpec,
};
use forge_queue::SqliteQueue;
use forge_store::JsonlStore;
use forge_worker::{HttpWorker, Ledger};

/// One `--workers` entry, resolved.
struct ParsedWorker {
    id: String,
    url: String,
    engine: Option<EngineArg>,
}

/// Parse a `--workers` entry: `[name=][engine:]url`, its options ([`entry`]) taken off.
///
/// Three shapes, in increasing specificity — the first is what every existing
/// invocation already writes, so nothing breaks:
///
/// - `http://gpu1:8000`                — fleet-wide `--engine`, auto id `w0`
/// - `sglang:http://gpu1:8000`         — this worker overrides the engine hint
/// - `spill=openai-api:https://api…`   — named, so it can take its own API key
///   via `FORGE_WORKER_API_KEY_SPILL`
///
/// **Why the engine prefix is unambiguous.** A URL contains a colon
/// (`http://…`), so splitting on the first one is only safe because the prefix is
/// accepted *only* when it names a known engine. `http` is not an engine, so
/// `http://gpu1:8000` parses as a bare URL — the check is what makes the syntax work
/// rather than a guess about how many colons a URL has.
///
/// The name, when given, becomes the `worker_id`: it shows up in every result line
/// and in the load-aware dispatch logs, and it selects that worker's API key.
fn parse_worker_entry(index: usize, entry: &str) -> anyhow::Result<ParsedWorker> {
    let entry = entry.trim();
    if entry.is_empty() {
        return Err(ForgeError::Config("empty --workers entry".into()).into());
    }

    // `name=` prefix. Split on the FIRST `=`, which cannot appear in the scheme or
    // host of a URL (a query string can hold one, but that follows a `?`).
    let (name, rest) = match entry.split_once('=') {
        Some((n, r)) if !n.is_empty() && !n.contains("//") && !n.contains(':') => {
            (Some(n.trim().to_string()), r.trim())
        }
        _ => (None, entry),
    };

    // `engine:` prefix — accepted only when the prefix names a known engine.
    let (engine, url) = match rest.split_once(':') {
        Some((maybe_engine, tail)) => match EngineArg::from_str_name(maybe_engine) {
            Some(e) => (Some(e), tail.to_string()),
            None => (None, rest.to_string()),
        },
        None => (None, rest.to_string()),
    };

    // An engine prefix consumed a colon, so what follows must still be a full URL.
    // Catching this here gives a usable message instead of a confusing connection
    // failure to a host called "gpu1".
    if engine.is_some() && !url.contains("://") {
        return Err(ForgeError::Config(format!(
            "--workers entry {entry:?}: after the engine prefix, {url:?} is not a URL \
             (expected something like `sglang:http://host:8000`)"
        ))
        .into());
    }

    if url.is_empty() {
        return Err(ForgeError::Config(format!("--workers entry {entry:?} has no URL")).into());
    }

    Ok(ParsedWorker {
        id: name.unwrap_or_else(|| format!("w{index}")),
        url,
        engine,
    })
}

/// Process exit codes. **This is a stability contract**, not an implementation
/// detail: orchestrators (Airflow, Dagster, Argo, a CronJob) branch on these, and an
/// automated retry decision depends on telling them apart. Adding a code is a minor
/// change; changing what an existing one means is breaking.
///
/// The distinction that matters operationally is `Incomplete` vs `Usage`: retrying an
/// incomplete run is correct and cheap (`forge resume` picks up where it stopped),
/// while retrying a malformed input burns the same GPU minutes to fail identically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Exit {
    /// Everything terminal and successful. Nothing to do.
    Complete = 0,
    /// A run-time failure (I/O, worker, store). Generic; retry at the operator's risk.
    Failed = 1,
    /// Work remains — items still pending or leased. **`forge resume` is the correct
    /// response**, and it is expected to succeed.
    Incomplete = 2,
    /// Bad configuration or bad input, or a command line that cannot be read. Retrying is
    /// pointless; a human must change something. Never retry on this code.
    Usage = 3,
    /// Every item reached a terminal state, but some dead-lettered. The run is
    /// finished — this is a success with a caveat, not a failure — but a pipeline
    /// usually wants to alert.
    DeadLetters = 4,
}

impl From<Exit> for ExitCode {
    fn from(e: Exit) -> Self {
        ExitCode::from(e as u8)
    }
}

impl Exit {
    /// Classify a run's totals. Incompleteness outranks dead-letters: if work remains,
    /// the actionable next step is `resume`, whatever else happened.
    fn from_totals(t: &JobTotals) -> Self {
        if t.items_done + t.items_dead < t.items_total {
            Exit::Incomplete
        } else if t.items_dead > 0 {
            Exit::DeadLetters
        } else {
            Exit::Complete
        }
    }
}

/// Map an error to an exit code. `Config` and `Ingest` are the "you gave me something
/// wrong" family, and are the ones a pipeline must not retry.
fn exit_for_error(err: &anyhow::Error) -> Exit {
    match err.downcast_ref::<ForgeError>() {
        Some(ForgeError::Config(_)) | Some(ForgeError::Ingest(_)) => Exit::Usage,
        // A file that is not there will not be there on the retry either — an
        // orchestrator that treats this as transient burns a slot to fail identically.
        Some(ForgeError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Exit::Usage,
        _ => Exit::Failed,
    }
}

#[derive(Parser)]
#[command(
    name = "forge",
    version,
    about = "Offline/batch inference coordinator — fan a giant JSONL across N workers: any OpenAI-compatible engine (vLLM/SGLang/llama.cpp/…) or hosted provider endpoint. NOT a workflow/DAG scheduler."
)]
struct Cli {
    /// Log rendering: `text` for a terminal, `json` for a log shipper (one object per
    /// line). Also settable as `FORGE_LOG_FORMAT`, which is what a Deployment sets once
    /// rather than on every command. `RUST_LOG` still selects levels; this only changes
    /// how they are printed.
    ///
    /// The env var is read by hand rather than through clap's `env` feature: that
    /// feature renders `[env: VAR=<value>]` into `--help` for every argument that uses
    /// it, which is how a secret ended up in help output once already. Not worth
    /// enabling repo-wide for one cosmetic knob.
    #[arg(long, global = true)]
    log_format: Option<forge_core::LogFormat>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Hydrate the queue from INPUT and fan it across WORKERS into OUT.
    Run(RunArgs),
    /// Continue an interrupted run from CHECKPOINT (queue already hydrated).
    Resume(ResumeArgs),
    /// Rebuild a LOST checkpoint from the input and the results that survived, so a
    /// `resume` runs only what is genuinely missing instead of the whole input.
    /// Hydrates a fresh checkpoint from --input, then marks terminal every id the
    /// store at --out already holds (successes done, dead-letters dead). Stateless
    /// recovery: it contacts no worker and runs no inference.
    Rebuild(RebuildArgs),
    /// Look at the WORKERS before spending anything on them: which answer, what engine
    /// and models each one says it has, how busy it is, and how a run would load it.
    /// Sends no inference. Exits 1 if any endpoint could not be used.
    Fleet(FleetArgs),
    /// Print queue cardinalities (pending / leased / done / dead).
    Status(StatusArgs),
    /// Resume-readiness audit: what a `resume` would reclaim (pending + orphaned
    /// leases from dead/spot-killed workers) vs what is genuinely still in flight,
    /// plus which workers hold live leases. The join-free "what's left" answer.
    Audit(AuditArgs),
    /// Re-queue leased-but-no-result items (expired leases), then exit.
    Sweep(SweepArgs),
    /// Put dead-lettered items back on the queue of the SAME checkpoint, and prune
    /// their records from `<out>.dead.jsonl` so the re-run's results are actually
    /// kept. Terminal state is reversed deliberately and only for items you name;
    /// nothing is scheduled and no item relationship is created.
    Requeue(RequeueArgs),
    /// Normalize an OpenAI/Anthropic/Bedrock batch file into forge-native JSONL.
    Import(ImportArgs),
    /// Filter an input JSONL down to a list of `custom_id`s — the return leg after a
    /// partly-failed run. Takes `verify`'s `.missing.txt` or the store's `.dead.jsonl`
    /// directly. A stateless file filter: it schedules nothing and records nothing.
    Subset(SubsetArgs),
    /// Report the cost arbitrage (forge $/Mtok, tokens/$, $ saved vs online) from a
    /// results file's real token usage.
    Cost(CostArgs),
    /// Verify completeness: confirm every input `custom_id` has a terminal result
    /// (done or dead-letter), in bounded memory. Exits non-zero if any are missing.
    Verify(VerifyArgs),
    /// Serve the real OpenAI Batch REST API (`/v1/files`, `/v1/batches`) as a front door
    /// over the engine — point unmodified OpenAI SDK code at it. A REST skin over the
    /// existing fan-out; NOT a DAG/workflow server.
    ServeBatch(ServeBatchArgs),
    /// Export a results JSONL to columnar Parquet (one row per `custom_id`), streaming
    /// with bounded memory. Requires a build with `--features parquet`.
    #[cfg(feature = "parquet")]
    Export(ExportArgs),
}

impl Cmd {
    /// The subcommand's name, for the startup log line.
    fn name(&self) -> &'static str {
        match self {
            Cmd::Run(_) => "run",
            Cmd::Resume(_) => "resume",
            Cmd::Rebuild(_) => "rebuild",
            Cmd::Fleet(_) => "fleet",
            Cmd::Status(_) => "status",
            Cmd::Audit(_) => "audit",
            Cmd::Sweep(_) => "sweep",
            Cmd::Requeue(_) => "requeue",
            Cmd::Import(_) => "import",
            Cmd::Subset(_) => "subset",
            Cmd::Cost(_) => "cost",
            Cmd::Verify(_) => "verify",
            Cmd::ServeBatch(_) => "serve-batch",
            #[cfg(feature = "parquet")]
            Cmd::Export(_) => "export",
        }
    }
}

/// Outbound notification knobs, shared by `run` and `resume`.
///
/// These are **outbound only** — forge reporting on its own run. They are not the
/// inbound cron/triggers `README.md` rules out: nothing here decides what runs next.
/// See `hooks.rs` for the boundary argument in full.
#[derive(clap::Args, Clone, Debug)]
struct HookArgs {
    /// Notify when the run reaches a terminal state. Either an `http(s)://` URL (the
    /// JSON status is POSTed — the only form that works in the `FROM scratch` image,
    /// which has no shell) or a program to execute with the JSON on stdin.
    #[arg(long, value_name = "URL_OR_COMMAND")]
    on_complete: Option<String>,
    /// Notify once if the run stops making progress for `--stall-secs`. This is the
    /// 02:00 case: a spot fleet died and nobody is watching.
    #[arg(long, value_name = "URL_OR_COMMAND")]
    on_stall: Option<String>,
    /// Seconds without a newly-terminal item before `--on-stall` fires. Only read
    /// when `--on-stall` is set.
    #[arg(long, default_value_t = 900)]
    stall_secs: u64,
}

impl HookArgs {
    fn complete_hook(&self) -> Result<Option<hooks::Hook>, ForgeError> {
        hooks::Hook::from_flag("--on-complete", self.on_complete.as_deref())
    }

    fn stall_hook(&self) -> Result<Option<hooks::Hook>, ForgeError> {
        hooks::Hook::from_flag("--on-stall", self.on_stall.as_deref())
    }
}

/// Worker fleet + dispatch knobs, shared by `run` and `resume`.
#[derive(clap::Args)]
struct WorkerArgs {
    /// Comma-separated worker entries: `[name=][engine:]url[;option…]`.
    ///
    /// A bare URL uses the fleet-wide `--engine`. Prefix an entry with an engine name
    /// to override it for that worker only, and with `name=` to set its worker id —
    /// which appears in every result line and selects that worker's API key via
    /// `FORGE_WORKER_API_KEY_<NAME>` (falling back to `FORGE_WORKER_API_KEY`).
    ///
    /// One run can therefore span a self-hosted fleet and a hosted API, which is what
    /// lets work spill onto a hosted endpoint when spot capacity disappears:
    ///
    ///   --workers 'http://gpu1:8000,sglang:http://gpu2:8000,spill=openai-api:https://api.openai.com/v1'
    ///
    /// Options follow the URL, each after a `;`:
    ///
    ///   `zone=NAME`          where it runs, for --zone
    ///   `reserve`            give it only what the others will not finish in time
    ///   `daily-requests=N`   send it at most this many requests a day (UTC); `500k`, `5M`
    ///   `daily-tokens=N`     stop for the day once its answers have used this many tokens
    ///
    ///   --workers 'http://gpu1:8000;zone=eu,spill=openai-api:https://eu.api.example/v1;zone=eu;reserve;daily-tokens=5M'
    #[arg(long, value_delimiter = ',', required = true, verbatim_doc_comment)]
    workers: Vec<String>,
    /// Keep the work in these zones, comma-separated: only workers whose entry says
    /// `;zone=` one of them are given any. `resume` keeps to the zones of the run. For
    /// `serve-batch` these are the zones of a batch that names none itself.
    #[arg(long, value_name = "ZONES")]
    zone: Option<String>,
    /// Engine behind the workers (health-probe shape / concurrency knob only).
    #[arg(long, value_enum, default_value_t = EngineArg::Vllm)]
    engine: EngineArg,
    /// Endpoint kind every item hits.
    #[arg(long, value_enum, default_value_t = EndpointArg::Chat)]
    endpoint: EndpointArg,
    /// Per-worker in-flight cap (= the engine's max-num-seqs / --parallel), or `auto`
    /// to find each engine's from its own queue.
    /// `run`/`serve-batch` default to 256 when omitted; `resume` defaults to the
    /// value the original `run` recorded in the checkpoint, so a bare resume can
    /// never restart AIMD at a ceiling the fleet was not configured for.
    #[arg(long)]
    concurrency: Option<Concurrency>,
    /// Share the engines: while one has requests that are not forge's, keep only
    /// --yield-floor of forge's in it. Give it again on `resume`.
    #[arg(long = "yield")]
    give_way: bool,
    /// Requests to keep in an engine that --yield is giving way on.
    #[arg(long, default_value_t = 1, requires = "give_way", value_parser = clap::value_parser!(u32).range(1..))]
    yield_floor: u32,
    /// Put this `priority` on every request to a vLLM engine that does not have one, so
    /// that the engine runs forge's after everyone else's (0). The engine needs
    /// `--scheduling-policy priority`.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(i32).range(1..))]
    engine_priority: Option<i32>,
    /// Visibility-timeout floor in seconds before the reaper re-queues a lease.
    #[arg(long, default_value_t = 300)]
    lease_secs: u64,
    /// Cap on the adaptive lease TTL in seconds. The effective TTL grows from
    /// --lease-secs toward this as the run learns item latency, so a slow generation
    /// isn't re-queued mid-flight.
    #[arg(long, default_value_t = 1800)]
    lease_max_secs: u64,
    /// Seconds to wait for a worker to become ready before giving up.
    #[arg(long, default_value_t = 60)]
    ready_grace_secs: u64,
    /// Seconds between health/load probes of every worker while the run works — how soon
    /// a worker that came back is given work again. `0` probes only at the start and
    /// when no worker is ready.
    #[arg(long, default_value_t = 5)]
    probe_secs: u64,
    /// Max attempts per item before dead-lettering: tries within one lease, and leases
    /// lost to workers that died under it. Must be ≥ 1 (the worker treats a
    /// value below 1 as 1, so `0` is rejected rather than silently doing something
    /// else than the flag says).
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..))]
    max_attempts: u32,
    /// Content check applied to every 2xx response. A failing body is retried like a
    /// 5xx and then dead-lettered, so bad data is never silently written.
    /// `any` = accept anything (default); `nonempty` = output must be non-empty;
    /// `json` = the model's output text must parse as JSON (structured-output guard).
    #[arg(long, value_enum, default_value_t = RequireArg::Any)]
    require: RequireArg,
    /// Disable load-aware dispatch (B3) and force flat round-robin. Load-aware bias is
    /// on by default and is itself a no-op unless an engine exposes a queue-depth
    /// metric (vLLM /metrics, llama.cpp /slots, SGLang /v1/loads).
    #[arg(long, default_value_t = false)]
    no_load_aware: bool,
}

/// `--concurrency`: a number, or `auto`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Concurrency {
    Auto,
    Cap(usize),
}

impl std::str::FromStr for Concurrency {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        if s.eq_ignore_ascii_case("auto") {
            return Ok(Concurrency::Auto);
        }
        s.parse()
            .map(Concurrency::Cap)
            .map_err(|_| "expected a number or `auto`".into())
    }
}

impl std::fmt::Display for Concurrency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Concurrency::Auto => f.write_str("auto"),
            Concurrency::Cap(n) => n.fmt(f),
        }
    }
}

impl Concurrency {
    fn apply(self, spec: WorkerSpec) -> WorkerSpec {
        match self {
            Concurrency::Auto => spec.auto_concurrency(),
            Concurrency::Cap(n) => spec.concurrency(n),
        }
    }

    /// As the checkpoint records it: a cap is at least 1, which leaves 0 for `auto`.
    fn recorded(self) -> usize {
        match self {
            Concurrency::Auto => 0,
            Concurrency::Cap(n) => n.max(1),
        }
    }

    fn from_recorded(n: usize) -> Self {
        match n {
            0 => Concurrency::Auto,
            n => Concurrency::Cap(n),
        }
    }
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum RequireArg {
    Any,
    Nonempty,
    Json,
}

impl From<RequireArg> for ResponseCheck {
    fn from(r: RequireArg) -> Self {
        match r {
            RequireArg::Any => ResponseCheck::Any,
            RequireArg::Nonempty => ResponseCheck::NonEmpty,
            RequireArg::Json => ResponseCheck::Json,
        }
    }
}

#[derive(clap::Args)]
struct RunArgs {
    /// Input JSONL (OpenAI Batch contract; one request per line keyed by custom_id).
    #[arg(long)]
    input: PathBuf,
    /// Output results JSONL (keyed by custom_id, order not guaranteed).
    #[arg(long)]
    out: PathBuf,
    /// Durable checkpoint DB (the queue/resume state).
    #[arg(long)]
    checkpoint: PathBuf,
    /// Reorder the input by shared prompt prefix `(model, system-prompt)` before
    /// hydrating, so prefix-similar items are contiguous and the engine's automatic
    /// prefix cache (vLLM/SGLang) stays hot across a run of them. Bounded-RAM
    /// preprocessing pass (K temp files beside the checkpoint); opt-in.
    #[arg(long, default_value_t = false)]
    prefix_bucket: bool,
    /// When the job is due, from now: `90m`, `8h`, `2d`. The workers with `;reserve` are
    /// given what the others will not have finished by then. Nothing stops when it passes.
    #[arg(long, value_name = "TIME", value_parser = parse_window)]
    finish_within: Option<Duration>,
    #[command(flatten)]
    workers: WorkerArgs,
    #[command(flatten)]
    hooks: HookArgs,
}

#[derive(clap::Args)]
struct ResumeArgs {
    /// Results JSONL — optional. By default `resume` reuses the output path the
    /// original `run` recorded in the checkpoint (prior rows live there and dedup
    /// relies on reading them back). Pass `--out` only to override an old
    /// checkpoint that predates recorded job metadata; a value that diverges from
    /// the recorded path is ignored with a warning.
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    checkpoint: PathBuf,
    /// When the job is due, from now, instead of when the run was told. See `forge run
    /// --help`.
    #[arg(long, value_name = "TIME", value_parser = parse_window)]
    finish_within: Option<Duration>,
    #[command(flatten)]
    workers: WorkerArgs,
    #[command(flatten)]
    hooks: HookArgs,
}

#[derive(clap::Args)]
struct ServeBatchArgs {
    /// Address to bind the REST server on.
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: String,
    /// Root dir for uploaded files (`files/`) and per-batch checkpoints + results
    /// (`batches/<id>/`). Enough is persisted here that a restart re-lists batches.
    #[arg(long)]
    data_dir: PathBuf,
    /// Optional bearer token. When set, every route except `/v1/health` requires
    /// `Authorization: Bearer <token>`; when unset the server is open (trusted network).
    /// Prefer the FORGE_API_KEY environment variable: a flag value is visible to anyone
    /// who can list processes on the host. An empty value is refused.
    #[arg(long, env = "FORGE_API_KEY", hide_env_values = true)]
    api_key: Option<String>,
    /// Number of HTTP accept threads sharing the listener.
    #[arg(long, default_value_t = 2)]
    threads: usize,
    /// End a batch as `expired` once its `completion_window` has passed, as OpenAI does. It
    /// keeps the results it has, and what it did not finish is in its error file. Without
    /// this, a late batch goes on running.
    #[arg(long)]
    enforce_completion_window: bool,
    /// Delete a batch this long after it has ended: `12h`, `30d`. Its results, its output and
    /// error files and its copy of the input go, and so does an uploaded input of that age
    /// that no batch needs. Without this they are kept until somebody deletes them.
    #[arg(long, value_name = "TIME", value_parser = parse_window)]
    retention: Option<Duration>,
    /// Notify when a batch ends: completed, failed, expired or cancelled. An `http(s)://` URL
    /// is POSTed the batch object, as `GET /v1/batches/{id}` returns it. Anything else is a
    /// program to execute with it on stdin.
    ///
    /// Prefer the FORGE_ON_COMPLETE environment variable for a URL that is a secret, as a
    /// chat webhook's is: a flag value is visible to anyone who can list processes.
    #[arg(
        long,
        env = "FORGE_ON_COMPLETE",
        hide_env_values = true,
        value_name = "URL_OR_COMMAND"
    )]
    on_complete: Option<String>,
    #[command(flatten)]
    workers: WorkerArgs,
}

#[derive(clap::Args)]
struct RebuildArgs {
    /// The forge-native input JSONL the lost run was hydrated from. This is the id
    /// universe: an id the store holds that is not in here is reported, not invented.
    #[arg(long)]
    input: PathBuf,
    /// Where the lost run's results went — the local results JSONL (its
    /// `.dead.jsonl` sibling is read too) or the object-store URL. Read-only here;
    /// the rebuild writes nothing to it.
    #[arg(long)]
    out: PathBuf,
    /// The checkpoint to build. Must not already hold items: rebuilding into a live
    /// checkpoint is refused, because the rebuild would be reasoning about a queue
    /// something else is still writing to.
    #[arg(long)]
    checkpoint: PathBuf,
    /// Ids settled per transaction. The only memory knob: a page of ids is the peak
    /// working set, so the default recovers a 50M-item run in a few MB. Must be ≥ 1
    /// (a page of 0 would never finish), so `0` is rejected rather than silently
    /// treated as 1.
    #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..))]
    batch: u64,
    /// Per-worker in-flight cap (or `auto`) to record for a later bare `resume`, as `run
    /// --concurrency` would have. Defaults to what `run` defaults to.
    #[arg(long)]
    concurrency: Option<Concurrency>,
    /// The zones that the lost run was kept to, for a later bare `resume` to keep to as well.
    /// Nothing else says that it was.
    #[arg(long, value_name = "ZONES")]
    zone: Option<String>,
    /// Emit a machine-readable JSON report instead of the human summary.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct FleetArgs {
    /// The same entries `forge run --workers` takes, separated by commas.
    #[arg(long, value_delimiter = ',', required = true)]
    workers: Vec<String>,
    /// Engine behind the entries that do not name one.
    #[arg(long, value_enum, default_value_t = EngineArg::Vllm)]
    engine: EngineArg,
    /// The per-worker cap (or `auto`) the run would be given.
    #[arg(long, default_value_t = DEFAULT_CONCURRENCY)]
    concurrency: Concurrency,
    /// One machine-readable JSON object instead of the table.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct StatusArgs {
    #[arg(long)]
    checkpoint: PathBuf,
    /// Emit a machine-readable JSON report (for monitoring / alerting) instead of
    /// the human one-liner.
    #[arg(long)]
    json: bool,
    /// Emit Prometheus text-exposition metrics (for the node_exporter textfile
    /// collector / a scrape). Takes precedence over --json.
    #[arg(long)]
    prometheus: bool,
}

#[derive(clap::Args)]
struct AuditArgs {
    #[arg(long)]
    checkpoint: PathBuf,
    /// Emit a machine-readable JSON report instead of the human summary.
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct SweepArgs {
    #[arg(long)]
    checkpoint: PathBuf,
}

#[derive(clap::Args)]
struct RequeueArgs {
    /// The run's checkpoint. Items go back on THIS queue — the point of the command is
    /// to keep the job, its ingest checkpoint and its results file intact, rather than
    /// starting a second job whose output you then have to merge.
    #[arg(long)]
    checkpoint: PathBuf,
    /// The run's results file, exactly as passed to `run --out`. Its sibling
    /// `<out>.dead.jsonl` is what gets pruned.
    ///
    /// **Required, and not inferable.** The store seeds its emitted-id set from the
    /// dead-letter file, so an item requeued while its dead record still stands is
    /// re-leased, re-run against a real GPU, and has its fresh result silently
    /// discarded. Requeueing without pruning is not a partial success; it is a way to
    /// spend money and get nothing.
    #[arg(long)]
    out: PathBuf,
    /// Requeue only these ids. Accepts either shape forge emits: bare ids one per line
    /// (`verify`'s `.missing.txt`) or JSONL records carrying `custom_id` (the store's
    /// `.dead.jsonl`) — the same input `subset` takes.
    #[arg(long, conflicts_with_all = ["all", "reason"])]
    ids: Option<PathBuf>,
    /// Requeue every dead-lettered item in the checkpoint.
    #[arg(long, default_value_t = false, conflicts_with_all = ["ids", "reason"])]
    all: bool,
    /// Requeue only dead-letters whose recorded error contains this substring — e.g.
    /// `--reason timeout` after fixing an engine that was falling over, while leaving
    /// the HTTP 4xx items (bad requests, which retrying cannot fix) quarantined.
    #[arg(long, conflicts_with_all = ["ids", "all"])]
    reason: Option<String>,
    /// Print what would be requeued and change nothing.
    #[arg(long, default_value_t = false)]
    dry_run: bool,
    /// Machine-readable JSON output.
    #[arg(long, default_value_t = false)]
    json: bool,
}

#[derive(clap::Args)]
struct SubsetArgs {
    /// The original input JSONL to filter.
    #[arg(long)]
    input: PathBuf,
    /// Ids to select. Accepts either shape forge emits: bare ids one per line
    /// (`forge verify`'s `.missing.txt`) or JSONL records carrying `custom_id`
    /// (the store's `.dead.jsonl`). Blank lines and `#` comments are ignored.
    #[arg(long)]
    ids: PathBuf,
    /// Where to write the filtered JSONL.
    #[arg(long)]
    out: PathBuf,
    /// Emit the lines NOT in the id list, instead of the ones that are.
    #[arg(long, default_value_t = false)]
    invert: bool,
}

#[derive(clap::Args)]
struct ImportArgs {
    /// Source batch JSONL from a closed Batch API (OpenAI `body` / Anthropic
    /// `params` / Bedrock `recordId`+`modelInput` are all accepted).
    #[arg(long)]
    input: PathBuf,
    /// Normalized forge-native output JSONL (`custom_id`/`method`/`url`/`body`),
    /// ready for `forge run --input`.
    #[arg(long)]
    out: PathBuf,
    /// Default endpoint for URL inference when a line has no `url` and the body
    /// shape is ambiguous.
    #[arg(long, value_enum, default_value_t = EndpointArg::Chat)]
    endpoint: EndpointArg,
}

#[derive(clap::Args)]
struct CostArgs {
    /// Results written by `forge run` (token usage is summed from them): a local JSONL
    /// path, or the object-store URL you passed as `--out` (`s3://…`, needs `--features
    /// object_store`) — usage is summed straight from the `done/` objects.
    #[arg(long)]
    results: PathBuf,
    /// Total GPU spend for the run, USD. Takes precedence over the per-hour form.
    #[arg(long)]
    gpu_cost: Option<f64>,
    /// Spot $/GPU-hour — combined with --gpu-hours (× --gpus) when --gpu-cost is absent.
    #[arg(long)]
    gpu_usd_per_hour: Option<f64>,
    /// Wall-clock GPU-hours the run took.
    #[arg(long)]
    gpu_hours: Option<f64>,
    /// Number of GPUs (multiplies the per-hour cost).
    #[arg(long, default_value_t = 1.0)]
    gpus: f64,
    /// Online-API baseline $ per 1M input tokens (what you'd otherwise pay).
    #[arg(long)]
    online_per_mtok_input: Option<f64>,
    /// Online-API baseline $ per 1M output tokens (defaults to the input price).
    #[arg(long)]
    online_per_mtok_output: Option<f64>,
    /// Online-API $ per 1M **cached-input** tokens (providers bill prompt-cache hits at
    /// a discount). When set, cached tokens are priced here in the online baseline; when
    /// omitted they're priced at the full input rate (never overstates savings).
    #[arg(long)]
    online_per_mtok_cached_input: Option<f64>,
    /// Add a line for each model that answered, or for each worker.
    #[arg(long, value_enum)]
    by: Option<CostBy>,
    /// Machine-readable JSON output.
    #[arg(long)]
    json: bool,
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum CostBy {
    /// The `model` each response names.
    Model,
    /// The `--workers` entry that answered.
    Worker,
}

#[derive(clap::Args)]
struct VerifyArgs {
    /// The forge-native input JSONL the run was hydrated from (the id universe).
    #[arg(long)]
    input: PathBuf,
    /// The results written by `forge run`: a local JSONL (its `<results>.dead.jsonl`
    /// sibling is read automatically so a dead-lettered id still counts as terminal), or
    /// the object-store URL you passed as `--out` (`s3://…`, needs `--features
    /// object_store`) — every terminal id (done or dead) is read from its `_manifest/`.
    #[arg(long)]
    results: PathBuf,
    /// Write every missing id (one per line) here. Defaults to `<results>.missing.txt`
    /// (or `<input>.missing.txt` for object-store results); created only if something is
    /// missing.
    #[arg(long)]
    missing_out: Option<PathBuf>,
    /// Don't write a missing-id sidecar (report counts only).
    #[arg(long, default_value_t = false)]
    no_missing_out: bool,
    /// Ids buffered in RAM before spilling a sorted run (lower = less memory). The
    /// sweep is exact regardless; this only trades RAM for temp-file count.
    #[arg(long, default_value_t = 1_000_000)]
    run_capacity: usize,
    /// Machine-readable JSON output.
    #[arg(long)]
    json: bool,
}

#[cfg(feature = "parquet")]
#[derive(clap::Args)]
struct ExportArgs {
    /// Results JSONL written by `forge run`.
    #[arg(long)]
    results: PathBuf,
    /// Output Parquet file (one row per `custom_id`).
    #[arg(long)]
    out: PathBuf,
    /// Rows buffered before a row group is flushed (bounds RAM at scale).
    #[arg(long, default_value_t = 50_000)]
    row_group_rows: usize,
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum EngineArg {
    Vllm,
    Sglang,
    Llamacpp,
    Router,
    /// A hosted OpenAI-compatible API (probe skipped; FORGE_WORKER_API_KEY → Bearer).
    OpenaiApi,
    /// A hosted Anthropic-compatible Messages API (probe skipped;
    /// FORGE_WORKER_API_KEY → x-api-key + anthropic-version).
    AnthropicApi,
}

impl EngineArg {
    /// Match a `--workers` engine prefix. Kept in lockstep with the clap value names
    /// so `sglang:` and `--engine sglang` mean the same thing.
    fn from_str_name(s: &str) -> Option<Self> {
        Some(match s.trim().to_ascii_lowercase().as_str() {
            "vllm" => EngineArg::Vllm,
            "sglang" => EngineArg::Sglang,
            "llamacpp" | "llama-cpp" | "llama_cpp" => EngineArg::Llamacpp,
            "router" => EngineArg::Router,
            "openai-api" | "openai_api" | "openai" => EngineArg::OpenaiApi,
            "anthropic-api" | "anthropic_api" | "anthropic" => EngineArg::AnthropicApi,
            _ => return None,
        })
    }
}

impl From<EngineArg> for EngineHint {
    fn from(e: EngineArg) -> Self {
        match e {
            EngineArg::Vllm => EngineHint::Vllm,
            EngineArg::Sglang => EngineHint::Sglang,
            EngineArg::Llamacpp => EngineHint::LlamaCpp,
            EngineArg::OpenaiApi => EngineHint::OpenAiApi,
            EngineArg::AnthropicApi => EngineHint::AnthropicApi,
            EngineArg::Router => EngineHint::Router,
        }
    }
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum EndpointArg {
    Chat,
    Completions,
    Embeddings,
    /// Anthropic-native Messages (/v1/messages) — items carry the Messages body shape.
    Messages,
}

impl From<EndpointArg> for EndpointKind {
    fn from(e: EndpointArg) -> Self {
        match e {
            EndpointArg::Chat => EndpointKind::Chat,
            EndpointArg::Completions => EndpointKind::Completions,
            EndpointArg::Messages => EndpointKind::Messages,
            EndpointArg::Embeddings => EndpointKind::Embeddings,
        }
    }
}

/// Resolve one `--workers` entry into a [`WorkerSpec`].
fn worker_spec(
    index: usize,
    entry: &str,
    fleet_engine: EngineArg,
    endpoint: EndpointKind,
) -> anyhow::Result<WorkerSpec> {
    let (entry, options) = entry::split(entry);
    let parsed = parse_worker_entry(index, entry)?;
    // A per-entry hint wins; otherwise the fleet-wide `--engine` applies, so a
    // single-engine fleet is written exactly as before.
    let engine = parsed.engine.unwrap_or(fleet_engine);
    let spec = WorkerSpec::new(parsed.id, parsed.url, endpoint).engine_hint(engine.into());
    Ok(match options {
        Some(options) => entry::apply(spec, options)?,
        None => spec,
    })
}

/// How long after now, for a flag like `--finish-within 8h`.
fn parse_window(s: &str) -> Result<Duration, String> {
    let secs = forge_core::window_secs(s);
    let secs = secs.ok_or("expected a whole number of m, h or d, like `90m`, `8h` or `7d`")?;
    Ok(Duration::from_secs(secs as u64))
}

/// The zones a flag lists; none when it is not given.
fn zones_of(flag: &'static str, list: Option<&str>) -> anyhow::Result<Vec<String>> {
    let zones = list.map(forge_core::parse_zones).transpose();
    Ok(zones.context(flag)?.unwrap_or_default())
}

/// The fleet for a job, kept to the zones it may use, and when it is due (epoch
/// milliseconds).
///
/// Both are what the flags say, and else what this checkpoint was started with: a job that
/// was pinned to a zone must not leave it because a script says only `forge resume`.
fn fleet_for(
    queue: &SqliteQueue,
    checkpoint: &Path,
    args: &WorkerArgs,
    concurrency: Concurrency,
    finish_within: Option<Duration>,
) -> anyhow::Result<(Vec<HttpWorker>, Option<i64>)> {
    let (mut zones, recorded) = (args.zones()?, queue.job_zones()?);
    if zones.is_empty() {
        zones = recorded;
    } else if !recorded.is_empty() && recorded != zones {
        tracing::warn!(
            ?recorded, given = ?zones,
            "this job was started for other zones; what is left of it now goes to those given"
        );
    }
    let ledger = Ledger::open(sibling(checkpoint, ".budgets.json"))?;
    let fleet = args.build_workers(concurrency, ledger)?;
    let fleet = forge_core::keep_to_zones(fleet, &zones)?;

    let given = finish_within.map(|d| forge_core::now_ms() + d.as_millis() as i64);
    let due = match given {
        Some(due) => Some(due),
        None => queue.job_due()?,
    };
    let reserve = |w: &HttpWorker| w.spec().reserve;
    if due.is_none() && fleet.iter().any(reserve) && !fleet.iter().all(reserve) {
        let why = "a worker with `;reserve` is used only when the others would miss a deadline: \
                   give one with --finish-within";
        return Err(ForgeError::Config(why.into()).into());
    }
    queue
        .record_terms(&zones, given)
        .context("recording job metadata")?;
    Ok((fleet, due))
}

impl WorkerArgs {
    /// The retry envelope from `--max-attempts`. The **worker** owns the retry loop,
    /// so this must be applied to each `HttpWorker` (via `with_retry`) for the flag
    /// to take effect — `RunConfig.retry` alone is not read by the dispatch loop.
    fn retry_policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: self.max_attempts,
            ..RetryPolicy::default()
        }
    }

    fn zones(&self) -> anyhow::Result<Vec<String>> {
        zones_of("--zone", self.zone.as_deref())
    }

    /// The resolved [`WorkerSpec`]s (URLs + endpoint + concurrency + engine hint), used
    /// by `serve-batch`'s [`HttpFleet`], which builds the endpoints every batch shares.
    /// Mirrors [`build_workers`](Self::build_workers) minus the client construction.
    fn worker_specs(&self, concurrency: Concurrency) -> anyhow::Result<Vec<WorkerSpec>> {
        // NOT infallible: the comment here used to claim `build_workers` surfaces the
        // error before this runs, but `serve-batch` calls this directly and never
        // reaches `build_workers`. With `.ok()` a failing entry was silently dropped —
        // `--workers 'http://a,,http://b'` served a two-worker fleet from a
        // three-entry flag with no message. The emptiness check upstream counts the raw
        // strings, not the resolved specs, so an all-bad flag would have served with no
        // fleet at all.
        self.workers
            .iter()
            .enumerate()
            .map(|(i, entry)| self.spec_for(i, entry, concurrency))
            .collect()
    }

    /// Resolve one `--workers` entry into a [`WorkerSpec`].
    fn spec_for(
        &self,
        i: usize,
        entry: &str,
        concurrency: Concurrency,
    ) -> anyhow::Result<WorkerSpec> {
        let spec = worker_spec(i, entry, self.engine, self.endpoint.into())?;
        let mut spec = concurrency.apply(spec);
        spec.yield_floor = self.give_way.then_some(self.yield_floor as usize);
        spec.engine_priority = self.engine_priority;
        Ok(spec)
    }

    /// Refuse the settings that could not do what they say on this fleet, and name the
    /// workers they will not reach. `--yield` that silently does nothing is discovered by
    /// the people it was meant to protect.
    fn check_flow(&self, concurrency: Concurrency) -> anyhow::Result<()> {
        let auto = concurrency == Concurrency::Auto;
        let refuse = |why: &str| Err(ForgeError::Config(why.into()).into());
        if (auto || self.give_way) && self.probe_secs == 0 {
            return refuse(
                "--concurrency auto and --yield work from the probes that --probe-secs 0 turns off",
            );
        }
        let specs = self.worker_specs(concurrency)?;
        if self.probe_secs == 0 && specs.iter().any(|s| s.reserve) {
            return refuse("`;reserve` works from the probes that --probe-secs 0 turns off");
        }
        if auto || self.give_way {
            // Where no queue is read there is nothing to mistake, and one hosted API under
            // two names, each with its own key, is a fair way to use it.
            let read = specs
                .iter()
                .filter(|s| s.engine_hint.metrics_path().is_some());
            let mut seen: Vec<&WorkerSpec> = Vec::new();
            for a in read {
                if let Some(b) = seen.iter().find(|b| b.server_url("") == a.server_url("")) {
                    return refuse(&format!(
                        "{} and {} are the same endpoint, and --concurrency auto and --yield \
                         would each take the other's requests for someone else's. List it once",
                        b.worker_id, a.worker_id
                    ));
                }
                seen.push(a);
            }
        }
        let without = |has: fn(&WorkerSpec) -> bool| -> Vec<&str> {
            let lacking = specs.iter().filter(|s| !has(s));
            lacking.map(|s| s.worker_id.as_str()).collect()
        };

        let unread = without(|s| s.engine_hint.metrics_path().is_some());
        if self.give_way && unread.len() == specs.len() {
            return refuse(
                "--yield has nothing to go by: a router or a hosted API does not say what \
                 else is running on it. List the engines themselves in --workers",
            );
        }
        if !unread.is_empty() && self.give_way {
            tracing::warn!(workers = ?unread, "--yield cannot see other traffic on these, and does not hold back there");
        }
        if !unread.is_empty() && auto {
            tracing::warn!(
                workers = ?unread, cap = %DEFAULT_CONCURRENCY,
                "--concurrency auto cannot read a queue on these; they get the default cap"
            );
        }

        if self.engine_priority.is_some() {
            let unranked = without(|s| s.engine_hint == EngineHint::Vllm);
            if unranked.len() == specs.len() {
                return refuse("--engine-priority is for vLLM engines, and --workers has none");
            }
            if !unranked.is_empty() {
                tracing::warn!(workers = ?unranked, "--engine-priority is for vLLM; these are sent none");
            }
        }
        Ok(())
    }

    /// The flags `resume` does not take over from the run, as they would be typed.
    fn flow_flags(&self) -> Vec<String> {
        let mut flags = Vec::new();
        if self.give_way {
            flags.push(match self.yield_floor {
                1 => "--yield".to_string(),
                n => format!("--yield --yield-floor {n}"),
            });
        }
        flags.extend(
            self.engine_priority
                .map(|n| format!("--engine-priority {n}")),
        );
        flags
    }

    /// Say which of the flags the run was started with this resume was not given. They are
    /// there for other people's sake, who are the last to be told by a script that says
    /// only `forge resume`.
    fn warn_of_dropped(&self, recorded: &[String]) {
        fn name(flag: &str) -> Option<&str> {
            flag.split(' ').next()
        }
        let given = self.flow_flags();
        for flag in recorded {
            if !given.iter().any(|g| name(g) == name(flag)) {
                tracing::warn!(
                    "the run was started with `{flag}` and this resume was not given it, so it \
                     no longer applies; add it to keep it"
                );
            }
        }
    }

    fn build_workers(
        &self,
        concurrency: Concurrency,
        ledger: Arc<Ledger>,
    ) -> anyhow::Result<Vec<HttpWorker>> {
        self.workers
            .iter()
            .enumerate()
            .map(|(i, entry)| {
                let spec = self.spec_for(i, entry, concurrency)?;
                let url = spec.shown_url();
                HttpWorker::new(spec)
                    .map(|w| {
                        w.with_retry(self.retry_policy())
                            .with_validation(self.require.into())
                            .with_ledger(Arc::clone(&ledger))
                    })
                    .with_context(|| format!("building worker {url}"))
            })
            .collect()
    }

    fn run_config(&self) -> RunConfig {
        RunConfig {
            lease_for: Duration::from_secs(self.lease_secs),
            lease_max: Duration::from_secs(self.lease_max_secs.max(self.lease_secs)),
            ready_grace: Duration::from_secs(self.ready_grace_secs),
            retry: self.retry_policy(),
            load_aware: !self.no_load_aware,
            probe_every: Duration::from_secs(self.probe_secs),
            ..RunConfig::default()
        }
    }
}

fn main() -> ExitCode {
    // The blocking pool is capped here rather than left at tokio's 512 — see
    // `forge_core::runtime`.
    forge_core::runtime().block_on(run())
}

async fn run() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        // Not `parse`, which exits with 2: that is `Incomplete` here, and a pipeline would
        // answer a misspelled flag with `forge resume`. Help and the version come this way
        // too, and are no mistake.
        Err(e) => {
            let _ = e.print();
            return match e.use_stderr() {
                true => Exit::Usage,
                false => Exit::Complete,
            }
            .into();
        }
    };
    // Flag beats env beats default. An unparseable env var is a warning, not a fatal:
    // refusing to start a six-hour batch over a log-rendering preference would be a
    // worse outcome than printing text.
    let format = cli
        .log_format
        .unwrap_or_else(|| match std::env::var("FORGE_LOG_FORMAT") {
            Ok(v) => v.parse().unwrap_or_else(|e| {
                eprintln!("WARN {e}; falling back to text logs");
                forge_core::LogFormat::Text
            }),
            Err(_) => forge_core::LogFormat::Text,
        });
    forge_core::init_logging(format, cli.cmd.name());

    let result = match cli.cmd {
        Cmd::Run(a) => cmd_run(a).await,
        Cmd::Resume(a) => cmd_resume(a).await,
        Cmd::Rebuild(a) => cmd_rebuild(a).await,
        Cmd::Fleet(a) => cmd_fleet(a).await,
        Cmd::Status(a) => cmd_status(a).await.map(|()| Exit::Complete),
        Cmd::Audit(a) => cmd_audit(a).await.map(|()| Exit::Complete),
        Cmd::Sweep(a) => cmd_sweep(a).await.map(|()| Exit::Complete),
        Cmd::Requeue(a) => cmd_requeue(a).await.map(|()| Exit::Complete),
        Cmd::Import(a) => cmd_import(a).await.map(|()| Exit::Complete),
        Cmd::Subset(a) => cmd_subset(a).await.map(|()| Exit::Complete),
        Cmd::Cost(a) => cmd_cost(a).await.map(|()| Exit::Complete),
        Cmd::Verify(a) => cmd_verify(a).await,
        Cmd::ServeBatch(a) => cmd_serve_batch(a).await.map(|()| Exit::Complete),
        #[cfg(feature = "parquet")]
        Cmd::Export(a) => cmd_export(a).await.map(|()| Exit::Complete),
    };

    match result {
        Ok(code) => code.into(),
        Err(e) => {
            // Match anyhow's own top-level rendering (`{:?}` prints the cause chain),
            // which is what operators are used to reading in logs.
            eprintln!("Error: {e:?}");
            exit_for_error(&e).into()
        }
    }
}

/// Serve the OpenAI Batch REST front door over the configured worker fleet. Blocks until
/// Ctrl-C, then stops the accept threads. In-flight batch runs are not force-joined —
/// their results are already durable in each batch's `ckpt.db` + `out.jsonl`.
/// Wait for a shutdown signal — **SIGTERM as well as Ctrl-C**.
///
/// SIGTERM is the one that matters and the one that was missing. Kubernetes sends it
/// on eviction, rollout and scale-down; `docker stop` sends it; systemd sends it; a
/// spot-instance reclaim sends it after the ACPI soft-off. SIGINT (Ctrl-C) only ever
/// arrives from a human at a terminal — which is the case that was already handled and
/// the one that matters least, because a human can see what happened.
///
/// Waiting on Ctrl-C alone means the graceful path never runs anywhere it counts: the
/// process sits until the grace period expires and is then SIGKILLed mid-write.
///
/// Non-unix targets get Ctrl-C only, which is all those platforms have here.
async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                // Losing SIGTERM handling is worth saying out loud: it silently turns
                // every orchestrated stop back into a hard kill.
                tracing::warn!(error = %e, "could not install a SIGTERM handler; only Ctrl-C will drain");
                let _ = tokio::signal::ctrl_c().await;
                return "SIGINT";
            }
        };
        tokio::select! {
            _ = term.recv() => "SIGTERM",
            r = tokio::signal::ctrl_c() => {
                if let Err(e) = r {
                    tracing::warn!(error = %e, "ctrl-c listener failed");
                }
                "SIGINT"
            }
        }
    }
    #[cfg(not(unix))]
    {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %e, "ctrl-c listener failed");
        }
        "SIGINT"
    }
}

/// Flip `flag` on the first shutdown signal, in a background task.
///
/// Returns the join handle so the caller can abort it — a run that finishes normally
/// must not leave a signal listener alive holding the process open.
///
/// **One signal means drain, and a second does NOT mean die.** A drain finishes only
/// the items already in flight; an impatient operator's second Ctrl-C would otherwise
/// throw away exactly the work the first one was protecting. The escape hatch is the
/// one the OS already provides and that no program can intercept: SIGKILL. That is
/// safe here precisely because the queue is crash-safe — leases expire and the reaper
/// reclaims them — so a hard kill costs GPU minutes, never correctness.
fn spawn_drain_on_signal(flag: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let sig = shutdown_signal().await;
        eprintln!(
            "{sig} received — draining: no new work will be leased, in-flight items \
             will finish. Send SIGKILL to abort immediately (leases expire and are \
             reclaimed, so nothing is lost but the GPU time)."
        );
        flag.store(true, Ordering::SeqCst);
    })
}

async fn cmd_serve_batch(a: ServeBatchArgs) -> anyhow::Result<()> {
    if a.workers.workers.is_empty() {
        anyhow::bail!("serve-batch needs at least one --workers endpoint for the fleet");
    }
    let concurrency = a.workers.concurrency.unwrap_or(DEFAULT_CONCURRENCY);
    a.workers.check_flow(concurrency)?;
    let specs = a.workers.worker_specs(concurrency)?;
    let ledger = Ledger::open(a.data_dir.join("budgets.json"))?;
    let fleet = HttpFleet::new(specs, a.workers.retry_policy(), a.workers.require.into())
        .context("building the worker fleet")?
        .with_ledger(&ledger);
    // A blank key would accept `Bearer ` with nothing after it: refuse it rather than
    // start a server its operator believes is locked.
    let api_key = a
        .api_key
        .as_deref()
        .map(|k| forge_core::auth::non_blank_secret("--api-key / FORGE_API_KEY", k))
        .transpose()?;
    if api_key.is_none() && !forge_core::auth::is_loopback_bind(&a.listen) {
        tracing::warn!(
            listen = %a.listen,
            "serving the Batch API with NO key on a non-loopback address: anyone who can \
             reach it can upload, run and read batches. Set FORGE_API_KEY unless the \
             network in front of it already authenticates every caller."
        );
    }
    let (finished, news) = tokio::sync::mpsc::unbounded_channel();
    let target = a.on_complete.as_deref();
    let hook = hooks::Hook::from_flag("--on-complete / FORGE_ON_COMPLETE", target)?;
    let hook = hook.map(|h| tokio::spawn(h.fire_for_each(news)));
    let cfg = BatchConfig {
        bind: a.listen.clone(),
        data_dir: a.data_dir,
        api_key,
        fleet,
        run_config: a.workers.run_config(),
        threads: a.threads,
        finished: hook.is_some().then_some(finished),
        enforce_completion_window: a.enforce_completion_window,
        zones: a.workers.zones()?,
        retention: a.retention,
    };
    let server = serve_batch(cfg).context("starting the batch server")?;
    println!(
        "forge serve-batch listening on http://{} — point your OpenAI SDK's base_url here",
        server.addr()
    );
    let sig = shutdown_signal().await;
    println!("{sig} received — shutting down: cancelling and joining running batches");
    // `shutdown` joins every per-batch supervisor, so results already written stay and
    // each batch's `ckpt.db` is left resumable. Without SIGTERM here this never ran
    // under any orchestrator — the process was simply SIGKILLed after the grace period.
    server.shutdown();
    if let Some(hook) = hook {
        // A batch that ended just before the signal is still told of. Every delivery has a
        // time limit, so this ends.
        let _ = hook.await;
    }
    Ok(())
}

#[cfg(feature = "parquet")]
async fn cmd_export(a: ExportArgs) -> anyhow::Result<()> {
    let opts = forge_store::ParquetOpts {
        row_group_rows: a.row_group_rows.max(1),
        ..Default::default()
    };
    let rows = forge_store::jsonl_to_parquet(&a.results, &a.out, opts)
        .await
        .context("exporting results to Parquet")?;
    println!(
        "exported {rows} row(s): {} -> {}",
        a.results.display(),
        a.out.display()
    );
    Ok(())
}

/// Derive a sibling artifact path by appending `suffix` to `base`
/// (`results.jsonl` + `.reject.jsonl` → `results.jsonl.reject.jsonl`), matching the
/// store's dead-letter naming so all of a run's outputs sit together.
fn sibling(base: &Path, suffix: &str) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

/// Do these two paths name the same file?
///
/// Compared literally first, then by canonical form when both resolve — which is what
/// catches `./out.jsonl` against `out.jsonl`, and a symlink against its target. A path
/// that does not exist yet cannot be canonicalized, so a `false` here means "not
/// provably the same", which is the right default for a guard that refuses work.
fn same_path(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    // The same file under two names: a hard link has its own canonical path, so only
    // identity (device and inode; volume and file index on Windows) sees it.
    if let Ok(true) = same_file::is_same_file(a, b) {
        return true;
    }
    matches!((a.canonicalize(), b.canonicalize()), (Ok(x), Ok(y)) if x == y)
}

async fn cmd_run(a: RunArgs) -> anyhow::Result<Exit> {
    let out = a.out.to_string_lossy().into_owned();
    let object_out = is_object_url(&out);
    ensure_object_store_build(&out, object_out)?;
    // Parse hook targets BEFORE any work: a typo in --on-complete should fail in the
    // first millisecond as a usage error, not after a six-hour run.
    let complete_hook = a.hooks.complete_hook()?;
    let stall_hook = a.hooks.stall_hook()?;
    // Fail fast on an object-store input the same way `--out` does: before ingest,
    // before anything is written, and with an actionable message.
    let input_raw = a.input.to_string_lossy().into_owned();
    let object_in = is_object_url(&input_raw);
    if object_in && !cfg!(feature = "object_store") {
        return Err(ForgeError::Config(format!(
            "object-store input ({input_raw}) needs a `forge` built with `--features \
             object_store`; the default binary reads local files only"
        ))
        .into());
    }
    // `--prefix-bucket` writes a reordered temp file and re-reads it by path, so it has
    // no meaning for a stream. Refusing is better than silently ignoring the flag and
    // leaving the operator to wonder why their cache-hit rate did not move.
    if object_in && a.prefix_bucket {
        return Err(ForgeError::Config(
            "--prefix-bucket cannot be combined with an object-store --input: it is a \
             local reordering pass over a seekable file. Stage the input locally to use \
             it, or drop the flag."
                .to_string(),
        )
        .into());
    }

    let concurrency = a.workers.concurrency.unwrap_or(DEFAULT_CONCURRENCY);
    a.workers.check_flow(concurrency)?;

    let queue = SqliteQueue::open(&a.checkpoint)?;
    // Record the output path (URL or local) AND the fleet's per-worker concurrency
    // so `resume` reuses both (avoids a split export, and a bare resume can never
    // restart AIMD at a ceiling the fleet was not configured for).
    queue
        .record_job(&a.input.to_string_lossy(), &out, concurrency.recorded())
        .context("recording job metadata")?;
    queue
        .record_flags(&a.workers.flow_flags())
        .context("recording job metadata")?;
    // A supervisor that starts the same command again after a crash does not mean to put the
    // deadline off by as long again.
    let goes_on = queue.job_due()?.is_some() && !queue.counts().await?.is_drained();
    if goes_on && a.finish_within.is_some() {
        tracing::info!(
            "this job goes on, and is due when it was: `forge resume --finish-within` changes that"
        );
    }
    let finish_within = a.finish_within.filter(|_| !goes_on);
    // Before the input is read, which can take a while: a fleet that this job may not use is
    // a mistake to hear of at once.
    let (workers, due) = fleet_for(
        &queue,
        &a.checkpoint,
        &a.workers,
        concurrency,
        finish_within,
    )?;
    // Rejected (malformed / invalid custom_id) lines are preserved for repair: beside
    // the results for a local run, or beside the checkpoint when results go to a remote
    // object store (there is no local results file to sit next to).
    let reject_path = if object_out {
        sibling(&a.checkpoint, ".reject.jsonl")
    } else {
        sibling(&a.out, ".reject.jsonl")
    };
    // Optional prefix-bucket reorder: a bounded-RAM pass that groups the input by
    // (model, system-prompt) so an engine's automatic prefix cache stays hot. Writes a
    // reordered temp file beside the checkpoint and hydrates from that.
    let bucketed;
    let ingest_input: &Path = if a.prefix_bucket {
        bucketed = sibling(&a.checkpoint, ".bucketed.jsonl");
        let bs = forge_shard::bucket::bucket_jsonl(&a.input, &bucketed, 256)
            .await
            .context("prefix-bucketing input")?;
        tracing::info!(
            lines = bs.lines,
            buckets = bs.buckets_used,
            "prefix-bucketed input for cache-friendly ordering"
        );
        &bucketed
    } else {
        &a.input
    };
    let stats = ingest_any(&queue, ingest_input, &reject_path)
        .await
        .context("ingesting input JSONL")?;
    tracing::info!(
        lines = stats.lines_read,
        hydrated = stats.hydrated,
        rejected = stats.rejected,
        "ingested"
    );
    if stats.rejected > 0 {
        tracing::warn!(
            rejected = stats.rejected,
            file = %reject_path.display(),
            "some input lines were rejected; see the parse-error sidecar"
        );
    }

    let cfg = a.workers.run_config();
    let watchdog = stall_hook.map(|h| spawn_stall_watchdog(&a.checkpoint, h, a.hooks.stall_secs));
    // The graceful-drain flag: one signal listener, shared by both output paths.
    let drain = Arc::new(AtomicBool::new(false));
    let signals = spawn_drain_on_signal(Arc::clone(&drain));
    let totals = if object_out {
        run_into_object_store(
            &out,
            &object_job_id(&a.checkpoint),
            queue,
            workers,
            cfg,
            due,
            Arc::clone(&drain),
        )
        .await?
    } else {
        batch_run(queue, workers, JsonlStore::new(&a.out), due)
            .with_config(cfg)
            .with_shutdown(Arc::clone(&drain))
            .run()
            .await
            .context("running batch")?
    };
    // A finished run must not be held open by a listener waiting for a signal.
    signals.abort();
    if let Some(w) = watchdog {
        w.abort();
    }

    println!(
        "done={} dead={} tokens_this_run={} (total items {})",
        totals.items_done,
        totals.items_dead,
        totals.tokens_total(),
        totals.items_total
    );
    let exit = Exit::from_totals(&totals);
    if let Some(h) = complete_hook {
        h.fire(&terminal_payload(&totals, exit, &a.checkpoint))
            .await;
    }
    Ok(exit)
}

/// Hydrate the queue from `input`, which may be a local path OR an object-store URL
/// (`s3://` / `gs://` / `az://`). Both paths run the SAME line-oriented ingest — the
/// object-store case only supplies a different reader — so batching, the reject
/// sidecar, and the `Shard` bookkeeping that makes a re-run seek instead of rescan are
/// identical either way.
async fn ingest_any<Q: Queue>(
    queue: &Q,
    input: &Path,
    reject_path: &Path,
) -> anyhow::Result<forge_shard::IngestStats> {
    let raw = input.to_string_lossy().into_owned();
    if !is_object_url(&raw) {
        return Ok(forge_shard::ingest_jsonl_with_rejects(queue, input, Some(reject_path)).await?);
    }
    #[cfg(not(feature = "object_store"))]
    {
        let _ = reject_path;
        Err(ForgeError::Config(format!(
            "object-store input ({raw}) needs a `forge` built with `--features object_store`;              the default lean binary reads local files only. Rebuild with              `cargo build -p forge-cli --release --features object_store`."
        ))
        .into())
    }
    #[cfg(feature = "object_store")]
    {
        // The caller owns positioning for the reader-based ingest, so ask the queue
        // where it got to and let the store tell us where it could actually start
        // (a truncated/replaced object rewinds to 0 rather than reading an empty range).
        let (offset, line) = queue.hydrated_through().await?.unwrap_or((0, 0));
        let (reader, start) = forge_store::open_input_stream(&raw, offset).await?;
        let start_line = if start == offset { line } else { 0 };
        Ok(forge_shard::ingest_reader_with_rejects(
            queue,
            reader,
            start,
            start_line,
            Some(reject_path),
        )
        .await?)
    }
}

/// Spawn a background watchdog that fires `hook` once if the run stops making
/// progress. It polls a SECOND read-only handle on the same checkpoint — safe because
/// the queue runs in WAL mode with a 60s busy timeout (`forge-queue/src/sqlite.rs`),
/// which is the same way `forge status` reads a checkpoint under an active run.
///
/// "Progress" is a newly-terminal item (done + dead). A run that is merely slow does
/// not stall; a run whose fleet has died does, because nothing reaches terminal.
/// Fires at most once — a dead fleet must not become a notification loop.
fn spawn_stall_watchdog(
    checkpoint: &Path,
    hook: hooks::Hook,
    stall_secs: u64,
) -> tokio::task::JoinHandle<()> {
    let path = checkpoint.to_path_buf();
    // Poll often enough to be responsive, rarely enough to stay invisible next to the
    // run's own queue traffic, and never longer than the stall budget itself.
    let poll = Duration::from_secs(stall_secs.clamp(1, 30));
    tokio::spawn(async move {
        let queue = match SqliteQueue::open(&path) {
            Ok(q) => q,
            Err(e) => {
                tracing::warn!(error = %e, "stall watchdog could not open the checkpoint; disabled");
                return;
            }
        };
        let mut last_terminal = u64::MAX;
        let mut since = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(poll).await;
            let Ok(c) = queue.counts().await else {
                continue;
            };
            let terminal = c.done + c.dead;
            if last_terminal == u64::MAX || terminal > last_terminal {
                last_terminal = terminal;
                since = tokio::time::Instant::now();
                continue;
            }
            if since.elapsed() >= Duration::from_secs(stall_secs) {
                let payload = serde_json::json!({
                    "event": "stall",
                    "checkpoint": path.to_string_lossy(),
                    "stalled_secs": since.elapsed().as_secs(),
                    "pending": c.pending,
                    "leased": c.leased,
                    "done": c.done,
                    "dead": c.dead,
                    "total": c.total(),
                    "hint": "no item reached a terminal state in this window — the fleet may be gone; `forge audit` shows what a resume would reclaim",
                });
                hook.fire(&payload).await;
                return; // once only
            }
        }
    })
}

/// The JSON handed to `--on-complete`, and the same shape a pipeline gets from
/// `status --json` plus the run's outcome.
fn terminal_payload(totals: &JobTotals, exit: Exit, checkpoint: &Path) -> serde_json::Value {
    serde_json::json!({
        "event": "complete",
        "checkpoint": checkpoint.to_string_lossy(),
        "exit_code": exit as u8,
        "outcome": match exit {
            Exit::Complete => "complete",
            Exit::DeadLetters => "complete_with_dead_letters",
            Exit::Incomplete => "incomplete",
            _ => "unknown",
        },
        "items_total": totals.items_total,
        "items_done": totals.items_done,
        "items_dead": totals.items_dead,
        "tokens_total": totals.tokens_total(),
    })
}

/// Does `--out` name an object store (a `scheme://` prefix) rather than a local path?
/// `s3://` / `gs://` / `az://` / `file://` / `memory://` are object stores; a plain
/// path (`out.jsonl`, `/data/out.jsonl`) is the local JSONL sink.
fn is_object_url(out: &str) -> bool {
    match out.split_once("://") {
        Some((scheme, _)) => {
            !scheme.is_empty()
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        }
        None => false,
    }
}

/// Fail fast (before ingest) if an object-store `--out` is requested but this binary
/// was built without the `object_store` feature — the lean default writes local JSONL
/// only.
fn ensure_object_store_build(out: &str, object_out: bool) -> anyhow::Result<()> {
    if object_out && !cfg!(feature = "object_store") {
        anyhow::bail!(
            "object-store output ({out}) needs a `forge` built with `--features \
             object_store`; the default binary writes local JSONL only"
        );
    }
    Ok(())
}

/// A stable job id for object-store result namespacing (`{out}/results/{job}`), derived
/// from the checkpoint file name so `run` and `resume` (same `--checkpoint`) agree
/// without recording an extra field. Sanitized to a safe object-key component.
///
/// **Caveat — the id is only as unique as the checkpoint stem.** Two runs whose
/// checkpoints share a file stem (e.g. the default `state.db` → `"state"`) map to the
/// **same** `{out}/results/state/` prefix, so pointing both at the same `--out` root would
/// interleave their results under one job (and `objstore_open_run`'s single-job check
/// still passes). Distinct concurrent runs sharing an `--out` root therefore need distinct
/// checkpoint stems (or distinct `--out` prefixes); resume of the *same* run is unaffected.
fn object_job_id(checkpoint: &Path) -> String {
    let cleaned: String = checkpoint
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("forge")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "forge".to_string()
    } else {
        cleaned
    }
}

fn batch_run<S: forge_core::ResultStore>(
    queue: SqliteQueue,
    workers: Vec<HttpWorker>,
    store: S,
    due: Option<i64>,
) -> BatchRun<SqliteQueue, HttpWorker, S> {
    let run = BatchRun::new(queue, workers, store);
    match due {
        Some(due) => run.with_deadline(due),
        None => run,
    }
}

/// Run the batch into an object-store result sink (feature-gated). The default lean
/// binary never reaches this with a real store — [`ensure_object_store_build`] bails
/// first — but the stub keeps the call site compiling without the feature.
#[cfg(feature = "object_store")]
async fn run_into_object_store(
    out: &str,
    job: &str,
    queue: SqliteQueue,
    workers: Vec<HttpWorker>,
    cfg: RunConfig,
    due: Option<i64>,
    drain: Arc<AtomicBool>,
) -> anyhow::Result<JobTotals> {
    let store =
        forge_store::objstore_from_out(out, job).context("opening the object-store output")?;
    batch_run(queue, workers, store, due)
        .with_config(cfg)
        .with_shutdown(drain)
        .run()
        .await
        .context("running batch to object storage")
}

#[cfg(not(feature = "object_store"))]
async fn run_into_object_store(
    out: &str,
    _job: &str,
    _queue: SqliteQueue,
    _workers: Vec<HttpWorker>,
    _cfg: RunConfig,
    _due: Option<i64>,
    _drain: Arc<AtomicBool>,
) -> anyhow::Result<JobTotals> {
    anyhow::bail!("object-store output ({out}) needs `--features object_store`")
}

/// Sum token usage from object-store results — `forge cost --results <url>` (feature-gated).
#[cfg(feature = "object_store")]
async fn object_sum_usage(results: &str, by: bool) -> anyhow::Result<(UsageTotals, UsageSplit)> {
    let run = forge_store::objstore_open_run(results)
        .await
        .context("opening the object-store results")?;
    let read = if by {
        run.split_usage().await
    } else {
        run.sum_usage().await.map(|t| (t, UsageSplit::default()))
    };
    read.context("summing token usage from object storage")
}

#[cfg(not(feature = "object_store"))]
async fn object_sum_usage(results: &str, _by: bool) -> anyhow::Result<(UsageTotals, UsageSplit)> {
    anyhow::bail!("object-store results ({results}) need `--features object_store`")
}

/// Completeness sweep over object-store results — `forge verify --results <url>`
/// (feature-gated). Dump the terminal ids (the manifest — a marker per done AND dead id)
/// to a temp file, then run the existing exact, bounded-RAM sweep over it; no dead
/// sidecar, since the manifest already includes the dead ids.
#[cfg(feature = "object_store")]
async fn object_verify(
    input: &Path,
    results: &str,
    cfg: &forge_shard::VerifyConfig,
) -> anyhow::Result<forge_shard::VerifyReport> {
    let run = forge_store::objstore_open_run(results)
        .await
        .context("opening the object-store results")?;
    let ids = std::env::temp_dir().join(format!("forge-verify-ids-{}.jsonl", std::process::id()));
    let _ = std::fs::remove_file(&ids);
    run.dump_emitted_ids(&ids)
        .await
        .context("listing object-store result ids")?;
    let report = forge_shard::verify_completeness(input, &ids, None::<&Path>, cfg)
        .await
        .context("verifying completeness");
    let _ = std::fs::remove_file(&ids);
    report
}

#[cfg(not(feature = "object_store"))]
async fn object_verify(
    _input: &Path,
    results: &str,
    _cfg: &forge_shard::VerifyConfig,
) -> anyhow::Result<forge_shard::VerifyReport> {
    anyhow::bail!("object-store results ({results}) need `--features object_store`")
}

/// The per-worker in-flight cap used when neither a flag nor recorded job
/// metadata supplies one.
const DEFAULT_CONCURRENCY: Concurrency = Concurrency::Cap(256);

/// Pick the per-worker concurrency for a resume. An explicit `--concurrency` wins
/// (the fleet may genuinely have changed), with a warning when it diverges from
/// what the original `run` recorded; otherwise the recorded value is reused. Only
/// a checkpoint from an older build (no recorded value) falls back to the flag
/// default — loudly, because restarting AIMD at a ceiling the fleet was never
/// configured for is how valid items end up dead-lettered in a 429 storm.
fn resolve_resume_concurrency(
    queue: &SqliteQueue,
    supplied: Option<Concurrency>,
) -> anyhow::Result<Concurrency> {
    let recorded = queue
        .job_concurrency()
        .context("reading recorded job metadata")?
        .map(Concurrency::from_recorded);
    Ok(match (supplied, recorded) {
        (Some(s), Some(r)) => {
            if s != r {
                tracing::warn!(
                    supplied = %s,
                    recorded = %r,
                    "overriding the checkpoint's recorded --concurrency"
                );
            }
            s
        }
        (Some(s), None) => s,
        (None, Some(r)) => r,
        (None, None) => {
            tracing::warn!(
                default = %DEFAULT_CONCURRENCY,
                "checkpoint has no recorded concurrency (older build); using the default — pass --concurrency to match your fleet"
            );
            DEFAULT_CONCURRENCY
        }
    })
}

/// Pick the results file for a resume: prefer the path the original `run` recorded
/// in the checkpoint; fall back to `--out` only for older checkpoints without it.
fn resolve_resume_out(queue: &SqliteQueue, supplied: Option<&Path>) -> anyhow::Result<PathBuf> {
    match queue
        .job_output_uri()
        .context("reading recorded job metadata")?
    {
        Some(recorded) => {
            let recorded = PathBuf::from(recorded);
            if let Some(s) = supplied {
                if s != recorded {
                    tracing::warn!(
                        recorded = %recorded.display(),
                        supplied = %s.display(),
                        "ignoring --out; resuming into the original run's output file"
                    );
                }
            }
            Ok(recorded)
        }
        None => supplied.map(Path::to_path_buf).ok_or_else(|| {
            anyhow::anyhow!(
                "checkpoint has no recorded output path (created before job metadata) — pass --out"
            )
        }),
    }
}

async fn cmd_resume(a: ResumeArgs) -> anyhow::Result<Exit> {
    // Parsed first: a bad hook target is a usage error, not a post-run surprise.
    let complete_hook = a.hooks.complete_hook()?;
    let stall_hook = a.hooks.stall_hook()?;
    let watchdog = stall_hook.map(|h| spawn_stall_watchdog(&a.checkpoint, h, a.hooks.stall_secs));
    let queue = SqliteQueue::open(&a.checkpoint)?;
    let out = resolve_resume_out(&queue, a.out.as_deref())?;
    let out_str = out.to_string_lossy().into_owned();
    let object_out = is_object_url(&out_str);
    ensure_object_store_build(&out_str, object_out)?;

    let concurrency = resolve_resume_concurrency(&queue, a.workers.concurrency)?;
    a.workers.check_flow(concurrency)?;
    a.workers.warn_of_dropped(&queue.run_flags()?);
    let (workers, due) = fleet_for(
        &queue,
        &a.checkpoint,
        &a.workers,
        concurrency,
        a.finish_within,
    )?;
    let cfg = a.workers.run_config();
    // The graceful-drain flag: one signal listener, shared by both output paths.
    let drain = Arc::new(AtomicBool::new(false));
    let signals = spawn_drain_on_signal(Arc::clone(&drain));
    let totals = if object_out {
        run_into_object_store(
            &out_str,
            &object_job_id(&a.checkpoint),
            queue,
            workers,
            cfg,
            due,
            Arc::clone(&drain),
        )
        .await?
    } else {
        batch_run(queue, workers, JsonlStore::new(&out), due)
            .with_config(cfg)
            .with_shutdown(Arc::clone(&drain))
            .run()
            .await
            .context("resuming batch")?
    };
    // A finished run must not be held open by a listener waiting for a signal.
    signals.abort();
    if let Some(w) = watchdog {
        w.abort();
    }

    println!(
        "done={} dead={} tokens_this_run={} (total items {})",
        totals.items_done,
        totals.items_dead,
        totals.tokens_total(),
        totals.items_total
    );
    let exit = Exit::from_totals(&totals);
    if let Some(h) = complete_hook {
        h.fire(&terminal_payload(&totals, exit, &a.checkpoint))
            .await;
    }
    Ok(exit)
}

/// Machine-readable rebuild report (`forge rebuild --json`).
#[derive(serde::Serialize)]
struct RebuildReport {
    /// Input lines read, and rows hydrated from them.
    lines_read: u64,
    hydrated: u64,
    rejected: u64,
    /// Rows settled from surviving results.
    recovered_done: u64,
    recovered_dead: u64,
    /// Rows that were already terminal before this pass (a re-run of the rebuild).
    already_terminal: u64,
    /// Result ids the store holds that the input does not. A warning, not an error.
    not_in_input: u64,
    /// Store records that could not be read (a torn line, a stray object).
    store_records_unreadable: u64,
    /// What a `resume` now has left to do.
    pending: u64,
    done: u64,
    dead: u64,
    total: u64,
}

/// Rebuild a lost checkpoint from the input plus whatever results survived.
///
/// **The bill this exists to stop.** A checkpoint is the only record of which items
/// finished. Lose it — a spot instance's root disk, a deleted PVC, a `--checkpoint`
/// pointed at `/tmp` — and the recovery was to re-run the whole input. Worse than
/// merely slow: the result store's emitted-id set short-circuits a `put` for an id it
/// already holds, so every one of those re-runs burned real GPU minutes and then
/// **discarded its result at the door**. The whole bill, paid twice, silently, for
/// nothing. This command reads the results that are still sitting in the store and
/// settles their rows terminal, so `forge resume` runs only what is genuinely
/// missing.
///
/// It is deliberately a separate command rather than a flag on `resume`. Recovery
/// reverses nothing and runs nothing: no worker is contacted, no inference is issued,
/// and the store is opened read-only. An operator can run it, read the report, and
/// decide — and a `resume` that silently repaired its own checkpoint would be a
/// surprising thing for a lease queue to do.
async fn cmd_rebuild(a: RebuildArgs) -> anyhow::Result<Exit> {
    let zones = zones_of("--zone", a.zone.as_deref())?;
    let out = a.out.to_string_lossy().into_owned();
    let object_out = is_object_url(&out);
    ensure_object_store_build(&out, object_out)?;
    let input_raw = a.input.to_string_lossy().into_owned();
    if is_object_url(&input_raw) && !cfg!(feature = "object_store") {
        return Err(ForgeError::Config(format!(
            "object-store input ({input_raw}) needs a `forge` built with `--features \
             object_store`; the default binary reads local files only"
        ))
        .into());
    }

    // Clamped to usize: clap already rejects 0, and a page larger than this machine
    // can index is the same request as "the biggest page you can do". Needed up here
    // because the first page is read before anything is created on disk.
    let batch = usize::try_from(a.batch).unwrap_or(usize::MAX);

    // Beside the CHECKPOINT, not the results, which is where `run` would put it. The
    // results file already has the lost run's reject sidecar next to it, and the sink
    // appends: pointing this there would interleave a second copy of the same
    // rejected lines into the file an operator repairs by hand. The checkpoint is
    // new, so this sidecar is this rebuild's alone.
    let reject_path = sibling(&a.checkpoint, ".reject.jsonl");
    // Staged beside the scratch checkpoint and renamed into place with it, for the
    // same reason the checkpoint is: the sink *appends*, and a rebuild can now be
    // retried after a failure, so rejects written straight to the final path would be
    // there a second time after the retry — a repaired-by-hand file quietly growing a
    // duplicate of every line.
    let build_path = sibling(&a.checkpoint, ".rebuilding");
    let staged_rejects = sibling(&build_path, ".reject.jsonl");
    // ...all of which is only true while none of the files this rebuild creates,
    // renames or deletes is one it has to READ. `--out x.reject.jsonl` with
    // `--checkpoint x` names one path for both, so ingest would append rejects into
    // the very file settlement is about to read; `--input x.rebuilding.reject.jsonl`
    // would be renamed out from under the operator at publish, and `--input
    // x.rebuilding.publish` deleted by the cleanup. So every path this rebuild owns —
    // the claim, its SQLite sidecars, the publish temp, both reject sidecars — is
    // checked against every local file it reads, before anything exists.
    let owned: Vec<PathBuf> = ["", "-wal", "-shm", ".publish", ".reject.jsonl"]
        .into_iter()
        .map(|s| sibling(&build_path, s))
        .chain([reject_path.clone()])
        .collect();
    // The input as a local path, when it is one — a plain path, or a `file://` URL,
    // which the object-store build reads from the same disk. The collision checks
    // below need it: a `file://` input is still a file this rebuild could delete.
    let input_local: Option<PathBuf> = if !is_object_url(&input_raw) {
        Some(a.input.clone())
    } else {
        url::Url::parse(&input_raw)
            .ok()
            .filter(|u| u.scheme() == "file")
            .and_then(|u| u.to_file_path().ok())
    };
    let mut reads: Vec<(&str, PathBuf)> = Vec::new();
    if !object_out {
        reads.push(("--out", a.out.clone()));
        reads.push(("the dead-letter results", sibling(&a.out, ".dead.jsonl")));
    }
    if let Some(input) = &input_local {
        reads.push(("--input", input.clone()));
    }
    for (what, read) in &reads {
        if let Some(mine) = owned.iter().find(|o| same_path(o, read)) {
            return Err(ForgeError::Config(format!(
                "{what} is {}, one of the files this rebuild writes or removes beside \
                 --checkpoint {} (its claim, SQLite journal, publish temp or reject \
                 sidecar) — reading it would mean reading a file it is changing, and \
                 the cleanup would delete it. Rename --checkpoint (its working files \
                 follow it) or move {what} aside.",
                mine.display(),
                a.checkpoint.display(),
            ))
            .into());
        }
    }
    // `--out` naming the input file itself. Every request line carries a `custom_id`,
    // and the terminal reader accepts any line that has one (it must keep accepting
    // unknown fields and a missing `attempt`), so each item would settle `done` with
    // no result behind it — and `resume` would skip all of them.
    if let (false, Some(input)) = (object_out, &input_local) {
        for results in [a.out.clone(), sibling(&a.out, ".dead.jsonl")] {
            if same_path(input, &results) {
                return Err(ForgeError::Config(format!(
                    "--input and the results to recover are the same file ({}) — its \
                     request lines would be read as results and every item marked \
                     done with nothing behind it. --out names the lost run's results, \
                     not its input.",
                    results.display(),
                ))
                .into());
            }
        }
    }

    // Open the surviving results FIRST — before the checkpoint file is so much as
    // created. Everything that can refuse this rebuild for a reason outside the
    // checkpoint (results that are not there, an ambiguous prefix, a checkpoint name
    // that would split an object-store job) refuses here, so a refused rebuild leaves
    // the directory exactly as it found it. `SqliteQueue::open` creates the DB, which
    // is why it comes second and not first.
    let mut recovered = if object_out {
        open_object_reader(&out, &object_job_id(&a.checkpoint)).await?
    } else {
        // Neither results file there at all is a mistyped `--out`, far more often than
        // it is a run whose results were lost too — and the two want opposite
        // commands. Left to run, this would recover nothing, leave the whole input
        // pending, and hand back a checkpoint indistinguishable from a fresh `run`'s:
        // the operator would pay the full bill believing they had avoided it. The
        // object-store path refuses the same mistake through `objstore_open_run`.
        let dead = sibling(&a.out, ".dead.jsonl");
        if !a.out.exists() && !dead.exists() {
            return Err(ForgeError::Config(format!(
                "no results to rebuild from: neither {} nor {} exists. Check --out \
                 against the lost run's results path. If the results really are gone \
                 too, there is nothing to recover and `forge run` is the command.",
                a.out.display(),
                dead.display(),
            ))
            .into());
        }
        Recovered::Local(Box::new(forge_store::JsonlTerminalReader::new(&a.out)))
    };

    // The first page, still before anything is created. An *existence* check cannot
    // see an empty store: a zero-byte `--out`, a file of nothing but blank lines, or a
    // prefix holding only strays all pass it. Left to run, that rebuild recovers
    // nothing, leaves every item pending, and hands back a checkpoint indistinguishable
    // from a fresh `run`'s — so the operator pays the entire bill believing they had
    // avoided it, which is the one outcome this command exists to prevent. Refusing is
    // `Usage`, not `Complete`, because the likeliest cause is the wrong `--out`.
    //
    // A dead-letter-only store is NOT empty: the reader advances to the dead leg inside
    // this same call, so a run that only ever dead-lettered still rebuilds.
    let first = match &mut recovered {
        Recovered::Local(r) => first_page(r.as_mut(), batch).await?,
        #[cfg(feature = "object_store")]
        Recovered::Object(r) => first_page(r.as_mut(), batch).await?,
    };
    if first.is_empty() {
        return Err(ForgeError::Config(format!(
            "{out} holds no terminal results — there is nothing to rebuild from. A \
             results file that exists but is empty (or holds only blank or unparseable \
             lines) usually means --out names the wrong path, or the run died before \
             its first result landed. If the results really are gone, `forge run` is \
             the command."
        ))
        .into());
    }

    // Refuse a checkpoint that is already there. Settling into a live queue would mean
    // deciding the fate of rows a running coordinator holds leases on, and settling
    // into a *finished* one would silently re-derive state that is already
    // authoritative. Both are the operator's call to make explicitly, so this says
    // what it found and what to do instead.
    //
    // Counted through a READ-ONLY peek, never `SqliteQueue::open`: that applies the
    // schema, migrates, stamps a version and switches the journal mode, so refusing
    // through it would rewrite the very file this refusal promises to leave alone —
    // an old checkpoint would come out migrated, and a stray non-forge file at the
    // path would get a schema written into it.
    // A journal left beside the target by the lost checkpoint. SQLite pairs `-wal` and
    // `-shm` with a database by file name alone, so the first `resume` of the rebuilt
    // file would replay the old run's frames into it. Refused rather than deleted:
    // whether that journal is stale is the operator's to confirm.
    for suffix in ["-wal", "-shm"] {
        let journal = sibling(&a.checkpoint, suffix);
        // (With the checkpoint itself present this is a live run, refused just below.)
        if journal.exists() && !a.checkpoint.exists() {
            return Err(ForgeError::Config(format!(
                "{} is still there from the checkpoint that used to be at {}. SQLite \
                 would attach it to the rebuilt checkpoint and replay the old run's \
                 pages into it. Once sure no process has that checkpoint open, delete \
                 it (and its partner, if any) and rebuild again.",
                journal.display(),
                a.checkpoint.display(),
            ))
            .into());
        }
    }

    if a.checkpoint.exists() {
        let found = match forge_queue::peek_counts(&a.checkpoint)? {
            Some(c) => format!(
                "holding {} items ({} pending, {} leased, {} done, {} dead)",
                c.total(),
                c.pending,
                c.leased,
                c.done,
                c.dead,
            ),
            None => "and is not a forge checkpoint this can read".to_string(),
        };
        return Err(ForgeError::Config(format!(
            "{} already exists, {found} — `rebuild` only ever writes a fresh \
             checkpoint, and will not overwrite one, so it was left exactly as it \
             was. If this run is still live, use `forge resume`. If this is the stale \
             checkpoint you meant to replace, move it aside and rebuild to that path.",
            a.checkpoint.display(),
        ))
        .into());
    }

    // Build into a scratch file beside the target and publish only once every page has
    // settled, because a *partly* settled checkpoint is worse than none at all: it
    // holds every hydrated row but only some of the terminal ones, so the rebuild that
    // follows refuses it (it has items) while a `resume` of it would re-run items whose
    // results are sitting in the store — the exact double bill this command exists to
    // stop, reintroduced by its own failure path.
    //
    // Creating the scratch file exclusively is also what keeps two rebuilds off one
    // checkpoint. The old emptiness check could not: two rebuilds can both read zero
    // items from the same new file before either ingests, and each would then hydrate
    // its own input into the one queue while the job row kept only the last writer's
    // output path. `create_new` is a single atomic syscall, so exactly one wins.
    let mut scratch = BuildScratch::take(build_path.clone())?;

    let queue = SqliteQueue::open(&build_path)?;

    // Record the same job metadata `run` would, so the `resume` that follows reuses
    // this output path and fleet width instead of needing them spelled out again.
    let concurrency = a.concurrency.unwrap_or(DEFAULT_CONCURRENCY);
    queue
        .record_job(&input_raw, &out, concurrency.recorded())
        .and_then(|()| queue.record_terms(&zones, None))
        .context("recording job metadata")?;

    let stats = ingest_any(&queue, &a.input, &staged_rejects)
        .await
        .context("ingesting input JSONL")?;
    tracing::info!(
        lines = stats.lines_read,
        hydrated = stats.hydrated,
        rejected = stats.rejected,
        "hydrated a fresh checkpoint from the input"
    );

    let (settled, unreadable) = match &mut recovered {
        Recovered::Local(r) => {
            let rep = settle_from(&queue, r.as_mut(), batch, first).await?;
            (rep, r.lines_unreadable())
        }
        #[cfg(feature = "object_store")]
        Recovered::Object(r) => {
            let rep = settle_from(&queue, r.as_mut(), batch, first).await?;
            (rep, r.objects_skipped())
        }
    };

    let after = queue.counts().await.context("reading queue counts")?;

    // Results were there (the first page proved it) but not one belongs to this
    // input: every row is still pending. Published, that checkpoint is a fresh `run`'s
    // in disguise, and the `resume` it invites re-bills the whole input — the outcome
    // this command exists to prevent. The likeliest cause is the wrong `--input` (or
    // `--out` naming another job's results), so this is a usage refusal, made before
    // the publish so the checkpoint path is left as it was found.
    if settled.done + settled.dead + settled.already_terminal == 0 {
        return Err(ForgeError::Config(format!(
            "none of the {} results read from {out} matched a custom_id in {} — \
             nothing would be recovered, so no checkpoint was written. Check that \
             --input is the lost run's input and --out its results. If they really \
             are unrelated, `forge run` is the command.",
            settled.not_in_queue,
            a.input.display(),
        ))
        .into());
    }

    // Publish — ordered so that the one step which makes the checkpoint visible is also
    // the last thing that can fail. Closing the queue first leaves the scratch DB
    // quiescent (and lets Windows delete it afterwards).
    drop(queue);

    // 1. `VACUUM INTO` a temporary file inside the scratch area, never the target.
    //    SQLite documents that an interrupted VACUUM INTO can leave an incomplete
    //    output file; aimed at the target, a kill -9 at this moment would leave a
    //    half-written checkpoint at exactly the path this command promises is whole or
    //    absent. Then fsync it, so the link below never exposes pages still in flight.
    let publish_tmp = sibling(&build_path, ".publish");
    forge_queue::snapshot_db(&build_path, &publish_tmp)
        .context("writing the rebuilt checkpoint")?;
    std::fs::OpenOptions::new()
        .write(true) // FlushFileBuffers on Windows needs a writable handle
        .open(&publish_tmp)
        .and_then(|f| f.sync_all())
        .context("syncing the rebuilt checkpoint to disk")?;

    // 2. The reject sidecar, BEFORE the checkpoint. If this fails nothing is published
    //    yet, and a retry regenerates the same rejects from the same input. Done after,
    //    a failure here would report an error for a checkpoint already live — a retry
    //    then refuses it — while the scratch cleanup deleted the rejects. Absent when
    //    nothing was rejected (the sink opens lazily), hence rename-if-there.
    //    The final reject file always describes the checkpoint being published: a
    //    retry whose corrected input rejects nothing must not publish beside an old
    //    ledger — one a killed attempt moved here just before its link, or one left by
    //    a checkpoint that was moved aside. A ledger with rejects replaces it anyway.
    if staged_rejects.exists() {
        std::fs::rename(&staged_rejects, &reject_path)
            .with_context(|| format!("moving rejects into place at {}", reject_path.display()))?;
    } else {
        match std::fs::remove_file(&reject_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(anyhow::Error::from(e).context(format!(
                    "removing the stale reject file {}",
                    reject_path.display()
                )))
            }
        }
    }

    // 3. The commit point. Nothing fallible follows it.
    if !publish_no_replace(&publish_tmp, &a.checkpoint)? {
        scratch.keep = true;
        return Err(anyhow::anyhow!(
            "the rebuild finished, but this filesystem would not hard-link {} into \
             place, and a rename could silently replace a file another process wrote at \
             {} — so nothing was published. The finished checkpoint is {}: once sure \
             nothing is at {}, move it there yourself, then delete {} (the claim that \
             keeps other rebuilds off it). Rejected input lines, if any, are already at {}.",
            publish_tmp.display(),
            a.checkpoint.display(),
            publish_tmp.display(),
            a.checkpoint.display(),
            build_path.display(),
            reject_path.display(),
        ));
    }
    let report = RebuildReport {
        lines_read: stats.lines_read,
        hydrated: stats.hydrated,
        rejected: stats.rejected,
        recovered_done: settled.done,
        recovered_dead: settled.dead,
        already_terminal: settled.already_terminal,
        not_in_input: settled.not_in_queue,
        store_records_unreadable: unreadable,
        pending: after.pending,
        done: after.done,
        dead: after.dead,
        total: after.total(),
    };

    if settled.not_in_queue > 0 {
        tracing::warn!(
            not_in_input = settled.not_in_queue,
            "the store holds results whose custom_id is not in --input; the usual \
             causes are the wrong input file or two jobs sharing one result prefix"
        );
    }
    if unreadable > 0 {
        tracing::warn!(
            unreadable,
            "some store records could not be read and were skipped; their items stay \
             pending and will re-run"
        );
    }

    if a.json {
        println!("{}", serde_json::to_string(&report)?);
    } else {
        println!(
            "hydrated={} recovered_done={} recovered_dead={} not_in_input={} unreadable={}",
            report.hydrated,
            report.recovered_done,
            report.recovered_dead,
            report.not_in_input,
            report.store_records_unreadable,
        );
        println!(
            "checkpoint: pending={} done={} dead={} total={}",
            report.pending, report.done, report.dead, report.total
        );
        if report.pending == 0 {
            println!("nothing left to run: every input id already had a terminal result ✅");
        } else {
            // `--workers` is required by `resume` (the fleet is not recorded in the
            // checkpoint, only its width), so a hint without it parses as a usage
            // error the moment an operator copies it.
            println!(
                "{} items left — run `forge resume --checkpoint {} --workers <the \
                 fleet, as the original run spelled it>`",
                report.pending,
                a.checkpoint.display()
            );
        }
    }

    // The same contract as `verify`: `Incomplete` (2) says work remains and a
    // `resume` is the correct next step, which is the *expected* outcome of a
    // rebuild. `Complete` (0) means the lost run had in fact finished.
    if after.pending > 0 || after.leased > 0 {
        return Ok(Exit::Incomplete);
    }
    if after.dead > 0 {
        return Ok(Exit::DeadLetters);
    }
    Ok(Exit::Complete)
}

/// The scratch checkpoint a rebuild builds into, removed however the rebuild ends.
///
/// Two jobs in one file. It is the **claim** on a checkpoint path — created with
/// `create_new`, so a second rebuild aimed at the same path loses the race in a single
/// syscall rather than quietly interleaving its rows. And it is the **staging area**,
/// so the path the operator asked for only ever receives a finished checkpoint.
///
/// `Drop` does the cleanup, which covers the `?` early returns and a panic alike: a
/// failed rebuild must leave the path as rebuildable as it found it, not littered with
/// a scratch file that refuses every later attempt. A SIGKILL is the one case it cannot
/// cover — nothing in-process can — and there the leftover is the honest signal, so the
/// refusal below names the file and says to remove it.
struct BuildScratch {
    path: PathBuf,
    /// Set when the finished snapshot could not be linked into place: the snapshot
    /// and the claim then stay, for the operator to finish by hand.
    keep: bool,
}

impl BuildScratch {
    /// The working files beside the claim, other than the claim itself.
    const SIBLINGS: [&'static str; 4] = ["-wal", "-shm", ".publish", ".reject.jsonl"];

    fn take(path: PathBuf) -> Result<Self, ForgeError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        // Every working file of this path that exists, claim included, for a refusal
        // to name. A rebuild deletes only files it created: holding the claim does not
        // prove a sibling is a killed predecessor's leftover rather than something an
        // operator keeps there (a finished checkpoint saved as `.rebuilding.publish`),
        // so leftovers are named for the operator to remove, never removed here.
        let leftovers = |with_claim: bool| -> Vec<String> {
            let claim = with_claim.then(|| path.clone());
            claim
                .into_iter()
                .chain(Self::SIBLINGS.iter().map(|s| sibling(&path, s)))
                .filter(|p| p.exists())
                .map(|p| p.display().to_string())
                .collect()
        };
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            // Zero bytes is a valid empty SQLite database, so `SqliteQueue::open` is
            // happy to initialise the schema straight into the file just claimed.
            Ok(_) => {
                let found = leftovers(false);
                if !found.is_empty() {
                    // The claim is ours — we just created it — so it goes; nothing
                    // else is touched.
                    let _ = std::fs::remove_file(&path);
                    return Err(ForgeError::Config(format!(
                        "this rebuild's working files are already there: {}. A rebuild \
                         killed partway through leaves them, and a stale journal or \
                         publish temp would be adopted by this one, so it will not \
                         start over them — and it deletes only files it created. Once \
                         sure they are leftovers (and not a checkpoint you kept there), \
                         delete them and rebuild again.",
                        found.join(", "),
                    )));
                }
                Ok(Self { path, keep: false })
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(ForgeError::Config(format!(
                    "{} already exists, so another `forge rebuild` is either running \
                     against this checkpoint right now or was killed partway through \
                     one. Wait for it, or — once sure none is running — delete its \
                     working files ({}) and rebuild again. The checkpoint itself was \
                     never written, so nothing else needs undoing.",
                    path.display(),
                    leftovers(true).join(", "),
                )))
            }
            Err(e) => Err(e.into()),
        }
    }
}

impl Drop for BuildScratch {
    fn drop(&mut self) {
        // The WAL and shared-memory sidecars too: SQLite normally clears them on a
        // clean close, but a failure path may not have got that far. And the staged
        // rejects, which on success have already been renamed out from under this. And
        // the publish temp — after a successful publish it is a second hard link to the
        // published checkpoint, so removing it leaves the checkpoint intact.
        //
        // The claim file LAST. It is what keeps every other rebuild off these paths;
        // released first, a second rebuild could claim the path and stage its rejects
        // in the gap, and this cleanup would then delete that rebuild's sidecar —
        // leaving it to publish a checkpoint whose rejected lines were never kept.
        if self.keep {
            // The snapshot is the only finished copy of this rebuild, and the claim
            // keeps every other rebuild from clearing it until the operator is done.
            for suffix in ["-wal", "-shm", ".reject.jsonl"] {
                let _ = std::fs::remove_file(sibling(&self.path, suffix));
            }
            return;
        }
        for suffix in ["-wal", "-shm", ".reject.jsonl", ".publish", ""] {
            let _ = std::fs::remove_file(sibling(&self.path, suffix));
        }
    }
}

/// Make `tmp` visible at `target` in one atomic step that refuses to replace anything.
///
/// A hard link, not a rename: `rename` *replaces* an existing destination on POSIX and
/// on Windows alike, while a link fails with `AlreadyExists`, atomically, on both. The
/// claim already keeps other rebuilds off this path, so a collision here means
/// something else wrote a checkpoint while this rebuild ran — and that file is not this
/// command's to overwrite.
///
/// `Ok(false)` means the link could not be made for any other reason (a filesystem
/// without hard links: some network and FUSE mounts) and **nothing was published**.
/// There is deliberately no rename fallback: checking that `target` is absent and then
/// renaming leaves a gap in which another writer's file would be silently replaced, and
/// the claim only excludes other rebuilds, not other writers. The caller keeps the
/// snapshot and hands the last step to the operator instead.
fn publish_no_replace(tmp: &Path, target: &Path) -> anyhow::Result<bool> {
    match std::fs::hard_link(tmp, target) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(ForgeError::Config(format!(
                "{} appeared while this rebuild ran, so the rebuilt checkpoint was not \
                 published over it. Check what wrote it; then move it aside and rebuild \
                 again.",
                target.display()
            ))
            .into());
        }
        Err(e) => {
            tracing::warn!(error = %e, "could not hard-link the rebuilt checkpoint into place");
            return Ok(false);
        }
    }
    // The new directory entry, durable too. Best effort: there is no portable way to
    // sync a directory on Windows, and the checkpoint's own bytes were synced already.
    #[cfg(unix)]
    {
        let dir = match target.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let _ = std::fs::File::open(dir).and_then(|d| d.sync_all());
    }
    Ok(true)
}

/// One page off a reader, before any of the rebuild's own files exist.
async fn first_page<R: forge_core::TerminalReader>(
    reader: &mut R,
    batch: usize,
) -> anyhow::Result<forge_core::TerminalBatch> {
    reader
        .next_batch(batch)
        .await
        .context("reading terminal results from the store")
}

/// Drive a [`TerminalReader`](forge_core::TerminalReader) to exhaustion, settling each
/// page in one transaction. Memory is one page, whatever the run's size.
///
/// `first` is the page the caller already pulled to decide whether the store had
/// anything in it at all; settling restarts from there rather than re-reading it.
async fn settle_from<R: forge_core::TerminalReader>(
    queue: &SqliteQueue,
    reader: &mut R,
    batch: usize,
    first: forge_core::TerminalBatch,
) -> anyhow::Result<forge_queue::SettleReport> {
    let mut total = forge_queue::SettleReport::default();
    let mut page = first;
    loop {
        // An empty page is the end — a short one is not (a page can straddle the
        // boundary between the done and dead legs).
        if page.is_empty() {
            break;
        }
        let rep = queue
            .settle(&page.done, &page.dead)
            .await
            .context("settling recovered results into the checkpoint")?;
        total.merge(&rep);
        page = reader
            .next_batch(batch)
            .await
            .context("reading terminal results from the store")?;
    }
    Ok(total)
}

/// The surviving results a rebuild reads, local or remote. One enum so the store can
/// be opened — and the rebuild refused — before the checkpoint is written to.
enum Recovered {
    // Boxed because the two readers differ several-fold in size (a JSONL reader
    // carries two paths and a buffered line reader; the object one carries an Arc and
    // a stream), and this enum lives for the whole command either way.
    Local(Box<forge_store::JsonlTerminalReader>),
    #[cfg(feature = "object_store")]
    Object(Box<forge_store::ObjTerminalReader>),
}

/// Open object-store results for recovery (feature-gated), listing the `done/` and
/// `dead/` prefixes; no result body is ever fetched.
///
/// `expect_job` is the job id the rebuilt checkpoint will derive when the `resume`
/// that follows writes its results, and it has to be the prefix the surviving ones
/// are already under. The id comes from the checkpoint's **file stem**, so a rebuild
/// into `rebuilt.db` would send the rest of the run to `results/rebuilt/` and leave
/// the job split across two prefixes — after which `cost`, `verify` and `rebuild`
/// itself all refuse that output as ambiguous. Refused here, before anything is
/// written, naming the one thing the operator has to change.
#[cfg(feature = "object_store")]
async fn open_object_reader(results: &str, expect_job: &str) -> anyhow::Result<Recovered> {
    let run = forge_store::objstore_open_run(results)
        .await
        .context("opening the object-store results")?;
    if run.job() != expect_job {
        return Err(ForgeError::Config(format!(
            "the surviving results are under results/{job}/, but this checkpoint would \
             make the resume write to results/{expect_job}/ — the object-store job id \
             is the checkpoint's file name without its extension. Name the rebuilt \
             checkpoint `{job}.db` (in any directory) so the run stays one job.",
            job = run.job(),
        ))
        .into());
    }
    Ok(Recovered::Object(Box::new(run.terminal_reader())))
}

#[cfg(not(feature = "object_store"))]
async fn open_object_reader(results: &str, _expect_job: &str) -> anyhow::Result<Recovered> {
    anyhow::bail!("object-store results ({results}) need `--features object_store`")
}

/// Machine-readable run report (`forge status --json`). Surfaces the
/// queue cardinalities plus the observability signals batch users ask for:
/// a terminal success rate, the retry-cost distribution, and the failure mix.
#[derive(serde::Serialize)]
struct StatusReport {
    pending: u64,
    leased: u64,
    done: u64,
    dead: u64,
    total: u64,
    /// `done / (done + dead)` over terminal items; `null` until something is terminal.
    success_rate: Option<f64>,
    /// Items finished per second over the last few minutes; `null` when no run is
    /// working on this checkpoint, or none has finished yet.
    items_per_sec: Option<f64>,
    /// Seconds until the rest is finished at that speed.
    eta_secs: Option<u64>,
    /// Models named by pending items that no worker of the latest run could take, because
    /// the workers that may serve them were down.
    waiting_models: Vec<String>,
    /// Terminal items that needed more than one attempt (the retry-cost headline).
    retried: u64,
    /// `attempts → count` over terminal items (done + dead-letter).
    attempts_histogram: std::collections::BTreeMap<u32, u64>,
    /// Dead-lettered items grouped by classified reason (validation / server_error
    /// / client_error / rate_limited / timeout / connection / other).
    failure_reasons: std::collections::BTreeMap<String, u64>,
}

/// Render the report as Prometheus text-exposition metrics.
fn prometheus(r: &StatusReport) -> String {
    use std::fmt::Write;
    let mut s = String::new();
    let _ = writeln!(s, "# HELP forge_items Items by queue/terminal state.");
    let _ = writeln!(s, "# TYPE forge_items gauge");
    for (state, v) in [
        ("pending", r.pending),
        ("leased", r.leased),
        ("done", r.done),
        ("dead", r.dead),
    ] {
        let _ = writeln!(s, "forge_items{{state=\"{state}\"}} {v}");
    }
    let _ = writeln!(s, "# HELP forge_failures Dead-lettered items by reason.");
    let _ = writeln!(s, "# TYPE forge_failures gauge");
    for (reason, v) in &r.failure_reasons {
        let _ = writeln!(s, "forge_failures{{reason=\"{reason}\"}} {v}");
    }
    let _ = writeln!(
        s,
        "# HELP forge_retried Terminal items that needed >1 attempt."
    );
    let _ = writeln!(s, "# TYPE forge_retried gauge");
    let _ = writeln!(s, "forge_retried {}", r.retried);
    if let Some(rate) = r.success_rate {
        let _ = writeln!(s, "# HELP forge_success_rate Terminal success ratio.");
        let _ = writeln!(s, "# TYPE forge_success_rate gauge");
        let _ = writeln!(s, "forge_success_rate {rate}");
    }
    if let Some(speed) = r.items_per_sec {
        let _ = writeln!(
            s,
            "# HELP forge_items_per_second Items finished per second, lately."
        );
        let _ = writeln!(s, "# TYPE forge_items_per_second gauge");
        let _ = writeln!(s, "forge_items_per_second {speed}");
    }
    if let Some(eta) = r.eta_secs {
        let _ = writeln!(s, "# HELP forge_eta_seconds Projected time to finish.");
        let _ = writeln!(s, "# TYPE forge_eta_seconds gauge");
        let _ = writeln!(s, "forge_eta_seconds {eta}");
    }
    s
}

/// `2d3h`, `2h14m`, `14m`, `45s`: as much of a projection as is worth reading.
fn duration_text(secs: u64) -> String {
    let (d, h, m) = (secs / 86_400, secs / 3_600 % 24, secs / 60 % 60);
    match (d, h, m) {
        (0, 0, 0) => format!("{secs}s"),
        (0, 0, _) => format!("{m}m"),
        (0, _, _) => format!("{h}h{m}m"),
        _ => format!("{d}d{h}h"),
    }
}

async fn cmd_fleet(a: FleetArgs) -> anyhow::Result<Exit> {
    let mut workers = Vec::with_capacity(a.workers.len());
    for (i, entry) in a.workers.iter().enumerate() {
        let spec = a
            .concurrency
            .apply(worker_spec(i, entry, a.engine, EndpointKind::Chat)?);
        let url = spec.shown_url();
        workers.push(HttpWorker::new(spec).with_context(|| format!("building worker {url}"))?);
    }
    let report = fleet::inspect(workers).await;
    if a.json {
        println!("{}", serde_json::to_string(&report)?);
    } else {
        print!("{}", report.text());
    }
    Ok(if report.all_usable() {
        Exit::Complete
    } else {
        Exit::Failed
    })
}

async fn cmd_status(a: StatusArgs) -> anyhow::Result<()> {
    let queue = SqliteQueue::open(&a.checkpoint)?;
    let c = queue.counts().await.context("reading queue counts")?;
    let hist = queue
        .attempt_histogram()
        .await
        .context("reading attempt histogram")?;
    let failures = queue
        .failure_breakdown()
        .await
        .context("reading failure breakdown")?;
    let items_per_sec = queue.items_per_sec().await;

    let terminal = c.done + c.dead;
    let success_rate = (terminal > 0).then_some(c.done as f64 / terminal as f64);
    let retried: u64 = hist
        .iter()
        .filter(|(att, _)| *att > 1)
        .map(|(_, n)| n)
        .sum();
    let attempts_histogram: std::collections::BTreeMap<u32, u64> = hist.into_iter().collect();
    let failure_reasons: std::collections::BTreeMap<String, u64> = failures.into_iter().collect();

    let report = StatusReport {
        pending: c.pending,
        leased: c.leased,
        done: c.done,
        dead: c.dead,
        total: c.total(),
        success_rate,
        items_per_sec,
        eta_secs: items_per_sec.and_then(|speed| c.eta_secs(speed)),
        waiting_models: queue.waiting_models()?,
        retried,
        attempts_histogram,
        failure_reasons,
    };

    if a.prometheus {
        print!("{}", prometheus(&report));
    } else if a.json {
        println!("{}", serde_json::to_string(&report)?);
    } else {
        let rate = report
            .success_rate
            .map(|r| format!("{:.1}%", r * 100.0))
            .unwrap_or_else(|| "n/a".into());
        print!(
            "pending={} leased={} done={} dead={} total={} success_rate={} retried={}",
            report.pending,
            report.leased,
            report.done,
            report.dead,
            report.total,
            rate,
            report.retried,
        );
        if let Some(speed) = report.items_per_sec {
            print!(" items_per_sec={speed:.1}");
        }
        if let Some(eta) = report.eta_secs {
            print!(" eta={}", duration_text(eta));
        }
        if !report.waiting_models.is_empty() {
            print!(" waiting_for_a_worker[{}]", report.waiting_models.join(" "));
        }
        if !report.failure_reasons.is_empty() {
            let parts: Vec<String> = report
                .failure_reasons
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            print!(" failures[{}]", parts.join(" "));
        }
        println!();
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct AuditReport {
    /// Never started — a fresh `resume` picks these up.
    pending: u64,
    /// Genuinely in flight (a worker holds an unexpired lease).
    live_leases: u64,
    /// Dropped by dead / spot-killed workers — a `resume`/`sweep` reclaims them.
    orphaned_leases: u64,
    done: u64,
    dead: u64,
    total: u64,
    /// `pending + orphaned_leases` — exactly what `resume` will re-dispatch, with no
    /// input⨝output join. Zero-loss: every reclaimed item is re-run, none double-run.
    reclaimable: u64,
    /// True when `orphaned_leases > 0` — the fingerprint of an interruption.
    interrupted: bool,
    /// `(leased_by, count)` for the live leases — who is still running.
    live_holders: std::collections::BTreeMap<String, u64>,
}

async fn cmd_audit(a: AuditArgs) -> anyhow::Result<()> {
    let queue = SqliteQueue::open(&a.checkpoint)?;
    // One locked snapshot, not two independent ones — a worker acking/leasing an
    // item between separate `counts()`/`resume_audit()` calls could otherwise make
    // `reclaimable` disagree with the DB state it's supposed to describe.
    let (c, audit) = queue
        .audit_snapshot(forge_core::now_ms())
        .await
        .context("reading audit snapshot")?;

    let reclaimable = c.pending + audit.orphaned_leases;
    let report = AuditReport {
        pending: c.pending,
        live_leases: audit.live_leases,
        orphaned_leases: audit.orphaned_leases,
        done: c.done,
        dead: c.dead,
        total: c.total(),
        reclaimable,
        interrupted: audit.orphaned_leases > 0,
        live_holders: audit.live_holders.into_iter().collect(),
    };

    if a.json {
        println!("{}", serde_json::to_string(&report)?);
    } else {
        println!(
            "pending={} live_leases={} orphaned_leases={} done={} dead={} total={}",
            report.pending,
            report.live_leases,
            report.orphaned_leases,
            report.done,
            report.dead,
            report.total,
        );
        println!(
            "reclaimable={} ({} pending + {} orphaned) — `forge resume` re-dispatches these, join-free, zero-loss",
            report.reclaimable, report.pending, report.orphaned_leases,
        );
        if report.interrupted {
            println!(
                "INTERRUPTED: {} item(s) dropped by dead/spot-killed workers — run `forge resume` (or `forge sweep`) to reclaim",
                report.orphaned_leases,
            );
        }
        if !report.live_holders.is_empty() {
            let parts: Vec<String> = report
                .live_holders
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            println!("live workers still holding leases: {}", parts.join(" "));
        }
    }
    Ok(())
}

async fn cmd_sweep(a: SweepArgs) -> anyhow::Result<()> {
    let queue = SqliteQueue::open(&a.checkpoint)?;
    let requeued = queue.reap().await.context("sweeping expired leases")?;
    println!("re-queued {requeued} expired lease(s)");
    Ok(())
}

/// Put dead-lettered items back on the queue, and prune the store records that would
/// otherwise throw their re-run results away.
///
/// **Order is the correctness argument, not a detail.** The store is pruned FIRST and
/// the queue flipped SECOND. Reversed, a crash between the two leaves items runnable
/// whose dead records still stand — they re-run against a real GPU and `put`
/// short-circuits their results into the void, silently. In this order the crash window
/// leaves items still marked dead whose records are already gone, which `forge verify`
/// reports as missing and which re-running this same command heals (both halves are
/// idempotent, and the requeue is driven by the QUEUE, not by the file that was pruned).
async fn cmd_requeue(a: RequeueArgs) -> anyhow::Result<()> {
    let out = a.out.to_string_lossy().into_owned();
    if is_object_url(&out) {
        anyhow::bail!(
            "--out {out} is an object-store URL. Requeue prunes the dead-letter sidecar \
             in place, which this command only does for a local file. Copy the run's \
             dead-letter object down, requeue against a local --out, and re-upload — or \
             rebuild a runnable input with `forge subset` and run it as a new job."
        );
    }
    if a.ids.is_none() && !a.all && a.reason.is_none() {
        anyhow::bail!(
            "nothing selected: pass --ids <file>, --reason <substring>, or --all. \
             Requeue reverses a terminal state, so it never guesses at the scope."
        );
    }

    let queue = SqliteQueue::open(&a.checkpoint).context("opening checkpoint")?;

    // A live coordinator is a hard refusal, not a warning. It holds the store's
    // emitted-id set in MEMORY, seeded when it started; pruning the file underneath it
    // changes nothing it can see, so every requeued item would still have its result
    // discarded — the exact failure this command exists to prevent, made invisible by
    // appearing to succeed.
    let (_counts, audit) = queue
        .audit_snapshot(forge_core::now_ms())
        .await
        .context("reading checkpoint state")?;
    if audit.live_leases > 0 {
        let holders: Vec<String> = audit
            .live_holders
            .iter()
            .map(|(w, n)| format!("{w} ({n})"))
            .collect();
        anyhow::bail!(
            "refusing to requeue while a coordinator is running on this checkpoint: \
             {} live lease(s) held by {}. That process cached the emitted-id set at \
             startup, so pruning the dead-letter file now would not reach it and every \
             requeued item's result would still be discarded. Stop the run, then requeue.",
            audit.live_leases,
            if holders.is_empty() {
                "an unnamed worker".to_string()
            } else {
                holders.join(", ")
            }
        );
    }

    let dead = queue.dead_letters().await.context("listing dead-letters")?;
    let selected: Vec<String> = if a.all {
        dead.iter().map(|(id, _)| id.clone()).collect()
    } else if let Some(reason) = &a.reason {
        dead.iter()
            .filter(|(_, e)| e.as_deref().is_some_and(|e| e.contains(reason.as_str())))
            .map(|(id, _)| id.clone())
            .collect()
    } else {
        let wanted = forge_shard::load_ids(a.ids.as_ref().unwrap())
            .await
            .context("reading --ids")?;
        dead.iter()
            .filter(|(id, _)| wanted.contains(id))
            .map(|(id, _)| id.clone())
            .collect()
    };

    if selected.is_empty() {
        // Not an error: "nothing matched" is a legitimate and common answer, and
        // exiting non-zero here would break a cron that requeues timeouts nightly.
        if a.json {
            println!(
                "{}",
                serde_json::json!({
                    "dead_total": dead.len(), "selected": 0, "requeued": 0,
                    "pruned": 0, "dry_run": a.dry_run,
                })
            );
        } else {
            println!(
                "nothing to requeue: {} dead-lettered item(s) in {}, none matched the \
                 selection",
                dead.len(),
                a.checkpoint.display()
            );
        }
        return Ok(());
    }

    let dead_path = forge_store::JsonlStore::new(&a.out)
        .dead_path()
        .to_path_buf();
    if a.dry_run {
        if a.json {
            println!(
                "{}",
                serde_json::json!({
                    "dead_total": dead.len(), "selected": selected.len(),
                    "requeued": 0, "pruned": 0, "dry_run": true,
                    "ids": selected, "dead_file": dead_path.to_string_lossy(),
                })
            );
        } else {
            println!(
                "would requeue {} of {} dead-lettered item(s), pruning their records \
                 from {}",
                selected.len(),
                dead.len(),
                dead_path.display()
            );
            for id in selected.iter().take(20) {
                println!("  {id}");
            }
            if selected.len() > 20 {
                println!("  … and {} more", selected.len() - 20);
            }
        }
        return Ok(());
    }

    // Store first. See the ordering note above.
    let want: std::collections::HashSet<String> = selected.iter().cloned().collect();
    let prune = forge_store::prune_dead_letters(&dead_path, &want)
        .await
        .context("pruning the dead-letter file")?;
    let requeued = queue
        .requeue_dead(&selected)
        .await
        .context("re-queueing dead-lettered items")?;

    if a.json {
        println!(
            "{}",
            serde_json::json!({
                "dead_total": dead.len(),
                "selected": selected.len(),
                "requeued": requeued.len(),
                "pruned": prune.removed,
                "dead_records_kept": prune.kept,
                "dead_records_unreadable": prune.lines_unreadable,
                "not_in_dead_file": prune.not_found,
                "dry_run": false,
            })
        );
    } else {
        println!(
            "requeued {} item(s); pruned {} dead-letter record(s) from {}",
            requeued.len(),
            prune.removed,
            dead_path.display()
        );
        if !prune.not_found.is_empty() {
            // Stated, not swallowed: the queue and the store can legitimately disagree
            // (a previous prune ran, or the item died before the store saw it), but an
            // operator deciding whether the retry is safe needs the number.
            println!(
                "  note: {} selected id(s) had no record in the dead-letter file \
                 (already pruned, or never written there)",
                prune.not_found.len()
            );
        }
        if prune.lines_unreadable > 0 {
            println!(
                "  note: {} unreadable line(s) in the dead-letter file were left \
                 untouched",
                prune.lines_unreadable
            );
        }
        println!(
            "  re-run with `forge resume --checkpoint {} …` to run them",
            a.checkpoint.display()
        );
    }
    Ok(())
}

/// A subset-of-total percentage, `0.0` when the denominator is zero.
fn pct(part: u64, whole: u64) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64 * 100.0
    }
}

/// `s` with nothing in it that acts on a terminal: an engine chooses its model names, and
/// a line break or an escape sequence in one could rewrite the lines around it.
fn inert(s: &str) -> String {
    let acts = |c: char| {
        // The second group reorders the text after it.
        c.is_control()
            || matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    };
    s.chars().fold(String::new(), |mut out, c| {
        if acts(c) {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
        out
    })
}

/// `rows` padded into columns, `right` naming those aligned to the right.
fn table(rows: &[Vec<String>], right: impl Fn(usize) -> bool) -> Vec<String> {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(|cell| inert(cell)).collect())
        .collect();
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let width = |c: usize| {
        let cells = rows.iter().filter_map(|r| r.get(c));
        cells.map(|s| s.chars().count()).max().unwrap_or(0)
    };
    let widths: Vec<usize> = (0..columns).map(width).collect();
    rows.iter()
        .map(|row| {
            let cells: Vec<String> = row
                .iter()
                .enumerate()
                .map(|(c, cell)| match (right(c), widths[c]) {
                    (true, w) => format!("{cell:>w$}"),
                    (false, w) => format!("{cell:<w$}"),
                })
                .collect();
            cells.join("  ").trim_end().to_string()
        })
        .collect()
}

/// `forge cost --json`: the report, and with `--by`, its lines.
#[derive(serde::Serialize)]
struct CostJson {
    #[serde(flatten)]
    report: CostReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    by: Option<CostBy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lines: Option<Vec<CostLine>>,
}

/// One line of `forge cost --by`.
#[derive(serde::Serialize)]
struct CostLine {
    /// `null` for results that do not say.
    name: Option<String>,
    #[serde(flatten)]
    report: CostReport,
}

/// The split as lines, most tokens first. The GPU spend is left out of them: it is one
/// figure for the whole run, and dividing it by tokens would be a guess.
fn cost_lines(split: BTreeMap<String, UsageTotals>, prices: CostInputs) -> Vec<CostLine> {
    let prices = CostInputs {
        gpu_cost_usd: None,
        ..prices
    };
    let mut lines: Vec<CostLine> = split
        .into_iter()
        .map(|(name, totals)| CostLine {
            name: (!name.is_empty()).then_some(name),
            report: compute_cost(totals, prices),
        })
        .collect();
    lines.sort_by_key(|l| std::cmp::Reverse(l.report.total_tokens));
    lines
}

fn cost_table(by: CostBy, lines: &[CostLine], total_tokens: u64) -> Vec<String> {
    let name = match by {
        CostBy::Model => "MODEL",
        CostBy::Worker => "WORKER",
    };
    let mut rows = vec![[name, "ITEMS", "PROMPT", "COMPLETION", "TOKENS", "SHARE"]
        .map(str::to_string)
        .to_vec()];
    let priced = lines.iter().any(|l| l.report.online_cost_usd.is_some());
    if priced {
        rows[0].push("ONLINE".into());
    }
    for l in lines {
        let r = &l.report;
        let mut row = vec![
            l.name.clone().unwrap_or_else(|| "(not stated)".into()),
            r.items.to_string(),
            r.prompt_tokens.to_string(),
            r.completion_tokens.to_string(),
            r.total_tokens.to_string(),
            format!("{:.1}%", pct(r.total_tokens, total_tokens)),
        ];
        if let Some(online) = r.online_cost_usd {
            row.push(format!("${online:.4}"));
        }
        rows.push(row);
    }
    table(&rows, |column| column > 0)
}

async fn cmd_cost(a: CostArgs) -> anyhow::Result<()> {
    let results = a.results.to_string_lossy().into_owned();
    let object_results = is_object_url(&results);
    ensure_object_store_build(&results, object_results)?;
    let (totals, split) = if object_results {
        object_sum_usage(&results, a.by.is_some()).await?
    } else {
        let read = if a.by.is_some() {
            forge_store::split_usage(&a.results).await
        } else {
            let totals = forge_store::sum_usage(&a.results).await;
            totals.map(|t| (t, UsageSplit::default()))
        };
        read.context("summing token usage from results")?
    };
    // Prefer an explicit total; otherwise derive it from spot rate × hours × GPUs.
    let gpu_cost_usd = a.gpu_cost.or(match (a.gpu_usd_per_hour, a.gpu_hours) {
        (Some(rate), Some(hours)) => Some(rate * hours * a.gpus),
        _ => None,
    });
    let inputs = CostInputs {
        gpu_cost_usd,
        online_per_mtok_input: a.online_per_mtok_input,
        online_per_mtok_output: a.online_per_mtok_output,
        online_per_mtok_cached_input: a.online_per_mtok_cached_input,
    };
    let report = compute_cost(totals, inputs);
    let lines = a.by.map(|by| {
        let split = match by {
            CostBy::Model => split.by_model,
            CostBy::Worker => split.by_worker,
        };
        cost_lines(split, inputs)
    });

    if a.json {
        let json = CostJson {
            report,
            by: a.by,
            lines,
        };
        println!("{}", serde_json::to_string(&json)?);
        return Ok(());
    }

    println!(
        "items={} prompt_tokens={} completion_tokens={} total_tokens={}",
        report.items, report.prompt_tokens, report.completion_tokens, report.total_tokens,
    );
    if report.cached_tokens > 0 || report.reasoning_tokens > 0 {
        println!(
            "  of which: cached_input={} ({:.1}% of prompt) · reasoning={} ({:.1}% of completion)",
            report.cached_tokens,
            pct(report.cached_tokens, report.prompt_tokens),
            report.reasoning_tokens,
            pct(report.reasoning_tokens, report.completion_tokens),
        );
    }
    if let Some(cost) = report.forge_cost_usd {
        println!(
            "forge:  ${:.4}  (${:.4}/Mtok · {:.0} tokens/$)",
            cost,
            report.forge_usd_per_mtok.unwrap_or(0.0),
            report.tokens_per_usd.unwrap_or(0.0),
        );
    }
    if let Some(online) = report.online_cost_usd {
        print!("online: ${online:.4}");
        if let (Some(saved), Some(pct)) = (report.savings_usd, report.savings_pct) {
            print!("  →  saved ${saved:.4} ({pct:.1}%)");
        }
        println!();
    }
    if report.forge_cost_usd.is_none() && report.online_cost_usd.is_none() {
        println!(
            "(pass --gpu-cost (or --gpu-usd-per-hour --gpu-hours) and \
             --online-per-mtok-input for the cost-arbitrage figures)"
        );
    }
    if let Some((by, lines)) = a.by.zip(lines) {
        println!();
        for line in cost_table(by, &lines, report.total_tokens) {
            println!("{line}");
        }
    }
    Ok(())
}

async fn cmd_subset(a: SubsetArgs) -> anyhow::Result<()> {
    let stats = forge_shard::subset_jsonl(&a.input, &a.ids, &a.out, a.invert)
        .await
        .context("subsetting input JSONL")?;
    println!(
        "subset {} -> {} (ids={} read={} written={} unmatched={} unparsable={})",
        a.input.display(),
        a.out.display(),
        stats.ids_loaded,
        stats.lines_read,
        stats.written,
        stats.ids_unmatched,
        stats.unparsable,
    );
    // An id that never appeared in the input almost always means the list and the
    // input are from different jobs — silently emitting a short file would send the
    // operator off to run a batch that is missing exactly the work they wanted.
    if stats.ids_unmatched > 0 {
        tracing::warn!(
            unmatched = stats.ids_unmatched,
            "some ids were not found in the input — is this the same job's input file?"
        );
    }
    if stats.unparsable > 0 {
        tracing::warn!(
            unparsable = stats.unparsable,
            "some input lines had no usable custom_id and were skipped"
        );
    }
    Ok(())
}

async fn cmd_import(a: ImportArgs) -> anyhow::Result<()> {
    // Unusable / duplicate lines are preserved beside the output for repair.
    let reject = sibling(&a.out, ".reject.jsonl");
    let stats = forge_shard::import_batch(&a.input, &a.out, Some(&reject), a.endpoint.into())
        .await
        .context("importing batch file")?;
    println!(
        "imported {} -> {} (written={} rejected={} duplicates={})",
        a.input.display(),
        a.out.display(),
        stats.written,
        stats.rejected,
        stats.duplicates,
    );
    if stats.rejected + stats.duplicates > 0 {
        tracing::warn!(
            rejected = stats.rejected,
            duplicates = stats.duplicates,
            file = %reject.display(),
            "some lines were not imported; see the reject sidecar"
        );
    }
    Ok(())
}

async fn cmd_verify(a: VerifyArgs) -> anyhow::Result<Exit> {
    let results = a.results.to_string_lossy().into_owned();
    let object_results = is_object_url(&results);
    ensure_object_store_build(&results, object_results)?;

    let missing_out = if a.no_missing_out {
        None
    } else {
        // The missing-ids sidecar is always a local file; for object-store results there
        // is no local results file to sit beside, so default it next to the input.
        Some(a.missing_out.clone().unwrap_or_else(|| {
            let anchor: &Path = if object_results { &a.input } else { &a.results };
            sibling(anchor, ".missing.txt")
        }))
    };
    let cfg = forge_shard::VerifyConfig {
        run_capacity: a.run_capacity.max(1),
        missing_out: missing_out.clone(),
    };

    let report = if object_results {
        object_verify(&a.input, &results, &cfg).await?
    } else {
        // The store writes dead-letters to `<results>.dead.jsonl`; a dead-lettered id is
        // terminal, so it counts toward completeness.
        let dead = sibling(&a.results, ".dead.jsonl");
        forge_shard::verify_completeness(&a.input, &a.results, Some(&dead), &cfg)
            .await
            .context("verifying completeness")?
    };

    if a.json {
        // A compact, stable JSON line for CI/monitoring.
        let obj = serde_json::json!({
            "input_ids": report.input_ids,
            "emitted_ids": report.emitted_ids,
            "missing": report.missing,
            "extra": report.extra,
            "duplicate_input": report.duplicate_input,
            "rejected_input": report.rejected_input,
            "complete": report.is_complete(),
            "runs_spilled": report.runs_spilled,
        });
        println!("{}", serde_json::to_string(&obj)?);
    } else {
        println!(
            "input_ids={} emitted_ids={} missing={} extra={} duplicate_input={} rejected_input={}",
            report.input_ids,
            report.emitted_ids,
            report.missing,
            report.extra,
            report.duplicate_input,
            report.rejected_input,
        );
        if report.is_complete() {
            println!("complete: every input id has a terminal result ✅");
        } else if let Some(p) = &missing_out {
            println!(
                "INCOMPLETE: {} missing — ids written to {}",
                report.missing,
                p.display()
            );
        } else {
            println!("INCOMPLETE: {} missing", report.missing);
        }
    }

    // Non-zero exit exactly when something is missing — the CI/acceptance gate.
    // `Incomplete` (2) rather than a bail (1): incompleteness is a VALID answer that
    // the report above already stated plainly, and the distinction tells a pipeline
    // that resuming is the correct response. Still non-zero, so `set -e` behaves.
    if !report.is_complete() {
        return Ok(Exit::Incomplete);
    }
    Ok(Exit::Complete)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_concurrency_prefers_recorded_then_flag_then_default() {
        let q = SqliteQueue::open_in_memory().unwrap();

        // Older checkpoint (no recorded value): flag wins, else the loud default.
        let cap = Concurrency::Cap;
        assert_eq!(
            resolve_resume_concurrency(&q, Some(cap(4))).unwrap(),
            cap(4)
        );
        assert_eq!(
            resolve_resume_concurrency(&q, None).unwrap(),
            DEFAULT_CONCURRENCY
        );

        // A run recorded its fleet config: a bare resume reuses it...
        q.record_job("in.jsonl", "out.jsonl", 8).unwrap();
        assert_eq!(resolve_resume_concurrency(&q, None).unwrap(), cap(8));
        // ...and an explicit flag still wins (fleet may have changed), warned.
        assert_eq!(
            resolve_resume_concurrency(&q, Some(cap(16))).unwrap(),
            cap(16)
        );
    }

    #[test]
    fn a_checkpoint_remembers_auto_and_never_mistakes_a_cap_for_it() {
        let q = SqliteQueue::open_in_memory().unwrap();
        for (given, resumed) in [
            ("auto", Concurrency::Auto),
            ("AUTO", Concurrency::Auto),
            ("12", Concurrency::Cap(12)),
            ("0", Concurrency::Cap(1)), // what a cap of 0 has always run as
        ] {
            let given: Concurrency = given.parse().unwrap();
            q.record_job("in.jsonl", "out.jsonl", given.recorded())
                .unwrap();
            assert_eq!(resolve_resume_concurrency(&q, None).unwrap(), resumed);
        }
        assert!("many".parse::<Concurrency>().is_err());
        assert!("-1".parse::<Concurrency>().is_err());
    }
}
